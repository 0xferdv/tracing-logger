//! 有界队列日志运行时.
//!
//! 并发模型：
//! 1. 生产者只做级别过滤、格式化，然后入队；
//! 不打开文件、不持有 sink 锁.
//! 2. 每个 logger 有且只有一个 writer 线程；
//! sink 的 write/flush/close 只在该线程执行.
//! 3. 队列容量固定；队列满时生产者背压等待，不丢弃记录.
//! 4. `flush` 是队列屏障：写入 Flush 控制消息，writer 处理完它之前的记录后 flush sink，
//!    再回 ack.`close` 是关停屏障：拒绝新记录，排空队列，flush 并 close sink.
//! 5. 配置更新（增删 sink、改级别）用原子发布；
//! reader（writer）不拿写锁.
//!
//! 子模块：
//! - `worker`：writer 循环、批量分发、flush/close/Stop 收尾；
//! - 本文件：公开类型、生产者入队、配置更新、计数与健康快照.
//!
//! 关键不变量：
//! - 同一个 logger 内记录顺序与入队顺序一致；
//! - 任何 sink 的 panic 或返回错误都不能让 writer 退出；
//! - 自己不等待自己：writer 内部的 sink 调用同 logger 的 flush/close 会立即返回 false；
//! - `alive` 只在 writer 完成收尾后置 false；
//! `stopped` 只在 close 观测到它之后置 true.

mod worker;

use worker::{run_worker, Msg};

use std::cell::Cell;
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

/// 每个 logger 运行时的唯一 id.writer TLS 保存 id 而不是 bool，这样控制操作能区分
/// “自己的 writer”（等待会死锁）和“另一个 logger 的 writer”（允许，例如 sink 管理第二个 logger）.
static NEXT_LOGGER_ID: AtomicU64 = AtomicU64::new(1);

use arc_swap::ArcSwap;
use crossbeam_channel::{bounded, Receiver, RecvTimeoutError, Sender, TryRecvError};

use crate::budget::{now_secs, QueueBudget, RateLimitState, MAX_PACKED_BYTES, MAX_PACKED_RECORDS};
use crate::level::Level;
use crate::record::Record;

/// 单批最多记录条数.
const BATCH_MAX: usize = 512;
/// `BatchProducer` 默认自动提交阈值.
///
/// 64 条在 8M/s 下约 8µs 延迟，
/// 同时把 channel/预算操作摊薄到 1/64.
const PRODUCER_BATCH_DEFAULT: usize = 64;
/// 单批估算字节上限.
/// 日志正文可能很大（堆栈、序列化 payload），只按条数限制会让
/// 512 条大消息同时驻留，造成瞬时内存峰值；
/// 按条数 + 字节双阈值截断.
const BATCH_BYTES_MAX: usize = 4 * 1024 * 1024;

/// 待补做移除关闭的容量上限.
///
/// 关闭消息不能在队列满时丢弃，但无限累积待关闭 sink 也会变成内存泄漏；
/// 达到上限时拒绝新的替换，让调用方在 flush 后重试.
const MAX_PENDING_CLOSES: usize = 1024;

/// 尚未被 flush/close 屏障覆盖的退役表上限.
///
/// 退役表必须强引用到下一次屏障，否则旧 FileSink 的缓冲可能永远得不到 flush；
/// 但连续改表不能无限保留旧表，达到上限时要求调用方先执行一次屏障.
const MAX_RETIRED_TABLES: usize = 1024;

/// 单条记录硬上限（结构体 + 正文 + 字段）.
///
/// 没有上限时，一条异常消息（巨大 payload/堆栈）可以占满队列预算并长期驻留；
/// 超大内容应写入 blob 存储，再按引用记录.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// 单次预格式化块的最大字节数（8 MiB）.
pub const MAX_PREFORMATTED_BLOCK_BYTES: usize = 8 * 1024 * 1024;

/// 记录进入队列的估算成本：结构体 + 正文 + 元数据 + 字段 key/字符串值.
#[inline]
fn record_cost(record: &Record) -> usize {
    let mut cost = std::mem::size_of::<Record>()
        .saturating_add(record.message.len())
        .saturating_add(record.metadata.target.len())
        .saturating_add(
            record
                .metadata
                .module_path
                .as_ref()
                .map_or(0, |text| text.len()),
        )
        .saturating_add(record.metadata.file.as_ref().map_or(0, |text| text.len()));
    for field in &record.fields {
        cost = cost
            .saturating_add(std::mem::size_of_val(field))
            .saturating_add(field.key.len());
        if let crate::record::FieldValue::Str(value) = &field.value {
            cost = cost.saturating_add(value.len());
        }
    }
    cost
}

thread_local! {
    /// 当前线程正在执行的 writer runtime id（如果有）.
    /// 同时用于 tracing 递归防火墙，
    /// 以及拒绝 logger 自己的 writer 调用 flush/close（否则会给自己入队并等待永远不来的 ack）.
    static WRITER_ID: Cell<Option<u64>> = const { Cell::new(None) };
}

/// 生产者闸门计数的分片数.
///
/// 所有生产者每写一条记录都会登记/注销一次在途状态；
/// 单个 `AtomicUsize` 会让 8 个核争抢同一 cache line，
/// 把入队吞吐压在数百万量级.
/// 分片后每个线程只碰自己的 cache line，关停时再汇总判断是否归零.
const PRODUCER_SHARDS: usize = 32;

/// 每级别入队计数的分片数.
///
/// 健康快照允许看到略微过时的计数，但热路径不能为每条记录争抢一个计数器.
/// 与生产者闸门同分片，避免 32 个生产者时两个线程共享同一个 emitted cache line；
/// 快照时求和.
const EMITTED_SHARDS: usize = PRODUCER_SHARDS;

thread_local! {
    /// 当前线程的生产者闸门分片；`usize::MAX` 表示尚未分配.
    static PRODUCER_SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
}

static NEXT_PRODUCER_SHARD: AtomicUsize = AtomicUsize::new(0);

/// 返回当前线程的生产者闸门分片号.
///
/// 原因：首次使用时从全局轮转分配并写入 TLS；
/// 之后每条记录只做一次 TLS 读，不再有跨线程原子操作.
#[inline]
fn producer_shard() -> usize {
    PRODUCER_SHARD.with(|cell| {
        let mut shard = cell.get();
        if shard == usize::MAX {
            shard = NEXT_PRODUCER_SHARD.fetch_add(1, Ordering::Relaxed) % PRODUCER_SHARDS;
            cell.set(shard);
        }
        shard
    })
}

/// 把生产者分片映射到 emitted 分片.
///
/// 闸门计数与 emitted 计数各自占用独立的 cache line；
/// 复用同一个线程分片号可以少一次 TLS 读取，
/// 不会引入 false sharing.
#[inline]
fn emitted_shard(producer_shard: usize) -> usize {
    producer_shard
}

/// 当前线程是否是任意 tracing-logger 的 writer.
pub fn is_writer_thread() -> bool {
    WRITER_ID.with(|cell| cell.get().is_some())
}

/// 判断当前线程是否是指定 logger 的 writer.
///
/// 参数：`id` 是 logger 运行时 id.
/// 返回值：当前线程正为该 logger 执行 writer 循环时为 `true`.
/// 原因：控制操作必须区分“自己的 writer”（等待会死锁）和“别的 logger 的 writer”
/// （允许，例如一个 sink 管理第二个 logger）.
#[inline]
fn is_writer_for(id: u64) -> bool {
    WRITER_ID.with(|cell| cell.get() == Some(id))
}

/// 返回距离 deadline 的剩余时间；
/// 已过期时为 0.
///
/// flush/close 的发送等待和 ack 等待必须共享同一个 deadline，否则最坏等待时间会翻倍.
fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

/// `Instant + Duration` 在极端 timeout 下会 panic（平台 Instant 表示溢出）.
/// 这里统一用 checked_add，溢出时退化为一个足够长的固定预算，SDK 调用方不应该因为
/// 传入 `Duration::MAX` 就把进程打崩.
fn deadline_after(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + Duration::from_secs(10 * 365 * 24 * 3600))
}

/// 在共享 deadline 内尝试获取 mutex；超时返回 `None`.
///
/// 参数：`mutex` 是待获取的锁；`deadline` 是本次控制操作的绝对截止时间.
/// 返回值：取得锁时返回 guard； Poison 时恢复内部状态，不会把一次 panic 变成永久阻塞.
/// 原因：`std::sync::Mutex` 没有稳定版定时锁，close 必须用 try_lock 轮询把锁获取纳入预算.
fn lock_with_deadline<'a, T>(mutex: &'a Mutex<T>, deadline: Instant) -> Option<MutexGuard<'a, T>> {
    loop {
        match mutex.try_lock() {
            Ok(guard) => return Some(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                return Some(poisoned.into_inner());
            }
            Err(std::sync::TryLockError::WouldBlock) => {}
        }
        let left = remaining(deadline);
        if left.is_zero() {
            return None;
        }
        thread::sleep(left.min(Duration::from_millis(1)));
    }
}

/// 等待 Flush/Stop 的 ack，同时观察 writer 是否已退出.
///
/// 返回值：`Some(ok)` 是 writer 的明确回复；`None` 表示 writer 已退出或 deadline 到期.
/// 原因：writer 走 `stop_requested` 自动收尾时可能先排空队列、再退出，
/// close 之后投出的 Stop 永远不会被回复；只靠 `recv_timeout` 会把 close 拖满
/// 一个完整超时.这里用 1ms 粒度轮询 `alive`，writer 退出后立即返回.
fn wait_for_ack(ack_rx: &Receiver<bool>, deadline: Instant, alive: &AtomicBool) -> Option<bool> {
    loop {
        match ack_rx.try_recv() {
            Ok(ok) => return Some(ok),
            Err(TryRecvError::Disconnected) => return None,
            Err(TryRecvError::Empty) => {}
        }
        if !alive.load(Ordering::Acquire) {
            // `alive` 与 ack 可能同时就绪；补取一次再判定.
            return ack_rx.try_recv().ok();
        }
        let left = remaining(deadline);
        if left.is_zero() {
            return None;
        }
        match ack_rx.recv_timeout(left.min(Duration::from_millis(1))) {
            Ok(ok) => return Some(ok),
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return None,
        }
    }
}

/// sink 写入失败的错误类型.
///
/// 这里只保留文本，不强制 sink 依赖具体错误库；
/// runtime 只做计数和一次性告警.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkError {
    message: String,
    successful_writes: usize,
}

impl SinkError {
    /// 用文本描述创建错误.
    ///
    /// 参数：`message` 是给运维看的失败原因.
    /// 返回值：只携带文本且部分成功数为 0 的错误值.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            successful_writes: 0,
        }
    }

    /// 返回批量写入在首个错误前成功接受的记录数.
    ///
    /// 自定义 sink 可在批量部分成功时通过 [`Self::with_successful_writes`] 补充计数；
    /// 默认值为 0，表示错误没有提供可靠的部分成功信息.
    #[must_use]
    pub fn successful_writes(&self) -> usize {
        self.successful_writes
    }

    /// 附加批量部分成功记录数并返回自身.
    ///
    /// 参数：`count` 是已经成功写入、但整批仍返回错误记录条数.
    /// 返回值：带部分成功计数的错误.
    pub fn with_successful_writes(mut self, count: usize) -> Self {
        self.successful_writes = count;
        self
    }
}

impl fmt::Display for SinkError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for SinkError {}

impl From<io::Error> for SinkError {
    fn from(error: io::Error) -> Self {
        Self::new(error.to_string())
    }
}

impl From<String> for SinkError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<&str> for SinkError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

/// 日志落点.
///
/// 实现必须 `Send + Sync`：同一 sink 可能被多个 logger clone 共享，也可能被直接调用.
/// runtime 保证同一 logger 的 sink 调用只在 writer 线程串行发生；
/// 自定义 sink 如果被
/// 多个 logger 共享，仍要自己保证内部状态安全.
pub trait Sink: Send + Sync {
    /// 写单条记录.
    /// 返回 `Err` 时 runtime 会计入 write_error，并继续处理后续记录.
    fn write(&self, record: &Record) -> Result<(), SinkError>;

    /// 批量写入口.
    /// 默认逐条调用 [`Sink::write`]；
    /// 文件 sink 覆盖成一次缓冲写.
    fn write_batch(&self, records: &[&Record]) -> Result<(), SinkError> {
        let mut first_error = None;
        let mut written = 0usize;
        for record in records {
            match self.write(record) {
                Ok(()) => written += 1,
                Err(error) => {
                    // 一条失败不能吞掉同批后续记录；返回首个错误供 runtime 计数，
                    // 同时让每条记录都得到一次写出尝试.
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error.with_successful_writes(written)),
            None => Ok(()),
        }
    }

    /// 写一批连续记录，避免 runtime 先构造 `&[&Record]` 引用表.
    ///
    /// 默认实现收集引用后转调 [`Sink::write_batch`]，保持自定义 sink 的批量语义；
    /// 内置文件 sink 覆盖为直接扫描 `&[Record]`，省掉每批一次引用复制.
    fn write_batch_records(&self, records: &[Record]) -> Result<(), SinkError> {
        let refs: smallvec::SmallVec<[&Record; 512]> = records.iter().collect();
        self.write_batch(&refs)
    }

    /// 写一个已拼好的多行文本块.
    ///
    /// 参数：
    /// - `level`：块内所有行的统一级别；
    /// - `block`：以 `\n` 分隔的最终文本.
    ///
    /// 返回值：同 [`Sink::write`].
    /// 默认实现逐行构造 `Record`；
    /// 内置文件/控制台 sink 覆盖为一次批量写.
    fn write_preformatted_block(&self, level: Level, block: &str) -> Result<(), SinkError> {
        let mut first_error = None;
        let mut written = 0usize;
        for line in block.lines() {
            match self.write(&Record::new(level, line)) {
                Ok(()) => written += 1,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error.with_successful_writes(written)),
            None => Ok(()),
        }
    }

    /// 是否需要事件时间戳.
    ///
    /// 默认 `true`，保证自定义 sink、JSON 与 tracing 适配器拿到真实时间.
    /// 纯文本 sink（文件/控制台）返回 `false` 后，logger 只在该表需要的 sink
    /// 全部为 `false` 时跳过生产者侧 `clock_gettime`，记录内时间戳为
    /// [`std::time::SystemTime::UNIX_EPOCH`] 占位.
    /// 运行期新增需要时间戳的 sink 只影响之后入队的记录.
    #[must_use]
    fn needs_timestamp(&self) -> bool {
        true
    }

    /// 刷新缓冲.
    /// 返回 `Err` 会让 `flush()` 的 ack 为 false.
    fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    /// 关闭落点.runtime 在 writer 退出前调用一次；
    /// 重复调用应尽量幂等.
    fn close(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// sink 表是否至少有一个落点读取事件时间戳.
///
/// 参数：`sinks` 是当前或待发布 sink 表.
/// 返回值：任一 sink 需要时间戳时为 `true`.
/// 原因：纯文本文件/控制台 sink 不读时间戳，跳过生产者侧时钟读取；
/// 自定义 sink 默认返回 `true`，不会因优化丢失时间信息.
fn sinks_need_timestamps(sinks: &[SinkConfig]) -> Result<bool, String> {
    let mut needed = false;
    for config in sinks {
        let current = panic::catch_unwind(AssertUnwindSafe(|| config.sink.needs_timestamp()))
            .map_err(|_| {
                format!(
                    "sink {:?} needs_timestamp panicked; rejecting sink table",
                    config.name
                )
            })?;
        needed |= current;
    }
    Ok(needed)
}

/// sink 配置：名字、落点、级别区间和统计计数.
///
/// 级别区间为 `[min_level, max_level)`：
/// - `min_level=None` 表示不设下界；
/// - `max_level=None` 表示不设上界；
/// - 与 Python 的常规日志/错误日志分流使用同一约定.
#[derive(Clone)]
pub struct SinkConfig {
    /// sink 名称，用于统计和排障；
    /// 不能为空或含控制字符.
    pub name: String,
    /// 实际写入实现；
    /// 同一实例可被多个 logger 共享.
    pub sink: Arc<dyn Sink>,
    /// 级别下界（含）；
    /// `None` 表示不限.
    pub min_level: Option<Level>,
    /// 级别上界（不含）；
    /// `None` 表示不限.
    pub max_level: Option<Level>,
    writes: Arc<AtomicU64>,
    errors: Arc<AtomicU64>,
    panics: Arc<AtomicU64>,
}

impl SinkConfig {
    /// 创建不限级别的 sink 配置.
    ///
    /// 参数：`name` 是统计标签；
    /// `sink` 是写入实现.
    /// 返回值：计数器从 0 开始.
    pub fn new(name: impl Into<String>, sink: Arc<dyn Sink>) -> Self {
        Self {
            name: name.into(),
            sink,
            min_level: None,
            max_level: None,
            writes: Arc::new(AtomicU64::new(0)),
            errors: Arc::new(AtomicU64::new(0)),
            panics: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 设置级别区间 `[min_level, max_level)`.
    ///
    /// 参数：两端均可为 `None`，但非空时必须 `min < max`.
    /// 返回值：链式返回自身.
    pub fn levels(mut self, min_level: Option<Level>, max_level: Option<Level>) -> Self {
        self.min_level = min_level;
        self.max_level = max_level;
        self
    }

    /// 判断记录级别是否落在本 sink 的区间内.
    ///
    /// 参数：`level` 是记录级别.
    /// 返回值：需要写入该 sink 时为 true.
    #[inline]
    pub fn matches(&self, level: Level) -> bool {
        if self.min_level.is_some_and(|min| level < min) {
            return false;
        }
        if self.max_level.is_some_and(|max| level >= max) {
            return false;
        }
        true
    }

    /// 读取该 sink 的累计计数快照.
    pub fn stats(&self) -> SinkStat {
        SinkStat {
            name: self.name.clone(),
            writes: self.writes.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            panics: self.panics.load(Ordering::Relaxed),
        }
    }
}

/// 原子发布的 sink 表与生产者时间戳能力.
///
/// 两者必须同属一个 `ArcSwap` 快照：否则把“需要时间戳”的 sink 替换成纯文本 sink 时，
/// 生产者可能先读到 `capture_timestamps=false`，后读到旧 sink 表，从而给旧 sink
/// 写入 `UNIX_EPOCH` 占位时间戳.
struct SinkTable {
    /// 当前 sink 配置.
    sinks: Vec<SinkConfig>,
    /// 任一 sink 需要事件时间戳.
    capture_timestamps: bool,
    /// 表已退出当前发布；之后注册的生产者必须拒绝使用此表.
    retired: AtomicBool,
    /// 已加载此表但尚未完成发送的生产者数量.
    ///
    /// 注册与退役都使用 SeqCst 双向检查：生产者先加计数再读 retired，退役先写
    /// retired 再读计数.两者必有一方看到另一方，避免加载旧表后 close 已执行.
    producers: AtomicUsize,
}

impl SinkTable {
    /// 从 sink 列表计算能力标志并构造原子快照.
    ///
    /// 参数：`sinks` 是待发布的完整 sink 表.
    /// 返回值：能力查询全部成功时返回快照；任一 sink panic 时返回带名称的错误.
    /// 原因：能力查询属于用户代码，不能让 panic 逃出配置线程或污染 `sinks_lock`.
    fn try_new(sinks: Vec<SinkConfig>) -> Result<Self, String> {
        let capture_timestamps = sinks_need_timestamps(&sinks)?;
        Ok(Self {
            sinks,
            capture_timestamps,
            retired: AtomicBool::new(false),
            producers: AtomicUsize::new(0),
        })
    }

    /// 注册一个旧表生产者；退役后的迟到加载返回 `None`.
    fn register_producer(&self) -> Option<TableProducerGuard<'_>> {
        self.producers.fetch_add(1, Ordering::SeqCst);
        if self.retired.load(Ordering::SeqCst) {
            self.producers.fetch_sub(1, Ordering::Release);
            None
        } else {
            Some(TableProducerGuard { table: self })
        }
    }

    /// 标记表退役，并等待已经注册的生产者完成发送.
    ///
    /// 返回值：没有在途生产者时为 `true`.
    /// 原因：只加载 `Arc` 但尚未注册的生产者会被注册阶段的 retired 检查拒绝.
    fn retire(&self) -> bool {
        self.retired.store(true, Ordering::SeqCst);
        self.producers.load(Ordering::SeqCst) == 0
    }

    /// 是否允许关闭移除 sink；有在途旧表记录时必须延迟到后续屏障.
    fn producers_drained(&self) -> bool {
        self.producers.load(Ordering::SeqCst) == 0
    }
}

/// 旧表生产者 RAII 守卫；发送完成后释放，允许 writer 安全 close 旧 sink.
struct TableProducerGuard<'a> {
    table: &'a SinkTable,
}

impl Drop for TableProducerGuard<'_> {
    fn drop(&mut self) {
        // Release 发布此前的 channel 发送；退役方通过 SeqCst 读取取得 Acquire 语义.
        self.table.producers.fetch_sub(1, Ordering::Release);
    }
}

/// 逐个析构表内 sink，并隔离用户 `Drop` 的 panic.
///
/// 参数：`shared` 可用时累计错误与 panic 计数；`table` 是待释放的表快照.
/// 返回值：所有实际析构均未 panic 时为 `true`.
/// 原因：屏障消息和 final_tables 都可能持有最后一个表引用；
/// 普通 `Vec<Arc<SinkTable>>` 的析构 panic 会在 ack 后杀死 writer，
/// 或在展开期间因第二个 sink 析构 panic 导致二次 panic.
fn drop_table_isolated(shared: Option<&Shared>, table: Arc<SinkTable>) -> bool {
    let Ok(table) = Arc::try_unwrap(table) else {
        return true;
    };
    let mut ok = true;
    for config in table.sinks {
        let sink = config.sink;
        if panic::catch_unwind(AssertUnwindSafe(|| drop(sink))).is_err() {
            config.errors.fetch_add(1, Ordering::Relaxed);
            config.panics.fetch_add(1, Ordering::Relaxed);
            if let Some(shared) = shared {
                shared.write_errors.add(1);
                shared.sink_panics.add(1);
            }
            ok = false;
        }
    }
    ok
}

/// flush/close 屏障持有的表集合.
///
/// 表集合在控制消息中跨线程移动，因此只保存 `Weak<Shared>` 用于析构计数；
/// writer 在处理屏障时仍持有 `Shared`，可以正常升级.
/// [`Self::finish`] 必须在发布 ack/最终结果前调用，确保析构失败计入本次屏障.
struct BarrierTables {
    shared: Weak<Shared>,
    tables: Vec<Arc<SinkTable>>,
}

impl BarrierTables {
    /// 用共享状态和表快照构造屏障守卫.
    fn new(shared: Arc<Shared>, tables: Vec<Arc<SinkTable>>) -> Self {
        Self {
            shared: Arc::downgrade(&shared),
            tables,
        }
    }

    /// 返回本次屏障覆盖的只读表快照.
    fn tables(&self) -> &[Arc<SinkTable>] {
        &self.tables
    }

    /// 安全释放全部表快照，并返回析构是否全部成功.
    ///
    /// 重复调用是幂等的；正常路径在 ack 前调用，异常路径由 `Drop` 兜底.
    fn finish(&mut self) -> bool {
        let shared = self.shared.upgrade();
        let mut ok = true;
        for table in self.tables.drain(..) {
            ok &= drop_table_isolated(shared.as_deref(), table);
        }
        ok
    }
}

impl Drop for BarrierTables {
    /// 兜底清理；不能在析构中再次 panic.
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// 已移除 sink 的延迟关闭请求.
struct PendingClose {
    /// 同一 sink 只保留一个请求，避免多次替换重复 close.
    id: u64,
    /// 保留配置以便沿用原来的错误/panic 计数器.
    config: SinkConfig,
}

/// 与旧表关联的待关闭请求；退役后按表屏障判断能否执行.
struct RetiredPendingClose {
    table: Weak<SinkTable>,
    pending: PendingClose,
}

/// 运行期/构造期共用的 sink 配置校验.
///
/// 空名字会让统计与排障出现空标签；
/// `min_level >= max_level` 的区间为空，会静默丢弃
/// 该 sink 的全部记录.
/// 两者都属于“看起来配了、实际没写”，在入口直接拒绝.
fn sink_config_error(config: &SinkConfig) -> Option<String> {
    let name = config.name.trim();
    if name.is_empty() {
        return Some("sink name must not be empty".to_string());
    }
    if name.chars().any(char::is_control) {
        return Some(format!(
            "sink name must not contain control characters: {:?}",
            config.name
        ));
    }
    if let (Some(min), Some(max)) = (config.min_level, config.max_level) {
        if min >= max {
            return Some(format!(
                "sink {:?} min_level({min}) must be less than max_level({max})",
                config.name
            ));
        }
    }
    None
}

/// 单个 sink 的累计计数.
#[derive(Clone, Debug)]
pub struct SinkStat {
    /// sink 名称.
    pub name: String,
    /// 成功交给 sink 的记录条数（按批累加）.
    pub writes: u64,
    /// 写入/刷新/关闭失败的次数（不是记录条数）.
    pub errors: u64,
    /// sink panic 次数.
    pub panics: u64,
}

/// 缓存行对齐的计数器.
///
/// 生产者更新 emitted，writer 更新 write_errors/sink_panics，健康检查读取全部；
/// 若这些 AtomicU64 挤在同一 cache line，会形成跨核 cache line 乒乓.
/// 这里每个计数器
/// 独占 64 字节，代价是每个 logger 多几百字节常驻内存.
#[repr(align(64))]
struct Counter(AtomicU64);

impl Counter {
    /// 创建 0 计数器.
    const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// 原子累加；
    /// 0 直接跳过，省一次无意义的 RMW.
    ///
    /// 参数：`value` 是本次增量.
    /// 原因：计数值只用于健康快照，不需要与其他内存操作建立顺序，Relaxed 足够.
    #[inline]
    fn add(&self, value: u64) {
        if value != 0 {
            self.0.fetch_add(value, Ordering::Relaxed);
        }
    }

    /// 读取当前值；
    /// 健康快照允许看到略微过时的计数.
    #[inline]
    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// 缓存行对齐的 `AtomicUsize`.
///
/// 生产者闸门计数按线程分片，每个分片独占 cache line；
/// 关停汇总时用 Acquire 读取，确保看到生产者的 Release 注销.
#[repr(align(64))]
struct CounterUsize(AtomicUsize);

impl CounterUsize {
    /// 创建 0 计数器.
    const fn new() -> Self {
        Self(AtomicUsize::new(0))
    }

    /// 登记一个在途生产者.
    #[inline]
    fn add(&self, value: usize, order: Ordering) {
        if value != 0 {
            self.0.fetch_add(value, order);
        }
    }

    /// 注销一个在途生产者.
    #[inline]
    fn sub(&self, value: usize, order: Ordering) {
        if value != 0 {
            self.0.fetch_sub(value, order);
        }
    }

    /// 读取当前在途数.
    #[inline]
    fn get(&self, order: Ordering) -> usize {
        self.0.load(order)
    }
}

/// queue_capacity + BATCH_MAX 必须落在打包记录字段内.
pub const MAX_QUEUE_SIZE: usize = MAX_PACKED_RECORDS - BATCH_MAX;
/// 队列加上单批预算后能表示的最大记录数.
///
/// Python 配置层用它与 `producer_batch_size` 一起做前置校验，避免到启动阶段才报错.
pub const MAX_QUEUE_RECORDS: usize = MAX_PACKED_RECORDS;
/// 队列字节预算上限.
pub const MAX_QUEUE_BYTES: usize = MAX_PACKED_BYTES;

/// logger 的只读健康快照.
///
/// `pending` 是 channel 中的消息数：普通记录为 1 条/消息，`log_many` 的 Batch 为
/// 1 条/批，因此批量写入时它不等于待写记录条数.
#[derive(Clone, Debug)]
pub struct LoggerSnapshot {
    /// logger 名称.
    pub name: String,
    /// 当前级别阈值.
    pub level: Level,
    /// 是否已开始关停.
    pub closed: bool,
    /// writer 线程是否仍在运行.
    pub alive: bool,
    /// 队列记录数上限.
    pub queue_capacity: usize,
    /// 队列字节预算上限.
    pub queue_byte_capacity: usize,
    /// channel 中的消息数；
    /// 批量消息按 1 条计.
    pub pending: usize,
    /// 队列 + writer 在途批次占用的记录预算.
    pub queued_records: usize,
    /// 队列 + writer 在途批次占用的字节预算.
    pub queued_bytes: usize,
    /// 观测到的记录预算峰值.
    pub peak_queued_records: usize,
    /// 观测到的字节预算峰值.
    pub peak_queued_bytes: usize,
    /// 按级别累计的入队数，下标对应 `Level` 的序号.
    pub emitted: [u64; 5],
    /// sink 写入/刷新/关闭失败次数.
    pub write_errors: u64,
    /// sink panic 次数.
    pub sink_panics: u64,
    /// 各 sink 的计数.
    pub sinks: Vec<SinkStat>,
}

/// logger 的共享状态.
///
/// 生命周期：`Logger` 持有 `Arc<Shared>` 和 `Sender`；
/// writer 线程持有 `Arc<Shared>` 和
/// `Receiver`.
/// 最后一个 `Logger` 释放后 `Sender` 断开，writer 排空队列后退出.
struct Shared {
    id: u64,
    name: Arc<str>,
    level: AtomicI32,
    closed: AtomicBool,
    /// 分片的在途生产者计数; close 汇总所有分片归零后才投 Stop.
    active_producers: [CounterUsize; PRODUCER_SHARDS],
    /// `close()` 未能把 Stop 哨兵投进满队列时置位.writer 在队列排空后据此自行收尾，
    /// 避免“关停依赖一条投不进去的消息”.
    stop_requested: AtomicBool,
    alive: AtomicBool,
    stopped: AtomicBool,
    /// writer 最终 flush/close 的结果.Stop ack 丢失时 close 用它判断是否真的成功，
    /// 避免把“worker 已退出但 flush 失败”误报为成功.
    finished_ok: AtomicBool,
    stop_lock: Mutex<()>,
    /// 串行化 sink 表的“写者”.`rcu` 保证单次更新原子；
    /// 这把锁保证 add_sink 与 set_sinks
    /// 之间有明确顺序，而不是后写覆盖前写.
    sinks_lock: Mutex<()>,
    queue_capacity: usize,
    max_queued_bytes: usize,
    queue_budget: QueueBudget,
    rate_limit: Option<RateLimitState>,
    /// sink 表与时间戳能力原子发布；reader 不需要拿 `sinks_lock`.
    sink_table: ArcSwap<SinkTable>,
    /// 已退役但仍未被屏障覆盖的表强引用.
    ///
    /// 强引用保证旧 FileSink 的缓冲至少存活到一次 flush/close；
    /// 数量受 `MAX_RETIRED_TABLES` 限制，屏障捕获时整体取走.
    /// 与 pending_closes 一样只由 `sinks_lock` 保护；writer 只在锁内复制配置快照，
    /// 调用 sink 前释放锁，锁顺序固定为 `sinks_lock`，不与其他锁嵌套.
    retired_tables: Mutex<Vec<Arc<SinkTable>>>,
    /// close 等待生产者归零后捕获的最终表快照.
    ///
    /// Stop 可能因队列满而无法入队；自动收尾仍需这些强引用才能覆盖已排空的旧表.
    final_tables: Mutex<Option<BarrierTables>>,
    /// 队列满或旧表生产者未排空时延后的移除关闭.
    pending_closes: Mutex<Vec<RetiredPendingClose>>,
    /// 已进入 close 回调、尚未完成的 sink 指针.
    ///
    /// 发布新表必须在 `sinks_lock` 内检查此集合；
    /// 正在关闭的 sink 不允许重新加入，否则会出现“新表活跃但对象已关闭”的窗口.
    closing_sinks: Mutex<HashSet<usize>>,
    /// 延迟关闭请求 id，只在 `sinks_lock` 下分配.
    next_close_id: AtomicU64,
    emitted: [[Counter; EMITTED_SHARDS]; 5],
    write_errors: Counter,
    sink_panics: Counter,
}

impl Shared {
    /// 进入生产者临界区；
    /// 返回本次使用的分片号，logger 已开始关停时返回 `None`.
    ///
    /// 与 `close` 的 `closed.store(SeqCst)` 配对使用：先登记再检查 closed，close 先置
    /// closed 再等待登记数归零，从而保证 Stop 之前不会再有新记录进入队列.
    ///
    /// 分片只解决 cache line 争用；
    /// 登记、检查、置位、汇总仍必须是同一个 SeqCst 全序，
    /// 否则弱内存序平台上“先检查到未关停、后登记”的窗口会让 close 漏等在途记录.
    /// 返回分片号让调用方在 end/计数时复用，省掉两次 TLS 读取.
    #[inline]
    fn begin_produce(&self) -> Option<usize> {
        let shard = producer_shard();
        self.active_producers[shard].add(1, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) {
            self.active_producers[shard].sub(1, Ordering::Release);
            None
        } else {
            Some(shard)
        }
    }

    /// 离开生产者临界区.
    ///
    /// 必须与 [`Self::begin_produce`] 成对调用；
    /// 即使预留或发送失败也要调用，
    /// 否则关停屏障会永远等不到计数归零.
    /// 递减只需 Release：它要发布的是此前的入队操作，close 的 SeqCst 读取
    /// 已提供所需的 Acquire 语义.
    #[inline]
    fn end_produce(&self, shard: usize) {
        self.active_producers[shard].sub(1, Ordering::Release);
    }

    /// 在 deadline 内等待所有生产者离开临界区.
    fn wait_for_producers(&self, deadline: Instant) -> bool {
        loop {
            let active = self
                .active_producers
                .iter()
                .any(|counter| counter.get(Ordering::SeqCst) != 0);
            if !active {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// 按级别累计成功入队条数.
    ///
    /// 参数：`level` 是记录级别；
    /// `producer_shard` 是本次 [`Self::begin_produce`] 返回的分片号.
    /// 原因：只有 channel 发送成功后才调用，供 `by_level` 与 `emitted` 对账；
    /// 复用生产者分片避免热路径再做一次 TLS 查询.
    fn record_emitted(&self, level: Level, producer_shard: usize) {
        self.emitted[level.index()][emitted_shard(producer_shard)].add(1);
    }

    /// 尝试预留记录与字节预算.
    fn reserve_records(&self, count: usize, bytes: usize) -> bool {
        // channel slot 之外，writer 可能正持有一个批次；
        // 记录预算要包含这部分在途记录.
        let max_records = self.queue_capacity.saturating_add(BATCH_MAX);
        self.queue_budget
            .try_reserve(count, bytes, max_records, self.max_queued_bytes)
    }

    /// 单条/单批超过字节预算时也必须入队；否则无损模式会永远等待一个
    /// 不可能满足的字节上限.
    fn reserve_records_force(&self, count: usize, bytes: usize) -> bool {
        let max_records = self.queue_capacity.saturating_add(BATCH_MAX);
        self.queue_budget
            .try_reserve(count, bytes, max_records, MAX_PACKED_BYTES)
    }

    /// 预留队列字节预算；等待到有空间为止.
    ///
    /// 只在慢路径做有界睡眠轮询；
    /// 记录/字节请求本身超过上限时直接失败，避免等一个
    /// 永远不会出现的空间.
    fn reserve_records_blocking(&self, count: usize, bytes: usize) -> bool {
        let oversize = bytes > self.max_queued_bytes;
        if oversize {
            return self.reserve_records_force(count, bytes);
        }
        if self.reserve_records(count, bytes) {
            return true;
        }
        if count > self.queue_capacity.saturating_add(BATCH_MAX) {
            return false;
        }
        loop {
            if !self.alive.load(Ordering::Acquire) {
                return false;
            }
            thread::sleep(Duration::from_millis(1));
            if self.reserve_records(count, bytes) {
                return true;
            }
        }
    }

    /// 归还记录与字节预算.
    fn release_records(&self, count: usize, bytes: usize) {
        self.queue_budget.release(count, bytes);
    }

    /// 等到本秒配额足够 `count` 条记录；未配置限流时立即返回 `true`.
    ///
    /// 参数：`count` 是本次请求条数.
    /// 返回值：取得配额返回 `true`；运行时已不可用返回 `false`.
    /// 原因：`rate_limit` 的语义是背压而不是丢弃，与 Python 运行时一致；
    /// 批次大于每秒配额时按窗口分段消耗配额，避免整批被永久拒绝.
    /// 需要在队列预算预留之前调用，等待期间不占用在途生产者计数.
    fn wait_rate(&self, count: usize) -> bool {
        let Some(limit) = &self.rate_limit else {
            return true;
        };
        let max = (limit.max_per_second() as usize).max(1);
        let mut remaining = count;
        while remaining > 0 {
            if !self.alive.load(Ordering::Acquire) {
                return false;
            }
            let chunk = remaining.min(max);
            if limit.allow_n(now_secs(), chunk) {
                remaining -= chunk;
            } else {
                // 配额用尽：睡到下一秒窗口. 1ms 是轮询粒度，
                // 每次跨窗口最多一次真实等待，不改变每秒平均速率.
                thread::sleep(Duration::from_millis(1));
            }
        }
        true
    }

    /// 取消新表仍持有的 sink 的待关闭请求；调用方必须持有 `sinks_lock`.
    ///
    /// 参数：`sinks` 是即将发布的新表.
    /// 返回值：已取消的请求，调用方必须在释放 `sinks_lock` 后隔离析构.
    /// 原因：pending close 与发布新表由同一把锁串行化；
    /// 取消后 worker 不会再关闭已经重新活跃的 sink.
    fn cancel_pending_closes_locked(&self, sinks: &[SinkConfig]) -> Vec<RetiredPendingClose> {
        let mut canceled = Vec::new();
        let mut pending = self
            .pending_closes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for entry in std::mem::take(&mut *pending) {
            if sinks
                .iter()
                .any(|config| Arc::ptr_eq(&config.sink, &entry.pending.config.sink))
            {
                canceled.push(entry);
            } else {
                pending.push(entry);
            }
        }
        canceled
    }

    /// 新表是否包含正在关闭的 sink；调用方必须持有 `sinks_lock`.
    fn contains_closing_sink_locked(&self, sinks: &[SinkConfig]) -> bool {
        let closing = self
            .closing_sinks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sinks
            .iter()
            .any(|config| closing.contains(&(Arc::as_ptr(&config.sink) as *const () as usize)))
    }

    /// 隔离释放取消的 pending 请求，避免 sink `Drop` panic 逃出配置线程.
    fn drop_canceled_closes(&self, canceled: Vec<RetiredPendingClose>) {
        for entry in canceled {
            if panic::catch_unwind(AssertUnwindSafe(|| drop(entry))).is_err() {
                // 请求可能已 Drop 一半；此处只累计全局失败，不访问可能已移动的字段.
                self.write_errors.add(1);
                self.sink_panics.add(1);
            }
        }
    }

    /// 登记退役表及其延迟关闭请求；调用方必须持有 `sinks_lock`.
    ///
    /// 参数：`previous` 是刚被替换的表；`removed` 是新表不再持有的 sink.
    /// 原因：退役表强引用到下一次屏障，保证旧表最后一条消息释放后，
    /// 其 FileSink 缓冲仍会被 flush；pending 请求另行持有 sink 配置用于 close.
    fn retire_table_locked(&self, previous: &Arc<SinkTable>, removed: Vec<SinkConfig>) {
        previous.retire();
        self.retired_tables
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Arc::clone(previous));
        let mut pending = self
            .pending_closes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for config in removed {
            if pending
                .iter()
                .any(|entry| Arc::ptr_eq(&entry.pending.config.sink, &config.sink))
            {
                // 同一个 Arc 可以以不同名字出现在表中；关闭语义按对象身份去重，
                // 保留首个配置及其计数器，避免后续屏障重复 close.
                continue;
            }
            let id = self.next_close_id.fetch_add(1, Ordering::Relaxed);
            // 极端多次热更新后回绕时跳过已占用 id，保持请求身份唯一.
            let id = if pending.iter().any(|entry| entry.pending.id == id) {
                self.next_close_id.fetch_add(1, Ordering::Relaxed)
            } else {
                id
            };
            pending.push(RetiredPendingClose {
                table: Arc::downgrade(previous),
                pending: PendingClose { id, config },
            });
        }
    }

    /// 捕获当前表与尚未被屏障覆盖的退役表强引用.
    ///
    /// 返回值：按表指针去重的快照，并从退役列表取走已覆盖表.
    /// 原因：旧表最后一条消息可能在 Flush 处理前释放最后一个 `Arc`；
    /// 仅靠弱引用会漏掉刚写完的旧 sink.控制消息携带快照，把保留期限制在一次屏障内.
    fn capture_barrier_tables(&self) -> Vec<Arc<SinkTable>> {
        let _guard = self
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.capture_barrier_tables_locked()
    }

    /// `capture_barrier_tables` 的已锁版本；调用方必须持有 `sinks_lock`.
    fn capture_barrier_tables_locked(&self) -> Vec<Arc<SinkTable>> {
        let current = self.sink_table.load_full();
        let mut tables = Vec::with_capacity(2);
        let mut seen = HashSet::new();
        if seen.insert(Arc::as_ptr(&current)) {
            tables.push(current);
        }
        let retired = std::mem::take(
            &mut *self
                .retired_tables
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for table in retired {
            if seen.insert(Arc::as_ptr(&table)) {
                tables.push(table);
            }
        }
        tables
    }

    /// 收集屏障快照与待关闭 sink，并按 sink 指针去重.
    ///
    /// 参数：`tables` 是当前表与存活旧表的屏障快照.
    /// 返回值：配置快照；调用方不得在持有 `sinks_lock` 时执行 sink I/O.
    /// 原因：只看当前表会漏掉旧记录；跨表保留同一 sink 时重复调用会破坏幂等语义.
    fn sink_configs_for_barrier(&self, tables: &[Arc<SinkTable>]) -> Vec<SinkConfig> {
        let _guard = self
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut configs = Vec::new();
        let mut seen = HashSet::new();
        for table in tables {
            for config in &table.sinks {
                if seen.insert(Arc::as_ptr(&config.sink)) {
                    configs.push(config.clone());
                }
            }
        }
        let pending = self
            .pending_closes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for entry in pending.iter() {
            if seen.insert(Arc::as_ptr(&entry.pending.config.sink)) {
                configs.push(entry.pending.config.clone());
            }
        }
        configs
    }

    /// 生成只读健康快照.
    ///
    /// 参数：`pending` 是调用方读取的 channel 长度.
    /// 返回值：一致性与原子性范围内的统计值.
    /// 原因：只做原子 load 与 `ArcSwap` 快照，不拿写锁，不阻塞 writer.
    fn snapshot(&self, pending: usize) -> LoggerSnapshot {
        let level = Level::from_i32(self.level.load(Ordering::Acquire));
        let (queued_records, queued_bytes, peak_queued_records, peak_queued_bytes) =
            self.queue_budget.get();
        LoggerSnapshot {
            name: self.name.to_string(),
            level,
            closed: self.closed.load(Ordering::Acquire),
            alive: self.alive.load(Ordering::Acquire),
            queue_capacity: self.queue_capacity,
            queue_byte_capacity: self.max_queued_bytes,
            pending,
            queued_records,
            queued_bytes,
            peak_queued_records,
            peak_queued_bytes,
            emitted: std::array::from_fn(|index| {
                (0..EMITTED_SHARDS)
                    .map(|shard| self.emitted[index][shard].get())
                    .sum()
            }),
            write_errors: self.write_errors.get(),
            sink_panics: self.sink_panics.get(),
            sinks: self
                .sink_table
                .load_full()
                .sinks
                .iter()
                .map(SinkConfig::stats)
                .collect(),
        }
    }
}

/// logger 构造失败的原因.
#[derive(Clone, Debug)]
pub enum BuildError {
    /// 没有配置任何 sink.
    NoSink,
    /// 队列记录数上限为 0.
    ZeroQueue,
    /// 队列字节预算为 0.
    ZeroQueueBytes,
    /// 队列记录数超过打包预算能表示的上限.
    QueueTooLarge,
    /// 队列字节预算超过打包预算能表示的上限.
    QueueBytesTooLarge,
    /// 限流阈值为 0.
    ZeroRateLimit,
    /// sink 名称重复，统计和路由会混淆.
    DuplicateSink(String),
    /// sink 配置非法，附带具体原因.
    InvalidSink(String),
    /// writer 线程启动失败，附带系统错误.
    Spawn(String),
}

impl fmt::Display for BuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BuildError::NoSink => formatter.write_str("at least one sink is required"),
            BuildError::ZeroQueue => formatter.write_str("queue_size must be > 0"),
            BuildError::ZeroQueueBytes => formatter.write_str("max_queued_bytes must be > 0"),
            BuildError::QueueTooLarge => {
                formatter.write_str("queue_size exceeds the packed budget limit")
            }
            BuildError::QueueBytesTooLarge => {
                formatter.write_str("max_queued_bytes exceeds the packed budget limit")
            }
            BuildError::ZeroRateLimit => formatter.write_str("rate_limit must be > 0"),
            BuildError::DuplicateSink(name) => write!(formatter, "duplicate sink name: {name:?}"),
            BuildError::InvalidSink(message) => write!(formatter, "invalid sink: {message}"),
            BuildError::Spawn(message) => {
                write!(formatter, "cannot start writer thread: {message}")
            }
        }
    }
}

impl std::error::Error for BuildError {}

/// 可复用的预格式化记录批次.
///
/// `log_many` 每次调用都会新建临时 `Vec`；
/// 高频小批量场景下，分配器开销会进入生产者
/// 热路径. 调用方可以跨业务循环复用同一个 `RecordBatch`，由 [`Logger::log_batch`]
/// 提交后清空并保留容量.
///
/// 字段说明：
/// - `records`：待提交记录；
/// - `bytes`：累计估算成本，用于切批；
/// - `min_level`/`max_cost`：批次内最小级别与最大单条成本，供提交时 O(1) 快路径判断；
/// - `levels`：按级别预统计的条数，提交时直接更新 emitted 计数，不再二次遍历批次.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct RecordBatch {
    records: Vec<Record>,
    bytes: usize,
    min_level: Option<Level>,
    max_cost: usize,
    levels: [u64; 5],
    /// 本地上限拒绝的累计条数，供兼容的 `push` 调用方观测.
    rejected: u64,
}

impl RecordBatch {
    /// 创建空批次.
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    /// 创建带预留容量的批次.
    ///
    /// 参数：`capacity` 是预计记录条数，内部截断到 `BATCH_MAX`.
    /// 返回值：已预留槽位的批次.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            records: Vec::with_capacity(capacity.min(BATCH_MAX)),
            bytes: 0,
            min_level: None,
            max_cost: 0,
            levels: [0; 5],
            rejected: 0,
        }
    }

    /// 在本地条数、字节和单条上限内追加一条记录.
    ///
    /// 参数：`record` 是待追加记录，拒绝时由函数 Drop 回收.
    /// 返回：无；拒绝时增加 [`Self::rejected`] 计数，批次保持不变.
    /// 原因：保留原 `push` 签名以避免破坏公共 API；需要立即处理拒绝时使用
    /// [`Self::try_push`].
    pub fn push(&mut self, record: Record) {
        if !self.try_push(record) {
            self.rejected = self.rejected.saturating_add(1);
        }
    }

    /// 尝试在本地条数、字节和单条上限内追加一条记录.
    ///
    /// 参数：`record` 是待追加记录，拒绝时由函数 Drop 回收.
    /// 返回值：接受时为 `true`；超过 `BATCH_MAX`、`BATCH_BYTES_MAX` 或
    /// `MAX_RECORD_BYTES` 时为 `false`，批次保持不变.
    /// 原因：公开入口也必须执行有界策略，否则本地 Vec 可无限增长并在提交时
    /// 绕过运行时 `max_queued_bytes`.
    pub fn try_push(&mut self, record: Record) -> bool {
        let cost = record_cost(&record);
        let byte_limit = BATCH_BYTES_MAX;
        if cost > MAX_RECORD_BYTES
            || self.records.len() >= BATCH_MAX
            || self.bytes.saturating_add(cost) > byte_limit
        {
            return false;
        }
        self.bytes = self.bytes.saturating_add(cost);
        self.min_level = Some(match self.min_level {
            Some(level) => level.min(record.level),
            None => record.level,
        });
        self.max_cost = self.max_cost.max(cost);
        self.levels[record.level.index()] = self.levels[record.level.index()].saturating_add(1);
        self.records.push(record);
        true
    }

    /// 当前待提交条数.
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// 是否没有待提交记录.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// 当前批次的累计估算字节数.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// 本地上限拒绝的累计条数；`clear()` 不清零，便于复用批次时观测丢失.
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// 清空记录并保留正常批次容量.
    ///
    /// 原因：`Vec::clear` 不会释放分配；若曾通过内部慢路径装入异常大的批次，
    /// 永久保留其容量会让复用对象变成隐形的长期内存占用.
    pub fn clear(&mut self) {
        self.records.clear();
        if self.records.capacity() > BATCH_MAX {
            self.records = Vec::with_capacity(BATCH_MAX);
        }
        self.bytes = 0;
        self.min_level = None;
        self.max_cost = 0;
        self.levels = [0; 5];
    }
}

/// 每线程一个的批量生产者.
///
/// `log` 只在本地批次追加，达到 `batch_size` 时把整批作为一个
/// `Msg::Batch` 入队；
/// 调用方应在业务循环结束后显式 [`BatchProducer::flush`]，
/// `Drop` 也会尝试提交剩余记录.
///
/// 与 [`Logger::log`] 的语义差异：
/// - `log` 返回 `true` 表示已进入本地缓冲；
///   若随后整批入队失败（队列满/关停），`flush` 会返回实际入队条数；
/// - 本地批次不在 logger 队列里，
///   调用 [`Logger::flush`]/[`Logger::close`] 前必须先 flush/drop 所有
///   `BatchProducer`，否则这些记录不会被屏障覆盖；
/// - 同一 `BatchProducer` 不应跨线程共享；
///   每个生产者线程各持有一个.
///
/// 性能：单线程约 1300 万条/秒，8 生产者聚合约 2200 万条/秒
/// （预格式化 `Arc<str>`、512/批、null sink）；
/// 这是多生产者场景优先使用的入口.
#[must_use = "BatchProducer 的 Drop 会提交剩余记录；忘记使用等于白建一个句柄"]
pub struct BatchProducer {
    logger: Logger,
    batch: RecordBatch,
    batch_size: usize,
    accepted: usize,
}

impl BatchProducer {
    /// 创建批量生产者.
    ///
    /// 参数：
    /// - `logger`：目标 logger；
    /// - `batch_size`：触发自动提交的条数，内部限制在 `1..=BATCH_MAX`.
    fn new(logger: Logger, batch_size: usize) -> Self {
        let batch_size = batch_size.clamp(1, BATCH_MAX);
        Self {
            batch: RecordBatch::with_capacity(batch_size),
            logger,
            batch_size,
            accepted: 0,
        }
    }

    /// 在本地字节上限内追加记录；需要先提交旧批次时返回 `false`.
    ///
    /// 参数：`cost` 是待追加记录的估算成本.
    /// 返回值：记录可放入当前本地批次时为 `true`.
    /// 原因：空批次同样不能接受超过 `max_queued_bytes` 的单条记录，否则同一记录
    /// 经 `BatchProducer` 会被接受、经 `Logger::log_record` 却被拒绝.
    fn can_push(&self, cost: usize) -> bool {
        let byte_limit = BATCH_BYTES_MAX.min(self.logger.shared.max_queued_bytes);
        cost <= MAX_RECORD_BYTES
            && cost <= byte_limit
            && (self.batch.is_empty() || self.batch.bytes().saturating_add(cost) <= byte_limit)
    }

    /// 追加一条已构造记录并执行本地预算与自动提交.
    ///
    /// 参数：`record` 是待缓冲记录.
    /// 返回值：通过级别和单条大小检查时为 `true`.
    fn push_record(&mut self, record: Record) -> bool {
        let cost = record_cost(&record);
        if !self.can_push(cost) {
            return false;
        }
        if !self.batch.is_empty()
            && self.batch.bytes().saturating_add(cost)
                > BATCH_BYTES_MAX.min(self.logger.shared.max_queued_bytes)
        {
            let _ = self.flush();
        }
        if !self.batch.try_push(record) {
            return false;
        }
        if self.batch.len() >= self.batch_size {
            let _ = self.flush();
        }
        true
    }

    /// 追加一条文本记录；target 自动使用 logger 名.
    ///
    /// 参数：`level` 是级别；
    /// `message` 是已渲染文本.
    /// 返回值：低于当前级别阈值、超过单条上限或关停时为 `false`；
    /// 否则记录进入本地批次（可能同时触发一次批量提交）.
    /// 阈值每次从 logger 原子读取，`Logger::set_level` 对下一条记录立即生效.
    pub fn log(&mut self, level: Level, message: impl Into<Arc<str>>) -> bool {
        if !self.logger.enabled(level) {
            return false;
        }
        self.push_record(Record::new_with_target(
            level,
            message,
            Arc::clone(&self.logger.target),
        ))
    }

    /// 追加一条已构造记录.
    ///
    /// 参数：`record` 是完整记录，调用方负责 target/timestamp.
    /// 返回值：低于当前级别阈值、超过单条上限或关停时为 `false`；
    /// 否则进入本地批次.
    pub fn log_record(&mut self, record: Record) -> bool {
        if !self.logger.enabled(record.level) {
            return false;
        }
        self.push_record(record)
    }

    /// 提交当前本地批次.
    ///
    /// 返回值：实际入队条数；
    /// 失败部分返回未入队条数；队列满时等待空位.
    pub fn flush(&mut self) -> usize {
        let sent = self.logger.log_batch(&mut self.batch);
        self.accepted = self.accepted.saturating_add(sent);
        sent
    }

    /// 尚未提交的本地记录数.
    pub fn len(&self) -> usize {
        self.batch.len()
    }

    /// 本地批次是否为空.
    pub fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }

    /// 本句柄累计成功入队条数.
    pub fn accepted(&self) -> usize {
        self.accepted
    }

    /// 当前触发自动提交的条数阈值.
    pub fn batch_size(&self) -> usize {
        self.batch_size
    }
}

impl Drop for BatchProducer {
    /// 线程/业务循环结束时提交剩余记录.
    ///
    /// 注意：队列满时可能等待，
    /// 对延迟敏感的路径应先显式 `flush`.
    fn drop(&mut self) {
        if !self.batch.is_empty() {
            let _ = self.flush();
        }
    }
}

/// 核心 logger 构造器.
///
/// 构造阶段只分配队列和启动 writer，不打开文件；
/// 文件首次写入时才创建目录和句柄.
pub struct LoggerBuilder {
    name: String,
    level: Level,
    queue_size: usize,
    max_queued_bytes: Option<usize>,
    rate_limit: Option<u32>,
    sinks: Vec<SinkConfig>,
}

impl LoggerBuilder {
    /// 创建默认构造器：Info 级别、65,536 条队列.
    ///
    /// 参数：`name` 是 logger 名称，route 时作为 target.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            level: Level::Info,
            // 默认 65,536 条：按 1.4M 条/秒大约可吸收 45ms 的 writer 抖动.10k 只能吸收
            // 约 7ms，轮转/磁盘短停顿就会让生产者背压；
            // 内存代价约 12 MiB/logger.
            queue_size: 65_536,
            max_queued_bytes: None,
            rate_limit: None,
            sinks: Vec::new(),
        }
    }

    /// 设置级别阈值；
    /// 低于该级别的记录在入队前被过滤.
    pub fn level(mut self, level: Level) -> Self {
        self.level = level;
        self
    }

    /// 设置队列记录数上限；
    /// 上限受 `MAX_QUEUE_SIZE` 约束.
    pub fn queue_size(mut self, queue_size: usize) -> Self {
        self.queue_size = queue_size;
        self
    }

    /// 设置每秒入队记录上限.
    ///
    /// 参数：`max_per_second` 是固定秒窗口允许的记录数，`0` 在构建时被拒绝.
    /// 说明：超限不会丢弃，生产者会阻塞到下一个秒窗口（背压），
    /// 与 Python 运行时的 `rate_limit` 语义一致；
    /// 一次请求大于配额时按窗口分段等待.
    /// 因此该值会直接限制调用线程的日志吞吐，热路径请谨慎配置.
    pub fn rate_limit(mut self, max_per_second: u32) -> Self {
        self.rate_limit = Some(max_per_second);
        self
    }

    /// 设置队列字节预算；
    /// `None` 表示按 `queue_size × 256` 自动推导.
    pub fn max_queued_bytes(mut self, max_queued_bytes: usize) -> Self {
        self.max_queued_bytes = Some(max_queued_bytes);
        self
    }

    /// 追加一个完整 sink 配置.
    pub fn add_sink(mut self, sink: SinkConfig) -> Self {
        self.sinks.push(sink);
        self
    }

    /// 用名称和写入实现追加一个不限级别的 sink.
    pub fn add_sink_named(mut self, name: impl Into<String>, sink: Arc<dyn Sink>) -> Self {
        self.sinks.push(SinkConfig::new(name, sink));
        self
    }

    /// 校验配置、分配队列并启动 writer 线程.
    ///
    /// 返回值：可克隆的 logger 句柄.
    /// 错误：队列/限流参数为 0 或越界、sink 为空/重复/非法、线程启动失败.
    pub fn build(self) -> Result<Logger, BuildError> {
        if self.queue_size == 0 {
            return Err(BuildError::ZeroQueue);
        }
        if self.queue_size > MAX_QUEUE_SIZE {
            return Err(BuildError::QueueTooLarge);
        }
        if self.max_queued_bytes == Some(0) {
            return Err(BuildError::ZeroQueueBytes);
        }
        if self.rate_limit == Some(0) {
            return Err(BuildError::ZeroRateLimit);
        }
        let max_queued_bytes = self
            .max_queued_bytes
            .unwrap_or_else(|| self.queue_size.saturating_mul(256));
        if max_queued_bytes > MAX_QUEUE_BYTES {
            return Err(BuildError::QueueBytesTooLarge);
        }
        if self.sinks.is_empty() {
            return Err(BuildError::NoSink);
        }
        let mut names = std::collections::HashSet::new();
        for sink in &self.sinks {
            if let Some(message) = sink_config_error(sink) {
                return Err(BuildError::InvalidSink(message));
            }
            if !names.insert(sink.name.clone()) {
                return Err(BuildError::DuplicateSink(sink.name.clone()));
            }
        }
        let (tx, rx) = bounded::<Msg>(self.queue_size);
        let sink_table = SinkTable::try_new(self.sinks).map_err(BuildError::InvalidSink)?;
        let shared = Arc::new(Shared {
            id: NEXT_LOGGER_ID.fetch_add(1, Ordering::Relaxed),
            name: Arc::from(self.name),
            level: AtomicI32::new(self.level.as_i32()),
            closed: AtomicBool::new(false),
            active_producers: std::array::from_fn(|_| CounterUsize::new()),
            stop_requested: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            stopped: AtomicBool::new(false),
            // fail-safe：writer 尚未发布结果前，任何并发读取都应看到“未成功”.
            finished_ok: AtomicBool::new(false),
            stop_lock: Mutex::new(()),
            sinks_lock: Mutex::new(()),
            queue_capacity: self.queue_size,
            max_queued_bytes,
            queue_budget: QueueBudget::new(),
            rate_limit: self.rate_limit.map(RateLimitState::new),
            sink_table: ArcSwap::from_pointee(sink_table),
            retired_tables: Mutex::new(Vec::new()),
            final_tables: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            closing_sinks: Mutex::new(HashSet::new()),
            next_close_id: AtomicU64::new(1),
            emitted: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
            write_errors: Counter::new(),
            sink_panics: Counter::new(),
        });
        let worker_shared = Arc::clone(&shared);
        let thread_name = format!("tracing-{}", shared.name);
        thread::Builder::new()
            .name(thread_name)
            .stack_size(1 << 20)
            .spawn(move || run_worker(worker_shared, rx))
            .map_err(|error| BuildError::Spawn(error.to_string()))?;
        Ok(Logger {
            target: Arc::from(&*shared.name),
            shared,
            tx,
        })
    }
}

/// 有界队列 logger 句柄.
///
/// `Clone` 共享同一个队列和 writer.
/// 最后一个句柄释放时，writer 会排空队列、flush/close
/// 所有 sink 后退出；
/// 也可以显式调用 [`Logger::close`].
pub struct Logger {
    shared: Arc<Shared>,
    tx: Sender<Msg>,
    /// 每个句柄独立的 target 副本.
    ///
    /// 多生产者通常各自 clone 一个 `Logger`；
    /// 若所有记录都克隆同一个 `shared.name`，
    /// 这张 `Arc` 的引用计数会变成跨核热点.
    /// 每个句柄持有一份内容相同、引用计数独立的副本后，
    /// 记录里的 target 只在单线程内增减.
    target: Arc<str>,
}

impl Clone for Logger {
    /// 克隆句柄；target 复制一份独立 `Arc`，避免跨线程引用计数争用.
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            tx: self.tx.clone(),
            target: Arc::from(&*self.shared.name),
        }
    }
}

impl Logger {
    /// 返回 logger 名称.
    pub fn name(&self) -> &str {
        &self.shared.name
    }

    /// 读取当前级别阈值.
    pub fn level(&self) -> Level {
        Level::from_i32(self.shared.level.load(Ordering::Acquire))
    }

    /// 当前级别门限的原始数值.
    ///
    /// 不变量：`shared.level` 只会由 [`Self::set_level`] 写入合法 [`Level`]，
    /// 因此热路径可直接与 `Level::as_i32()` 比较，无需再次做 `from_i32` 映射.
    #[inline]
    fn level_value(&self) -> i32 {
        self.shared.level.load(Ordering::Acquire)
    }

    /// 判断一个标准级别是否达到当前门限.
    #[inline]
    fn level_allows(&self, level: Level) -> bool {
        level.as_i32() >= self.level_value()
    }

    /// 运行期调整级别阈值；
    /// 新阈值对后续写入立即可见.
    pub fn set_level(&self, level: Level) {
        self.shared.level.store(level.as_i32(), Ordering::Release);
    }

    /// 判断该级别的记录是否会入队；
    /// 已关停时恒为 false.
    pub fn enabled(&self, level: Level) -> bool {
        self.level_allows(level) && !self.shared.closed.load(Ordering::Acquire)
    }

    /// 是否已开始关停.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// writer 线程是否仍在运行.
    pub fn alive(&self) -> bool {
        self.shared.alive.load(Ordering::Acquire)
    }

    /// 返回 channel 中待处理的消息数；
    /// 批量消息按 1 条计.
    pub fn pending(&self) -> usize {
        // Crossbeam channel 的长度是一次原子读，包含控制消息.
        // 另维护一个 pending 计数器
        // 会让每条记录多两次原子操作，没有额外信息量.
        self.tx.len()
    }

    /// 追加一条文本记录，target 自动使用 logger 名.
    ///
    /// 参数：`level` 是级别；
    /// `message` 是已渲染文本，`&str` 会复制进 `Arc<str>`.
    /// 返回值：级别过滤、过载或关停时返回 `false`.
    /// 性能：高吞吐场景应传入已预格式化的 `Arc<str>`（克隆只增加引用计数），
    /// 或使用 [`Self::log_batch`]/[`Self::log_preformatted_block`] 批量入口；
    /// 每次调用都做 `format!` 时，格式化本身通常比入队更贵.
    pub fn log(&self, level: Level, message: impl Into<Arc<str>>) -> bool {
        if !self.level_allows(level) {
            return false;
        }
        // 先固定 sink 代，再转换消息；消息转换可能执行用户代码并触发运行期改表.
        let table = self.shared.sink_table.load_full();
        let Some(_table_guard) = table.register_producer() else {
            return false;
        };
        let message: Arc<str> = message.into();
        let target = Arc::clone(&self.target);
        let record = if table.capture_timestamps {
            Record::new_with_target(level, message, target)
        } else {
            Record::new_with_target_at(level, message, target, SystemTime::UNIX_EPOCH)
        };
        self.enqueue_record_unchecked(record, Arc::clone(&table))
    }

    /// 追加一条静态字面量记录，target 自动使用 logger 名.
    ///
    /// 参数：
    /// - `level`：级别；
    /// - `message`：`'static` 字面量或泄漏的静态字符串.
    ///
    /// 返回值：同 [`Self::log`].
    /// 原因：`log(&str)` 每次都要把文本复制进 `Arc<str>`；
    /// 字面量地址在进程生命周期内稳定，
    /// 用 [`crate::record::intern_static`] 只分配一次，
    /// 之后每条只增加引用计数.
    /// 需要动态文本时仍用 [`Self::log`] 传 `Arc<str>`，或使用批量入口.
    pub fn log_static(&self, level: Level, message: &'static str) -> bool {
        if !self.level_allows(level) {
            return false;
        }
        let message = crate::record::intern_static(message);
        let table = self.shared.sink_table.load_full();
        let Some(_table_guard) = table.register_producer() else {
            return false;
        };
        let target = Arc::clone(&self.target);
        let record = if table.capture_timestamps {
            Record::new_with_target(level, message, target)
        } else {
            Record::new_with_target_at(level, message, target, SystemTime::UNIX_EPOCH)
        };
        self.enqueue_record_unchecked(record, Arc::clone(&table))
    }

    /// 入队一条已构造记录.
    /// 级别过滤、超限、限流或已关停时返回 false.
    pub fn log_record(&self, record: Record) -> bool {
        self.enqueue_record(record)
    }

    /// 对单条已渲染记录做过滤、预算预留并入队.
    ///
    /// 参数：`record` 是已渲染记录.
    /// 返回值：真正进入队列时为 `true`.
    /// 原因：先做级别/大小/限流/重入检查再 `begin_produce`，任何早退都不会让关停屏障
    /// 多等一个永远不会回收的计数.
    fn enqueue_record(&self, record: Record) -> bool {
        if !self.level_allows(record.level) {
            return false;
        }
        let table = self.shared.sink_table.load_full();
        let Some(_table_guard) = table.register_producer() else {
            return false;
        };
        self.enqueue_record_unchecked(record, Arc::clone(&table))
    }

    /// 已通过级别过滤的单条记录入队实现.
    ///
    /// 调用方必须已经注册表生产者；消息转换可能执行用户代码，注册必须先于它.
    fn enqueue_record_unchecked(&self, record: Record, table: Arc<SinkTable>) -> bool {
        if is_writer_thread() {
            // 任意 logger 的 writer 都不得向其他 logger 同步入队；
            // 两个已满队列互相等待会形成跨 logger 永久死锁.
            return false;
        }
        let cost = record_cost(&record);
        if cost > MAX_RECORD_BYTES || !self.shared.wait_rate(1) {
            return false;
        }
        let Some(shard) = self.shared.begin_produce() else {
            return false;
        };
        if !self.shared.reserve_records_blocking(1, cost) {
            self.shared.end_produce(shard);
            return false;
        }
        let level = record.level;
        let sent = self.tx.send(Msg::Record(record, cost, Arc::clone(&table)));
        self.shared.end_produce(shard);
        match sent {
            Ok(()) => {
                self.shared.record_emitted(level, shard);
                true
            }
            Err(_) => {
                self.shared.release_records(1, cost);
                false
            }
        }
    }

    /// 入队一个已拼好的多行文本块.
    ///
    /// 参数：`level` 是统一级别；
    /// `block` 是以 `\n` 分隔的最终文本.
    /// 返回值：成功入队的行数；
    /// 空块、过滤、限流、超限或关停时为 0.
    ///
    /// 设计原因：逐条 `log_record` 每行至少一次队列原子与 channel 操作；
    /// 预格式化块把整块作为一条消息，生产者成本降为一次预算预留 + 一次发送.
    /// sink 仍逐行转义，块内行数由 `str::lines()` 计算，末尾换行不会产生额外空行.
    pub fn log_preformatted_block(&self, level: Level, block: impl Into<String>) -> usize {
        let mut block = block.into();
        let lines = block.lines().count();
        if lines == 0 || !self.level_allows(level) {
            return 0;
        }
        // 先排除 writer 重入与必然超过记录预算的块，避免限流等待发生在注定失败的调用上.
        if is_writer_thread() || lines > self.shared.queue_capacity.saturating_add(BATCH_MAX) {
            return 0;
        }
        // 调用方可能复用超大 String；只按 len 计费会漏掉仍然驻留的 capacity.
        // 入队前压缩到精确大小，使预算、队列消息与实际内存占用一致.
        block.shrink_to_fit();
        let table = self.shared.sink_table.load_full();
        let Some(_table_guard) = table.register_producer() else {
            return 0;
        };
        if block.len() > MAX_PREFORMATTED_BLOCK_BYTES || !self.shared.wait_rate(lines) {
            return 0;
        }
        let Some(shard) = self.shared.begin_produce() else {
            return 0;
        };
        let cost = block.capacity().saturating_add(lines.saturating_mul(32));
        if !self.shared.reserve_records_blocking(lines, cost) {
            self.shared.end_produce(shard);
            return 0;
        }
        let message = Msg::Preformatted {
            level,
            block,
            lines,
            cost,
            table: Arc::clone(&table),
        };
        let sent = self.tx.send(message);
        self.shared.end_produce(shard);
        match sent {
            Ok(()) => {
                self.shared.emitted[level.index()][emitted_shard(shard)].add(lines as u64);
                lines
            }
            Err(_) => {
                self.shared.release_records(lines, cost);
                0
            }
        }
    }

    /// 批量入队，按 `BATCH_MAX` 切批，每批只做一次 channel 操作.
    ///
    /// 参数：`records` 是任意记录迭代器.
    /// 返回值：实际入队条数.
    /// 被级别过滤、关闭、限流或超大的记录不计入.
    pub fn log_many(&self, records: impl IntoIterator<Item = Record>) -> usize {
        self.log_many_inner(records)
    }

    /// 批量入队的共同实现.
    ///
    /// 参数：`records` 是记录迭代器.
    /// 返回值：实际入队条数.
    /// 原因：先按条数与估算字节切批，避免把任意大的迭代器一次装进内存；
    /// 每批独立预留预算，单批失败不会拖累后续批次.
    fn log_many_inner(&self, records: impl IntoIterator<Item = Record>) -> usize {
        let mut accepted = 0usize;
        // 单次 log_many 只提交一条时，预分配 BATCH_MAX 会凭空占用数百倍内存；
        // 从小容量开始，让 Vec 按实际记录数增长，入队时再转成精确容量的 Box 切片.
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        let mut levels = [0u64; 5];
        let mut records = records.into_iter();
        while !self.shared.closed.load(Ordering::Acquire) {
            // 必须在 next() 之前检查，关闭时连无限迭代器的第一条都不拉取.
            let Some(record) = records.next() else {
                break;
            };
            if !self.level_allows(record.level) {
                continue;
            }
            let cost = record_cost(&record);
            if cost > MAX_RECORD_BYTES {
                continue;
            }
            if !batch.is_empty()
                && (batch.len() >= BATCH_MAX || bytes.saturating_add(cost) > BATCH_BYTES_MAX)
            {
                let outgoing = std::mem::take(&mut batch);
                accepted += self.enqueue_batch(outgoing, bytes, levels);
                bytes = 0;
                levels = [0; 5];
            }
            bytes = bytes.saturating_add(cost);
            levels[record.level.index()] = levels[record.level.index()].saturating_add(1);
            batch.push(record);
        }
        if !batch.is_empty() {
            accepted += self.enqueue_batch(batch, bytes, levels);
        }
        accepted
    }

    /// 创建一个可复用的空批次.
    ///
    /// 返回值：预留 `BATCH_MAX` 槽位的批次；
    /// 适合跨循环复用.
    pub fn batch(&self) -> RecordBatch {
        RecordBatch::with_capacity(BATCH_MAX)
    }

    /// 创建一个每线程使用的批量生产者.
    ///
    /// 返回值：默认 64 条自动提交的 [`BatchProducer`]；
    /// 适合多生产者高吞吐路径.
    /// 调用方必须在 [`Self::flush`]/[`Self::close`] 前
    /// flush/drop 所有 `BatchProducer`.
    pub fn batch_producer(&self) -> BatchProducer {
        BatchProducer::new(self.clone(), PRODUCER_BATCH_DEFAULT)
    }

    /// 创建指定自动提交阈值的批量生产者.
    ///
    /// 参数：`batch_size` 是条数阈值，内部限制在 `1..=BATCH_MAX`.
    /// 返回值：可复用的 [`BatchProducer`].
    pub fn batch_producer_with_size(&self, batch_size: usize) -> BatchProducer {
        BatchProducer::new(self.clone(), batch_size)
    }

    /// 提交一个可复用批次.
    ///
    /// 参数：`batch` 是待提交批次.
    /// 返回值：实际入队条数.
    /// 提交后批次被清空并保留/重建容量，可继续 `push`.
    pub fn log_batch(&self, batch: &mut RecordBatch) -> usize {
        self.log_batch_inner(batch)
    }

    /// 批次提交的共同实现.
    ///
    /// 参数：`batch` 是待提交批次.
    /// 返回值：实际入队条数.
    /// 快路径：整批在单个 `enqueue_batch` 中预留并发送，保留批次统计的级别/成本信息；
    /// 慢路径（超限或关停）退回逐条过滤.
    fn log_batch_inner(&self, batch: &mut RecordBatch) -> usize {
        if batch.is_empty() {
            batch.bytes = 0;
            batch.levels = [0; 5];
            return 0;
        }
        let level = self.level();
        let closed = self.shared.closed.load(Ordering::Acquire);
        if !closed
            && batch.records.len() <= BATCH_MAX
            && batch.bytes <= BATCH_BYTES_MAX
            && batch.max_cost <= MAX_RECORD_BYTES
            && batch.min_level.is_some_and(|min_level| min_level >= level)
        {
            let cost = batch.bytes;
            let levels = batch.levels;
            let capacity = batch.records.capacity().max(batch.records.len());
            let records = std::mem::take(&mut batch.records);
            batch.bytes = 0;
            batch.min_level = None;
            batch.max_cost = 0;
            batch.levels = [0; 5];
            let accepted = self.enqueue_batch(records, cost, levels);
            batch.records = Vec::with_capacity(capacity);
            return accepted;
        }
        let accepted = self.log_many_inner(batch.records.drain(..));
        batch.clear();
        accepted
    }

    /// 把一批记录作为一个 channel 消息入队.
    ///
    /// 参数：
    /// - `batch`：同级别过滤后的记录；
    /// - `cost`：调用方已累计的估算成本；
    /// - `levels`：调用方已统计的级别条数.
    ///
    /// 返回值：成功入队的记录条数.
    /// 原因：整批只预留一次预算、发送一次消息；
    /// 失败时按整批归还，不会留下部分预留.
    /// 成本与级别计数由批次构建阶段维护，避免在生产者热路径第二次遍历整批.
    fn enqueue_batch(&self, batch: Vec<Record>, cost: usize, levels: [u64; 5]) -> usize {
        let count = batch.len();
        if count == 0 {
            return 0;
        }
        if is_writer_thread() {
            return 0;
        }
        // Box 切片容量恰好等于记录数；Vec 的备用槽位不再进入队列并绕过字节预算.
        let batch = batch.into_boxed_slice();
        let table = self.shared.sink_table.load_full();
        let Some(_table_guard) = table.register_producer() else {
            return 0;
        };
        if !self.shared.wait_rate(count) {
            return 0;
        }
        let Some(shard) = self.shared.begin_produce() else {
            return 0;
        };
        if !self.shared.reserve_records_blocking(count, cost) {
            self.shared.end_produce(shard);
            return 0;
        }
        let sent = self.tx.send(Msg::Batch(batch, cost, Arc::clone(&table)));
        self.shared.end_produce(shard);
        match sent {
            Ok(()) => {
                let shard = emitted_shard(shard);
                for (index, value) in levels.into_iter().enumerate() {
                    if value > 0 {
                        self.shared.emitted[index][shard].add(value);
                    }
                }
                count
            }
            Err(_) => {
                self.shared.release_records(count, cost);
                0
            }
        }
    }

    /// 刷新所有 sink.
    ///
    /// 返回 true 表示 Flush 消息已入队且 writer 在同一个 deadline 内回 ack.timeout 同时
    /// 覆盖“入队等待”和“等待 ack”，不会出现最坏 2×timeout.
    pub fn flush(&self, timeout: Duration) -> bool {
        if is_writer_for(self.shared.id) {
            return false;
        }
        if self.shared.stopped.load(Ordering::Acquire) {
            // 关停已经走过最终 flush/close；
            // 如实返回那次关停的结果，而不是无条件成功
            // （否则一次失败的 close 之后，所有健康检查 flush 都会被误报为成功）.
            return self.shared.finished_ok.load(Ordering::Acquire);
        }
        let deadline = deadline_after(timeout);
        let (ack_tx, ack_rx) = bounded(1);
        let tables = self.shared.capture_barrier_tables();
        let tables = BarrierTables::new(Arc::clone(&self.shared), tables);
        if self
            .tx
            .send_timeout(Msg::Flush(ack_tx, tables), remaining(deadline))
            .is_err()
        {
            return false;
        }
        wait_for_ack(&ack_rx, deadline, &self.shared.alive).unwrap_or(false)
    }

    /// 停止接收新记录，排空队列，flush/close 所有 sink，并等待 writer 退出.
    ///
    /// `stop_requested` 必须在投递 Stop 之前置位：如果先 try_send 失败再置位，writer 可能
    /// 恰好排空队列并在 recv 上阻塞，之后再也看不到关停信号.
    /// 先置位保证 writer 每轮
    /// 批处理结束后都会检查；
    /// Stop 哨兵只是低延迟唤醒手段.
    pub fn close(&self, timeout: Duration) -> bool {
        if is_writer_for(self.shared.id) {
            return false;
        }
        // deadline 必须早于两把配置锁的获取，否则 close(Duration::ZERO) 仍可能无限等待.
        let deadline = deadline_after(timeout);
        let Some(_guard) = lock_with_deadline(&self.shared.stop_lock, deadline) else {
            return false;
        };
        if self.shared.stopped.load(Ordering::Acquire) {
            // 幂等调用必须返回第一次关停的真实结果；
            // 否则失败过一次的 close 会被后续
            // 调用粉饰成成功.
            return self.shared.finished_ok.load(Ordering::Acquire);
        }
        // `try_add_sink`/`replace_sinks` 在 `sinks_lock` 下检查并发布；
        // 先置位再释放锁，避免“检查通过后 close 已开始”导致新 sink 永远不会收到
        // flush/close。这里必须在同一把锁内完成 closed 发布.
        {
            let Some(_sinks_guard) = lock_with_deadline(&self.shared.sinks_lock, deadline) else {
                return false;
            };
            self.shared.closed.store(true, Ordering::SeqCst);
        }
        if !self.shared.wait_for_producers(deadline) {
            // 仍有生产者停在临界区；
            // 不投 Stop，避免它们随后入队的记录丢失.
            return false;
        }
        {
            // 生产者已归零，此后不会再有旧表记录入队；捕获最终快照供自动收尾使用.
            let Some(_sinks_guard) = lock_with_deadline(&self.shared.sinks_lock, deadline) else {
                return false;
            };
            let tables = self.shared.capture_barrier_tables_locked();
            *self
                .shared
                .final_tables
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some(BarrierTables::new(Arc::clone(&self.shared), tables));
        }
        self.shared.stop_requested.store(true, Ordering::Release);
        let (ack_tx, ack_rx) = bounded(1);
        if self.tx.try_send(Msg::Stop(ack_tx)).is_err() {
            // 队列满时不要阻塞在 send 上：把完整 timeout 留给 writer 排空队列并自行收尾.
            loop {
                if !self.shared.alive.load(Ordering::Acquire) {
                    return self.shared.finished_ok.load(Ordering::Acquire);
                }
                if Instant::now() >= deadline {
                    return false;
                }
                thread::sleep(Duration::from_millis(1));
            }
        }
        match wait_for_ack(&ack_rx, deadline, &self.shared.alive) {
            Some(ok) => {
                // 只有 writer 在发布 finished_ok 后才能发布 stopped；这里不再抢写 stopped.
                ok
            }
            None => {
                // ack 丢失但 writer 已退出：用 finished_ok 判断它是否真的完成 flush/close，
                // 不能仅凭 alive=false 就报成功.
                if !self.shared.alive.load(Ordering::Acquire) {
                    self.shared.finished_ok.load(Ordering::Acquire)
                } else {
                    false
                }
            }
        }
    }

    /// 动态添加 sink；
    /// 名字重复、sink 正在关闭或退役表达到上限时返回 false，不改变现有 sink 表.
    ///
    /// 构造期的 `LoggerBuilder` 已经拒绝重名；
    /// 运行期必须保持同样约束，否则统计、
    /// 健康检查和运维排障会出现两个同名 sink.
    pub fn try_add_sink(&self, config: SinkConfig) -> bool {
        if is_writer_for(self.shared.id) {
            // 与 flush/close 一致：writer 线程里不能再改 sink 表，否则可能在写 sink 的
            // 同时 close/替换它，甚至对不可重入的 Mutex 自死锁.
            return false;
        }
        if sink_config_error(&config).is_some() {
            return false;
        }
        // 能力查询会执行用户代码，必须在 sinks_lock 外完成；
        // 否则 needs_timestamp 重入 add_sink/set_sinks 会递归获取同一把非重入锁.
        let Ok(needs_timestamp) = sinks_need_timestamps(std::slice::from_ref(&config)) else {
            return false;
        };
        let guard = self
            .shared
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // 已经进入 close 后不能挂新 sink：writer 可能已经做过 close 快照，新 sink 永远
        // 不会收到 write/flush/close，等于泄漏资源.
        // 能力查询期间 close 可能已经完成，因此取得锁后必须重新检查.
        if self.shared.closed.load(Ordering::Acquire) || !self.shared.alive.load(Ordering::Acquire)
        {
            return false;
        }
        let current = self.shared.sink_table.load_full();
        if current
            .sinks
            .iter()
            .any(|existing| existing.name == config.name)
        {
            return false;
        }
        if self
            .shared
            .contains_closing_sink_locked(std::slice::from_ref(&config))
        {
            // writer 已开始 close 同一个 Arc；此时发布会让新表指向已关闭对象.
            return false;
        }
        if self
            .shared
            .retired_tables
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
            >= MAX_RETIRED_TABLES
        {
            return false;
        }
        let canceled = self
            .shared
            .cancel_pending_closes_locked(std::slice::from_ref(&config));
        let mut next_sinks = current.sinks.clone();
        next_sinks.push(config);
        let next = SinkTable {
            sinks: next_sinks,
            capture_timestamps: current.capture_timestamps || needs_timestamp,
            retired: AtomicBool::new(false),
            producers: AtomicUsize::new(0),
        };
        // 能力标志与 sink 列表在同一个快照里发布；看到新 sink 的生产者
        // 不可能再读到旧的“不需要时间戳”能力.
        // 回调可能已经重入修改过表，所以这里发布的是加锁后最新表加上本配置.
        let previous = self.shared.sink_table.swap(Arc::new(next));
        self.shared.retire_table_locked(&previous, Vec::new());
        drop(guard);
        self.shared.drop_canceled_closes(canceled);
        true
    }

    /// 兼容旧 API 的动态添加入口；
    /// 重名时静默忽略.
    /// 需要知道是否成功时用 [`Self::try_add_sink`].
    pub fn add_sink(&self, config: SinkConfig) {
        let _ = self.try_add_sink(config);
    }

    /// 替换 sink 表；替换操作本身**不会**关闭被移除的 sink.
    /// 已入队旧表记录仍会写出，并由后续 flush/最终 close 屏障覆盖；
    /// 旧表全部释放后，不会仅因这次替换而 close 它.
    ///
    /// `Sink` 允许被多个 logger clone 共享；
    /// 由本 logger 关闭一个仍被其它 logger 使用的
    /// sink 会让对方后续写入落到已关闭对象上.
    /// sink 的生命周期归创建者所有：确认独占时用
    /// [`Self::set_sinks_with_close_removed`]，或自行在合适时机 close.
    ///
    /// 返回值：表是否已替换；
    /// writer 线程内调用、logger 已关停、表内重名、待关闭请求或退役表达到上限、
    /// 或新表包含正在关闭的 sink 时返回 false.
    pub fn set_sinks(&self, sinks: Vec<SinkConfig>) -> bool {
        self.replace_sinks(sinks, false)
    }

    /// 替换 sink 表，并把被移除的 sink 交给 writer 线程 close.
    ///
    /// 只应在调用方确认这些 sink 由本 logger **独占**时使用；
    /// 共享 sink 会被一并关闭.
    /// close 通过 writer 控制消息执行，避免调用线程与在途写批次并发 close；
    /// 队列满或旧表仍有生产者时关闭会进入 pending，在后续 flush/close 重试.
    /// 返回值只表示表已替换，不表示被移除 sink 已经关闭.
    pub fn set_sinks_with_close_removed(&self, sinks: Vec<SinkConfig>) -> bool {
        self.replace_sinks(sinks, true)
    }

    /// `set_sinks*` 的共同实现.
    ///
    /// 参数：`sinks` 是新 sink 表；
    /// `close_removed` 是否把被移除的 sink 交给 writer close.
    /// 返回值：表替换成功为 `true`；
    /// writer 内调用、已关停、重名、待关闭请求或退役表达到上限、
    /// 或新表包含正在关闭的 sink 时返回 `false`.
    /// 并发：配置校验与能力查询在锁外完成，`sinks_lock` 只串行化关停复核与发布；
    /// 读路径（writer）通过 `ArcSwap` 无锁读取，不在锁内做 I/O 或等待 writer.
    fn replace_sinks(&self, sinks: Vec<SinkConfig>, close_removed: bool) -> bool {
        if is_writer_for(self.shared.id) || sinks.is_empty() {
            return false;
        }
        // 运行期替换必须维持构造期同样的重名约束；
        // 否则统计/健康检查/运维排障会出现
        // 两个同名 sink，而且 try_add_sink 后续无法再补回这个名字.
        let mut names = std::collections::HashSet::with_capacity(sinks.len());
        for sink in &sinks {
            if sink_config_error(sink).is_some() || !names.insert(sink.name.clone()) {
                return false;
            }
        }
        // needs_timestamp 是用户回调，可能重入本 logger 的配置 API；
        // 在锁外查询，取得锁后再基于最新状态决定是否发布.
        let Ok(capture_timestamps) = sinks_need_timestamps(&sinks) else {
            return false;
        };
        let guard = self
            .shared
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // close 后替换 sink 表会让新 sink 逃过 close 快照，直接拒绝.
        // 能力查询期间 close 可能已经完成，因此取得锁后必须重新检查.
        if self.shared.closed.load(Ordering::Acquire) || !self.shared.alive.load(Ordering::Acquire)
        {
            return false;
        }
        if self.shared.contains_closing_sink_locked(&sinks) {
            // 与 try_add_sink 一致：正在关闭的 Arc 不能重新成为活跃 sink.
            return false;
        }
        if self
            .shared
            .retired_tables
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
            >= MAX_RETIRED_TABLES
        {
            return false;
        }
        let next = Arc::new(SinkTable {
            sinks,
            capture_timestamps,
            retired: AtomicBool::new(false),
            producers: AtomicUsize::new(0),
        });
        let previous = self.shared.sink_table.load_full();
        let mut removed = Vec::new();
        for old in &previous.sinks {
            if next
                .sinks
                .iter()
                .any(|kept| Arc::ptr_eq(&kept.sink, &old.sink))
            {
                continue;
            }
            if close_removed {
                removed.push(old.clone());
            }
        }
        if close_removed
            && self
                .shared
                .pending_closes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
                .saturating_add(removed.len())
                > MAX_PENDING_CLOSES
        {
            // 必须在发布前拒绝，不能先换表再发现无处保存关闭请求.
            return false;
        }
        let previous = self.shared.sink_table.swap(next);
        // 先退役再登记强表与 pending；新加载旧表的生产者会被 SeqCst 注册检查拒绝.
        // 已注册生产者释放前，writer 的 pending close 只会重试、不会提前关闭.
        self.shared.retire_table_locked(&previous, removed);
        let canceled = self
            .shared
            .cancel_pending_closes_locked(&self.shared.sink_table.load_full().sinks);
        drop(guard);
        self.shared.drop_canceled_closes(canceled);
        if close_removed {
            // 控制消息只是唤醒手段；权威状态在 pending 中，满队列时不会丢关闭.
            let _ = self.tx.try_send(worker::Msg::CloseSink(0));
        }
        true
    }

    /// 读取当前健康状态.
    /// 只做原子 load 和 sink 表快照，不阻塞 writer.
    pub fn snapshot(&self) -> LoggerSnapshot {
        self.shared.snapshot(self.tx.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::sync::OnceLock;

    // Miri 隔离模式不提供真实时钟，带时间戳的用例留在普通测试中.
    #[cfg(not(miri))]
    #[test]
    fn record_cost_includes_metadata_strings() {
        let record = Record::new_with_target(Level::Info, "message", Arc::from("target"))
            .with_location(
                Some(Arc::from("module")),
                Some(Arc::from("file.rs")),
                Some(1),
            );
        assert_eq!(
            record_cost(&record),
            std::mem::size_of::<Record>()
                + "message".len()
                + "target".len()
                + "module".len()
                + "file.rs".len()
        );
    }

    #[test]
    fn retired_table_rejects_late_producers() {
        let table = SinkTable::try_new(vec![SinkConfig::new("null", Arc::new(NullSink))])
            .expect("valid table");
        let producer = table.register_producer().expect("active table");
        assert!(!table.retire());
        assert!(table.register_producer().is_none());
        assert!(!table.producers_drained());
        drop(producer);
        assert!(table.producers_drained());
    }

    #[test]
    fn oversized_batch_capacity_is_released_by_clear() {
        let mut batch = RecordBatch {
            records: Vec::with_capacity(BATCH_MAX * 4),
            bytes: 0,
            min_level: None,
            max_cost: 0,
            levels: [0; 5],
            rejected: 0,
        };
        batch.clear();
        assert!(batch.records.capacity() <= BATCH_MAX);
    }

    #[test]
    fn rate_limit_window_is_atomic_and_resets_each_second() {
        let limit = RateLimitState::new(2);
        assert!(limit.allow_n_at_elapsed(100, 2));
        assert!(!limit.allow_n_at_elapsed(100, 1));
        assert!(limit.allow_n_at_elapsed(101, 2));
        assert!(!limit.allow_n_at_elapsed(101, 1));
    }

    #[test]
    fn zero_rate_limit_is_rejected() {
        let sink = SinkConfig::new("null", Arc::new(NullSink));
        let error = LoggerBuilder::new("rate")
            .rate_limit(0)
            .add_sink(sink)
            .build();
        assert!(matches!(error, Err(BuildError::ZeroRateLimit)));
    }

    struct NullSink;

    impl Sink for NullSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
    }

    struct ReentrantCapabilitySink {
        logger: Arc<OnceLock<Logger>>,
        nested_sink: Arc<NullSink>,
        nested_added: Arc<AtomicBool>,
    }

    impl Sink for ReentrantCapabilitySink {
        fn needs_timestamp(&self) -> bool {
            let added = self
                .logger
                .get()
                .expect("logger is initialized")
                .try_add_sink(SinkConfig::new("nested", self.nested_sink.clone()));
            self.nested_added.store(added, Ordering::Release);
            true
        }

        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
    }

    // Miri 不模拟真实线程调度；该回归用 channel 屏障验证死锁，留在普通测试.
    #[cfg(not(miri))]
    #[test]
    fn sink_capability_query_can_reenter_sink_configuration() {
        for replace in [false, true] {
            let logger = LoggerBuilder::new("capability-reentry")
                .add_sink(SinkConfig::new("null", Arc::new(NullSink)))
                .build()
                .expect("build logger");
            let slot = Arc::new(OnceLock::new());
            assert!(slot.set(logger.clone()).is_ok());
            let nested_added = Arc::new(AtomicBool::new(false));
            let reentrant = Arc::new(ReentrantCapabilitySink {
                logger: Arc::clone(&slot),
                nested_sink: Arc::new(NullSink),
                nested_added: Arc::clone(&nested_added),
            });
            let operation_logger = logger.clone();
            let (done_tx, done_rx) = mpsc::channel();
            let worker = thread::spawn(move || {
                let changed = if replace {
                    operation_logger.set_sinks(vec![SinkConfig::new("reentrant", reentrant)])
                } else {
                    operation_logger.try_add_sink(SinkConfig::new("reentrant", reentrant))
                };
                done_tx.send(changed).expect("send result");
            });
            assert!(
                done_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("nested sink query deadlocked"),
                "sink configuration was rejected"
            );
            worker.join().expect("configuration worker");
            assert!(nested_added.load(Ordering::Acquire));
            let names: Vec<_> = logger
                .snapshot()
                .sinks
                .into_iter()
                .map(|stat| stat.name)
                .collect();
            assert_eq!(
                names,
                if replace {
                    vec!["reentrant"]
                } else {
                    vec!["null", "nested", "reentrant"]
                }
            );
            assert!(logger.close(Duration::from_secs(5)));
        }
    }

    struct DropPanicSink {
        started: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        writes: AtomicUsize,
        drops: Arc<AtomicUsize>,
    }

    impl Sink for DropPanicSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            if self.writes.fetch_add(1, Ordering::AcqRel) == 0 {
                let _ = self.started.send(());
                let _ = self.release.lock().expect("release lock").recv();
            }
            Ok(())
        }
    }

    impl Drop for DropPanicSink {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
            panic!("intentional sink Drop panic");
        }
    }

    #[test]
    fn barrier_table_drop_isolates_multiple_sink_panics() {
        let drops_a = Arc::new(AtomicUsize::new(0));
        let drops_b = Arc::new(AtomicUsize::new(0));
        let make_sink = |drops: Arc<AtomicUsize>| {
            let (started_tx, _started_rx) = mpsc::channel();
            let (_release_tx, release_rx) = mpsc::channel();
            Arc::new(DropPanicSink {
                started: started_tx,
                release: Mutex::new(release_rx),
                writes: AtomicUsize::new(0),
                drops,
            })
        };
        let table = SinkTable::try_new(vec![
            SinkConfig::new("a", make_sink(Arc::clone(&drops_a))),
            SinkConfig::new("b", make_sink(Arc::clone(&drops_b))),
        ])
        .expect("valid table");

        assert!(!drop_table_isolated(None, Arc::new(table)));
        assert_eq!(drops_a.load(Ordering::Acquire), 1);
        assert_eq!(drops_b.load(Ordering::Acquire), 1);
    }

    #[derive(Default)]
    struct StringCaptureSink(Mutex<Vec<String>>);

    impl Sink for StringCaptureSink {
        fn write(&self, record: &Record) -> Result<(), SinkError> {
            self.0
                .lock()
                .expect("capture lock")
                .push(record.message.to_string());
            Ok(())
        }
    }

    // Miri 不模拟真实线程调度；该回归用阻塞 writer 验证 Drop panic 隔离.
    #[cfg(not(miri))]
    #[test]
    fn old_sink_table_drop_panic_does_not_discard_later_records() {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let drops = Arc::new(AtomicUsize::new(0));
        let old = Arc::new(DropPanicSink {
            started: started_tx,
            release: Mutex::new(release_rx),
            writes: AtomicUsize::new(0),
            drops: Arc::clone(&drops),
        });
        let capture = Arc::new(StringCaptureSink::default());
        let logger = LoggerBuilder::new("drop-panic")
            .add_sink(SinkConfig::new("old", old.clone()))
            .build()
            .expect("build logger");

        assert!(logger.log(Level::Info, "block"));
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer did not enter old sink");
        assert!(logger.log(Level::Info, "old-tail"));
        assert!(logger.set_sinks(vec![SinkConfig::new("new", capture.clone())]));
        drop(old);
        release_tx.send(()).expect("release writer");

        assert!(logger.log(Level::Info, "must-survive"));
        // 退役表强引用保留到屏障；析构 panic 在 ack 前被隔离并计入本次 flush.
        assert!(!logger.flush(Duration::from_secs(5)));
        assert_eq!(
            drops.load(Ordering::Acquire),
            1,
            "old sink was not dropped: {:?}",
            logger.snapshot()
        );
        assert_eq!(
            *capture.0.lock().expect("capture lock"),
            vec!["must-survive".to_string()]
        );
        let snapshot = logger.snapshot();
        assert_eq!(snapshot.emitted.iter().sum::<u64>(), 3);
        assert!(snapshot.sink_panics >= 1);
        assert!(snapshot.write_errors >= 1);
        assert!(logger.close(Duration::from_secs(5)));
    }
}
