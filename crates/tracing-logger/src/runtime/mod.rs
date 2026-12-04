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
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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

/// 单条记录硬上限（结构体 + 正文 + 字段）.
///
/// 没有上限时，一条异常消息（巨大 payload/堆栈）可以占满队列预算并长期驻留；
/// 超大内容应写入 blob 存储，再按引用记录.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// 单次预格式化块的最大字节数（8 MiB）.
pub const MAX_PREFORMATTED_BLOCK_BYTES: usize = 8 * 1024 * 1024;

/// 记录进入队列的估算成本：结构体 + 正文 + 字段 key/字符串值.
#[inline]
fn record_cost(record: &Record) -> usize {
    let mut cost = std::mem::size_of::<Record>().saturating_add(record.message.len());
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
}

impl SinkError {
    /// 用文本描述创建错误.
    ///
    /// 参数：`message` 是给运维看的失败原因.
    /// 返回值：只携带文本的错误值.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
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
        for record in records {
            self.write(record)?;
        }
        Ok(())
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
        for line in block.lines() {
            self.write(&Record::new(level, line))?;
        }
        Ok(())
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
fn sinks_need_timestamps(sinks: &[SinkConfig]) -> bool {
    sinks.iter().any(|config| config.sink.needs_timestamp())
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
    sinks: ArcSwap<Vec<SinkConfig>>,
    /// 当前 sink 表是否会读取事件时间戳.
    /// 全为 `false` 时生产者跳过 `clock_gettime`；
    /// 动态增删 sink 时由控制线程更新.
    capture_timestamps: AtomicBool,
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
                .sinks
                .load_full()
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
}

impl RecordBatch {
    /// 创建空批次.
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    /// 创建带预留容量的批次.
    ///
    /// 参数：`capacity` 是预计记录条数；
    /// 返回值：已预留槽位的批次.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            records: Vec::with_capacity(capacity),
            bytes: 0,
            min_level: None,
            max_cost: 0,
            levels: [0; 5],
        }
    }

    /// 追加一条记录；
    /// 参数 `record`，返回无.
    pub fn push(&mut self, record: Record) {
        let cost = record_cost(&record);
        self.bytes = self.bytes.saturating_add(cost);
        self.min_level = Some(match self.min_level {
            Some(level) => level.min(record.level),
            None => record.level,
        });
        self.max_cost = self.max_cost.max(cost);
        self.levels[record.level.index()] = self.levels[record.level.index()].saturating_add(1);
        self.records.push(record);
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

    /// 清空记录并保留容量.
    pub fn clear(&mut self) {
        self.records.clear();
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
    /// 本地缓存的级别阈值；每批提交时刷新.
    ///
    /// 每条记录读自己的字段而不是共享 `AtomicI32`，
    /// `Logger::set_level` 的变化最多延迟一个批次生效.
    level: Level,
}

impl BatchProducer {
    /// 创建批量生产者.
    ///
    /// 参数：
    /// - `logger`：目标 logger；
    /// - `batch_size`：触发自动提交的条数，内部限制在 `1..=BATCH_MAX`.
    fn new(logger: Logger, batch_size: usize) -> Self {
        let batch_size = batch_size.clamp(1, BATCH_MAX);
        let level = logger.level();
        Self {
            batch: RecordBatch::with_capacity(batch_size),
            logger,
            batch_size,
            accepted: 0,
            level,
        }
    }

    /// 追加一条文本记录；target 自动使用 logger 名.
    ///
    /// 参数：`level` 是级别；
    /// `message` 是已渲染文本.
    /// 返回值：低于本地缓存的级别阈值时为 `false`；
    /// 否则记录进入本地批次（可能同时触发一次批量提交）.
    /// 阈值每批提交时从 logger 刷新，
    /// 因此 `Logger::set_level` 的变化最多延迟一个批次.
    pub fn log(&mut self, level: Level, message: impl Into<Arc<str>>) -> bool {
        if level < self.level {
            return false;
        }
        self.batch.push(Record::new_with_target(
            level,
            message,
            Arc::clone(&self.logger.target),
        ));
        if self.batch.len() >= self.batch_size {
            let _ = self.flush();
        }
        true
    }

    /// 追加一条已构造记录.
    ///
    /// 参数：`record` 是完整记录，调用方负责 target/timestamp.
    /// 返回值：低于本地缓存的级别阈值时为 `false`；
    /// 否则进入本地批次.
    pub fn log_record(&mut self, record: Record) -> bool {
        if record.level < self.level {
            return false;
        }
        self.batch.push(record);
        if self.batch.len() >= self.batch_size {
            let _ = self.flush();
        }
        true
    }

    /// 提交当前本地批次.
    ///
    /// 返回值：实际入队条数；
    /// 失败部分返回未入队条数；队列满时等待空位.
    pub fn flush(&mut self) -> usize {
        let sent = self.logger.log_batch(&mut self.batch);
        self.accepted = self.accepted.saturating_add(sent);
        self.level = self.logger.level();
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
        let capture_timestamps = sinks_need_timestamps(&self.sinks);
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
            sinks: ArcSwap::from_pointee(self.sinks),
            capture_timestamps: AtomicBool::new(capture_timestamps),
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
        // 级别已在构造记录前过滤，避免关闭级别仍然采样时间戳/构造 Arc.
        let message: Arc<str> = message.into();
        let target = Arc::clone(&self.target);
        let record = if self.shared.capture_timestamps.load(Ordering::Relaxed) {
            Record::new_with_target(level, message, target)
        } else {
            Record::new_with_target_at(level, message, target, SystemTime::UNIX_EPOCH)
        };
        self.enqueue_record_unchecked(record)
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
        let target = Arc::clone(&self.target);
        let record = if self.shared.capture_timestamps.load(Ordering::Relaxed) {
            Record::new_with_target(level, message, target)
        } else {
            Record::new_with_target_at(level, message, target, SystemTime::UNIX_EPOCH)
        };
        self.enqueue_record_unchecked(record)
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
        self.enqueue_record_unchecked(record)
    }

    /// 已通过级别过滤的单条记录入队实现.
    fn enqueue_record_unchecked(&self, record: Record) -> bool {
        if is_writer_for(self.shared.id) {
            // sink 在 writer 内回写同一个 logger.
            // 入队只在队列未满时安全；
            // 一旦满，writer 会等待自己.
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
        let sent = self.tx.send(Msg::Record(record, cost));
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
        let block = block.into();
        let lines = block.lines().count();
        if lines == 0 || !self.level_allows(level) {
            return 0;
        }
        // 先排除 writer 重入，避免限流等待/配额消耗发生在注定被拒绝的调用上.
        if is_writer_for(self.shared.id) {
            return 0;
        }
        if block.len() > MAX_PREFORMATTED_BLOCK_BYTES || !self.shared.wait_rate(lines) {
            return 0;
        }
        let Some(shard) = self.shared.begin_produce() else {
            return 0;
        };
        let cost = block.len().saturating_add(lines.saturating_mul(32));
        if !self.shared.reserve_records_blocking(lines, cost) {
            self.shared.end_produce(shard);
            return 0;
        }
        let message = Msg::Preformatted {
            level,
            block,
            lines,
            cost,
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
        let mut batch = Vec::with_capacity(BATCH_MAX);
        let mut bytes = 0usize;
        let mut levels = [0u64; 5];
        for record in records {
            if !self.level_allows(record.level) {
                continue;
            }
            if self.shared.closed.load(Ordering::Acquire) {
                continue;
            }
            let cost = record_cost(&record);
            if cost > MAX_RECORD_BYTES {
                continue;
            }
            if !batch.is_empty()
                && (batch.len() >= BATCH_MAX || bytes.saturating_add(cost) > BATCH_BYTES_MAX)
            {
                let outgoing = std::mem::replace(&mut batch, Vec::with_capacity(BATCH_MAX));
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
        if is_writer_for(self.shared.id) {
            return 0;
        }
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
        let sent = self.tx.send(Msg::Batch(batch, cost));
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
        if self
            .tx
            .send_timeout(Msg::Flush(ack_tx), remaining(deadline))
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
        let _guard = self
            .shared
            .stop_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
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
            let _sinks_guard = self
                .shared
                .sinks_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.shared.closed.store(true, Ordering::SeqCst);
        }
        let deadline = deadline_after(timeout);
        if !self.shared.wait_for_producers(deadline) {
            // 仍有生产者停在临界区；
            // 不投 Stop，避免它们随后入队的记录丢失.
            return false;
        }
        self.shared.stop_requested.store(true, Ordering::Release);
        let (ack_tx, ack_rx) = bounded(1);
        if self.tx.try_send(Msg::Stop(ack_tx)).is_err() {
            // 队列满时不要阻塞在 send 上：把完整 timeout 留给 writer 排空队列并自行收尾.
            loop {
                if !self.shared.alive.load(Ordering::Acquire) {
                    self.shared.stopped.store(true, Ordering::Release);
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
                // ack 已到：ok=false 表示 flush/close 失败，必须如实返回 false；
                // 但 writer 已经不会再接受记录，stopped 仍置位，后续 close 直接返回该结果.
                self.shared.stopped.store(true, Ordering::Release);
                ok
            }
            None => {
                // ack 丢失但 writer 已退出：用 finished_ok 判断它是否真的完成 flush/close，
                // 不能仅凭 alive=false 就报成功.
                if !self.shared.alive.load(Ordering::Acquire) {
                    self.shared.stopped.store(true, Ordering::Release);
                    self.shared.finished_ok.load(Ordering::Acquire)
                } else {
                    false
                }
            }
        }
    }

    /// 动态添加 sink；
    /// 名字重复时返回 false，不改变现有 sink 表.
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
        let _guard = self
            .shared
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // 已经进入 close 后不能挂新 sink：writer 可能已经做过 close 快照，新 sink 永远
        // 不会收到 write/flush/close，等于泄漏资源.
        if self.shared.closed.load(Ordering::Acquire) || !self.shared.alive.load(Ordering::Acquire)
        {
            return false;
        }
        if self
            .shared
            .sinks
            .load()
            .iter()
            .any(|existing| existing.name == config.name)
        {
            return false;
        }
        let needs_timestamp = config.sink.needs_timestamp();
        // 先开启时间戳再发布新表：
        // 看到新 sink 的生产者必须已经知道不能跳过采样.
        if needs_timestamp {
            self.shared
                .capture_timestamps
                .store(true, Ordering::Relaxed);
        }
        self.shared.sinks.rcu(move |current| {
            let mut next = current.as_ref().clone();
            next.push(config.clone());
            Arc::new(next)
        });
        true
    }

    /// 兼容旧 API 的动态添加入口；
    /// 重名时静默忽略.
    /// 需要知道是否成功时用 [`Self::try_add_sink`].
    pub fn add_sink(&self, config: SinkConfig) {
        let _ = self.try_add_sink(config);
    }

    /// 替换 sink 表；
    /// 被移除的 sink **不会**被关闭.
    ///
    /// `Sink` 允许被多个 logger clone 共享；
    /// 由本 logger 关闭一个仍被其它 logger 使用的
    /// sink 会让对方后续写入落到已关闭对象上.
    /// sink 的生命周期归创建者所有：确认独占时用
    /// [`Self::set_sinks_with_close_removed`]，或自行在合适时机 close.
    ///
    /// 返回值：表是否已替换；
    /// writer 线程内调用、logger 已关停或表内重名时返回 false.
    pub fn set_sinks(&self, sinks: Vec<SinkConfig>) -> bool {
        self.replace_sinks(sinks, false)
    }

    /// 替换 sink 表，并把被移除的 sink 交给 writer 线程 close.
    ///
    /// 只应在调用方确认这些 sink 由本 logger **独占**时使用；
    /// 共享 sink 会被一并关闭.
    /// close 通过 writer 控制消息执行，避免调用线程与在途写批次并发 close；
    /// 队列满且 writer 仍存活时本次 close 会被跳过（返回 true 只表示表已替换）.
    pub fn set_sinks_with_close_removed(&self, sinks: Vec<SinkConfig>) -> bool {
        self.replace_sinks(sinks, true)
    }

    /// `set_sinks*` 的共同实现.
    ///
    /// 参数：`sinks` 是新 sink 表；
    /// `close_removed` 是否把被移除的 sink 交给 writer close.
    /// 返回值：表替换成功为 `true`；
    /// writer 内调用、已关停或重名时返回 `false`.
    /// 并发：持有 `sinks_lock` 做校验与发布，读路径（writer）通过 `ArcSwap` 无锁读取；
    /// 不在锁内做 I/O 或等待 writer.
    fn replace_sinks(&self, sinks: Vec<SinkConfig>, close_removed: bool) -> bool {
        if is_writer_for(self.shared.id) {
            return false;
        }
        let _guard = self
            .shared
            .sinks_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // close 后替换 sink 表会让新 sink 逃过 close 快照，直接拒绝.
        if self.shared.closed.load(Ordering::Acquire) || !self.shared.alive.load(Ordering::Acquire)
        {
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
        let next = Arc::new(sinks);
        // 先更新能力标志再发布新表：
        // 看到新 sink 的生产者必须已经知道是否需要采样时间戳.
        self.shared
            .capture_timestamps
            .store(sinks_need_timestamps(&next), Ordering::Relaxed);
        let previous = self.shared.sinks.swap(Arc::clone(&next));
        if close_removed {
            for old in previous.iter() {
                if next.iter().any(|kept| Arc::ptr_eq(&kept.sink, &old.sink)) {
                    continue;
                }
                // 交给 writer：当前批次写完后再 close，避免与在途写并发.
                // 队列满但 writer 仍存活时跳过（资源由调用方/后续 flush 处理）；
                // writer 已退出时调用线程 close 是安全的（不会再有人写）.
                if self
                    .tx
                    .try_send(Msg::CloseSink(Arc::clone(&old.sink)))
                    .is_err()
                    && !self.shared.alive.load(Ordering::Acquire)
                {
                    let _ = old.sink.close();
                }
            }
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

    #[test]
    fn rate_limit_window_is_atomic_and_resets_each_second() {
        let limit = RateLimitState::new(2);
        assert!(limit.allow_n(100, 2));
        assert!(!limit.allow_n(100, 1));
        assert!(limit.allow_n(101, 2));
        assert!(!limit.allow_n(101, 1));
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
}
