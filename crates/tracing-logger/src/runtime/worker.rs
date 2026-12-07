//! runtime 的 writer 线程实现.
//!
//! 本模块只负责：
//! - 把队列消息 drain 成批；
//! - 按 sink 级别区间分发；
//! - flush/close 屏障；
//! - Stop/关停收尾.
//!
//! 生产者、配置和公开句柄在 `runtime/mod.rs`；
//! 这里不启动线程，也不决定何时关停，
//! 只执行 [`run_worker`] 的循环.

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use crossbeam_channel::{Receiver, Sender};
use smallvec::SmallVec;

use super::{
    drop_table_isolated, BarrierTables, PendingClose, RetiredPendingClose, Shared, SinkConfig,
    SinkTable, BATCH_BYTES_MAX, BATCH_MAX, WRITER_ID,
};
use crate::record::Record;

/// 批次预算的 RAII 账本.
///
/// 正常路径调用 [`BatchAccount::release`] 归还；
/// 如果 `write_batch`/`write_preformatted_block` 在 sink 之外的内部路径 panic，
/// `Drop` 也会归还预算，避免 writer 外层 panic 收尾时
/// 队列预算留下幽灵积压.
struct BatchAccount<'a> {
    shared: &'a Shared,
    records: usize,
    bytes: usize,
    released: bool,
}

impl<'a> BatchAccount<'a> {
    fn new(shared: &'a Shared, records: usize, bytes: usize) -> Self {
        Self {
            shared,
            records,
            bytes,
            released: false,
        }
    }

    fn release(mut self) {
        self.released = true;
        self.shared.release_records(self.records, self.bytes);
    }
}

impl Drop for BatchAccount<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.shared.release_records(self.records, self.bytes);
    }
}

/// writer 持有的 sink 表快照，并在最终释放时逐个隔离 sink 析构 panic.
///
/// 消息绑定生产者所见的表代；运行期替换后，队列中的最后一条旧消息可能持有旧表的
/// 最后一个 `Arc`.若直接在普通局部变量结束时释放，sink 的 `Drop` panic 会逃出
/// writer 主循环，后续已入队记录被外层异常路径丢弃.这里逐个析构 sink，既隔离 panic，
/// 也避免多个析构 panic 在展开期间二次 panic 导致进程 abort.
struct TableGuard<'a> {
    shared: &'a Shared,
    table: Option<Arc<SinkTable>>,
}

impl<'a> TableGuard<'a> {
    /// 接管一个表快照；`shared` 用于累计析构失败.
    fn new(shared: &'a Shared, table: Arc<SinkTable>) -> Self {
        Self {
            shared,
            table: Some(table),
        }
    }

    /// 返回受保护的快照；`Drop` 之前槽位必然存在.
    fn table(&self) -> &SinkTable {
        self.table
            .as_deref()
            .expect("table guard is only emptied by Drop")
    }

    /// 判断两个消息是否绑定同一表代，避免无谓地拆批.
    fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.table, &other.table) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl Drop for TableGuard<'_> {
    /// 释放快照并隔离每个 sink 的析构 panic，writer 继续处理后续记录.
    fn drop(&mut self) {
        let Some(table) = self.table.take() else {
            return;
        };
        drop_table_isolated(Some(self.shared), table);
    }
}

// Record 直接内联在 Msg 里：逐条装箱会给生产者热路径增加一次堆分配.
// 控制消息很少，
// 枚举只在两个线程间移动，大枚举带来的栈拷贝成本低于每记录一次 malloc.
/// writer 队列消息：数据消息与控制屏障共用一条 FIFO.
#[allow(clippy::large_enum_variant)]
pub(super) enum Msg {
    /// 单条已渲染记录；
    /// 最常见路径，直接内联避免额外分配.
    /// 第二个字段是生产者已算好的估算成本，writer 不再逐条重算；
    /// 第三个字段绑定生产者所见 sink 代，避免路由与时间戳能力跨代错配.
    Record(Record, usize, Arc<SinkTable>),
    /// 生产者批量入队.
    /// 一次 channel 操作最多携带 `BATCH_MAX` 条，降低 log_many 的
    /// 逐条 channel/原子开销.
    /// `Box<[Record]>` 保证容量恰好等于条数，备用槽位不会绕过字节预算；
    /// 第三个字段绑定生产者所见 sink 代.
    Batch(Box<[Record]>, usize, Arc<SinkTable>),
    /// 预格式化多行块：整块一次 channel 操作，`lines` 是逻辑记录数.
    Preformatted {
        /// 整块统一的级别.
        level: crate::level::Level,
        /// 以 `\n` 分隔的最终文本.
        block: String,
        /// 逻辑记录行数，用于计数与预算归还.
        lines: usize,
        /// 生产者预留的队列字节预算.
        cost: usize,
        /// 生产者所见 sink 代；writer 必须使用同一代表分发.
        table: Arc<SinkTable>,
    },
    /// flush 屏障：writer 先写完此前记录，再 flush 快照中的 sink 并回 ack.
    Flush(Sender<bool>, BarrierTables),
    /// 关停屏障：writer 排空队列、flush/close sink 后回 ack.
    Stop(Sender<bool>),
    /// 唤醒 writer 重试延迟关闭；`0` 表示全部 pending，权威状态不在此消息中.
    CloseSink(u64),
}

/// 把一批记录分发给所有 sink.
///
/// 参数：
/// - `shared`：logger 状态；
/// - `batch`：本批记录；
/// - `cost`：它们占用的队列预算.
///
/// 返回值：无；
/// 预算在全部 sink 尝试完毕后归还.
/// 每个 sink 只收到满足自己级别区间的记录.
/// `selected` 只在单个 sink 内复用，避免为每个 sink 新建 `Vec<&Record>`；
/// sink 的返回错误/panic 被隔离，writer 继续处理后面的 sink 和记录.
fn write_batch(shared: &Shared, table: &SinkTable, batch: &[Record], cost: usize) {
    let account = BatchAccount::new(shared, batch.len(), cost);
    let sinks = &table.sinks;
    if sinks.is_empty() {
        account.release();
        return;
    }
    // 批次通常不超过 BATCH_MAX；内联 512 个引用避免每批一次堆分配，
    // 异常大批次会自动 spill 到堆，不影响正确性.
    let mut selected: SmallVec<[&Record; 512]> = SmallVec::new();
    for config in sinks.iter() {
        // 无级别过滤是常见配置（单 FileSink）。
        // 直接把连续记录交给 sink，避免每批构造 `SmallVec<&Record>`；
        // 有过滤时仍构造引用表，保证每个 sink 只收到自己的区间.
        let unfiltered = config.min_level.is_none() && config.max_level.is_none();
        let count = if unfiltered {
            batch.len()
        } else {
            selected.clear();
            selected.extend(batch.iter().filter(|record| config.matches(record.level)));
            selected.len()
        };
        if count == 0 {
            continue;
        }
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            if unfiltered {
                config.sink.write_batch_records(batch)
            } else {
                config.sink.write_batch(&selected)
            }
        }));
        match result {
            Ok(Ok(())) => {
                config.writes.fetch_add(count as u64, Ordering::Relaxed);
            }
            Ok(Err(error)) => {
                config
                    .writes
                    .fetch_add(error.successful_writes() as u64, Ordering::Relaxed);
                config.errors.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
            }
            Err(_) => {
                config.panics.fetch_add(1, Ordering::Relaxed);
                shared.sink_panics.add(1);
            }
        }
    }
    // 从入队到所有 sink 尝试完毕，记录一直占用队列预算；
    // 写出后再归还.
    account.release();
}

/// 把预格式化块分发给所有匹配级别的 sink.
///
/// 参数：`shared` 是 logger 状态；
/// `level` 是统一级别
/// `block` 是整块文本
/// `lines` 是
/// 逻辑行数；
/// `cost` 是生产者预留的预算.
/// 返回值：无.
/// 语义：整块只要被至少一个 sink 成功接收就算完成.
fn write_preformatted_block(
    shared: &Shared,
    table: &SinkTable,
    level: crate::level::Level,
    block: &str,
    lines: usize,
    cost: usize,
) {
    let account = BatchAccount::new(shared, lines, cost);
    let sinks = &table.sinks;
    if sinks.is_empty() {
        account.release();
        return;
    }
    for config in sinks.iter() {
        if !config.matches(level) {
            continue;
        }
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            config.sink.write_preformatted_block(level, block)
        }));
        match result {
            Ok(Ok(())) => {
                config.writes.fetch_add(lines as u64, Ordering::Relaxed);
            }
            Ok(Err(error)) => {
                config
                    .writes
                    .fetch_add(error.successful_writes() as u64, Ordering::Relaxed);
                config.errors.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
            }
            Err(_) => {
                config.errors.fetch_add(1, Ordering::Relaxed);
                config.panics.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
                shared.sink_panics.add(1);
            }
        }
    }
    account.release();
}

/// 依次 flush 所有 sink；
/// 一个失败不阻止后面的 sink.
///
/// 参数：`shared` 是 logger 状态.
/// 返回值：全部 sink flush 成功为 `true`.
/// flush 中的 panic 也计入 `sink_panics`，与 `write_batch` 的统计口径保持一致：
/// 否则自定义 sink 在 flush 里永久 panic 时，健康检查只能看到 error，看不到 panic.
fn flush_sinks(shared: &Shared, tables: &[Arc<SinkTable>]) -> bool {
    let configs = shared.sink_configs_for_barrier(tables);
    let mut ok = true;
    for config in configs {
        let result = panic::catch_unwind(AssertUnwindSafe(|| config.sink.flush()));
        match result {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                config.errors.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
                ok = false;
            }
            Err(_) => {
                config.errors.fetch_add(1, Ordering::Relaxed);
                config.panics.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
                shared.sink_panics.add(1);
                ok = false;
            }
        }
    }
    ok
}

/// 依次 close 所有 sink；
/// close 必须幂等，writer 退出和显式 close 都可能走到这里.
///
/// 参数：`shared` 是 logger 状态.
/// 返回值：全部 sink close 成功为 `true`.
/// 原因：即使前一个 sink 失败也要继续关闭其余 sink，否则文件句柄和压缩线程会泄漏.
fn close_sinks(shared: &Shared, tables: &[Arc<SinkTable>]) -> bool {
    let configs = shared.sink_configs_for_barrier(tables);
    let mut ok = true;
    for config in configs {
        ok &= close_sink_isolated(shared, &config);
        if panic::catch_unwind(AssertUnwindSafe(|| drop(config))).is_err() {
            shared.write_errors.add(1);
            shared.sink_panics.add(1);
            ok = false;
        }
    }
    ok
}

/// 关闭已被移除的 sink，并隔离 `close()` 与最终 `Drop` 的 panic.
///
/// 参数：`shared` 用于累计失败；`config` 保留原 sink 的错误与 panic 计数器.
/// 返回值：close 成功为 `true`.
/// 锁顺序：调用前不得持有 `sinks_lock`，sink 回调可以重入其他 logger 的配置 API.
fn close_sink_isolated(shared: &Shared, config: &SinkConfig) -> bool {
    match panic::catch_unwind(AssertUnwindSafe(|| config.sink.close())) {
        Ok(Ok(())) => true,
        Ok(Err(_)) => {
            config.errors.fetch_add(1, Ordering::Relaxed);
            shared.write_errors.add(1);
            false
        }
        Err(_) => {
            config.errors.fetch_add(1, Ordering::Relaxed);
            config.panics.fetch_add(1, Ordering::Relaxed);
            shared.write_errors.add(1);
            shared.sink_panics.add(1);
            false
        }
    }
}

/// 取出当前可以关闭的 pending 请求；`id=0` 表示全部.
///
/// 返回值：已从 pending 移除并标记为 closing 的请求，调用方负责 close，失败后重新登记.
/// 原因：旧表仍有生产者时，CloseSink 可能先于迟到的旧记录到达 FIFO；
/// 此时必须保留请求而不是关闭后允许旧记录继续写入.
/// 并发：在 `sinks_lock` 内复查当前表并登记 closing 指针；
/// 发布新表要么先取消 pending，要么看到 closing 后拒绝重新加入同一 sink.
fn take_pending_closes(shared: &Shared, id: u64) -> Vec<PendingClose> {
    let _sinks_guard = shared
        .sinks_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let current = shared.sink_table.load_full();
    let previous = std::mem::take(
        &mut *shared
            .pending_closes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    );
    let mut ready = Vec::new();
    let mut blocked = Vec::new();
    let mut closing = shared
        .closing_sinks
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for entry in previous {
        if id != 0 && entry.pending.id != id {
            blocked.push(entry);
            continue;
        }
        let sink_ptr = Arc::as_ptr(&entry.pending.config.sink) as *const () as usize;
        let active = current
            .sinks
            .iter()
            .any(|config| Arc::ptr_eq(&config.sink, &entry.pending.config.sink));
        let drained = entry
            .table
            .upgrade()
            .is_none_or(|table| table.producers_drained());
        if !active && !closing.contains(&sink_ptr) && drained {
            closing.insert(sink_ptr);
            ready.push(entry.pending);
        } else {
            blocked.push(entry);
        }
    }
    shared
        .pending_closes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .extend(blocked);
    ready
}

/// 重试可执行的移除关闭；失败请求保留到后续 flush/close.
fn close_pending_sinks(shared: &Shared, id: u64) -> bool {
    let ready = take_pending_closes(shared, id);
    let mut ok = true;
    for request in ready {
        let sink_ptr = Arc::as_ptr(&request.config.sink) as *const () as usize;
        let close_ok = close_sink_isolated(shared, &request.config);
        if close_ok {
            {
                let _sinks_guard = shared
                    .sinks_lock
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                shared
                    .closing_sinks
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&sink_ptr);
            }
            // 成功请求的最后一个 Arc 在此释放；析构 panic 不能逃出 writer.
            if panic::catch_unwind(AssertUnwindSafe(|| drop(request))).is_err() {
                shared.write_errors.add(1);
                shared.sink_panics.add(1);
                ok = false;
            }
        } else {
            {
                let _sinks_guard = shared
                    .sinks_lock
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                shared
                    .closing_sinks
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&sink_ptr);
                shared
                    .pending_closes
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(RetiredPendingClose {
                        // 已确认旧表生产者排空；弱引用为空表示后续屏障可直接重试.
                        table: Weak::new(),
                        pending: request,
                    });
            }
            ok = false;
        }
    }
    ok
}

/// 尽量排空队列直到空/断开，期间处理 Flush/Stop 控制消息.
///
/// `defer_stop=true` 用于 stop_requested 触发的自动收尾：如果在 drain 期间才收到 close
/// 投递的 Stop，先保存 ack，等 flush/close 结束后再回真实结果；
/// 正常 Stop 分支已消费
/// 第一条 Stop，这里再收到的只可能是重复哨兵，直接回 false.
fn drain_remaining(shared: &Shared, rx: &Receiver<Msg>, defer_stop: bool) -> Vec<Sender<bool>> {
    let mut batch = Vec::with_capacity(BATCH_MAX);
    let mut batch_table: Option<TableGuard<'_>> = None;
    let mut bytes = 0usize;
    let mut pending_stops = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(Msg::Record(record, cost, table)) => {
                let table = TableGuard::new(shared, table);
                if !batch.is_empty()
                    && (!batch_table
                        .as_ref()
                        .is_some_and(|current| current.ptr_eq(&table))
                        || batch.len() >= BATCH_MAX
                        || bytes.saturating_add(cost) > BATCH_BYTES_MAX)
                {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
                batch_table = Some(table);
                bytes = bytes.saturating_add(cost);
                batch.push(record);
            }
            Ok(Msg::Batch(records, cost, table)) => {
                let table = TableGuard::new(shared, table);
                if !batch.is_empty()
                    && !batch_table
                        .as_ref()
                        .is_some_and(|current| current.ptr_eq(&table))
                {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
                batch_table = Some(table);
                bytes = bytes.saturating_add(cost);
                batch.append(&mut records.into_vec());
                if batch.len() >= BATCH_MAX || bytes >= BATCH_BYTES_MAX {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
            }
            Ok(Msg::Preformatted {
                level,
                block,
                lines,
                cost,
                table,
            }) => {
                if !batch.is_empty() {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
                let table = TableGuard::new(shared, table);
                write_preformatted_block(shared, table.table(), level, &block, lines, cost);
            }
            Ok(Msg::Flush(ack, mut tables)) => {
                if !batch.is_empty() {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
                let flushed = flush_sinks(shared, tables.tables());
                let pending_ok = close_pending_sinks(shared, 0);
                let tables_ok = tables.finish();
                let _ = ack.send(flushed && pending_ok && tables_ok);
            }
            Ok(Msg::Stop(ack)) => {
                // 包括自动收尾期间到达的第二条 Stop：都等最终结果，不能提前回 false.
                let _ = defer_stop;
                pending_stops.push(ack);
            }
            Ok(Msg::CloseSink(id)) => {
                // 先把已攒的记录写完，再尝试关闭；旧表仍有生产者时请求保留待重试.
                if !batch.is_empty() {
                    if let Some(current) = batch_table.take() {
                        write_batch(shared, current.table(), &batch, bytes);
                    }
                    batch.clear();
                    bytes = 0;
                }
                close_pending_sinks(shared, id);
            }
            Err(_) => break,
        }
    }
    if !batch.is_empty() {
        if let Some(current) = batch_table.take() {
            write_batch(shared, current.table(), &batch, bytes);
        }
    }
    pending_stops
}

/// 队列已经不会再产生新记录时执行最终收尾.
///
/// flush 和 close 必须都执行：如果写成 `flush_sinks() && close_sinks()`，flush 失败时
/// 短路会跳过 close，文件句柄和压缩线程会一直留着.
/// 自动收尾路径期间收到的 Stop ack
/// 延迟到这里，确保调用方拿到的是 flush/close 的最终结果.
fn drain_and_finish(shared: &Arc<Shared>, rx: &Receiver<Msg>, defer_stop: bool) -> bool {
    shared.closed.store(true, Ordering::Release);
    let stop_acks = drain_remaining(shared, rx, defer_stop);
    let captured_final = shared
        .final_tables
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();
    let mut final_tables = captured_final.unwrap_or_else(|| {
        // 最后一个 Logger 直接 Drop 时没有 close 捕获快照；仍需关闭当前 sink.
        BarrierTables::new(Arc::clone(shared), shared.capture_barrier_tables())
    });
    let flushed = flush_sinks(shared, final_tables.tables());
    let pending_ok = close_pending_sinks(shared, 0);
    let closed = close_sinks(shared, final_tables.tables());
    let tables_ok = final_tables.finish();
    let ok = flushed && pending_ok && closed && tables_ok;
    // `close()` 在 Stop 投不进满队列时轮询 `alive`，看到 false 后读取 `finished_ok`.
    // 必须先发布结果再发布 alive：release-store alive 会把它之前的所有写入一起发布，
    // 反过来（旧顺序）会让轮询方读到初始化时的 true，把失败的关停误报为成功.
    shared.finished_ok.store(ok, Ordering::Release);
    // writer 已完成最终 flush/close：即使 close() 先前超时，后续 flush/close
    // 也能立即读到真实结果，不会永远停在 `stopped=false`.
    shared.stopped.store(true, Ordering::Release);
    shared.alive.store(false, Ordering::Release);
    for ack in stop_acks {
        let _ = ack.send(ok);
    }
    ok
}

/// writer 线程入口.
///
/// 参数：`shared` 是 logger 共享状态；
/// `rx` 是队列接收端.
/// 线程本地写入当前 logger id，供 `Logger::flush/close` 识别“自己的 writer”.
/// 内部 panic 必须收敛 alive/closed 并尽量 close sink，不能留下假健康状态.
pub(super) fn run_worker(shared: Arc<Shared>, rx: Receiver<Msg>) {
    WRITER_ID.with(|flag| flag.set(Some(shared.id)));
    // writer 内部 panic 不能留下 alive=true 的假状态；
    // 同时尽量把已打开的 sink 收尾，
    // 否则 Logger 仍被其他线程持有时，文件句柄和压缩线程会一直存活.
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        run_worker_inner(Arc::clone(&shared), &rx)
    }));
    if result.is_err() {
        shared.closed.store(true, Ordering::Release);
        let _ = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut tables =
                BarrierTables::new(Arc::clone(&shared), shared.capture_barrier_tables());
            let flushed = flush_sinks(&shared, tables.tables());
            let closed = close_sinks(&shared, tables.tables());
            let tables_ok = tables.finish();
            flushed && closed && tables_ok
        }));
        // writer 已死，队列里剩余记录不会再被写.
        // 迟到的 Flush/Stop ack 回 false，避免调用方等满超时.
        let mut lost = 0usize;
        let mut lost_bytes = 0usize;
        let mut stop_acks = Vec::new();
        loop {
            match rx.try_recv() {
                Ok(Msg::Record(_record, cost, table)) => {
                    let _table = TableGuard::new(&shared, table);
                    lost += 1;
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Batch(records, cost, table)) => {
                    let _table = TableGuard::new(&shared, table);
                    lost += records.len();
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Preformatted {
                    lines, cost, table, ..
                }) => {
                    let _table = TableGuard::new(&shared, table);
                    lost += lines;
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Flush(ack, _tables)) => {
                    let _ = ack.send(false);
                }
                Ok(Msg::Stop(ack)) => {
                    stop_acks.push(ack);
                }
                Ok(Msg::CloseSink(_)) => {
                    // writer 已进入异常收尾，pending 由下方 flush/close 屏障统一处理.
                }
                Err(_) => break,
            }
        }
        // 这些记录永远不会到达 sink；预算必须归还，否则健康快照会留下幽灵积压.
        shared.release_records(lost, lost_bytes);
        // 即使 sink 收尾成功，writer panic 也意味着队列中可能已有记录未写；
        // close 必须
        // 报告失败，不能把不完整关停伪装成成功.
        shared.finished_ok.store(false, Ordering::Release);
        shared.stopped.store(true, Ordering::Release);
        shared.alive.store(false, Ordering::Release);
        for ack in stop_acks {
            let _ = ack.send(false);
        }
    }
    WRITER_ID.with(|flag| flag.set(None));
}

/// 主消费循环.
///
/// 每轮先取一条消息，再非阻塞 drain 到 BATCH_MAX / BATCH_BYTES_MAX 或遇到控制消息.
/// 控制消息在前面已入队的记录之后被处理，保证 Flush/Stop 的 FIFO 屏障语义.
///
/// stop_requested 路径用于“Stop 投不进满队列”的关停：队列排空后自行 flush/close，
/// 不再依赖哨兵唤醒.
fn run_worker_inner(shared: Arc<Shared>, rx: &Receiver<Msg>) {
    // 批次缓冲与 sink 过滤缓冲跨轮复用：
    // 高吞吐下每轮新建 Vec 会产生数万次小分配，
    // 且记录本身是带 Arc 的 184 字节结构，搬移成本不可忽略.
    let mut batch = Vec::with_capacity(BATCH_MAX);
    let mut batch_table: Option<TableGuard<'_>> = None;
    loop {
        // close() 未能把 Stop 投进满队列时，stop_requested 是唯一的关停信号.
        // 队列排空后在这里收尾；
        // 队列还有数据时继续按 FIFO 消费，保证已入队记录不丢.
        if shared.stop_requested.load(Ordering::Acquire) && rx.is_empty() {
            let _ = drain_and_finish(&shared, rx, true);
            return;
        }
        let first = match rx.recv() {
            Ok(message) => message,
            Err(_) => break,
        };
        let mut batch_bytes = 0usize;
        let mut control = None;
        match first {
            Msg::Record(record, cost, table) => {
                let table = TableGuard::new(&shared, table);
                batch_bytes = cost;
                batch_table = Some(table);
                batch.push(record);
            }
            Msg::Batch(records, cost, table) => {
                let table = TableGuard::new(&shared, table);
                batch_bytes = cost;
                batch_table = Some(table);
                batch.extend(records.into_vec());
            }
            other => control = Some(other),
        }
        while batch.len() < BATCH_MAX && batch_bytes < BATCH_BYTES_MAX && control.is_none() {
            match rx.try_recv() {
                Ok(Msg::Record(record, cost, table)) => {
                    let table = TableGuard::new(&shared, table);
                    if batch_table
                        .as_ref()
                        .is_some_and(|current| !current.ptr_eq(&table))
                    {
                        if let Some(current) = batch_table.take() {
                            write_batch(&shared, current.table(), &batch, batch_bytes);
                        }
                        batch.clear();
                        batch_bytes = 0;
                    }
                    batch_table = Some(table);
                    batch_bytes = batch_bytes.saturating_add(cost);
                    batch.push(record);
                }
                Ok(Msg::Batch(records, cost, table)) => {
                    let table = TableGuard::new(&shared, table);
                    if batch_table
                        .as_ref()
                        .is_some_and(|current| !current.ptr_eq(&table))
                    {
                        if let Some(current) = batch_table.take() {
                            write_batch(&shared, current.table(), &batch, batch_bytes);
                        }
                        batch.clear();
                        batch_bytes = 0;
                    }
                    batch_table = Some(table);
                    // 一个 Batch 最多 BATCH_MAX 条；直接并入.
                    // 若队列里连续出现 Batch，
                    // 当前批可能超过字节阈值，write_batch 仍能正确处理，只是单次写更大.
                    batch_bytes = batch_bytes.saturating_add(cost);
                    batch.extend(records.into_vec());
                }
                Ok(other) => control = Some(other),
                Err(_) => break,
            }
        }
        if !batch.is_empty() {
            if let Some(current) = batch_table.take() {
                write_batch(&shared, current.table(), &batch, batch_bytes);
            }
            batch.clear();
        }
        if let Some(control) = control {
            match control {
                Msg::Flush(ack, mut tables) => {
                    let flushed = flush_sinks(&shared, tables.tables());
                    let pending_ok = close_pending_sinks(&shared, 0);
                    let tables_ok = tables.finish();
                    let _ = ack.send(flushed && pending_ok && tables_ok);
                }
                Msg::Stop(ack) => {
                    let ok = drain_and_finish(&shared, rx, false);
                    let _ = ack.send(ok);
                    return;
                }
                Msg::CloseSink(id) => {
                    close_pending_sinks(&shared, id);
                }
                Msg::Preformatted {
                    level,
                    block,
                    lines,
                    cost,
                    table,
                } => {
                    let table = TableGuard::new(&shared, table);
                    write_preformatted_block(&shared, table.table(), level, &block, lines, cost);
                }
                Msg::Record(_, _, _) | Msg::Batch(_, _, _) => unreachable!(),
            }
        }
    }
    // 所有 Logger 句柄都已释放：排空、flush、close，不能把缓冲区里的数据丢掉.
    let _ = drain_and_finish(&shared, rx, false);
}
