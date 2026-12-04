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
use std::sync::Arc;

use crossbeam_channel::{Receiver, Sender};
use smallvec::SmallVec;

use super::{Shared, Sink, BATCH_BYTES_MAX, BATCH_MAX, WRITER_ID};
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

// Record 直接内联在 Msg 里：逐条装箱会给生产者热路径增加一次堆分配.
// 控制消息很少，
// 枚举只在两个线程间移动，大枚举带来的栈拷贝成本低于每记录一次 malloc.
/// writer 队列消息：数据消息与控制屏障共用一条 FIFO.
#[allow(clippy::large_enum_variant)]
pub(super) enum Msg {
    /// 单条已渲染记录；
    /// 最常见路径，直接内联避免额外分配.
    /// 第二个字段是生产者已算好的估算成本，writer 不再逐条重算.
    Record(Record, usize),
    /// 生产者批量入队.
    /// 一次 channel 操作最多携带 `BATCH_MAX` 条，降低 log_many 的
    /// 逐条 channel/原子开销.
    /// 第二个字段是生产者已算好的估算成本，writer 不再逐条重算.
    Batch(Vec<Record>, usize),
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
    },
    /// flush 屏障：writer 先写完此前记录，再 flush sink 并回 ack.
    Flush(Sender<bool>),
    /// 关停屏障：writer 排空队列、flush/close sink 后回 ack.
    Stop(Sender<bool>),
    /// 由 `set_sinks_with_close_removed` 投递：在 writer 处理完当前批次后再 close，
    /// 避免调用线程与正在写同一 sink 的 writer 并发 close.
    CloseSink(Arc<dyn Sink>),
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
fn write_batch(shared: &Shared, batch: &[Record], cost: usize) {
    let account = BatchAccount::new(shared, batch.len(), cost);
    let sinks = shared.sinks.load();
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
                config.errors.fetch_add(1, Ordering::Relaxed);
                shared.write_errors.add(1);
                let _ = error;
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
    level: crate::level::Level,
    block: &str,
    lines: usize,
    cost: usize,
) {
    let account = BatchAccount::new(shared, lines, cost);
    let sinks = shared.sinks.load();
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
            Ok(Err(_)) => {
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
fn flush_sinks(shared: &Shared) -> bool {
    let sinks = shared.sinks.load_full();
    let mut ok = true;
    for config in sinks.iter() {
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
fn close_sinks(shared: &Shared) -> bool {
    let sinks = shared.sinks.load_full();
    let mut ok = true;
    for config in sinks.iter() {
        let result = panic::catch_unwind(AssertUnwindSafe(|| config.sink.close()));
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

/// 尽量排空队列直到空/断开，期间处理 Flush/Stop 控制消息.
///
/// `defer_stop=true` 用于 stop_requested 触发的自动收尾：如果在 drain 期间才收到 close
/// 投递的 Stop，先保存 ack，等 flush/close 结束后再回真实结果；
/// 正常 Stop 分支已消费
/// 第一条 Stop，这里再收到的只可能是重复哨兵，直接回 false.
fn drain_remaining(shared: &Shared, rx: &Receiver<Msg>, defer_stop: bool) -> Option<Sender<bool>> {
    let mut batch = Vec::with_capacity(BATCH_MAX);
    let mut bytes = 0usize;
    let mut pending_stop = None;
    loop {
        match rx.try_recv() {
            Ok(Msg::Record(record, cost)) => {
                if !batch.is_empty()
                    && (batch.len() >= BATCH_MAX || bytes.saturating_add(cost) > BATCH_BYTES_MAX)
                {
                    write_batch(shared, &batch, bytes);
                    batch.clear();
                    bytes = 0;
                }
                bytes = bytes.saturating_add(cost);
                batch.push(record);
            }
            Ok(Msg::Batch(mut records, cost)) => {
                bytes = bytes.saturating_add(cost);
                batch.append(&mut records);
                if batch.len() >= BATCH_MAX || bytes >= BATCH_BYTES_MAX {
                    write_batch(shared, &batch, bytes);
                    batch.clear();
                    bytes = 0;
                }
            }
            Ok(Msg::Preformatted {
                level,
                block,
                lines,
                cost,
            }) => {
                if !batch.is_empty() {
                    write_batch(shared, &batch, bytes);
                    batch.clear();
                    bytes = 0;
                }
                write_preformatted_block(shared, level, &block, lines, cost);
            }
            Ok(Msg::Flush(ack)) => {
                if !batch.is_empty() {
                    write_batch(shared, &batch, bytes);
                    batch.clear();
                    bytes = 0;
                }
                let _ = ack.send(flush_sinks(shared));
            }
            Ok(Msg::Stop(ack)) => {
                if defer_stop && pending_stop.is_none() {
                    // 自动收尾路径：先保存 ack，等 flush/close 完成后回真实结果.
                    pending_stop = Some(ack);
                } else {
                    // 正常 Stop 分支已消费首条；
                    // 这里只会是重复哨兵.
                    let _ = ack.send(false);
                }
            }
            Ok(Msg::CloseSink(sink)) => {
                // 先把已攒的记录写完，再 close 被移除的 sink，保证 close 之后不会再写它.
                if !batch.is_empty() {
                    write_batch(shared, &batch, bytes);
                    batch.clear();
                    bytes = 0;
                }
                let _ = panic::catch_unwind(AssertUnwindSafe(|| sink.close()));
            }
            Err(_) => break,
        }
    }
    if !batch.is_empty() {
        write_batch(shared, &batch, bytes);
    }
    pending_stop
}

/// 队列已经不会再产生新记录时执行最终收尾.
///
/// flush 和 close 必须都执行：如果写成 `flush_sinks() && close_sinks()`，flush 失败时
/// 短路会跳过 close，文件句柄和压缩线程会一直留着.
/// 自动收尾路径期间收到的 Stop ack
/// 延迟到这里，确保调用方拿到的是 flush/close 的最终结果.
fn drain_and_finish(shared: &Shared, rx: &Receiver<Msg>, defer_stop: bool) -> bool {
    shared.closed.store(true, Ordering::Release);
    let stop_ack = drain_remaining(shared, rx, defer_stop);
    let flushed = flush_sinks(shared);
    let closed = close_sinks(shared);
    let ok = flushed && closed;
    // `close()` 在 Stop 投不进满队列时轮询 `alive`，看到 false 后读取 `finished_ok`.
    // 必须先发布结果再发布 alive：release-store alive 会把它之前的所有写入一起发布，
    // 反过来（旧顺序）会让轮询方读到初始化时的 true，把失败的关停误报为成功.
    shared.finished_ok.store(ok, Ordering::Release);
    shared.alive.store(false, Ordering::Release);
    if let Some(ack) = stop_ack {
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
            let flushed = flush_sinks(&shared);
            let closed = close_sinks(&shared);
            flushed && closed
        }));
        // writer 已死，队列里剩余记录不会再被写.
        // 迟到的 Flush/Stop ack 回 false，避免调用方等满超时.
        let mut lost = 0usize;
        let mut lost_bytes = 0usize;
        loop {
            match rx.try_recv() {
                Ok(Msg::Record(_record, cost)) => {
                    lost += 1;
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Batch(records, cost)) => {
                    lost += records.len();
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Preformatted { lines, cost, .. }) => {
                    lost += lines;
                    lost_bytes = lost_bytes.saturating_add(cost);
                }
                Ok(Msg::Flush(ack)) => {
                    let _ = ack.send(false);
                }
                Ok(Msg::Stop(ack)) => {
                    let _ = ack.send(false);
                }
                Ok(Msg::CloseSink(sink)) => {
                    let _ = panic::catch_unwind(AssertUnwindSafe(|| sink.close()));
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
        shared.alive.store(false, Ordering::Release);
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
            Msg::Record(record, cost) => {
                batch_bytes = cost;
                batch.push(record);
            }
            Msg::Batch(records, cost) => {
                batch_bytes = cost;
                batch.extend(records);
            }
            other => control = Some(other),
        }
        while batch.len() < BATCH_MAX && batch_bytes < BATCH_BYTES_MAX && control.is_none() {
            match rx.try_recv() {
                Ok(Msg::Record(record, cost)) => {
                    batch_bytes = batch_bytes.saturating_add(cost);
                    batch.push(record);
                }
                Ok(Msg::Batch(mut records, cost)) => {
                    // 一个 Batch 最多 BATCH_MAX 条；
                    // 直接并入.
                    // 若队列里连续出现 Batch，
                    // 当前批可能超过字节阈值，write_batch 仍能正确处理，只是单次写更大.
                    batch_bytes = batch_bytes.saturating_add(cost);
                    batch.append(&mut records);
                }
                Ok(other) => control = Some(other),
                Err(_) => break,
            }
        }
        if !batch.is_empty() {
            write_batch(&shared, &batch, batch_bytes);
            batch.clear();
        }
        if let Some(control) = control {
            match control {
                Msg::Flush(ack) => {
                    let _ = ack.send(flush_sinks(&shared));
                }
                Msg::Stop(ack) => {
                    let ok = drain_and_finish(&shared, rx, false);
                    let _ = ack.send(ok);
                    return;
                }
                Msg::CloseSink(sink) => {
                    let _ = panic::catch_unwind(AssertUnwindSafe(|| sink.close()));
                }
                Msg::Preformatted {
                    level,
                    block,
                    lines,
                    cost,
                } => {
                    write_preformatted_block(&shared, level, &block, lines, cost);
                }
                Msg::Record(_, _) | Msg::Batch(_, _) => unreachable!(),
            }
        }
    }
    // 所有 Logger 句柄都已释放：排空、flush、close，不能把缓冲区里的数据丢掉.
    let _ = drain_and_finish(&shared, rx, false);
}
