//! writer 线程主循环与批次写出.
//!
//! 职责边界：本模块从 channel 取消息、合并批次、调用 handler 写出，
//! 并在没有可用 handler 或整批失败时走 stderr 兜底；
//! 队列预算、发送门、handler 表变更仍由 `mod.rs` 管理.
//!
//! 一致性：`consume_batch` 是唯一把记录从内存送到 handler 的入口，
//! 投递账本（delivered/filtered/lost）与部分失败计数都在这里收口，
//! 任何新增写出路径都必须经过它，否则账本不再闭合.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crossbeam_channel::TryRecvError;
use pyo3::prelude::*;

use super::{
    batch_cost, record_cost, write_rust_stderr, Msg, Record, RuntimeInner, WarnKind,
    BATCH_BYTES_MAX, BATCH_MAX, WRITER_RUNTIME,
};

impl RuntimeInner {
    /// writer 线程入口：发布线程身份，捕获 panic 并按配置重启.
    ///
    /// 重启只针对 writer 内部逻辑异常；
    /// sink 返回错误/抛 Python 异常在 write_batch 内被
    /// 计数，不会走到这里.
    /// 重启用指数退避（上限 1 秒），避免错误状态下忙循环.
    pub(super) fn run(&self) {
        // 这里也发布 writer 身份：spawn 返回后创建线程的调用方还会存一次；
        // 如果 sink 在
        // 那之前就被调用，缺少本线程身份会绕过重入检查，进而自等待死锁.
        WRITER_RUNTIME.with(|cell| cell.set(Some(self.runtime_id)));
        let mut restarts = 0usize;
        let mut panicked = false;
        loop {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.run_until_exit();
            }));
            if result.is_ok() {
                break;
            }
            panicked = true;
            restarts += 1;
            self.restarts.store(restarts, Ordering::Relaxed);
            if self.stop_requested.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
                break;
            }
            if restarts > self.worker_restarts {
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} writer thread panicked; restart budget exhausted",
                        self.name
                    ),
                );
                break;
            }
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} writer thread panicked; restarting in {:.2}s (attempt {}/{})",
                    self.name,
                    (0.05 * restarts as f64).min(1.0),
                    restarts,
                    self.worker_restarts
                ),
            );
            std::thread::sleep(Duration::from_secs_f64((0.05 * restarts as f64).min(1.0)));
        }
        // 正常 Stop 路径已在 drain_then_close 里 close 过；
        // 这里覆盖“panic 后不再重启 /
        // 直接 drop runtime”的兜底，确保 handler 资源不会悬空.close_handlers 幂等.
        // 直接调用 finalize_handlers（不包 try_attach）：即使解释器正在收尾、Python
        // handler 无法关闭，native 文件 handler 仍能落盘并关闭.
        if !self.handlers_closed.load(Ordering::Acquire)
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.finalize_handlers();
            }))
            .is_err()
        {
            // 收尾本身 panic：仍然发布 worker_done，否则 stop() 只能等到超时.
            panicked = true;
        }
        // writer panic 意味着队列里可能已有记录未写；
        // 即使 handler 收尾成功，关停也必须
        // 报告失败，不能把“写线程崩过”伪装成干净关停.
        if panicked {
            // 不再有消费者：先拒绝新记录，再把队列里已接受的尾部写到 stderr，
            // 迟到控制消息回 false，避免调用方等满超时.
            self.closed.store(true, Ordering::Release);
            self.close_sends_and_wait();
            self.fallback_buffered_records();
            loop {
                match self.rx.try_recv() {
                    Ok(Msg::Record(record)) => {
                        self.pending.fetch_sub(1, Ordering::Relaxed);
                        let _ = self.write_fallback(std::slice::from_ref(&record));
                    }
                    Ok(Msg::Batch(records)) => {
                        let count = records.len();
                        self.pending.fetch_sub(count, Ordering::Relaxed);
                        let _ = self.write_fallback(&records);
                    }
                    Ok(Msg::Flush(ack)) => {
                        let _ = ack.send(false);
                    }
                    Ok(Msg::AddHandler(_, ack)) | Ok(Msg::RemoveHandler(_, ack)) => {
                        let _ = ack.send(false);
                    }
                    Ok(Msg::Stop) => {}
                    Err(_) => break,
                }
            }
            self.shutdown_ok.store(false, Ordering::Release);
        }
        self.worker_done.store(true, Ordering::Release);
    }

    /// 主消费循环.
    ///
    /// 配置了 batching，或出现过 `log_batch=True` 的生产者 buffer 时，
    /// 用 `recv_timeout(batch_interval)` 周期性排空空闲生产者 buffer；
    /// 否则阻塞 `recv`.
    /// 每轮最多 drain 512 条，遇到 Flush/Stop/增删 handler 控制
    /// 消息立即停止 drain，保证屏障语义和关停及时性.
    fn run_until_exit(&self) {
        loop {
            let poll_buffers = self.batching || self.buffers_active.load(Ordering::Acquire);
            let first = if poll_buffers {
                // 先排空到期 buffer，再睡到最早截止时间；没有待排空记录时阻塞等消息，
                // 由生产者首次入 buffer 的空批次通知唤醒，空闲期间不再周期性醒来.
                let wait = self
                    .service_buffers()
                    .map(|deadline| deadline.saturating_duration_since(Instant::now()));
                match wait {
                    Some(duration) => match self.rx.recv_timeout(duration) {
                        Ok(message) => message,
                        Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                            // service_buffers 可能刚把记录放回 buffer（队列满），
                            // 下一轮会重新计算；关停时没有 pending 就收尾.
                            if self.stop_requested.load(Ordering::Acquire) && self.pending() == 0 {
                                self.drain_then_close();
                                return;
                            }
                            continue;
                        }
                        Err(crossbeam_channel::RecvTimeoutError::Disconnected) => return,
                    },
                    None => match self.rx.recv() {
                        Ok(message) => message,
                        Err(_) => return,
                    },
                }
            } else {
                match self.rx.recv() {
                    Ok(message) => message,
                    Err(_) => return,
                }
            };
            let control = match first {
                Msg::Record(record) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    self.drain_and_write(vec![record])
                }
                Msg::Batch(records) => {
                    self.pending.fetch_sub(records.len(), Ordering::Relaxed);
                    self.drain_and_write(records)
                }
                other => Some(other),
            };
            if let Some(control) = control {
                if matches!(control, Msg::Stop) {
                    self.drain_then_close();
                    return;
                }
                if !self.dispatch(control) {
                    return;
                }
            }
            if self.stop_requested.load(Ordering::Acquire) && self.pending() == 0 {
                self.drain_then_close();
                return;
            }
        }
    }

    /// 把队列继续 drain 成写批次，遇到控制消息立即停止.
    ///
    /// 条数和估算字节双阈值：正常小日志按 512 条聚批；
    /// 大 traceback 按 4 MiB 截断，
    /// 避免单批占用过大内存或单次 sink 写入时间过长.
    fn drain_and_write(&self, mut batch: Vec<Record>) -> Option<Msg> {
        let mut bytes: usize = batch.iter().map(record_cost).sum();
        let mut control = None;
        while batch.len() < BATCH_MAX && bytes < BATCH_BYTES_MAX {
            match self.rx.try_recv() {
                Ok(Msg::Record(record)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    bytes = bytes.saturating_add(record_cost(&record));
                    batch.push(record);
                }
                Ok(Msg::Batch(mut records)) => {
                    self.pending.fetch_sub(records.len(), Ordering::Relaxed);
                    bytes = bytes.saturating_add(records.iter().map(record_cost).sum());
                    batch.append(&mut records);
                }
                Ok(other) => {
                    control = Some(other);
                    break;
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => break,
            }
        }
        self.consume_batch(batch);
        control
    }

    fn dispatch(&self, message: Msg) -> bool {
        match message {
            Msg::Stop => {
                // 返回 false 让上层用同一个 receiver 继续排空与 closed 竞态的迟到记录.
                false
            }
            Msg::Flush(ack) => {
                // Flush 屏障必须携带真实结果：旧实现无条件 true，sink flush 抛异常时
                // 调用方以为数据已刷盘.
                let ok = self.flush_handlers();
                let _ = ack.send(ok);
                true
            }
            Msg::AddHandler(handler, ack) => {
                let ok =
                    Python::try_attach(|py| self.apply_add(py, handler.bind(py))).unwrap_or(false);
                let _ = ack.send(ok);
                true
            }
            Msg::RemoveHandler(handler, ack) => {
                let ok = Python::try_attach(|py| self.apply_remove(py, handler.bind(py)))
                    .unwrap_or(false);
                let _ = ack.send(ok);
                true
            }
            Msg::Record(record) => {
                // 单条 Record 只会出现在外层循环的第一条分支；
                // 这里防御性转发.
                self.consume_batch(vec![record]);
                true
            }
            Msg::Batch(records) => {
                // 正常循环不会走到这里（Batch 在 drain_and_write 中已并入），保留只为穷尽匹配.
                self.consume_batch(records);
                true
            }
        }
    }

    pub(super) fn consume_batch(&self, batch: Vec<Record>) {
        if batch.is_empty() {
            return;
        }
        let count = batch.len();
        let cost = batch_cost(&batch);
        self.in_flight.fetch_add(count, Ordering::Relaxed);
        let guard = InFlightGuard {
            runtime: self,
            records: &batch,
            count,
            bytes: cost,
        };
        // 生产者 buffer 的 batch_size 可配置，可能大于 writer 的合并窗口；
        // 按 BATCH_MAX 切片，限制单次 handler 写入/FileSink scratch 的内存峰值.
        for chunk in batch.chunks(BATCH_MAX) {
            self.write_batch(chunk);
        }
        self.release_budget(count, cost);
        self.in_flight.fetch_sub(count, Ordering::Relaxed);
        std::mem::forget(guard);
    }

    /// 分发一批记录.
    ///
    /// 先写 native 文件 handler（不取 GIL），再一次性 attach 处理所有 Python handler.
    /// 这样磁盘 I/O 不会阻塞其他 Python 线程；
    /// 控制台/自定义 sink 共用一次 GIL 进入.
    fn write_batch(&self, records: &[Record]) {
        let handlers = self.handlers_snapshot();
        if handlers.is_empty() {
            // stdlib 的 lastResort 语义：没有 handler 时至少把已经格式化好的
            // 文本送到 stderr，而不是让记录无声消失.
            if self.write_fallback(records) {
                return;
            }
            self.warn(
                WarnKind::Empty,
                format!(
                    "logger {:?} has no handlers; stderr fallback failed",
                    self.name
                ),
            );
            return;
        }

        let mut wrote = false;
        let mut failed = false;
        let mut matched = false;
        // 先写 native 文件 handler：不需要 GIL，磁盘 I/O 不会阻塞其他 Python 线程.
        for handler in handlers.iter().filter(|handler| handler.is_native()) {
            let outcome = self.write_native(handler, records);
            wrote |= outcome.wrote;
            failed |= outcome.failed;
            matched |= outcome.matched;
        }

        // 再写 Python handler（控制台/自定义）：每批只 attach 一次 GIL.
        if handlers.iter().any(|handler| !handler.is_native()) {
            let attached = Python::try_attach(|py| {
                let mut wrote = false;
                let mut failed = false;
                let mut matched = false;
                for handler in handlers.iter().filter(|handler| !handler.is_native()) {
                    let outcome = self.write_python(py, handler, records);
                    wrote |= outcome.wrote;
                    failed |= outcome.failed;
                    matched |= outcome.matched;
                }
                (wrote, failed, matched)
            });
            match attached {
                Some((python_wrote, python_failed, python_matched)) => {
                    wrote |= python_wrote;
                    failed |= python_failed;
                    matched |= python_matched;
                }
                // 解释器正在收尾，拒绝新的 attach：这一组 Python handler 全部失败.
                None => {
                    self.write_failures.fetch_add(1, Ordering::Relaxed);
                    failed = true;
                    // 有 Python handler 但没有一次 matches 调用成功，不能把“无法 attach”
                    // 误判成“没有 handler 命中”.
                    matched = true;
                }
            }
        }
        if !matched {
            // 配置了 handler，但没有任何一个命中这条记录的级别区间：
            // 记录已经在 emitted 中，不能让它无声消失.
            let _ = self.write_fallback(records);
            self.warn(
                WarnKind::Empty,
                format!(
                    "logger {:?} has handlers but none matched; records went to the stderr fallback",
                    self.name
                ),
            );
            return;
        }
        if wrote {
            self.delivered
                .fetch_add(records.len() as u64, Ordering::Relaxed);
        }
        if failed {
            // 部分落点失败：至少一个目标成功时保留记录，但必须让运维看到
            // “不是所有目标都写成功”.
            self.sink_partial_failures.fetch_add(1, Ordering::Relaxed);
            if !wrote {
                // 所有配置落点都失败时，至少把已格式化文本送到 stderr.
                let _ = self.write_fallback(records);
            }
        } else if !wrote {
            // 全部 handler 的过滤器都拒绝了这批记录：这是用户意图的合法终态，
            // 不触发兜底，但必须计入账本，避免 accepted 与其它类别对不上.
            self.filtered
                .fetch_add(records.len() as u64, Ordering::Relaxed);
        }
    }

    /// 没有 handler 时的 stderr 兜底.
    ///
    /// 返回 `true` 表示已写入（或解释器关闭时退回 Rust stderr）；
    /// 两个通道都写失败才返回 `false`，由投递账本记为 lost.
    pub(super) fn write_last_resort(&self, records: &[Record]) -> bool {
        let attached = Python::try_attach(|py| {
            let stderr = py.import("sys")?.getattr("stderr")?;
            for record in records {
                stderr.call_method1("write", (format!("{}\n", record.text),))?;
            }
            stderr.call_method0("flush")?;
            Ok::<(), pyo3::PyErr>(())
        });
        match attached {
            Some(Ok(())) => true,
            Some(Err(error)) => {
                // Python 的 sys.stderr 可能被应用关掉/替换成坏流；Rust 进程 stderr
                // 仍可用，不能在这里把最后一条记录也放弃.
                self.warn(
                    WarnKind::Failure,
                    format!("logger {:?} stderr fallback failed: {error}", self.name),
                );
                write_rust_stderr(records)
            }
            None => write_rust_stderr(records),
        }
    }
}

/// 已出队批次的在途登记；Drop 时归还计数/预算，panic 展开时兜底写出.
///
/// `consume_batch` 正常结束时 `mem::forget` 跳过 Drop；
/// 任何 panic 路径都会走到这里，避免健康快照留下幽灵积压.
struct InFlightGuard<'a> {
    runtime: &'a RuntimeInner,
    /// 已出队但可能尚未写完的记录；panic 展开时用于 stderr 兜底.
    records: &'a [Record],
    count: usize,
    bytes: usize,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        // write_batch panic 展开时，这些记录已出队但未写完：
        // 归还 in-flight 计数与队列预算，并尽量把文本送到 stderr，
        // 否则健康快照会永久留下幽灵积压.
        self.runtime
            .in_flight
            .fetch_sub(self.count, Ordering::Relaxed);
        self.runtime.release_budget(self.count, self.bytes);
        // Drop 中不能再 panic；兜底失败也只能放弃.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.runtime.write_fallback(self.records)
        }));
    }
}
