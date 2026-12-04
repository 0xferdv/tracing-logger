//! 生产者线程本地批量缓冲.
//!
//! 每个 (runtime, 线程) 一份缓冲：生产者把记录先攒在本地，按条数/字节阈值成批
//! 入队，从而把“记录数 → channel 槽位”的摊销拉高；writer 按每个 buffer 的
//! 截止时间主动排空，空闲期间没有轮询唤醒.
//!
//! 生命周期：线程本地 map 只持有 `Weak<RuntimeInner>`，线程 buffer 也不被
//! runtime 永久持有；线程退出时 `Drop` 把剩余记录送进 runtime，runtime 已销毁
//! 或队列满时写 stderr 兜底，绝不静默丢弃.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use super::{batch_cost, lock, Msg, RuntimeInner};

/// 单个线程的生产者缓冲内容.
pub(super) struct BufferState {
    /// 尚未提交的记录；
    /// 按产生顺序排列.
    pub(super) records: Vec<super::Record>,
    /// 尚未提交记录的成本估算；
    /// 与队列预算同一口径，避免单个线程用超大消息把内存撑爆.
    pub(super) bytes: usize,
    /// 上次提交时间；
    /// 用于按间隔批量发送.
    pub(super) last_flush: Instant,
}

/// 每个 (runtime, 线程) 的生产者缓冲.
///
/// 双向只持有 Weak：runtime 不被线程本地 map 延长生命周期，线程 buffer 也不被 runtime
/// 永久持有.
/// 线程退出时 Drop 会把剩余记录送入 runtime，或写入 stderr 兜底.
pub(super) struct ThreadBuffer {
    runtime: Weak<RuntimeInner>,
    pub(super) state: Mutex<BufferState>,
}

impl ThreadBuffer {
    /// 返回当前缓冲中的记录数.
    pub(super) fn len(&self) -> usize {
        lock(&self.state).records.len()
    }

    /// 该 buffer 内最早应被排空的时间；没有待排空记录时返回 `None`.
    ///
    /// 原因：writer 不再按固定 1ms 轮询，而是睡到最早截止时间；
    /// 没有待排空记录时直接阻塞在队列上，空闲期间不产生唤醒.
    pub(super) fn deadline(&self, interval: Duration) -> Option<Instant> {
        let state = lock(&self.state);
        if state.records.is_empty() {
            None
        } else {
            state.last_flush.checked_add(interval)
        }
    }

    /// 把批次放回队首；
    /// 它比 take 之后追加的记录更旧.
    pub(super) fn restore(&self, mut records: Vec<super::Record>) {
        if records.is_empty() {
            return;
        }
        let mut state = lock(&self.state);
        state.bytes = state.bytes.saturating_add(batch_cost(&records));
        records.append(&mut state.records);
        state.records = records;
    }

    /// 强制（flush/shutdown）或距上次 flush 超过间隔时取走记录.
    pub(super) fn take(&self, force: bool, interval: Duration) -> Option<Vec<super::Record>> {
        let mut state = lock(&self.state);
        if state.records.is_empty() {
            state.last_flush = Instant::now();
            return None;
        }
        if !force && state.last_flush.elapsed() < interval {
            return None;
        }
        state.last_flush = Instant::now();
        state.bytes = 0;
        Some(std::mem::take(&mut state.records))
    }
}

impl Drop for ThreadBuffer {
    fn drop(&mut self) {
        // 线程退出：把仍留在 buffer 里的记录送走.allow_closed=true，让关停前刚被接受的
        // 记录仍能写入，写不进去时走 stderr 兜底，而不是静默消失.
        let records = std::mem::take(&mut lock(&self.state).records);
        let Some(runtime) = self.runtime.upgrade() else {
            // runtime 已销毁，无法 attach Python；至少把已格式化文本写到进程 stderr，
            // 不让线程退出时的尾部记录无声消失.
            for record in &records {
                eprintln!("{}", record.text);
            }
            return;
        };
        if records.is_empty() {
            // 空 buffer 退出也要唤醒 writer 清理弱引用；否则 `buffers_active` 可能
            // 永远保持 true，健康快照误报仍在批处理.
            let _ = runtime.tx.try_send(Msg::Batch(Vec::new()));
            return;
        }
        // 队列暂时满时短暂重试；
        // writer 长时间卡住由 EXIT_FLUSH_WAIT 封顶，之后写入 stderr.
        runtime.send_batch_on_exit(records);
    }
}

thread_local! {
    /// 每个线程对每个 runtime 的生产者缓冲.
    /// 用 runtime id 做 key，避免线程在多个 logger 之间串批次.
    static PRODUCER_BUFFERS: RefCell<HashMap<u64, Arc<ThreadBuffer>>> =
        RefCell::new(HashMap::new());
    /// 最近一次使用的生产者缓冲；热循环直接命中，不再查 HashMap.
    static LAST_BUFFER: RefCell<Option<(u64, Arc<ThreadBuffer>)>> = const { RefCell::new(None) };
}

/// 取当前线程已有的生产者缓冲；不存在时不创建.
pub(super) fn thread_buffer_existing(runtime: &RuntimeInner) -> Option<Arc<ThreadBuffer>> {
    let key = runtime.runtime_id;
    if let Some((cached_key, buffer)) =
        LAST_BUFFER.with(|cell| cell.borrow().as_ref().map(|(k, b)| (*k, Arc::clone(b))))
    {
        if cached_key == key && buffer.runtime.strong_count() > 0 {
            return Some(buffer);
        }
    }
    PRODUCER_BUFFERS.with(|map| map.borrow().get(&key).cloned())
}

/// 取（必要时创建）某个线程对某个 runtime 的生产者缓冲.
///
/// 参数：`runtime` 是目标 runtime.
/// 返回值：线程本地 `ThreadBuffer`；
/// 用 `Weak` 关联 runtime，线程本地 map 不会延长
/// runtime 生命周期.
pub(super) fn thread_buffer(runtime: &Arc<RuntimeInner>) -> Arc<ThreadBuffer> {
    let key = runtime.runtime_id;
    if let Some((cached_key, buffer)) =
        LAST_BUFFER.with(|cell| cell.borrow().as_ref().map(|(k, b)| (*k, Arc::clone(b))))
    {
        if cached_key == key && buffer.runtime.strong_count() > 0 {
            return buffer;
        }
    }
    if let Some(buffer) = PRODUCER_BUFFERS.with(|map| map.borrow().get(&key).cloned()) {
        LAST_BUFFER.with(|cell| *cell.borrow_mut() = Some((key, Arc::clone(&buffer))));
        return buffer;
    }
    let buffer = Arc::new(ThreadBuffer {
        runtime: Arc::downgrade(runtime),
        state: Mutex::new(BufferState {
            records: Vec::with_capacity(runtime.batch_size.min(1024)),
            bytes: 0,
            last_flush: Instant::now(),
        }),
    });
    {
        let mut buffers = lock(&runtime.buffers);
        buffers.retain(|weak| weak.strong_count() > 0);
        buffers.push(Arc::downgrade(&buffer));
        // 与 writer 的空表回收共用同一把锁：避免 writer 刚判空复位、
        // 新 buffer 又已经存在却不再被周期性排空.
        runtime.buffers_active.store(true, Ordering::Release);
    }
    // 唤醒 writer 进入周期性排空模式；空批次只作为通知，不增加 pending.
    let _ = runtime.tx.try_send(Msg::Batch(Vec::new()));
    PRODUCER_BUFFERS.with(|map| {
        let mut map = map.borrow_mut();
        // setup/shutdown/force 会让 runtime 反复创建销毁；
        // 限制每线程 map 大小.
        if map.len() >= 64 {
            map.retain(|_, buffer| buffer.runtime.strong_count() > 0);
        }
        map.insert(key, Arc::clone(&buffer));
    });
    LAST_BUFFER.with(|cell| *cell.borrow_mut() = Some((key, Arc::clone(&buffer))));
    buffer
}
