//! 运行时共享的原子计数器.
//!
//! `QueueBudget` 把记录数和字节数打包进一个 `AtomicU64`, `RateLimitState` 把秒窗口
//! 和计数打包; 两者都供 Rust runtime 与 Python runtime 共用.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

/// 字节字段在打包预算中的位数.
pub(crate) const QUEUE_BYTE_BITS: u32 = 44;
/// 字节字段掩码.
pub(crate) const QUEUE_BYTE_MASK: u64 = (1 << QUEUE_BYTE_BITS) - 1;
/// 打包预算能表示的最大记录数.
pub(crate) const MAX_PACKED_RECORDS: usize = (1 << (64 - QUEUE_BYTE_BITS)) - 1;
/// 打包预算能表示的最大字节数.
pub(crate) const MAX_PACKED_BYTES: usize = QUEUE_BYTE_MASK as usize;

/// 队列的记录数与字节预算.
///
/// 高 20 位记录数、低 44 位字节数; 一次 CAS 同时预留两个维度, 不会留下半预留.
pub(crate) struct QueueBudget {
    state: AtomicU64,
    peak_records: AtomicUsize,
    peak_bytes: AtomicUsize,
}

impl QueueBudget {
    /// 创建 0 预算.
    pub(crate) const fn new() -> Self {
        Self {
            state: AtomicU64::new(0),
            peak_records: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
        }
    }

    /// 尝试同时预留记录数与字节数.
    ///
    /// 参数：`records`/`bytes` 是本次预留量；
    /// `max_records`/`max_bytes` 是队列上限.
    /// 返回值：两个维度都还有余量时返回 `true`，否则 `false` 且不修改任何计数.
    /// 原因：记录数和字节数打包在同一个原子字里，一次 CAS 同时检查并预留；
    /// 分开预留会在失败回滚时留下短暂“半预留”，让并发生产者看到虚假满载.
    pub(crate) fn try_reserve(
        &self,
        records: usize,
        bytes: usize,
        max_records: usize,
        max_bytes: usize,
    ) -> bool {
        if records > max_records || bytes > max_bytes {
            return false;
        }
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            let current_records = (current >> QUEUE_BYTE_BITS) as usize;
            let current_bytes = (current & QUEUE_BYTE_MASK) as usize;
            if records > max_records.saturating_sub(current_records)
                || bytes > max_bytes.saturating_sub(current_bytes)
            {
                return false;
            }
            let next_records = current_records.saturating_add(records);
            let next_bytes = current_bytes.saturating_add(bytes);
            let next =
                ((next_records as u64) << QUEUE_BYTE_BITS) | (next_bytes as u64 & QUEUE_BYTE_MASK);
            // AcqRel：成功时把预留发布给消费者，失败时用 Acquire 重新读取最新值.
            match self.state.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // 峰值必须在预留成功时记录；只在 get() 里 fetch_max 会漏掉
                    // 记录在两次快照之间完成入队/出队的瞬时峰值.
                    self.peak_records.fetch_max(next_records, Ordering::Relaxed);
                    self.peak_bytes.fetch_max(next_bytes, Ordering::Relaxed);
                    break;
                }
                Err(actual) => current = actual,
            }
        }
        true
    }

    /// 归还记录数与字节数.
    ///
    /// 参数：`records`/`bytes` 是出队记录时归还的量.
    /// 原因：使用 `saturating_sub`，即使调用方重复释放也不会让计数字段下溢回绕成
    /// 巨大值，从而把队列永久判成满载.
    pub(crate) fn release(&self, records: usize, bytes: usize) {
        if records == 0 && bytes == 0 {
            return;
        }
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            let current_records = (current >> QUEUE_BYTE_BITS) as usize;
            let current_bytes = (current & QUEUE_BYTE_MASK) as usize;
            let next = (((current_records.saturating_sub(records)) as u64) << QUEUE_BYTE_BITS)
                | ((current_bytes.saturating_sub(bytes)) as u64 & QUEUE_BYTE_MASK);
            match self.state.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    /// 返回当前占用与观测到的峰值.
    ///
    /// 返回值：`(记录数, 字节数, 记录数峰值, 字节数峰值)`.
    /// 原因：峰值用 `fetch_max` 单调更新，健康快照读取不会把峰值“读小”.
    pub(crate) fn get(&self) -> (usize, usize, usize, usize) {
        let state = self.state.load(Ordering::Acquire);
        let records = (state >> QUEUE_BYTE_BITS) as usize;
        let bytes = (state & QUEUE_BYTE_MASK) as usize;
        let peak_records = self
            .peak_records
            .fetch_max(records, Ordering::Relaxed)
            .max(records);
        let peak_bytes = self
            .peak_bytes
            .fetch_max(bytes, Ordering::Relaxed)
            .max(bytes);
        (records, bytes, peak_records, peak_bytes)
    }
}

/// 固定秒窗口限流.
///
/// 高 32 位是单调窗口秒, 低 32 位是计数; 一次 CAS 完成换窗口与计数.
/// 窗口起点使用 `Instant`，系统墙钟回拨不会重置配额.
pub(crate) struct RateLimitState {
    max_per_second: u32,
    started: Instant,
    state: AtomicU64,
}

impl RateLimitState {
    /// 创建限流状态.
    ///
    /// 参数：`max_per_second` 是每秒允许的记录数；
    /// 0 表示拒绝所有记录（由配置层禁止）.
    pub(crate) fn new(max_per_second: u32) -> Self {
        Self {
            max_per_second,
            started: Instant::now(),
            state: AtomicU64::new(0),
        }
    }

    /// 返回每秒配额上限.
    ///
    /// 原因：背压路径需要按“单个窗口能容纳的条数”分段等待，
    /// 避免一次请求大于配额时永远无法被接受.
    pub(crate) fn max_per_second(&self) -> u32 {
        self.max_per_second
    }

    /// 尝试为 `count` 条记录获取本秒配额.
    ///
    /// 参数：`_now` 保留给共享调用方，窗口判断只使用 `started.elapsed()`；
    /// `count` 是本批记录数.
    /// 返回值：本秒仍有足够配额时返回 `true`.
    /// 原因：窗口与计数打包在同一个原子字里，跨秒切换只需一次 CAS；
    /// 即使多个生产者同时跨秒，也只有一个能把旧窗口替换成新窗口.
    pub(crate) fn allow_n(&self, _now: u64, count: usize) -> bool {
        self.allow_n_at_elapsed(self.started.elapsed().as_secs() as u32, count)
    }

    /// 按显式单调经过时间获取配额，供确定性测试使用.
    pub(crate) fn allow_n_at_elapsed(&self, now: u32, count: usize) -> bool {
        if count == 0 {
            return true;
        }
        let now = u64::from(now);
        let max = u64::from(self.max_per_second);
        let count = count as u64;
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            let window = current >> 32;
            let used = current & 0xffff_ffff;
            let (next_window, next_used) = if window == now {
                (window, used.saturating_add(count))
            } else {
                (now, count)
            };
            if next_used > max {
                return false;
            }
            match self.state.compare_exchange_weak(
                current,
                (next_window << 32) | next_used,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }
}

/// 当前墙钟秒.
///
/// 返回值：自 Unix epoch 起的秒数；
/// 系统时钟早于 epoch 时返回 0.
/// 原因：轮转调度需要绝对时间；限流使用独立的单调 `Instant` 窗口.
pub(crate) fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}
