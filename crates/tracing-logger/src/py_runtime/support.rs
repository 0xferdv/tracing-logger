//! 运行时的通用小工具：告警限频、级别映射、GIL 友好的等待与兜底输出.
//!
//! 这些条目不持有运行时状态，也不参与并发协议；单独成模块是为了让
//! `mod.rs` 只保留生命周期与投递主路径，读代码时能先看到骨架.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use pyo3::prelude::*;

use super::Record;

/// 告警类别；
/// 用于限频，避免同类故障刷屏.
#[derive(Clone, Copy)]
pub(super) enum WarnKind {
    /// handler 写入/刷新/关闭失败.
    Failure,
    /// 单次写入过慢.
    Slow,
    /// 没有可用 handler.
    Empty,
}

impl WarnKind {
    /// 返回该告警在限频时间戳数组中的下标.
    pub(super) fn index(self) -> usize {
        match self {
            Self::Failure => 0,
            Self::Slow => 1,
            Self::Empty => 2,
        }
    }
}

/// 等待 Flush/Add/Remove 控制消息 ack 的结果.
pub(super) enum ControlAck {
    /// writer 回了明确结果（成功或失败）.
    Ack(bool),
    /// writer 已退出：消息可能没被处理，调用方必须按失败处理，不能再等 deadline.
    WriterGone,
    /// deadline 内没有 ack.
    Timeout,
}

/// 同类告警的最小间隔.
/// 旧实现用一次性 AtomicBool，第一条 Failure 告警之后所有
/// 写/刷新/关闭失败都永久静默，运维只能看到计数器；
/// 改为限频后仍不刷屏，但故障会持续可见.
pub(super) const WARN_INTERVAL_MS: u64 = 60_000;

/// 返回单调递增的毫秒数，用于告警限频.
///
/// 返回值：自首次调用起至少 1 的毫秒计数；
/// 保证 0 可以作为“从未告警”的哨兵.
pub(super) fn warn_millis() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let start = START.get_or_init(Instant::now);
    (start.elapsed().as_millis() as u64).saturating_add(1)
}

/// 健康快照 `by_level` 的固定下标标签；
/// 最后一项 `OTHER` 汇总自定义级别.
pub const LEVEL_LABELS: [&str; 6] = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL", "OTHER"];

/// 把数值级别映射到 `LEVEL_LABELS` 的下标.
///
/// 参数：`level_no` 是标准库数值级别.
/// 返回值：标准级别的 0..4；
/// 自定义级别统一为 5（`OTHER`）.
pub(super) fn level_index(level_no: i32) -> usize {
    match level_no {
        10 => 0,
        20 => 1,
        30 => 2,
        40 => 3,
        50 => 4,
        _ => 5,
    }
}

/// 等待队列空间时释放 GIL.
///
/// 参数：`py` 是调用方已有的 GIL 句柄；`None` 表示调用线程可能持有 GIL
/// （例如线程退出时的 ThreadBuffer Drop），此时尝试临时 attach 再 detach.
/// 原因：writer 写 Python sink 需要 GIL；生产者持 GIL 睡眠会让双方互等.
pub(super) fn sleep_releasing_gil(py: Option<Python<'_>>, duration: Duration) {
    match py {
        Some(py) => py.detach(|| std::thread::sleep(duration)),
        None => {
            if Python::try_attach(|py| py.detach(|| std::thread::sleep(duration))).is_none() {
                std::thread::sleep(duration);
            }
        }
    }
}

/// 把记录写到进程 stderr；返回是否全部写入.
///
/// 使用 `writeln!` 而不是 `eprintln!`：后者吞掉 I/O 错误，投递账本就无法
/// 区分“兜底成功”和“真正丢失”.
pub(super) fn write_rust_stderr(records: &[Record]) -> bool {
    use std::io::Write;
    let mut stderr = std::io::stderr().lock();
    for record in records {
        if writeln!(stderr, "{}", record.text).is_err() {
            return false;
        }
    }
    stderr.flush().is_ok()
}

/// 判断记录级别是否落在 handler 的 `[min_level, max_level)` 区间.
///
/// 参数：`min_level`/`max_level` 是 handler 配置的可选边界；
/// `level` 是记录的数值级别.
/// 返回值：两个边界都满足时为 `true`；
/// 未配置的边界视为不限制.
pub(super) fn level_matches(min_level: Option<i32>, max_level: Option<i32>, level: i32) -> bool {
    if let Some(min) = min_level {
        if level < min {
            return false;
        }
    }
    if let Some(max) = max_level {
        if level >= max {
            return false;
        }
    }
    true
}

/// 读取 Python handler 的 `kind` 属性，供告警与健康快照使用.
///
/// 返回值：`kind` 字符串；属性缺失、非字符串或无法附加 GIL 时返回 `"unknown"`.
/// 原因：告警路径本身不能因为读取失败再抛异常.
pub(super) fn handler_kind(handler: &Py<PyAny>) -> String {
    Python::try_attach(|py| {
        handler
            .bind(py)
            .getattr("kind")
            .and_then(|kind| kind.extract::<String>())
            .unwrap_or_else(|_| "unknown".to_string())
    })
    .unwrap_or_else(|| "unknown".to_string())
}
