//! Python 绑定专用的 writer 运行时.
//!
//! 与纯 Rust 的 [`crate::runtime`] 分开的原因：
//! - Python handler 的 write/flush/close 需要 GIL；
//! - async 方法需要 `PendingRecord` 和进程级有界 executor 背压路径；
//!   在途任务满时等待槽位，不丢记录；
//! - 文件 handler 与 Python handler 可以分成两个独立 writer 组（isolation）；
//! - 需要处理 `fork` 后继承的锁/文件句柄.
//!
//! 并发约束：
//! - 生产者只格式化并入队，不直接碰文件/handler；
//! - 每个 writer 组只有一个线程消费自己的队列；
//! - native 文件 handler 不取 GIL，控制台/自定义 handler 在 writer 线程取 GIL；
//! - stop 先置 closed，再排空生产者缓冲，最后投 Stop；
//!   队列满时由 stop_requested 让 writer 在排空后自行收尾.
//! - handler 的 close 由 `handlers_closed` 保证只执行一次.

use std::cell::Cell;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, Receiver, RecvTimeoutError, Sender, TryRecvError, TrySendError};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};

use crate::budget::{now_secs, QueueBudget, RateLimitState, MAX_PACKED_BYTES, MAX_PACKED_RECORDS};
use crate::format::CompiledFormat;
use crate::runtime::MAX_RECORD_BYTES;
use crate::sink::FileSinkInner;

mod buffers;
mod gate;
mod support;
mod worker;

use buffers::{thread_buffer, thread_buffer_existing, ThreadBuffer};
pub(crate) use support::LEVEL_LABELS;
use support::{
    handler_kind, level_index, level_matches, sleep_releasing_gil, warn_millis, write_rust_stderr,
    ControlAck, WarnKind, WARN_INTERVAL_MS,
};

/// 单批最多记录条数.
///
/// 与核心 runtime 的 512 不同：Python 路径的批量缓冲可以提交更大批次，
/// writer 侧合并到 4096 条再写 sink，减少 channel/锁/系统调用次数；
/// 内存仍由 `BATCH_BYTES_MAX` 封顶.
const BATCH_MAX: usize = 4096;
/// 单批估算字节上限.
/// 与核心 runtime 一致：只限制条数会让 512 条大 traceback 同时驻留.
const BATCH_BYTES_MAX: usize = 4 * 1024 * 1024;
/// 单次 handler 写入超过该秒数时告警，提示 sink 会拖慢 writer.
const SLOW_SINK_SECONDS: f64 = 5.0;
/// 生产者线程退出时，队列恰好满可以短暂重试最后一批，而不是立即丢弃.
/// 重试有上限，writer 卡死也不能拖住线程退出.
const EXIT_FLUSH_WAIT: Duration = Duration::from_millis(1000);
/// 一条已格式化记录.
/// 队列只传 `String`，不传 Python 对象，writer 移动队列时不需要 GIL.
#[derive(Clone)]
pub struct Record {
    /// 数值级别；
    /// writer 按它做 handler 级别过滤.
    pub levelno: i32,
    /// 已渲染的最终文本.
    pub text: String,
    /// handler 过滤器所需的原始记录上下文；
    /// 没有 handler 过滤器时为 `None`，热路径不保留任何 Python 对象.
    pub filter: Option<Arc<FilterContext>>,
}

impl Record {
    /// 构造一条不带 handler 过滤器上下文的记录.
    pub fn plain(level_no: i32, text: String) -> Self {
        Self {
            levelno: level_no,
            text,
            filter: None,
        }
    }
}

/// 为某个 writer 组复制记录；无过滤器的组不保留 Python 上下文.
fn clone_record_for_worker(py: Python<'_>, record: &Record, needs_filter: bool) -> Record {
    Record {
        levelno: record.levelno,
        text: record.text.clone(),
        filter: if needs_filter {
            record
                .filter
                .as_ref()
                .map(|context| Arc::new(context.clone_for_lane(py)))
        } else {
            None
        },
    }
}

/// handler 过滤器重渲染所需的原始输入.
///
/// 过滤器可以修改 `msg`/`args`/`exc_info`/`stack_info`/`extra`；
/// 写线程据此重新生成该 handler 的文本，同时保留调用时采样的时间戳与 caller.
pub struct FilterRender {
    /// 首次渲染时采样的纳秒时间戳.
    pub created_ns: u128,
    /// 调用点信息.
    pub caller: crate::format::CallerInfo,
    /// 异常是否包含栈帧.
    pub include_traceback: bool,
    /// 是否输出 JSON Lines.
    pub json: bool,
    /// logger 名稳定哈希，供前缀缓存命中.
    pub logger_hash: u64,
    /// 调用时传入的 extra 字典副本.
    pub extra: Option<Py<PyDict>>,
    /// 调用时预格式化的 stack_info.
    pub stack_info: Option<String>,
}

/// 延迟构造 `LogRecord` 所需的原始调用参数.
///
/// 生产者只保存这些引用（不做 Python 对象构造），真正有过滤器的 handler
/// 在写线程里第一次需要时才构造 `LogRecord`：
/// 没挂过滤器的 handler 不为过滤付成本，也让“过滤器可以提高 levelno
/// 从而进入更高阈值 handler”的 stdlib 语义继续成立.
pub struct FilterSource {
    /// 调用时的原始级别；`LogRecord` 构造后由过滤器自行修改.
    pub levelno: i32,
    /// 用户可见的 logger 名；writer 组名可能带 `#filtered` 等 lane 后缀，
    /// 不能拿来构造 `LogRecord.name`.
    pub logger_name: String,
    /// 原始消息模板.
    pub msg: Py<PyAny>,
    /// 原始模板参数.
    pub args: Py<PyTuple>,
    /// 调用方显式传入/自动捕获的异常.
    pub exc_info: Option<Py<PyAny>>,
    /// 调用时预格式化的 stack_info.
    pub stack_info: Option<String>,
    /// 调用时传入的 extra 副本.
    pub extra: Option<Py<PyDict>>,
    /// 调用点信息.
    pub caller: crate::format::CallerInfo,
}

/// handler 过滤器共享的原始输入与惰性 `LogRecord`.
pub struct FilterContext {
    /// 构造时已包含原始 msg/args/extra/caller/异常信息.
    pub source: FilterSource,
    /// 首次需要过滤时才构造的 `LogRecord`；同一批次的所有 handler 共享它，
    /// 与旧行为一致（前一个 handler 的过滤器修改对后续 handler 可见）.
    record: Mutex<Option<Py<PyAny>>>,
    /// 重渲染需要的固定字段.
    pub render: FilterRender,
    /// 构造方估算的 Python 上下文常驻字节数；
    /// 队列预算用它替代固定估值，避免启用过滤器后严重低估.
    pub estimated_bytes: usize,
}

impl FilterContext {
    /// 组装惰性过滤器上下文.
    pub fn new(source: FilterSource, render: FilterRender, estimated_bytes: usize) -> Self {
        Self {
            source,
            record: Mutex::new(None),
            render,
            estimated_bytes,
        }
    }

    /// 取本记录的 `LogRecord`；首次调用时构造并缓存.
    ///
    /// 参数：`py` 是当前解释器.
    /// 返回值：共享的 `LogRecord` 引用.
    /// 错误：构造 `LogRecord` 的 Python 调用失败.
    /// 原因：构造失败时调用方应退回原始文本（不丢记录），
    /// 因而这里把错误交回而不是 panic.
    pub fn log_record(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let mut slot = self
            .record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(record) = slot.as_ref() {
            return Ok(record.clone_ref(py));
        }
        let source = &self.source;
        let built = crate::logger::build_filter_log_record(
            py,
            &source.logger_name,
            source.levelno,
            source.msg.bind(py),
            source.args.bind(py),
            &source.caller,
            source.exc_info.as_ref(),
            source.stack_info.as_deref(),
            source.extra.as_ref().map(|dict| dict.bind(py)),
        )?
        .unbind();
        *slot = Some(built.clone_ref(py));
        Ok(built)
    }

    /// 为另一个 lane 建一份独立 `LogRecord` 浅拷贝.
    ///
    /// 原因：同一条记录会同时投递到 main/side/filtered；多个 writer 线程的过滤器
    /// 若共享同一个 `LogRecord`，属性写入会按线程调度互相覆盖. 尚未构造时只复制
    /// 原始参数，由各 lane 在需要时自行构造.
    fn clone_for_lane(&self, py: Python<'_>) -> Self {
        let record = {
            let slot = self
                .record
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.as_ref().map(|record| {
                py.import("copy")
                    .and_then(|module| module.call_method1("copy", (record.bind(py),)))
                    .map(Bound::unbind)
                    .unwrap_or_else(|_| record.clone_ref(py))
            })
        };
        let source = &self.source;
        Self {
            source: FilterSource {
                levelno: source.levelno,
                logger_name: source.logger_name.clone(),
                msg: source.msg.clone_ref(py),
                args: source.args.clone_ref(py),
                exc_info: source.exc_info.as_ref().map(|exc| exc.clone_ref(py)),
                stack_info: source.stack_info.clone(),
                extra: source.extra.as_ref().map(|dict| dict.clone_ref(py)),
                caller: source.caller.clone(),
            },
            record: Mutex::new(record),
            render: FilterRender {
                created_ns: self.render.created_ns,
                caller: self.render.caller.clone(),
                include_traceback: self.render.include_traceback,
                json: self.render.json,
                logger_hash: self.render.logger_hash,
                extra: self.render.extra.as_ref().map(|dict| dict.clone_ref(py)),
                stack_info: self.render.stack_info.clone(),
            },
            estimated_bytes: self.estimated_bytes,
        }
    }
}

/// 估算一条记录在批量中的内存成本：结构体 + 正文.
/// 正文是主要变量.
/// handler 过滤器上下文会额外保留 `LogRecord`/msg/args/extra，按正文再计一份并加固定开销，
/// 避免启用过滤器后队列字节预算严重低估常驻内存.
#[inline]
fn record_cost(record: &Record) -> usize {
    let base = std::mem::size_of::<Record>().saturating_add(record.text.len());
    match record.filter.as_ref() {
        Some(context) => base.saturating_add(context.estimated_bytes),
        None => base,
    }
}

/// 估算一整批记录的预算成本，饱和加法避免超大输入回绕.
fn batch_cost(records: &[Record]) -> usize {
    records.iter().fold(0usize, |sum, record| {
        sum.saturating_add(record_cost(record))
    })
}

/// writer 队列消息.
enum Msg {
    /// 单条已格式化记录.
    Record(Record),
    /// 生产者批量入队；
    /// 一次 channel 操作携带多条记录.
    Batch(Vec<Record>),
    /// flush 屏障：writer 写完此前记录后 flush handler 并回 ack.
    Flush(Sender<bool>),
    /// 运行期挂载 handler：writer 应用后回 ack.
    AddHandler(Py<PyAny>, Sender<bool>),
    /// 运行期摘除 handler：writer 应用后回 ack.
    RemoveHandler(Py<PyAny>, Sender<bool>),
    /// 关停哨兵；
    /// writer 排空并 close handler 后退出.
    Stop,
}

/// 文件 handler 的原生句柄；
/// 命中时不取 GIL.
pub struct NativeFile {
    /// 与 Python `FileSinkCore` 共享的文件 sink 状态.
    pub inner: Arc<Mutex<FileSinkInner>>,
    /// 级别下界（含）.
    pub min_level: Option<i32>,
    /// 级别上界（不含）.
    pub max_level: Option<i32>,
}

/// Python handler 的级别匹配快路径.
///
/// 自定义 `Sink.matches` 是 Python 方法，writer 每处理一条记录调用一次会在
/// 百万级吞吐下成为瓶颈；声明 `matches_all_levels = True` 的 sink 跳过该调用.
#[derive(Clone, Copy, Debug)]
enum NativeMatch {
    /// 接受所有级别.
    All,
}

/// writer 持有的 handler 快照.
///
/// `native` 非空或 `null` 为真时走 Rust 路径，不取 GIL；
/// 否则缓存 Python 的 matches/write_many/
/// flush/close/discard 方法，避免每批重复 getattr.`py`/`sink` 保留 Python 对象引用，
/// 保证运行期增删 handler 时对象不会被提前回收.
pub struct HandlerState {
    /// handler 名称；
    /// 健康快照与统计标签.
    pub name: String,
    /// handler 类型名（如 `FileSink`/`ConsoleSink`）.
    pub kind: String,
    /// Python `Handler` 对象本身.
    pub py: Py<PyAny>,
    /// 底层 sink 对象.
    pub sink: Py<PyAny>,
    /// 原生文件 sink 句柄；
    /// `None` 表示走 Python 调用路径.
    pub native: Option<NativeFile>,
    /// 原生空落点：只计数，不取 GIL.
    null: bool,
    /// 级别匹配快路径；`None` 时调用 Python `matches`.
    native_match: Option<NativeMatch>,
    /// 成功写入的记录条数.
    pub writes: AtomicU64,
    /// 写入失败次数（按批次计）.
    pub write_errors: AtomicU64,
    /// 刷新失败次数.
    pub flush_errors: AtomicU64,
    /// 关闭失败次数.
    pub close_errors: AtomicU64,
    /// 缓存的 Python `matches`；
    /// 原生路径或快路径不缓存.
    matches: Option<Py<PyAny>>,
    /// 缓存的 Python `write_many`；
    /// 原生路径不缓存.
    write_many: Option<Py<PyAny>>,
    /// 可选的 Python `write_block(level_no, block)`；
    /// 存在时同一级别的批次合并成一个多行字符串，避免每行创建一个 Python str.
    write_block: Option<Py<PyAny>>,
    /// 缓存的 Python `flush`.
    flush: Py<PyAny>,
    /// 缓存的 Python `close`.
    close: Py<PyAny>,
    /// 缓存的 Python `discard_after_fork`.
    discard: Py<PyAny>,
    /// 缓存的标准库过滤器；写入线程在每批开始时读一次快照.
    ///
    /// 用 `RwLock` 而不是挂载期不可变列表：handler 挂载后 `addFilter`/`removeFilter`
    /// 仍需立即生效，写锁只发生在配置变更时，写批次热路径只取读锁.
    filters: RwLock<Vec<Py<PyAny>>>,
    /// 过滤器数量；供 writer 无锁判断是否需要取 GIL，避免每批都抢读锁.
    filter_count: AtomicUsize,
}

impl HandlerState {
    /// 是否走 Rust 原生路径（文件或空落点）；这类 handler 不需要 GIL.
    pub(crate) fn is_native(&self) -> bool {
        self.native.is_some() || self.null
    }

    /// 是否是只计数的空落点.
    pub(crate) fn is_null(&self) -> bool {
        self.null
    }

    /// 该 handler 是否需要在写入前应用 Python 过滤器.
    pub(crate) fn has_filters(&self) -> bool {
        self.filter_count.load(Ordering::Acquire) > 0
    }

    /// 复制当前过滤器列表；调用者持有 GIL 时才能 `clone_ref`.
    pub(crate) fn filter_snapshot(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        let filters = self
            .filters
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        filters.iter().map(|item| item.clone_ref(py)).collect()
    }

    /// 用 Python 侧最新过滤器列表替换快照.
    ///
    /// 返回值：`(替换前是否有过滤器, 旧过滤器列表)`.
    /// 原因：旧列表在释放时可能触发用户对象的 `__del__`；必须由调用方在锁外 drop，
    /// 否则 `__del__` 回调日志 API 会与 handlers 锁/RwLock 形成自锁.
    pub(crate) fn refresh_filters(&self, filters: Vec<Py<PyAny>>) -> (bool, Vec<Py<PyAny>>) {
        let had = self.filter_count.load(Ordering::Acquire) > 0;
        let count = filters.len();
        let previous = {
            let mut current = self
                .filters
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::replace(&mut *current, filters)
        };
        self.filter_count.store(count, Ordering::Release);
        (had, previous)
    }

    /// 从 Python `Handler` 对象构造 writer 侧快照.
    ///
    /// 参数：`py` 是解释器句柄；
    /// `handler` 是
    /// `tracing_logger.protocol.Handler` 实例.
    /// 返回值：缓存了 sink 方法、统计计数器与原生句柄的 `HandlerState`.
    /// 错误：handler 缺少 `name`/`sink`/`flush`/`close` 等方法时返回 Python 异常.
    /// 原因：把 `getattr` 移到挂载期，写批次热路径只做调用；
    /// 原生文件 sink 额外提取
    /// `Arc`，让 writer 不取 GIL.
    pub fn from_py(_py: Python<'_>, handler: &Bound<'_, PyAny>) -> PyResult<Self> {
        let name: String = handler.getattr("name")?.extract()?;
        let kind = handler
            .getattr("kind")
            .and_then(|value| value.extract::<String>())
            .unwrap_or_else(|_| "unknown".to_string());
        let sink = handler.getattr("sink")?;
        // Handler 的 filters 是纯 Python 元组；挂载时取首个快照，之后由
        // addFilter/removeFilter 主动刷新，写入线程不再反复 getattr.
        let filters: Vec<Py<PyAny>> = handler
            .getattr("filters")
            .ok()
            .and_then(|value| value.extract::<Vec<Py<PyAny>>>().ok())
            .unwrap_or_default();
        let filter_count = filters.len();
        let null = sink.cast::<crate::py_sink::NullSink>().is_ok();
        let native = if null {
            None
        } else if let Ok(core) = sink.cast::<crate::py_sink::FileSinkCore>() {
            // 调用方直接把裸 `FileSinkCore` 放进 sinks 时没有 `_native` 包装属性；
            // 仍然走原生写入路径，而不是每批取 GIL、逐条调用 Python matches.
            let borrowed = core.borrow();
            let (min_level, max_level) = borrowed.level_bounds();
            Some(NativeFile {
                inner: borrowed.arc(),
                min_level,
                max_level,
            })
        } else {
            match sink.getattr("_native") {
                Ok(core) => match core.cast::<crate::py_sink::FileSinkCore>() {
                    Ok(native) => {
                        let borrowed = native.borrow();
                        let (min_level, max_level) = borrowed.level_bounds();
                        Some(NativeFile {
                            inner: borrowed.arc(),
                            min_level,
                            max_level,
                        })
                    }
                    Err(_) => None,
                },
                Err(_) => None,
            }
        };
        // 声明接受全部级别时跳过逐条 Python matches；内置 ConsoleSink 与
        // NullSink 都走这里，自定义 sink 可设置同名类属性.
        let all_levels = !null
            && native.is_none()
            && sink
                .getattr("matches_all_levels")
                .or_else(|_| handler.getattr("matches_all_levels"))
                .ok()
                .and_then(|value| value.is_truthy().ok())
                .unwrap_or(false);
        let native_match = all_levels.then_some(NativeMatch::All);
        let matches = if native_match.is_some() || null || native.is_some() {
            None
        } else {
            Some(handler.getattr("matches")?.unbind())
        };
        let write_many = if null || native.is_some() {
            None
        } else {
            Some(handler.getattr("write_many")?.unbind())
        };
        let write_block = if null || native.is_some() {
            None
        } else {
            sink.getattr("write_block").ok().map(|value| value.unbind())
        };
        Ok(Self {
            name,
            kind,
            py: handler.clone().unbind(),
            sink: sink.unbind(),
            native,
            null,
            native_match,
            writes: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            flush_errors: AtomicU64::new(0),
            close_errors: AtomicU64::new(0),
            matches,
            write_many,
            write_block,
            flush: handler.getattr("flush")?.unbind(),
            close: handler.getattr("close")?.unbind(),
            discard: handler.getattr("discard_after_fork")?.unbind(),
            filters: RwLock::new(filters),
            filter_count: AtomicUsize::new(filter_count),
        })
    }
}

/// 判断动态添加的 sink 是否应走原生 writer 分组.
///
/// 必须覆盖裸 `FileSinkCore`/`NullSink` 以及 `FileSink._native` 包装；
/// 只看 `_native` 属性会把裸核心误判成 Python handler，破坏 isolation.
fn sink_is_native(sink: &Bound<'_, PyAny>) -> bool {
    if sink.cast::<crate::py_sink::FileSinkCore>().is_ok()
        || sink.cast::<crate::py_sink::NullSink>().is_ok()
    {
        return true;
    }
    match sink.getattr("_native") {
        Ok(core) => core.cast::<crate::py_sink::FileSinkCore>().is_ok(),
        Err(_) => false,
    }
}

/// 单个 handler 处理一批记录的结果（用于汇总整批的写入、失败与命中状态）.
#[derive(Clone, Copy, Default)]
struct HandlerOutcome {
    /// 是否至少有一条记录成功写入.
    wrote: bool,
    /// 是否发生失败（返回错误或 panic）.
    failed: bool,
    /// 是否有记录命中该 handler 的级别过滤.
    matched: bool,
}

/// 读取 Python fallback 批写异常携带的完整记录成功前缀长度.
///
/// 参数：`py` 是解释器；`error` 是 sink 抛出的异常.
/// 返回值：`successful_writes` 属性；缺失或非法时按 0 处理.
/// 原因：部分成功后若仍把整批写 stderr，会重复已经落盘的记录.
fn partial_write_count(py: Python<'_>, error: &PyErr) -> usize {
    error
        .value(py)
        .getattr("successful_writes")
        .and_then(|value| value.extract::<usize>())
        .unwrap_or(0)
}

thread_local! {
    /// 当前线程正在执行的 writer runtime id（如果有）.
    ///
    /// 用 TLS 做重入检查是无锁且 fork 安全的：fork 子进程只继承调用 fork 的线程，其 TLS
    /// 不会是父进程 writer 的 id，也不会继承一把永远不释放的 Mutex.
    static WRITER_RUNTIME: Cell<Option<u64>> = const { Cell::new(None) };
}

/// 当前线程是否是任意 logger 的 writer.
///
/// 注册表操作（setup_logging/get_logger/flush/shutdown）在拿生命周期锁之前拒绝
/// writer 调用，否则 sink 调这些操作会等自己关停.
#[pyfunction]
pub fn is_writer_thread() -> bool {
    WRITER_RUNTIME.with(|cell| cell.get().is_some())
}

/// fork 子进程清除继承的 writer 线程身份.
///
/// 若 fork 恰好由 writer 线程发起，TLS 会继承父进程的 runtime id；
/// 不清除会让子进程永远被误判为写线程重入，无法重建 logger 或执行关停.
pub fn reset_writer_thread_after_fork() {
    WRITER_RUNTIME.with(|cell| cell.set(None));
}

/// 运行时 id 分配器；
/// 只增不减，用 id 区分不同 runtime 的线程本地缓冲.
static NEXT_RUNTIME_ID: AtomicU64 = AtomicU64::new(1);

/// 一个 writer 组：独立队列、writer 线程、handler 表和计数.
///
/// isolation 模式下文件组和 Python 组各有一个 RuntimeInner；
/// filtered lane 承载初始带过滤器的 handler，普通 lane 不保留 Python 上下文.
pub struct RuntimeInner {
    pub name: String,
    tx: Sender<Msg>,
    rx: Receiver<Msg>,
    pub queue_size: usize,
    pub max_queued_bytes: usize,
    budget: Arc<QueueBudget>,
    pub shutdown_timeout: f64,
    closed: AtomicBool,
    /// 已进入生产者临界区的线程数; stop 等它归零后才投 Stop.
    active_producers: AtomicUsize,
    /// writer 已决定进入最终排空；此后任何新发送都必须走 stderr 兜底，
    /// 否则会落在最终排空之后而无人消费.
    sends_closed: AtomicBool,
    /// 正在执行 channel 发送的生产者数；writer 关闭发送后等它归零再排空.
    active_senders: AtomicUsize,
    stop_requested: AtomicBool,
    /// fork 子进程里继承的 runtime：所有公开操作在取任何锁之前直接返回惰性结果.
    /// 父进程 fork 的瞬间可能由别的线程持有 stop_lock/handler_io/handlers 等 Mutex，
    /// 子进程里这些锁永远不会释放；
    /// 仅靠 try_lock 只覆盖了部分字段.
    discarded: AtomicBool,
    worker_done: AtomicBool,
    pending: AtomicUsize,
    in_flight: AtomicUsize,
    restarts: AtomicUsize,
    write_failures: AtomicUsize,
    flush_failures: AtomicUsize,
    close_failures: AtomicUsize,
    handlers: Mutex<Arc<Vec<Arc<HandlerState>>>>,
    /// 当前带过滤器的 handler 数量；生产者据此跳过无谓的 GIL 附加路径.
    handler_filter_count: AtomicUsize,
    active: AtomicBool,
    handler_io: Mutex<()>,
    /// `close_handlers` 会由 writer 排空路径和 stop 路径各调用一次，必须幂等，
    /// 避免 `close()` 不可重入的自定义 sink 在正常关停时被关闭两次.
    handlers_closed: AtomicBool,
    /// 第一次 close_handlers 的结果；
    /// 重复调用必须返回同一结论.
    handlers_close_ok: AtomicBool,
    /// 关停收尾（flush + close）的最终结果；
    /// `stop()` 如实返回它，而不是只要
    /// worker_done 就报告成功.
    shutdown_ok: AtomicBool,
    stop_lock: Mutex<()>,
    stopped: AtomicBool,
    stop_issued: AtomicBool,
    timeout_counted: AtomicBool,
    emitted: [AtomicU64; 6],
    /// 成功写入 stderr 兜底的记录数.
    fallback_writes: AtomicU64,
    /// 进入本组 writer 的记录数：成功入队，或被直接送去 stderr 兜底.
    /// 与 delivered + fallback_writes + lost + filtered 构成投递账本.
    accepted: AtomicU64,
    /// 至少一个 handler 成功写出的记录数（部分 handler 失败仍算已投递）.
    delivered: AtomicU64,
    /// 被 handler 过滤器/级别区间排除、且没有触发兜底的记录数.
    filtered: AtomicU64,
    /// 连 stderr 兜底都失败的记录数（真正丢失）.
    lost: AtomicU64,
    /// 部分落点失败的批次数；至少一个落点成功，但并非所有目标都写成功.
    sink_partial_failures: AtomicU64,
    /// 异步记录在 await 前被 close()/GC 丢弃的次数；这是主动取消，不是故障.
    async_cancelled: AtomicU64,
    batching: bool,
    batch_size: usize,
    batch_interval: Duration,
    /// 是否有线程创建过生产者缓冲；用于 writer 在未配置 batching 时也按时间排空
    /// `log.info(log_batch=True)` 创建的缓冲.
    buffers_active: AtomicBool,
    buffers: Mutex<Vec<Weak<ThreadBuffer>>>,
    runtime_id: u64,
    /// 每类告警上次发出的时刻（进程启动后的毫秒），0 表示从未发出.
    warn_last: [AtomicU64; 3],
    worker_restarts: usize,
    join: Mutex<Option<JoinHandle<()>>>,
    pub format: Arc<CompiledFormat>,
    pub date_fmt: String,
}

/// 获取内部互斥锁；
/// 锁中毒时继续使用内部值.
///
/// 原因：这些锁只保护运行时状态；
/// 持锁线程 panic 后状态通常仍可安全使用，
/// 直接失败会让一次 panic 演变成整个 logger 永久不可用.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 在**持有 GIL** 的 Python 线程里获取可能被 `Python::detach` 持有者占用的 Rust 锁.
///
/// `std::sync::Mutex::lock` 在等待时不会释放 GIL.
/// 若持锁线程正在 `py.detach(...)`
/// 里等待 writer/ack，它之后必须重新拿 GIL；
/// 而等待者正持着 GIL 阻塞在 Mutex 上，
/// 双方互等，整个解释器死锁.
/// 这里用 try_lock + 释放 GIL 的方式等待，并在 deadline
/// 到点后返回错误：锁被挂死的 sink/继承自 fork 的线程持有时，不能永久自旋.
fn lock_unblocked<'a, T>(
    py: Python<'_>,
    mutex: &'a Mutex<T>,
    deadline: Instant,
) -> PyResult<MutexGuard<'a, T>> {
    loop {
        match mutex.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Err(PyRuntimeError::new_err(
                        "timed out waiting for the logger runtime lock; a sink may be blocking flush/stop, or the runtime was inherited across fork",
                    ));
                }
                py.detach(|| std::thread::sleep(Duration::from_micros(100)));
            }
        }
    }
}

/// 把用户传入的 timeout 转成 deadline.
///
/// `Duration::from_secs_f64` 对 inf/超大值会 panic；
/// `Instant + Duration` 也会溢出.
/// 这些值来自 Python/公开 API，必须返回 ValueError 而不是把进程打崩.
fn timeout_deadline(limit: f64) -> PyResult<Instant> {
    if limit.is_nan() || limit.is_infinite() {
        return Err(PyValueError::new_err("timeout must be a finite number"));
    }
    let duration = Duration::try_from_secs_f64(limit.max(0.0))
        .map_err(|_| PyValueError::new_err(format!("timeout is too large: {limit}")))?;
    Instant::now()
        .checked_add(duration)
        .ok_or_else(|| PyValueError::new_err(format!("timeout is too large: {limit}")))
}

/// 同一 logger 的一个或多个 writer 组共享的配置.
struct RuntimeOptions {
    queue_size: usize,
    max_queued_bytes: usize,
    budget: Arc<QueueBudget>,
    rate_limit: Option<Arc<RateLimitState>>,
    shutdown_timeout: f64,
    worker_restarts: usize,
    batching: bool,
    batch_size: usize,
    batch_interval: Duration,
    format: Arc<CompiledFormat>,
    date_fmt: String,
}

impl RuntimeInner {
    /// 创建一个 writer 组.
    ///
    /// isolation 模式下 runtime 有两个组：文件组和 Python 组；
    /// 每个组有自己的有界队列、
    /// pending 计数和 writer 线程.`states` 为空时仍创建线程（active=false），这样运行期
    /// 动态 add_handler 不用重建 writer.
    fn spawn(
        name: String,
        states: Vec<Arc<HandlerState>>,
        options: &RuntimeOptions,
    ) -> PyResult<Arc<Self>> {
        let active = !states.is_empty();
        let filtered_handlers = states.iter().filter(|state| state.has_filters()).count();
        let (tx, rx) = bounded::<Msg>(options.queue_size);
        let inner = Arc::new(Self {
            name: name.clone(),
            tx,
            rx,
            queue_size: options.queue_size,
            max_queued_bytes: options.max_queued_bytes,
            budget: Arc::clone(&options.budget),
            shutdown_timeout: options.shutdown_timeout,
            closed: AtomicBool::new(false),
            active_producers: AtomicUsize::new(0),
            sends_closed: AtomicBool::new(false),
            active_senders: AtomicUsize::new(0),
            stop_requested: AtomicBool::new(false),
            discarded: AtomicBool::new(false),
            worker_done: AtomicBool::new(false),
            pending: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            restarts: AtomicUsize::new(0),
            write_failures: AtomicUsize::new(0),
            flush_failures: AtomicUsize::new(0),
            close_failures: AtomicUsize::new(0),
            handlers: Mutex::new(Arc::new(states)),
            handler_filter_count: AtomicUsize::new(filtered_handlers),
            active: AtomicBool::new(active),
            handler_io: Mutex::new(()),
            handlers_closed: AtomicBool::new(false),
            handlers_close_ok: AtomicBool::new(true),
            shutdown_ok: AtomicBool::new(true),
            stop_lock: Mutex::new(()),
            stopped: AtomicBool::new(false),
            stop_issued: AtomicBool::new(false),
            timeout_counted: AtomicBool::new(false),
            emitted: std::array::from_fn(|_| AtomicU64::new(0)),
            fallback_writes: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            filtered: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            sink_partial_failures: AtomicU64::new(0),
            async_cancelled: AtomicU64::new(0),
            batching: options.batching,
            batch_size: options.batch_size,
            batch_interval: options.batch_interval,
            buffers_active: AtomicBool::new(false),
            buffers: Mutex::new(Vec::new()),
            runtime_id: NEXT_RUNTIME_ID.fetch_add(1, Ordering::Relaxed),
            warn_last: std::array::from_fn(|_| AtomicU64::new(0)),
            worker_restarts: options.worker_restarts,
            join: Mutex::new(None),
            format: Arc::clone(&options.format),
            date_fmt: options.date_fmt.clone(),
        });
        let worker_inner = Arc::clone(&inner);
        let thread_name = format!("tracing-logger-{name}");
        let handle = std::thread::Builder::new()
            .name(thread_name)
            .stack_size(1 << 20)
            .spawn(move || worker_inner.run())
            .map_err(|error| {
                PyRuntimeError::new_err(format!("failed to start the log writer thread: {error}"))
            })?;
        *lock(&inner.join) = Some(handle);
        Ok(inner)
    }
}

impl RuntimeInner {
    /// 按级别累计成功入队数，并计入投递账本的 accepted.
    fn record_emitted(&self, level_no: i32) {
        self.emitted[level_index(level_no)].fetch_add(1, Ordering::Relaxed);
        self.accepted.fetch_add(1, Ordering::Relaxed);
    }

    /// 是否启用生产者批处理（配置开启或已出现 `log_batch=True` 的线程缓冲）.
    pub fn is_batching(&self) -> bool {
        self.batching || self.buffers_active.load(Ordering::Acquire)
    }

    /// health/metrics 使用的按级别入队计数.
    pub fn emitted_counts(&self) -> [u64; 6] {
        let mut emitted = [0u64; 6];
        for (index, value) in emitted.iter_mut().enumerate() {
            *value = self.emitted[index].load(Ordering::Relaxed);
        }
        emitted
    }

    /// 当前停留在生产者线程本地 batch buffer 中的记录数.
    pub fn buffered_records(&self) -> usize {
        if self.discarded.load(Ordering::Acquire)
            || (!self.batching && !self.buffers_active.load(Ordering::Acquire))
        {
            return 0;
        }
        let buffers = lock(&self.buffers);
        let mut total = 0usize;
        for weak in buffers.iter() {
            if let Some(buffer) = weak.upgrade() {
                total = total.saturating_add(buffer.len());
            }
        }
        total
    }

    /// 当前 handler 表的共享快照；
    /// writer 通过 `ArcSwap` 发布新表.
    ///
    /// fork 子进程里 handlers 锁可能被父进程线程持有，返回空快照而不取锁.
    pub fn handlers_snapshot(&self) -> Arc<Vec<Arc<HandlerState>>> {
        if self.discarded.load(Ordering::Acquire) {
            // fork 子进程：handlers 锁可能被父进程线程持有；
            // 返回空快照，不取锁.
            return Arc::new(Vec::new());
        }
        Arc::clone(&lock(&self.handlers))
    }

    /// writer 当前是否处于活动状态.
    pub fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// 是否仍接受新记录：未 fork 丢弃、未关停、未请求 stop 且 writer 存活.
    pub fn accepting(&self) -> bool {
        !self.discarded.load(Ordering::Acquire)
            && !self.closed.load(Ordering::Acquire)
            && !self.stop_requested.load(Ordering::Acquire)
            && self.alive()
    }

    /// 是否已被 fork 子进程标记为丢弃.
    pub fn discarded(&self) -> bool {
        self.discarded.load(Ordering::Acquire)
    }

    /// 队列待处理消息数.
    pub fn pending(&self) -> usize {
        self.pending.load(Ordering::Relaxed)
    }

    /// writer 是否仍存活；
    /// 收尾完成后才置 false.
    pub fn alive(&self) -> bool {
        !self.worker_done.load(Ordering::Acquire)
    }

    /// 异步请求 writer 收尾，不等待、不取 GIL.
    ///
    /// 用于 `RuntimeHandle::drop`：Python 对象被回收时若没显式 stop，不能让 writer 因为
    /// `RuntimeInner` 自己持有 Sender 而永远阻塞在 recv.
    /// 这里置 closed/stop_requested，
    /// 并尽量投一条 Stop 唤醒；
    /// 队列满时 writer 会在排空后自行收尾.
    pub fn request_stop(&self) {
        if self.discarded.load(Ordering::Acquire)
            || self.stopped.load(Ordering::Acquire)
            || self.worker_done.load(Ordering::Acquire)
        {
            return;
        }
        self.closed.store(true, Ordering::SeqCst);
        self.stop_requested.store(true, Ordering::Release);
        // 最后一次尝试把生产者线程 buffer 入队；
        // 队列满时放回，writer 会继续排空.
        let _ = self.flush_all_buffers(true);
        let _ = self.tx.try_send(Msg::Stop);
    }

    /// writer 异常退出后的累计重启次数.
    pub fn restarts(&self) -> usize {
        self.restarts.load(Ordering::Relaxed)
    }

    /// handler 写入失败次数（按批次计）.
    pub fn write_failures(&self) -> usize {
        self.write_failures.load(Ordering::Relaxed)
    }

    /// handler 刷新失败次数.
    pub fn flush_failures(&self) -> usize {
        self.flush_failures.load(Ordering::Relaxed)
    }

    /// 成功写入 stderr 兜底的记录数.
    pub fn fallback_writes(&self) -> u64 {
        self.fallback_writes.load(Ordering::Relaxed)
    }

    /// 进入本组 writer 的记录数（入队成功或直接兜底）.
    pub fn accepted(&self) -> u64 {
        self.accepted.load(Ordering::Relaxed)
    }

    /// 至少一个 handler 成功写出的记录数.
    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    /// 被 handler 过滤器/级别区间排除、且没有触发兜底的记录数.
    pub fn filtered(&self) -> u64 {
        self.filtered.load(Ordering::Relaxed)
    }

    /// 连 stderr 兜底都失败的记录数（真正丢失）.
    pub fn lost(&self) -> u64 {
        self.lost.load(Ordering::Relaxed)
    }

    /// 部分落点失败的批次数.
    pub fn sink_partial_failures(&self) -> u64 {
        self.sink_partial_failures.load(Ordering::Relaxed)
    }

    /// 记录一条在 await 前被取消的异步记录.
    pub fn note_async_cancelled(&self) {
        self.async_cancelled.fetch_add(1, Ordering::Relaxed);
    }

    /// 在 await 前被取消的异步记录数.
    pub fn async_cancelled(&self) -> u64 {
        self.async_cancelled.load(Ordering::Relaxed)
    }

    /// handler 关闭失败次数.
    pub fn close_failures(&self) -> usize {
        self.close_failures.load(Ordering::Relaxed)
    }

    /// 队列当前是否已满；
    /// 生产者会阻塞等待空位.
    pub fn would_block(&self) -> bool {
        self.pending() >= self.queue_size
    }

    /// 返回 `(记录数, 字节数, 记录峰值, 字节峰值)` 的队列预算快照.
    pub fn queue_budget(&self) -> (usize, usize, usize, usize) {
        self.budget.get()
    }

    /// 预留队列字节预算；
    /// `queue_size` 仍由 channel slot 与 pending 限制.
    fn budget_record_limit(&self) -> usize {
        let in_flight = if self.batching || self.buffers_active.load(Ordering::Acquire) {
            self.batch_size.max(1)
        } else {
            1
        };
        self.queue_size.saturating_add(in_flight)
    }

    fn reserve_budget(&self, records: usize, bytes: usize) -> bool {
        self.budget.try_reserve(
            records,
            bytes,
            self.budget_record_limit(),
            self.max_queued_bytes,
        )
    }

    /// 单条/单批超过字节预算时也必须入队；否则无损模式会永远等待一个
    /// 不可能满足的字节上限. 记录条数仍受队列容量约束.
    ///
    /// 字节上限使用打包预算能表示的最大值，而不是 `bytes.max(self.max_queued_bytes)`：
    /// 后者只有在预算当前占用为 0 时才可能成功，队列里已有数据时会永久等待.
    fn reserve_budget_force(&self, records: usize, bytes: usize) -> bool {
        self.budget
            .try_reserve(records, bytes, self.budget_record_limit(), MAX_PACKED_BYTES)
    }

    /// 等待字节预算；
    /// 释放 GIL，避免 writer 因拿不到 GIL 无法消费.
    ///
    /// 超预算记录走强制预留：它无法通过等待变成“可满足”，
    /// 继续等待只会让生产者永久挂起.
    fn reserve_budget_blocking(&self, py: Python<'_>, records: usize, bytes: usize) -> bool {
        let oversize = bytes > self.max_queued_bytes;
        loop {
            let reserved = if oversize {
                self.reserve_budget_force(records, bytes)
            } else {
                self.reserve_budget(records, bytes)
            };
            if reserved {
                return true;
            }
            if records > self.budget_record_limit() {
                return false;
            }
            if self.worker_done.load(Ordering::Acquire) {
                return false;
            }
            py.detach(|| std::thread::sleep(Duration::from_millis(1)));
        }
    }

    fn release_budget(&self, records: usize, bytes: usize) {
        self.budget.release(records, bytes);
    }

    fn release_records_budget(&self, records: &[Record]) {
        self.release_budget(records.len(), batch_cost(records));
    }

    /// 进入生产者临界区；
    /// 返回 false 表示已开始关停.
    ///
    /// 与 `stop` 的 `closed.store(SeqCst)` 配对：先登记再检查 closed，stop 先置 closed
    /// 再等待登记数归零，避免 Stop 之后仍有记录入队.
    #[inline]
    fn begin_produce(&self) -> bool {
        self.active_producers.fetch_add(1, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) {
            self.active_producers.fetch_sub(1, Ordering::SeqCst);
            false
        } else {
            true
        }
    }

    #[inline]
    fn end_produce(&self) {
        self.active_producers.fetch_sub(1, Ordering::SeqCst);
    }

    /// 记录一次成功的 stderr 兜底.
    fn record_fallback(&self, count: usize) {
        if count > 0 {
            self.fallback_writes
                .fetch_add(count as u64, Ordering::Relaxed);
        }
    }

    /// 写 stderr 并更新兜底/丢失计数.
    ///
    /// 返回值：stderr 是否写入成功.
    fn write_fallback(&self, records: &[Record]) -> bool {
        let ok = self.write_last_resort(records);
        if ok {
            self.record_fallback(records.len());
        } else {
            // 兜底也失败：这是投递账本里唯一真正的丢失类别.
            self.lost.fetch_add(records.len() as u64, Ordering::Relaxed);
        }
        ok
    }

    /// 记录没有入队、直接走 stderr 兜底的记录（计入 accepted）.
    ///
    /// 用于关停拒绝、超长记录、重入写、TLS 缓冲兜底等“从未入队”的路径；
    /// 已经入队后再失败的记录走 `write_fallback`，不能在这里重复计 accepted.
    fn accept_fallback(&self, records: &[Record]) -> bool {
        if !records.is_empty() {
            self.accepted
                .fetch_add(records.len() as u64, Ordering::Relaxed);
        }
        self.write_fallback(records)
    }

    fn wait_for_producers(&self, py: Python<'_>, deadline: Instant) -> bool {
        while self.active_producers.load(Ordering::SeqCst) != 0 {
            if Instant::now() >= deadline {
                return false;
            }
            py.detach(|| std::thread::sleep(Duration::from_millis(1)));
        }
        true
    }

    fn check_caller(&self, operation: &str) -> PyResult<()> {
        if self.is_worker_thread() {
            return Err(PyRuntimeError::new_err(format!(
                "cannot call {operation}() from the writer thread of logger {:?}",
                self.name
            )));
        }
        Ok(())
    }

    /// 当前线程是否为本组 writer.writer 不能回调控制操作：它会给自己入队并等待一个
    /// 只有自己返回后才可能到达的 ack.
    pub fn is_worker_thread(&self) -> bool {
        WRITER_RUNTIME.with(|cell| cell.get() == Some(self.runtime_id))
    }

    /// 直投前排空当前线程的批量缓冲，保证同一线程内 `log_batch=True` 与普通
    /// `log.info` 的调用顺序不被内部缓冲打乱.
    fn flush_thread_buffer(&self, py: Python<'_>) -> bool {
        let Some(buffer) = thread_buffer_existing(self) else {
            return true;
        };
        match buffer.take(true, self.batch_interval) {
            Some(records) => self.send_batch(Some(py), records, false),
            None => true,
        }
    }

    /// 生产者入口：按配置走直投或线程本地批量缓冲.
    ///
    /// 队列满时等待空位，等待期间释放 GIL，否则 writer 可能因为拿不到
    /// GIL 无法消费 Python sink，形成“生产者等队列、writer 等 GIL”的死锁.
    pub fn emit(self: &Arc<Self>, py: Python<'_>, record: Record) -> bool {
        if record.text.len() > MAX_RECORD_BYTES {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        if self.is_worker_thread() {
            let written = self.accept_fallback(std::slice::from_ref(&record));
            self.warn_lazy(WarnKind::Failure, || {
                format!(
                    "logger {:?} writer thread attempted a reentrant log call; writing to stderr",
                    self.name
                )
            });
            return written;
        }
        if self.discarded.load(Ordering::Acquire) {
            // 关停后仍尽量留下记录，不再静默消失.
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        // batching 路径在 buffer 锁内二次检查 closed；不必为每条记录做
        // begin/end_produce 的 SeqCst 原子操作. stop 通过 closed + 排空 buffer
        // 保证已进入 buffer 的记录要么被取走，要么在锁内看到 closed 并计数.
        if self.batching {
            return self.push_batched(py, record);
        }
        if self.buffers_active.load(Ordering::Acquire) {
            // 同线程此前可能用过 log_batch=True；先排空，避免直投记录越过它.
            let _ = self.flush_thread_buffer(py);
        }
        if !self.begin_produce() {
            // 关停已经开始：记录仍要留下，交给 stderr 兜底而不是计数后消失.
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        let result = self.emit_direct(py, record);
        self.end_produce();
        result
    }

    /// 逐条记录的显式批量入口：`log.info(log_batch=True)` 使用.
    ///
    /// 与 `emit` 的区别只是：无论 logger 是否全局开启 batching，都写入线程本地
    /// `ThreadBuffer`；writer 由 `buffers_active` 驱动周期排空.
    pub fn emit_batched(self: &Arc<Self>, py: Python<'_>, record: Record) -> bool {
        if record.text.len() > MAX_RECORD_BYTES {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        if self.is_worker_thread() {
            let written = self.accept_fallback(std::slice::from_ref(&record));
            self.warn_lazy(WarnKind::Failure, || {
                format!(
                    "logger {:?} writer thread attempted a reentrant batch log call; writing to stderr",
                    self.name
                )
            });
            return written;
        }
        if self.discarded.load(Ordering::Acquire) {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        self.push_batched(py, record)
    }

    /// 非 batching 的直投路径.
    ///
    /// pending 必须在 try_send/send_timeout 之前加：writer 可能在本线程恢复之前就收到
    /// 并减计数，先加后发才不会 underflow.
    fn emit_direct(&self, py: Python<'_>, record: Record) -> bool {
        if self.closed.load(Ordering::Acquire) || self.worker_done.load(Ordering::Acquire) {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        let mut record = Some(record);
        let budget_cost = record.as_ref().map(record_cost).unwrap_or(0);
        if !self.reserve_budget_blocking(py, 1, budget_cost) {
            // 预算等不到通常意味着 writer 已退出；记录不能就此消失.
            return record
                .as_ref()
                .map(|record| self.accept_fallback(std::slice::from_ref(record)))
                .unwrap_or(false);
        }
        // 先做一次非阻塞发送：队列有空间时直接成功，不需要 py.detach.
        // 旧实现每条记录都 detach 一次（释放/重取 GIL），150k/s 左右就吞掉大量 CPU.
        let level_no = record.as_ref().expect("record present").levelno;
        self.pending.fetch_add(1, Ordering::Relaxed);
        match self
            .tx
            .try_send(Msg::Record(record.take().expect("record present")))
        {
            Ok(()) => {
                self.record_emitted(level_no);
                return true;
            }
            Err(TrySendError::Full(Msg::Record(item))) => {
                self.pending.fetch_sub(1, Ordering::Relaxed);
                record = Some(item);
            }
            Err(TrySendError::Full(_)) => unreachable!(),
            Err(TrySendError::Disconnected(message)) => {
                self.pending.fetch_sub(1, Ordering::Relaxed);
                self.release_budget(1, budget_cost);
                self.warn_lazy(WarnKind::Failure, || {
                    format!(
                        "logger {:?} writer thread has exited; record cannot be written",
                        self.name
                    )
                });
                return match message {
                    Msg::Record(record) => self.accept_fallback(std::slice::from_ref(&record)),
                    _ => false,
                };
            }
        }
        loop {
            if self.closed.load(Ordering::Acquire) || self.worker_done.load(Ordering::Acquire) {
                self.release_budget(1, budget_cost);
                return record
                    .as_ref()
                    .map(|record| self.accept_fallback(std::slice::from_ref(record)))
                    .unwrap_or(false);
            }
            let level_no = record.as_ref().expect("record present").levelno;
            self.pending.fetch_add(1, Ordering::Relaxed);
            let sent = py.detach(|| {
                self.tx.send_timeout(
                    Msg::Record(record.take().expect("record present")),
                    Duration::from_millis(100),
                )
            });
            match sent {
                Ok(()) => {
                    self.record_emitted(level_no);
                    return true;
                }
                Err(crossbeam_channel::SendTimeoutError::Timeout(msg)) => match msg {
                    Msg::Record(item) => {
                        self.pending.fetch_sub(1, Ordering::Relaxed);
                        record = Some(item);
                    }
                    _ => unreachable!(),
                },
                Err(crossbeam_channel::SendTimeoutError::Disconnected(message)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    self.release_budget(1, budget_cost);
                    self.warn_lazy(WarnKind::Failure, || {
                        format!(
                            "logger {:?} writer thread has exited; record cannot be written",
                            self.name
                        )
                    });
                    return match message {
                        Msg::Record(record) => self.accept_fallback(std::slice::from_ref(&record)),
                        _ => false,
                    };
                }
            }
        }
    }

    /// 生产者线程本地批量路径.
    ///
    /// 只检查条数阈值，不读时钟：writer 的 `recv_timeout(batch_interval)` 会定时排空空闲
    /// buffer，生产者热路径因此少一次 `Instant::elapsed`.closed 在 buffer 锁内二次检查，
    /// 保证 stop 要么看到这条记录并 flush，要么本线程看到 closed 并计数.
    fn push_batched(self: &Arc<Self>, py: Python<'_>, record: Record) -> bool {
        if self.closed.load(Ordering::Acquire) || self.worker_done.load(Ordering::Acquire) {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        let buffer = thread_buffer(self);
        let mut rejected = None;
        let mut wake = false;
        let batch = {
            let mut state = lock(&buffer.state);
            // 在 buffer 锁内二次检查：并发 stop 要么看到这条记录并 flush，要么本线程
            // 看到 closed 并在锁外走 stderr 兜底，不能两边都漏.
            if self.closed.load(Ordering::Acquire) || self.worker_done.load(Ordering::Acquire) {
                rejected = Some(record);
                None
            } else {
                // 从空变为非空时，writer 可能正阻塞在 recv 上；
                // 以“首次记录时间”为批量截止起点，并发送空批次唤醒 writer.
                // 空批次不增加 pending，只用于让 writer 重新计算下一个截止时间.
                if state.records.is_empty() {
                    state.last_flush = Instant::now();
                    wake = true;
                }
                state.bytes = state.bytes.saturating_add(record_cost(&record));
                state.records.push(record);
                // 生产者路径只检查条数/字节阈值.writer 按每个 buffer 的截止时间排空；
                // 这里不读时钟，省掉每条日志一次时钟读取.
                let byte_cap = self
                    .max_queued_bytes
                    .saturating_div(16)
                    .clamp(64 * 1024, 16 * 1024 * 1024);
                let due = state.records.len() >= self.batch_size || state.bytes >= byte_cap;
                if due {
                    state.last_flush = Instant::now();
                    state.bytes = 0;
                    Some(std::mem::take(&mut state.records))
                } else {
                    None
                }
            }
        };
        if let Some(record) = rejected {
            return self.accept_fallback(std::slice::from_ref(&record));
        }
        match batch {
            Some(records) => self.send_batch(Some(py), records, false),
            None => {
                if wake {
                    // 发送失败说明 writer 已退出；记录仍在 buffer 里，
                    // 由 stop/TLS 析构的兜底路径负责.
                    let _ = self.tx.try_send(Msg::Batch(Vec::new()));
                }
                true
            }
        }
    }

    /// 把一批已格式化记录送入 channel.
    ///
    /// 队列容量按记录条数限制，而不是按消息数：一个 Batch 最多 batch_size 条，若只限制
    /// channel slot，64 条/批 × 20 万 slot 会积压上千万条记录.`before >= queue_size` 时
    /// 返回 `Err(records)`，调用方可放回 buffer 等待重试.
    ///
    /// `allow_closed=true` 用于 stop：closed 之前已接受的记录仍必须送达 writer.
    fn try_send_batch(&self, records: Vec<Record>, allow_closed: bool) -> Result<(), Vec<Record>> {
        let count = records.len();
        if count == 0 {
            return Ok(());
        }
        // 发送登记必须在任何入队之前完成；writer 置 sends_closed 后会等这里归零，
        // 因此不会出现“排空完成后又有批次进入 channel”的窗口.
        let _send_guard = match self.begin_send() {
            Some(guard) => guard,
            None => return Err(records),
        };
        if self.worker_done.load(Ordering::Acquire)
            || (self.closed.load(Ordering::Acquire) && !allow_closed)
        {
            return Err(records);
        }
        // 限制的是队列中的“记录条数”，不是消息数.
        // 一个 batch slot 可携带 batch_size 条；
        // 20 万 slot × 64 条会积压上千万条记录（GB 级）.
        // 允许越过阈值的那一批进入
        // （before < limit），避免 queue_size 很小时 batching 死锁；
        // 最多超出一个批次.
        let before = self.pending.fetch_add(count, Ordering::Relaxed);
        if before >= self.queue_size {
            self.pending.fetch_sub(count, Ordering::Relaxed);
            return Err(records);
        }
        let cost = batch_cost(&records);
        if !self.reserve_budget(count, cost) {
            self.pending.fetch_sub(count, Ordering::Relaxed);
            if cost > self.max_queued_bytes && self.reserve_budget_force(count, cost) {
                self.pending.fetch_add(count, Ordering::Relaxed);
            } else {
                return Err(records);
            }
        }
        let mut levels = [0u64; 6];
        for record in &records {
            levels[level_index(record.levelno)] += 1;
        }
        match self.tx.try_send(Msg::Batch(records)) {
            Ok(()) => {
                for (index, value) in levels.into_iter().enumerate() {
                    if value > 0 {
                        self.emitted[index].fetch_add(value, Ordering::Relaxed);
                    }
                }
                self.accepted.fetch_add(count as u64, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(message)) => {
                self.pending.fetch_sub(count, Ordering::Relaxed);
                self.release_budget(count, cost);
                match message {
                    Msg::Batch(records) => Err(records),
                    _ => unreachable!(),
                }
            }
            Err(TrySendError::Disconnected(message)) => {
                self.pending.fetch_sub(count, Ordering::Relaxed);
                self.release_budget(count, cost);
                match message {
                    Msg::Batch(records) => Err(records),
                    _ => unreachable!(),
                }
            }
        }
    }

    fn send_batch(&self, py: Option<Python<'_>>, records: Vec<Record>, allow_closed: bool) -> bool {
        let mut records = records;
        loop {
            match self.try_send_batch(records, allow_closed) {
                Ok(()) => return true,
                Err(returned) => {
                    records = returned;
                    if self.worker_done.load(Ordering::Acquire)
                        || self.sends_closed.load(Ordering::Acquire)
                        || (self.closed.load(Ordering::Acquire) && !allow_closed)
                    {
                        return self.accept_fallback(&records);
                    }
                    sleep_releasing_gil(py, Duration::from_millis(1));
                }
            }
        }
    }

    /// 生产者线程退出时的最后一次投递.
    /// 队列满时短暂重试，避免瞬时积压丢掉该线程最后一批记录.
    pub fn send_batch_on_exit(&self, records: Vec<Record>) -> bool {
        let mut records = records;
        let deadline = Instant::now() + EXIT_FLUSH_WAIT;
        loop {
            match self.try_send_batch(records, true) {
                Ok(()) => return true,
                Err(returned) => {
                    records = returned;
                    if Instant::now() >= deadline || self.sends_closed.load(Ordering::Acquire) {
                        break;
                    }
                    sleep_releasing_gil(None, Duration::from_millis(1));
                }
            }
        }
        self.warn_lazy(WarnKind::Failure, || {
            format!(
                "logger {:?} queue is full (capacity {}); {} records could not be submitted before exit, writing to stderr",
                self.name,
                self.queue_size,
                records.len()
            )
        });
        self.accept_fallback(&records)
    }

    /// 排空所有存活的生产者 buffer.
    /// 队列满导致某批无法入队时返回 false；
    /// 调用方在
    /// timeout 内重试，而不是静默丢弃控制操作前已接受的记录.
    pub fn flush_all_buffers(&self, allow_closed: bool) -> bool {
        if !self.batching && !self.buffers_active.load(Ordering::Acquire) {
            return true;
        }
        let buffers: Vec<Arc<ThreadBuffer>> = {
            let registry = lock(&self.buffers);
            registry.iter().filter_map(Weak::upgrade).collect()
        };
        let mut ok = true;
        for buffer in buffers {
            if let Some(records) = buffer.take(true, self.batch_interval) {
                if let Err(records) = self.try_send_batch(records, allow_closed) {
                    buffer.restore(records);
                    ok = false;
                }
            }
        }
        ok
    }

    /// 在 `deadline` 内重试排空生产者缓冲.
    /// 睡眠时释放 GIL，让 writer 能执行 Python sink 并腾出队列槽位.
    fn flush_all_buffers_until(
        &self,
        py: Python<'_>,
        allow_closed: bool,
        deadline: Instant,
    ) -> bool {
        loop {
            if self.flush_all_buffers(allow_closed) {
                return true;
            }
            // 三种必然失败的状态必须立即返回，否则调用方会空转到 deadline：
            // writer 已退出时没有消费者；writer 已关闭发送门；closed 之后
            // allow_closed=false 的投递永远被拒.
            if self.worker_done.load(Ordering::Acquire)
                || self.sends_closed.load(Ordering::Acquire)
                || (self.closed.load(Ordering::Acquire) && !allow_closed)
            {
                return false;
            }
            if Instant::now() >= deadline {
                return false;
            }
            py.detach(|| std::thread::sleep(Duration::from_millis(1)));
        }
    }

    /// 把仍停在生产者 TLS buffer 里的记录显式写到 stderr.
    ///
    /// 用于关停超时、writer panic 和最终排空：daemon 线程可能永远不执行
    /// Rust TLS 析构，不能等 `ThreadBuffer::drop` 才发现这些记录.
    fn fallback_buffered_records(&self) {
        let buffers: Vec<Arc<ThreadBuffer>> = {
            let registry = lock(&self.buffers);
            registry.iter().filter_map(Weak::upgrade).collect()
        };
        for buffer in buffers {
            if let Some(records) = buffer.take(true, self.batch_interval) {
                let _ = self.accept_fallback(&records);
            }
        }
    }

    /// writer 侧定时器：排空到期生产者缓冲，返回仍未排空记录的最早截止时间.
    ///
    /// 返回值：`Some(deadline)` 表示还有记录等定时排空，writer 应睡到该时刻；
    /// `None` 表示所有 buffer 为空，可以阻塞等队列消息（首次入 buffer 会发空批次唤醒）.
    /// 原因：旧实现按固定 `batch_interval` 轮询，线程本地缓存让 `buffers_active`
    /// 永不归零，空闲服务也要每秒唤醒上千次.
    fn service_buffers(&self) -> Option<Instant> {
        if !self.batching && !self.buffers_active.load(Ordering::Acquire) {
            return None;
        }
        let buffers: Vec<Arc<ThreadBuffer>> = {
            let mut registry = lock(&self.buffers);
            // 所有线程都退出/丢弃 buffer 后复位标志，让 writer 回到阻塞 recv.
            registry.retain(|weak| weak.strong_count() > 0);
            if !self.batching && registry.is_empty() {
                self.buffers_active.store(false, Ordering::Release);
            }
            registry.iter().filter_map(Weak::upgrade).collect()
        };
        let mut next: Option<Instant> = None;
        for buffer in buffers {
            if let Some(records) = buffer.take(false, self.batch_interval) {
                // writer 是唯一消费者：短暂满队列只是生产者抢先了.
                // 把批次放回 buffer，而不是丢失马上就能写下的记录；
                // closed/worker_dead 时 send_batch 会转入 stderr 兜底.
                // 关停期间必须 allow_closed=true：stop() 会先置 closed 再排空生产者 buffer，
                // 若这里仍按 false 发送，closed 之前已接受的记录会被误判为不可投递.
                let allow_closed = self.closed.load(Ordering::Acquire);
                if let Err(records) = self.try_send_batch(records, allow_closed) {
                    buffer.restore(records);
                }
            }
            if let Some(deadline) = buffer.deadline(self.batch_interval) {
                next = Some(match next {
                    Some(current) => current.min(deadline),
                    None => deadline,
                });
            }
        }
        next
    }

    /// 记录一次失败告警；
    /// 同类告警按 `WARN_INTERVAL_MS` 限频.
    ///
    /// 参数：`message` 是给运维看的原因.
    /// 原因：格式化/写入失败可能高频重复，既不能每次都刷屏，也不能像一次性标志那样
    /// 首次之后永久静默.
    pub fn fail_once(&self, message: String) {
        self.warn(WarnKind::Failure, message);
    }

    fn warn(&self, kind: WarnKind, message: String) {
        self.warn_with(kind, || message);
    }

    /// 延迟构造告警文本；热路径失败时必须在限频检查通过后再 `format!`.
    fn warn_lazy(&self, kind: WarnKind, message: impl FnOnce() -> String) {
        self.warn_with(kind, message);
    }

    fn warn_with(&self, kind: WarnKind, message: impl FnOnce() -> String) {
        // 同类告警限频：既不会每条失败都刷屏，也不会像旧的一次性标志那样在第一次
        // 失败后永久静默.
        // 计数始终在增减，告警只是可见性通道.
        let index = kind.index();
        let now = warn_millis();
        let last = self.warn_last[index].load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < WARN_INTERVAL_MS {
            return;
        }
        if self.warn_last[index]
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let message = message();
        let _ = Python::try_attach(|py| {
            if let Ok(logging) = py.import("logging") {
                if let Ok(logger) = logging.call_method1("getLogger", ("tracing_logger",)) {
                    // 告警可能发生在 sink 打开/写入期间：若继续向 root 传播，
                    // 宿主装在 root 上的 stdlib bridge 会把这条告警重入本管线；
                    // worker 未就绪时它会记成 stderr 兜底，让 flush() 永久返回
                    // False。内部诊断只停在库自己的 logger 上，不进入宿主的
                    // root handler；没有 handler 时仍由 lastResort 打到 stderr.
                    let _ = logger.setattr("propagate", false);
                    let _ = logger.call_method1("warning", (message.as_str(),));
                }
            }
        });
    }

    /// 取出过滤器最终生效的 extra 字典.
    ///
    /// 优先级：过滤器显式设置的 `record.extra` 字典；
    /// 否则从调用时的 extra 副本开始，用 `LogRecord` 上的同名属性覆盖，
    /// 从而支持 `record.user = ...` 这种标准库写法.
    fn filter_extra<'py>(
        &self,
        log_record: &Bound<'py, PyAny>,
        original: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        crate::logger::record_extra(log_record, original)
    }

    /// 按过滤器修改后的 `LogRecord` 重新生成该 handler 的文本.
    ///
    /// 返回：重渲染成功时返回新文本；失败时返回 `None`，调用方保留原文本，避免丢日志.
    /// 原因：只改 `msg`/`args` 时旧实现会把整行替换成纯消息，JSON 与自定义模板都会坏；
    /// 完整重渲染才能同时反映异常、stack_info 与 extra 的修改.
    fn render_filtered_record(
        &self,
        py: Python<'_>,
        record: &Record,
        context: &FilterContext,
        log_record: &Bound<'_, PyAny>,
    ) -> Option<String> {
        let result = (|| -> PyResult<String> {
            let level_no = log_record
                .getattr("levelno")
                .and_then(|value| value.extract::<i32>())
                .unwrap_or(record.levelno);
            let msg = log_record.getattr("msg")?;
            let args_value = log_record.getattr("args")?;
            let message = if context.render.json {
                crate::format::format_message_bounded(
                    py,
                    &msg,
                    &args_value,
                    crate::format::MAX_SANITIZED_BYTES,
                )?
            } else {
                crate::format::format_message(py, &msg, &args_value)?
            };
            let exc_value = log_record.getattr("exc_info")?;
            let exc = crate::format::normalize_exc_info(py, Some(&exc_value))?;
            let stack_info = match log_record.getattr("stack_info") {
                Ok(value) if !value.is_none() => value.extract::<String>().ok(),
                _ => None,
            };
            let extra = self.filter_extra(
                log_record,
                context.render.extra.as_ref().map(|dict| dict.bind(py)),
            )?;
            if context.render.json {
                let mut message = message;
                if let Some(stack) = stack_info.as_deref() {
                    if !stack.is_empty() {
                        message.push('\n');
                        message.push_str(stack);
                    }
                }
                crate::logger::render_json(
                    py,
                    context.render.created_ns,
                    &context.source.logger_name,
                    level_no,
                    message,
                    context.render.caller.clone(),
                    exc,
                    context.render.include_traceback,
                    extra.as_ref(),
                )
            } else {
                let input = crate::format::RenderInput {
                    logger_name: &context.source.logger_name,
                    logger_hash: context.render.logger_hash,
                    levelno: level_no,
                    message,
                    caller: context.render.caller.clone(),
                    exc_info: exc,
                    include_traceback: context.render.include_traceback,
                    extra: extra.map(|dict| dict.unbind()),
                    stack_info,
                };
                crate::format::render_with_created(
                    py,
                    &self.format,
                    &self.date_fmt,
                    input,
                    context.render.created_ns,
                )
            }
        })();
        match result {
            Ok(text) => Some(text),
            Err(error) => {
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} handler filter rerender failed: {error}; keeping the original text",
                        self.name
                    ),
                );
                None
            }
        }
    }

    /// 用 handler 自带的过滤器筛选一批记录.
    ///
    /// 参数：`py` 是解释器；`handler` 是带过滤器的目标；`records` 是待写批次；
    /// `filters` 是本批开始时的过滤器快照.
    /// 返回：通过过滤器的记录副本；过滤器构造/调用失败时返回 `None`，调用方继续全量写入，
    /// 避免因为过滤器 bug 丢日志.
    fn filter_handler_records(
        &self,
        py: Python<'_>,
        handler: &HandlerState,
        records: &[Record],
        filters: &[Py<PyAny>],
    ) -> Option<Vec<Record>> {
        let mut kept = Vec::with_capacity(records.len());
        let started = Instant::now();
        for record in records {
            // 过滤器在记录入队后才启用时，该记录没有原始 msg/args/extra 上下文；
            // 不对旧记录追溯过滤，原样写出。这样既避免用最终文本伪造 LogRecord，
            // 也让“过滤器只影响变更后发出的记录”成为可解释的边界.
            let Some(context) = record.filter.as_ref() else {
                kept.push(record.clone());
                continue;
            };
            let log_record = match context.log_record(py) {
                Ok(log_record) => log_record.bind(py).clone(),
                Err(error) => {
                    // 构造 LogRecord 失败（例如解释器收尾）时保留原始文本，
                    // 不能因为过滤器上下文缺失而丢记录.
                    self.warn(
                        WarnKind::Failure,
                        format!(
                            "logger {:?} could not build a LogRecord for handler filters; writing the original text: {error}",
                            self.name
                        ),
                    );
                    kept.push(record.clone());
                    continue;
                }
            };
            match crate::logger::apply_filter_list(py, &log_record, filters) {
                Ok(true) => {
                    let mut kept_record = record.clone();
                    // 过滤器可以把 level_no 改成别的级别；后续 handler 级别过滤、
                    // 块写入与健康统计必须看到修改后的值.
                    kept_record.levelno = log_record
                        .getattr("levelno")
                        .and_then(|value| value.extract::<i32>())
                        .unwrap_or(record.levelno);
                    if let Some(text) =
                        self.render_filtered_record(py, record, context, &log_record)
                    {
                        kept_record.text = text;
                    }
                    kept.push(kept_record);
                }
                Ok(false) => {}
                Err(error) => {
                    self.warn(
                        WarnKind::Failure,
                        format!(
                            "logger {:?} handler {} filter failed: {error}; writing without filters",
                            self.name, handler.name
                        ),
                    );
                    return None;
                }
            }
        }
        let elapsed = started.elapsed().as_secs_f64();
        if elapsed >= SLOW_SINK_SECONDS {
            self.warn(
                WarnKind::Slow,
                format!(
                    "logger {:?} handler {} filters took {elapsed:.1}s for one batch (threshold {SLOW_SINK_SECONDS}s); slow filters block this writer group",
                    self.name, handler.name
                ),
            );
        }
        Some(kept)
    }

    /// 写 native 文件 handler.
    ///
    /// 不取 GIL；
    /// 先按 handler 的 min/max level 过滤，再一次性 write_many.
    /// 解释器已进入收尾、无法 attach GIL 时，过滤器无法执行，整批按原样写入；
    /// 这与“过滤器自身抛异常不丢日志”是同一兜底策略，但意味着此时过滤契约失效.
    /// 错误计入
    /// write_failures；
    /// 整批的兜底与部分失败统计由 `write_batch` 统一处理，
    /// 避免多个 handler 各记一次.
    fn write_native(&self, handler: &HandlerState, records: &[Record]) -> HandlerOutcome {
        if handler.null {
            handler
                .writes
                .fetch_add(records.len() as u64, Ordering::Relaxed);
            return HandlerOutcome {
                wrote: true,
                failed: false,
                matched: true,
            };
        }
        let Some(native) = handler.native.as_ref() else {
            return HandlerOutcome::default();
        };
        let filtered = if handler.has_filters() {
            Python::try_attach(|py| {
                let filters = handler.filter_snapshot(py);
                self.filter_handler_records(py, handler, records, &filters)
            })
            .flatten()
        } else {
            None
        };
        let records: &[Record] = filtered.as_deref().unwrap_or(records);
        if handler.has_filters() && records.is_empty() {
            // 过滤器合法地拒绝了整批；这是用户意图，不能触发 stderr 兜底.
            return HandlerOutcome {
                wrote: false,
                failed: false,
                matched: true,
            };
        }
        let written = records
            .iter()
            .filter(|record| level_matches(native.min_level, native.max_level, record.levelno))
            .count();
        if written == 0 {
            return HandlerOutcome::default();
        }
        let started = Instant::now();
        let (result, warnings) = {
            let mut sink = lock(&native.inner);
            let result = sink.write_texts(records.iter().filter_map(|record| {
                level_matches(native.min_level, native.max_level, record.levelno)
                    .then_some(record.text.as_str())
            }));
            (result, sink.take_warnings())
        };
        for warning in warnings {
            self.warn(
                WarnKind::Failure,
                format!("logger {:?} {warning}", self.name),
            );
        }
        if let Err(error) = result {
            handler.write_errors.fetch_add(1, Ordering::Relaxed);
            self.write_failures.fetch_add(1, Ordering::Relaxed);
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} handler {} write failed: {error}",
                    self.name, handler.name
                ),
            );
            return HandlerOutcome {
                wrote: false,
                failed: true,
                matched: true,
            };
        }
        handler.writes.fetch_add(written as u64, Ordering::Relaxed);
        let elapsed = started.elapsed().as_secs_f64();
        if elapsed >= SLOW_SINK_SECONDS {
            self.warn(
                WarnKind::Slow,
                format!(
                    "logger {:?} handler {}({}) took {elapsed:.1}s for one write (threshold {SLOW_SINK_SECONDS}s); a slower sink will block the writer and fill the queue",
                    self.name, handler.name, handler_kind(&handler.py)
                ),
            );
        }
        HandlerOutcome {
            wrote: true,
            failed: false,
            matched: true,
        }
    }

    /// 写 Python handler（控制台/自定义 sink）.
    ///
    /// 逐条调用 Python `matches`（级别过滤必须在 Python 侧执行），再把选中的文本借用进
    /// `PyList`；
    /// 不复制 Rust String，`PyList::new` 会生成 Python str.`write_many` 每批
    /// 只调用一次，降低 GIL 往返次数.
    ///
    /// 失败只增加 handler/runtime 的失败计数；
    /// 整批的 stderr 兜底由 `write_batch` 统一判定，
    /// 避免同一批记录在多个 handler 上重复兜底.
    fn write_python(
        &self,
        py: Python<'_>,
        handler: &HandlerState,
        records: &[Record],
    ) -> HandlerOutcome {
        let failed = || HandlerOutcome {
            wrote: false,
            failed: true,
            matched: true,
        };
        let Some(write_many) = handler.write_many.as_ref() else {
            return HandlerOutcome::default();
        };
        let filtered = if handler.has_filters() {
            let filters = handler.filter_snapshot(py);
            self.filter_handler_records(py, handler, records, &filters)
        } else {
            None
        };
        let records: &[Record] = filtered.as_deref().unwrap_or(records);
        if handler.has_filters() && records.is_empty() {
            return HandlerOutcome {
                wrote: false,
                failed: false,
                matched: true,
            };
        }
        let started = Instant::now();
        // 借用已格式化文本，不复制 Rust String.PyList::new 本来就会生成 Python str，
        // 中间再 clone 一次纯属额外开销.
        let mut texts: Vec<&str> = Vec::with_capacity(records.len());
        match handler.native_match {
            Some(NativeMatch::All) => {
                texts.extend(records.iter().map(|record| record.text.as_str()));
            }
            None => {
                let Some(matches) = handler.matches.as_ref() else {
                    return HandlerOutcome::default();
                };
                for record in records {
                    match matches.call1(py, (record.levelno,)) {
                        Ok(accepted) => match accepted.is_truthy(py) {
                            Ok(true) => texts.push(record.text.as_str()),
                            Ok(false) => {}
                            Err(error) => {
                                handler.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.write_failures.fetch_add(1, Ordering::Relaxed);
                                self.warn(
                                    WarnKind::Failure,
                                    format!(
                                        "logger {:?} handler level match failed: {error}",
                                        self.name
                                    ),
                                );
                                return failed();
                            }
                        },
                        Err(error) => {
                            handler.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.write_failures.fetch_add(1, Ordering::Relaxed);
                            self.warn(
                                WarnKind::Failure,
                                format!(
                                    "logger {:?} handler level match failed: {error}",
                                    self.name
                                ),
                            );
                            return failed();
                        }
                    }
                }
            }
        }
        if texts.is_empty() {
            return HandlerOutcome::default();
        }
        // 可选块协议：同一级别的多条记录合并成一个 Python str，
        // 每批只创建一次字符串对象，而不是每条一次.
        // 混合级别仍走 write_many，保持每行的级别语义.
        let single_level = records
            .first()
            .map(|record| record.levelno)
            .filter(|level| records.iter().all(|record| record.levelno == *level));
        let block_bytes = texts.iter().map(|text| text.len() + 1).sum::<usize>();
        if texts.len() > 1 && texts.len() <= 4096 && block_bytes <= BATCH_BYTES_MAX {
            if let (Some(write_block), Some(level_no)) =
                (handler.write_block.as_ref(), single_level)
            {
                let mut block = String::with_capacity(block_bytes);
                for (index, text) in texts.iter().enumerate() {
                    if index > 0 {
                        block.push('\n');
                    }
                    block.push_str(text);
                }
                let block = PyString::new(py, &block);
                if let Err(error) = write_block.call1(py, (level_no, block)) {
                    let successful = partial_write_count(py, &error).min(texts.len());
                    handler.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.write_failures.fetch_add(1, Ordering::Relaxed);
                    if successful > 0 {
                        handler
                            .writes
                            .fetch_add(successful as u64, Ordering::Relaxed);
                    }
                    self.warn(
                        WarnKind::Failure,
                        format!(
                            "logger {:?} handler {} write_block failed: {error}",
                            self.name, handler.name
                        ),
                    );
                    return HandlerOutcome {
                        wrote: successful > 0,
                        failed: true,
                        matched: true,
                    };
                }
                handler
                    .writes
                    .fetch_add(texts.len() as u64, Ordering::Relaxed);
                let elapsed = started.elapsed().as_secs_f64();
                if elapsed >= SLOW_SINK_SECONDS {
                    self.warn(
                        WarnKind::Slow,
                        format!(
                            "logger {:?} handler {}({}) took {elapsed:.1}s for one write (threshold {SLOW_SINK_SECONDS}s); a slower sink will block the writer and fill the queue",
                            self.name,
                            handler.name,
                            handler_kind(&handler.py)
                        ),
                    );
                }
                return HandlerOutcome {
                    wrote: true,
                    failed: false,
                    matched: true,
                };
            }
        }
        let list = match PyList::new(py, texts.iter().copied()) {
            Ok(list) => list,
            Err(error) => {
                handler.write_errors.fetch_add(1, Ordering::Relaxed);
                self.write_failures.fetch_add(1, Ordering::Relaxed);
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} failed to build batch write arguments: {error}",
                        self.name
                    ),
                );
                return failed();
            }
        };
        if let Err(error) = write_many.call1(py, (list,)) {
            let successful = partial_write_count(py, &error).min(texts.len());
            handler.write_errors.fetch_add(1, Ordering::Relaxed);
            self.write_failures.fetch_add(1, Ordering::Relaxed);
            if successful > 0 {
                handler
                    .writes
                    .fetch_add(successful as u64, Ordering::Relaxed);
            }
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} handler {} write failed: {error}",
                    self.name, handler.name
                ),
            );
            return HandlerOutcome {
                wrote: successful > 0,
                failed: true,
                matched: true,
            };
        }
        handler
            .writes
            .fetch_add(texts.len() as u64, Ordering::Relaxed);
        let elapsed = started.elapsed().as_secs_f64();
        if elapsed >= SLOW_SINK_SECONDS {
            self.warn(
                WarnKind::Slow,
                format!(
                    "logger {:?} handler {}({}) took {elapsed:.1}s for one write (threshold {SLOW_SINK_SECONDS}s); a slower sink will block the writer and fill the queue",
                    self.name,
                    handler.name,
                    handler_kind(&handler.py)
                ),
            );
        }
        HandlerOutcome {
            wrote: true,
            failed: false,
            matched: true,
        }
    }

    /// 刷新所有 handler；
    /// 返回是否全部成功.Flush 屏障把该结果回给调用方，
    /// 不能像旧实现那样无条件 ack true.
    fn flush_handlers(&self) -> bool {
        let handlers = self.handlers_snapshot();
        let mut ok = true;
        for handler in handlers.iter() {
            if handler.null {
                continue;
            }
            if let Some(native) = handler.native.as_ref() {
                ok &= self.flush_native(handler, native);
                continue;
            }
            let result = Python::try_attach(|py| handler.flush.call0(py).map(|_| ()));
            match result {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    handler.flush_errors.fetch_add(1, Ordering::Relaxed);
                    self.flush_failures.fetch_add(1, Ordering::Relaxed);
                    self.warn(
                        WarnKind::Failure,
                        format!(
                            "logger {:?} handler {} flush failed: {error}",
                            self.name, handler.name
                        ),
                    );
                    ok = false;
                }
                None => {
                    // 解释器已进入收尾，无法执行 Python flush；
                    // 如实报告失败.
                    handler.flush_errors.fetch_add(1, Ordering::Relaxed);
                    self.flush_failures.fetch_add(1, Ordering::Relaxed);
                    ok = false;
                }
            }
        }
        ok
    }

    /// 关闭所有 handler；
    /// 返回是否全部成功.
    /// 幂等，重复调用返回第一次的结果.
    fn close_handlers(&self) -> bool {
        // 正常关停会从 worker drain 和 stop() 的退出后路径各调一次；
        // 自定义 sink 的 close
        // 可能不可重入/会抛异常，所以用原子标志保证只执行一次.
        if self.handlers_closed.swap(true, Ordering::AcqRel) {
            return self.handlers_close_ok.load(Ordering::Acquire);
        }
        let handlers = self.handlers_snapshot();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut ok = true;
            for handler in handlers.iter() {
                if handler.null {
                    continue;
                }
                if let Some(native) = handler.native.as_ref() {
                    ok &= self.close_native(handler, native);
                    continue;
                }
                let result = Python::try_attach(|py| handler.close.call0(py).map(|_| ()));
                match result {
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        handler.close_errors.fetch_add(1, Ordering::Relaxed);
                        self.close_failures.fetch_add(1, Ordering::Relaxed);
                        self.warn(
                            WarnKind::Failure,
                            format!(
                                "logger {:?} handler {} close failed: {error}",
                                self.name, handler.name
                            ),
                        );
                        ok = false;
                    }
                    None => {
                        handler.close_errors.fetch_add(1, Ordering::Relaxed);
                        self.close_failures.fetch_add(1, Ordering::Relaxed);
                        ok = false;
                    }
                }
            }
            ok
        }));
        let ok = match result {
            Ok(ok) => ok,
            Err(_) => {
                // close 中的 panic 不能让幂等标志保留初始的 true；
                // 后续调用必须看到失败，不能把不完整关停伪装成成功.
                self.close_failures.fetch_add(1, Ordering::Relaxed);
                false
            }
        };
        self.handlers_close_ok.store(ok, Ordering::Release);
        ok
    }

    /// 关停的最终收尾：flush + close，并把结果发布到 `shutdown_ok`.
    fn finalize_handlers(&self) -> bool {
        let flushed = self.flush_handlers();
        let closed = self.close_handlers();
        let ok = flushed && closed;
        self.shutdown_ok.store(ok, Ordering::Release);
        ok
    }

    fn flush_native(&self, handler: &HandlerState, native: &NativeFile) -> bool {
        let (result, warnings) = {
            let mut sink = lock(&native.inner);
            let result = sink.flush();
            (result, sink.take_warnings())
        };
        for warning in warnings {
            self.warn(
                WarnKind::Failure,
                format!("logger {:?} {warning}", self.name),
            );
        }
        if let Err(error) = result {
            handler.flush_errors.fetch_add(1, Ordering::Relaxed);
            self.flush_failures.fetch_add(1, Ordering::Relaxed);
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} handler {} flush failed: {error}",
                    self.name, handler.name
                ),
            );
            return false;
        }
        true
    }

    fn close_native(&self, handler: &HandlerState, native: &NativeFile) -> bool {
        let (result, warnings) = {
            let mut sink = lock(&native.inner);
            let result = sink.close_checked();
            (result, sink.take_warnings())
        };
        for warning in warnings {
            self.warn(
                WarnKind::Failure,
                format!("logger {:?} {warning}", self.name),
            );
        }
        if let Err(error) = result {
            handler.close_errors.fetch_add(1, Ordering::Relaxed);
            self.close_failures.fetch_add(1, Ordering::Relaxed);
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} file handler flush failed during close: {error}",
                    self.name
                ),
            );
            return false;
        }
        true
    }

    fn flush_one(&self, handler: &HandlerState) -> bool {
        if handler.null {
            return true;
        }
        if let Some(native) = handler.native.as_ref() {
            return self.flush_native(handler, native);
        }
        match Python::try_attach(|py| handler.flush.call0(py).map(|_| ())) {
            Some(Ok(())) => true,
            Some(Err(error)) => {
                handler.flush_errors.fetch_add(1, Ordering::Relaxed);
                self.flush_failures.fetch_add(1, Ordering::Relaxed);
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} handler {} flush failed: {error}",
                        self.name, handler.name
                    ),
                );
                false
            }
            None => {
                handler.flush_errors.fetch_add(1, Ordering::Relaxed);
                self.flush_failures.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// 当前是否有 handler 需要 Python 过滤器.
    pub fn has_handler_filters(&self) -> bool {
        self.handler_filter_count.load(Ordering::Acquire) > 0
    }

    /// 用 handler 当前 `filters` 元组刷新 writer 侧快照.
    ///
    /// 参数：`py` 是解释器；`handler` 是已挂载的 Python `Handler`.
    /// 返回：该组持有此 handler 并完成刷新时为 `true`.
    /// 原因：`addFilter`/`removeFilter` 必须立即生效，不能要求调用方重新挂载；
    /// 刷新只在配置变更时取写锁，写批次热路径仍只读原子计数.
    pub fn refresh_handler_filters(&self, py: Python<'_>, handler: &Bound<'_, PyAny>) -> bool {
        if self.discarded.load(Ordering::Acquire) {
            return false;
        }
        let filters: Vec<Py<PyAny>> = match handler
            .getattr("filters")
            .and_then(|value| value.extract::<Vec<Py<PyAny>>>())
        {
            Ok(filters) => filters,
            Err(_) => return false,
        };
        let target = handler.as_ptr();
        // 过滤器计数与“handler 是否仍挂载”必须在 handlers 锁内一起更新：
        // 否则 addFilter 与并发的 remove_handler 可能一个加、一个没减，计数永久漂移.
        // 旧过滤器列表在锁外释放，避免用户对象的 __del__ 回调日志 API 时自锁.
        let previous = {
            let current = lock(&self.handlers);
            let Some(state) = current
                .iter()
                .find(|state| std::ptr::eq(state.py.bind(py).as_ptr(), target))
            else {
                return false;
            };
            let (had, previous) = state.refresh_filters(filters);
            let has = state.has_filters();
            if had != has {
                if has {
                    self.handler_filter_count.fetch_add(1, Ordering::AcqRel);
                } else {
                    self.handler_filter_count.fetch_sub(1, Ordering::AcqRel);
                }
            }
            previous
        };
        drop(previous);
        true
    }

    fn apply_add(&self, py: Python<'_>, handler: &Bound<'_, PyAny>) -> bool {
        if self.closed.load(Ordering::Acquire) || self.stop_requested.load(Ordering::Acquire) {
            return false;
        }
        let state = match HandlerState::from_py(py, handler) {
            Ok(state) => Arc::new(state),
            Err(_) => return false,
        };
        // 先取 sink 再拿 handlers 锁：持锁时不调用 Python，避免与持 GIL 等待该锁的
        // 配置线程形成“锁等 GIL、GIL 等锁”的死锁.
        let sink = handler.getattr("sink").ok();
        let mut current = lock(&self.handlers);
        let exists = current.iter().any(|existing| {
            existing.name == state.name
                || sink
                    .as_ref()
                    .map(|sink| std::ptr::eq(existing.sink.bind(py).as_ptr(), sink.as_ptr()))
                    .unwrap_or(false)
        });
        if exists {
            return false;
        }
        let mut next: Vec<Arc<HandlerState>> = current.iter().cloned().collect();
        if state.has_filters() {
            self.handler_filter_count.fetch_add(1, Ordering::AcqRel);
        }
        next.push(state);
        // 旧 Arc 在锁外释放：被替换的 handler 若触发 __del__，不能让它带着 handlers
        // 锁回调日志 API.
        let previous = std::mem::replace(&mut *current, Arc::new(next));
        drop(current);
        drop(previous);
        self.active.store(true, Ordering::Release);
        // 发布后再读一次最新 filters：若 addFilter 发生在 from_py 快照之后、发布之前，
        // 它当时看不到 handler；若发生在发布之后，正常 refresh 已能命中.state 发布
        // 后的这次刷新与 Python 侧过滤器锁共同封住两种交错窗口.
        let _ = self.refresh_handler_filters(py, handler);
        true
    }

    fn apply_remove(&self, py: Python<'_>, handler: &Bound<'_, PyAny>) -> bool {
        let target = handler.as_ptr();
        // 锁内只查找，flush 放到锁外：慢 sink 不能阻塞 log.handlers/health() 这类查询.
        let victim = {
            let current = lock(&self.handlers);
            current
                .iter()
                .find(|existing| std::ptr::eq(existing.py.bind(py).as_ptr(), target))
                .cloned()
        };
        let Some(victim) = victim else {
            return false;
        };
        // 移除前先 flush；
        // 失败只计数，不阻止摘除（否则一个坏 sink 会让 remove 永远失败）.
        let _ = self.flush_one(&victim);
        let mut current = lock(&self.handlers);
        let mut next: Vec<Arc<HandlerState>> = Vec::with_capacity(current.len().saturating_sub(1));
        let mut removed = false;
        for existing in current.iter() {
            if !removed && Arc::ptr_eq(existing, &victim) {
                removed = true;
                continue;
            }
            next.push(Arc::clone(existing));
        }
        if !removed {
            return false;
        }
        if victim.has_filters() {
            self.handler_filter_count.fetch_sub(1, Ordering::AcqRel);
        }
        let empty = next.is_empty();
        let previous = std::mem::replace(&mut *current, Arc::new(next));
        self.active.store(!empty, Ordering::Release);
        drop(current);
        drop(previous);
        if empty {
            self.warn(
                WarnKind::Empty,
                format!(
                    "logger {:?} has no handlers; records will use the stderr fallback",
                    self.name
                ),
            );
        }
        true
    }

    /// 收到 Stop 后的最终排空.
    ///
    /// 队列里可能还有 closed 之前通过检查的记录，以及并发的 Flush/Add/Remove 控制消息.
    /// 这里全部消费：记录写掉，Flush 回 true，增删回 false；
    /// 最后 flush/close handler.
    fn drain_then_close(&self) {
        // 先关闭发送门并等待在途发送者退出，再开始最终排空：
        // 否则 producer 可能在 try_recv 看到 Empty 之后把批次塞进队列.
        self.close_sends_and_wait();
        self.fallback_buffered_records();
        let mut batch: Vec<Record> = Vec::new();
        let mut bytes = 0usize;
        loop {
            match self.rx.try_recv() {
                Ok(Msg::Record(record)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    bytes = bytes.saturating_add(record_cost(&record));
                    batch.push(record);
                    if batch.len() >= BATCH_MAX || bytes >= BATCH_BYTES_MAX {
                        self.consume_batch(std::mem::take(&mut batch));
                        bytes = 0;
                    }
                }
                Ok(Msg::Batch(mut records)) => {
                    self.pending.fetch_sub(records.len(), Ordering::Relaxed);
                    bytes = bytes.saturating_add(records.iter().map(record_cost).sum());
                    batch.append(&mut records);
                    if batch.len() >= BATCH_MAX || bytes >= BATCH_BYTES_MAX {
                        self.consume_batch(std::mem::take(&mut batch));
                        bytes = 0;
                    }
                }
                Ok(Msg::Stop) => {}
                Ok(Msg::Flush(ack)) => {
                    if !batch.is_empty() {
                        self.consume_batch(std::mem::take(&mut batch));
                        bytes = 0;
                    }
                    let ok = self.flush_handlers();
                    let _ = ack.send(ok);
                }
                Ok(Msg::AddHandler(handler, ack)) => {
                    if !batch.is_empty() {
                        self.consume_batch(std::mem::take(&mut batch));
                        bytes = 0;
                    }
                    // 关停中拒绝新增 handler，避免挂载一个没人 close 的 sink.
                    let _ = Python::try_attach(|py| self.apply_reject_add(py, handler.bind(py)));
                    let _ = ack.send(false);
                }
                Ok(Msg::RemoveHandler(handler, ack)) => {
                    if !batch.is_empty() {
                        self.consume_batch(std::mem::take(&mut batch));
                        bytes = 0;
                    }
                    let ok = Python::try_attach(|py| self.apply_remove(py, handler.bind(py)))
                        .unwrap_or(false);
                    let _ = ack.send(ok);
                }
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }
        if !batch.is_empty() {
            self.consume_batch(batch);
        }
        // flush + close 的结果决定 stop() 的返回值；
        // 关停时 sink 刷新失败不能再被
        // “worker 已退出”掩盖.
        self.finalize_handlers();
    }

    fn apply_reject_add(&self, py: Python<'_>, handler: &Bound<'_, PyAny>) {
        // `apply_add` 会检查 stop 标志并拒绝；
        // 走同一入口避免检查逻辑分叉.
        let _ = self.apply_add(py, handler);
    }

    /// 超时关停时排空队列：已格式化的记录全部走 stderr 兜底.
    ///
    /// 返回值：连 stderr 兜底都失败的条数.
    fn drain_for_timeout(&self) -> usize {
        let mut lost = 0usize;
        loop {
            match self.rx.try_recv() {
                Ok(Msg::Record(record)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    self.release_budget(1, record_cost(&record));
                    if !self.write_fallback(std::slice::from_ref(&record)) {
                        lost += 1;
                    }
                }
                Ok(Msg::Batch(batch_records)) => {
                    self.pending
                        .fetch_sub(batch_records.len(), Ordering::Relaxed);
                    self.release_records_budget(&batch_records);
                    if !self.write_fallback(&batch_records) {
                        lost += batch_records.len();
                    }
                }
                Ok(Msg::Stop) => {}
                Ok(Msg::Flush(ack)) => {
                    // 超时关停时队列里的 Flush 不会再被 writer 处理；
                    // 显式回 false，
                    // 避免调用方一直等到自己的 timeout 才返回.
                    let _ = ack.send(false);
                }
                Ok(Msg::AddHandler(_, ack)) | Ok(Msg::RemoveHandler(_, ack)) => {
                    let _ = ack.send(false);
                }
                Err(_) => break,
            }
        }
        lost
    }

    /// writer 退出后接管队列尾部：记录走 stderr 兜底，返回兜底失败的条数.
    ///
    /// `in_flight` 仍由 writer 持有，无法取回文本，只能计入 `worker_dead`.
    fn drain_after_exit(&self, py: Python<'_>, deadline: Instant) -> usize {
        let mut lost = 0usize;
        loop {
            match self.rx.try_recv() {
                Ok(Msg::Record(record)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    self.release_budget(1, record_cost(&record));
                    if !self.write_fallback(std::slice::from_ref(&record)) {
                        lost += 1;
                    }
                }
                Ok(Msg::Batch(batch_records)) => {
                    self.pending
                        .fetch_sub(batch_records.len(), Ordering::Relaxed);
                    self.release_records_budget(&batch_records);
                    if !self.write_fallback(&batch_records) {
                        lost += batch_records.len();
                    }
                }
                Ok(Msg::Stop) => {}
                Ok(Msg::Flush(ack)) => {
                    // writer 已经收尾；
                    // 用最终关停结果回答迟到的 Flush.
                    let _ = ack.send(self.shutdown_ok.load(Ordering::Acquire));
                }
                Ok(Msg::AddHandler(_, ack)) | Ok(Msg::RemoveHandler(_, ack)) => {
                    let _ = ack.send(false);
                }
                Err(_) => break,
            }
        }
        let in_flight = self.in_flight.swap(0, Ordering::AcqRel);
        let _ = in_flight;
        match lock_unblocked(py, &self.handler_io, deadline) {
            Ok(_guard) => {
                self.close_handlers();
            }
            Err(error) => {
                // writer 正常路径已经 close 过；
                // 这里只在 worker 异常/超时收尾时兜底.
                // 锁等不到时不能继续挂住 stop，交给进程退出清理句柄并如实告警.
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} could not acquire the handler lock during shutdown: {error}",
                        self.name
                    ),
                );
            }
        }
        lost
    }

    /// 挂载 handler：投递 `AddHandler` 并等待 writer ack.
    ///
    /// 参数：`handler` 是 `tracing_logger.protocol.Handler`；
    /// `timeout` 是等待预算.
    /// 返回值：writer 确认挂载为 `true`；
    /// 超时或已关停为 `false`.
    /// 原因：超时后 FIFO 补投一条 `RemoveHandler`，避免返回 false 但 handler 仍被挂载.
    pub fn add_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.check_caller("add_handler")?;
        let deadline = timeout_deadline(timeout.unwrap_or(self.shutdown_timeout))?;
        if self.discarded.load(Ordering::Acquire) {
            return Ok(false);
        }
        // 保持“调用前已记录的日志仍进入旧 handler 集合”的边界：先把生产者本地批次入队，
        // 再投 AddHandler.
        // 队列满时在 deadline 内重试，不能在这个边界直接丢掉已接受记录.
        if !self.flush_all_buffers_until(py, false, deadline) {
            return Ok(false);
        }
        if self.closed.load(Ordering::Acquire) || !self.alive() {
            return Ok(false);
        }
        // ack 超时后 writer 可能仍会应用这条 AddHandler；
        // 预留一个句柄用于补发 Remove，
        // 让“返回 false”与最终状态保持一致.
        let compensation = handler.clone_ref(py);
        let (ack_tx, ack_rx) = bounded::<bool>(1);
        let sent = py.detach(|| {
            self.tx.send_timeout(
                Msg::AddHandler(handler, ack_tx),
                deadline.saturating_duration_since(Instant::now()),
            )
        });
        if sent.is_err() {
            return Ok(false);
        }
        match self.wait_for_control_ack(py, &ack_rx, deadline) {
            ControlAck::Ack(ok) => Ok(ok),
            ControlAck::WriterGone => {
                // writer 已退出：AddHandler 要么已被处理并 ack，要么永远没有消费者；
                // 队列已断开，补发 Remove 没有意义.
                Ok(false)
            }
            ControlAck::Timeout => {
                // FIFO 保证 Remove 在 Add 之后处理：无论是 writer 已经挂载还是稍后才挂载，
                // 最终都会把这个 handler 摘掉.
                // 补偿不能只 try_send：队列满时丢掉补偿会让
                // “返回 false”与最终状态不一致（handler 仍被挂载）.
                // 这里额外等一小段
                // 时间（不超过 1s），尽量把 Remove 送进去；
                // 仍失败时告警，状态为未知.
                let (tx, _rx) = bounded(1);
                let retry_timeout = Duration::from_secs_f64(self.shutdown_timeout.min(1.0));
                let delivered = py.detach(|| {
                    self.tx
                        .send_timeout(Msg::RemoveHandler(compensation, tx), retry_timeout)
                        .is_ok()
                });
                if !delivered {
                    self.warn(
                        WarnKind::Failure,
                        format!(
                            "logger {:?} compensating RemoveHandler after add_handler timeout could not be queued; the handler may still be attached",
                            self.name
                        ),
                    );
                }
                Ok(false)
            }
        }
    }

    /// 摘除 handler：投递 `RemoveHandler` 并等待 writer ack.
    ///
    /// 参数：`handler` 是目标 handler；
    /// `timeout` 是等待预算.
    /// 返回值：找到并成功摘除为 `true`.
    pub fn remove_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.check_caller("remove_handler")?;
        let deadline = timeout_deadline(timeout.unwrap_or(self.shutdown_timeout))?;
        if self.discarded.load(Ordering::Acquire) {
            return Ok(false);
        }
        // 与 add_handler 相同的边界：移除前已记录的日志仍必须送达该 handler.
        if !self.flush_all_buffers_until(py, false, deadline) {
            return Ok(false);
        }
        if !self.alive() {
            let bound = handler.bind(py);
            let _guard = lock_unblocked(py, &self.handler_io, deadline)?;
            return Ok(self.apply_remove(py, bound));
        }
        let (ack_tx, ack_rx) = bounded::<bool>(1);
        let sent = py.detach(|| {
            self.tx.send_timeout(
                Msg::RemoveHandler(handler, ack_tx),
                deadline.saturating_duration_since(Instant::now()),
            )
        });
        if sent.is_err() {
            return Ok(false);
        }
        Ok(matches!(
            self.wait_for_control_ack(py, &ack_rx, deadline),
            ControlAck::Ack(true)
        ))
    }

    /// 等待控制消息 ack，同时观察 writer 是否已退出.
    ///
    /// 返回值：writer 的明确回复、writer 已退出、或 deadline 到期.
    /// 原因：writer 进入最终排空后会关闭发送门；此后入队的控制消息不会被消费，
    /// 只靠 `recv_timeout` 会把调用方拖满一个完整超时.
    fn wait_for_control_ack(
        &self,
        py: Python<'_>,
        ack_rx: &Receiver<bool>,
        deadline: Instant,
    ) -> ControlAck {
        loop {
            match ack_rx.try_recv() {
                Ok(ok) => return ControlAck::Ack(ok),
                Err(TryRecvError::Disconnected) => return ControlAck::WriterGone,
                Err(TryRecvError::Empty) => {}
            }
            if self.worker_done.load(Ordering::Acquire) {
                // worker_done 与 ack 可能同时就绪；补取一次再判定.
                return match ack_rx.try_recv() {
                    Ok(ok) => ControlAck::Ack(ok),
                    _ => ControlAck::WriterGone,
                };
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return ControlAck::Timeout;
            }
            match py.detach(|| ack_rx.recv_timeout(left.min(Duration::from_millis(1)))) {
                Ok(ok) => return ControlAck::Ack(ok),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return ControlAck::WriterGone,
            }
        }
    }

    /// 刷新：先把生产者本地批次入队，再投 `Flush` 屏障.
    ///
    /// 参数：`timeout` 是总等待预算.
    /// 返回值：预算内全部排空并 flush 成功为 `true`.
    pub fn flush(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.check_caller("flush")?;
        let deadline = timeout_deadline(timeout.unwrap_or(self.shutdown_timeout))?;
        if self.discarded.load(Ordering::Acquire) {
            // fork 子进程：不取 handler_io，也不调用继承的 Python sink.
            return Ok(true);
        }
        // 生产者本地批次也算“已经记录”：先入队，再投 Flush 屏障.
        if !self.flush_all_buffers_until(py, false, deadline) {
            return Ok(false);
        }
        if !self.alive() {
            if !self.closed.load(Ordering::Acquire) {
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} writer thread has exited; remaining records cannot be written",
                        self.name
                    ),
                );
                return Ok(false);
            }
            let _guard = lock_unblocked(py, &self.handler_io, deadline)?;
            return Ok(self.flush_handlers());
        }
        let (ack_tx, ack_rx) = bounded::<bool>(1);
        let sent = py.detach(|| {
            self.tx.send_timeout(
                Msg::Flush(ack_tx),
                deadline.saturating_duration_since(Instant::now()),
            )
        });
        if sent.is_err() {
            return Ok(false);
        }
        Ok(matches!(
            self.wait_for_control_ack(py, &ack_rx, deadline),
            ControlAck::Ack(true)
        ))
    }

    /// 关停一个 writer 组.
    ///
    /// 顺序：置 closed -> 在 deadline 内排空生产者 buffer -> 发布 stop_requested ->
    /// 投 Stop 哨兵（投不进则由 writer 按 stop_requested 收尾）-> 释放 GIL 等待
    /// worker_done -> 排空迟到消息、close handler、join 线程.
    pub fn stop(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.check_caller("stop")?;
        if self.discarded.load(Ordering::Acquire) {
            // fork 子进程：stop_lock 可能被父进程线程持有，不能先取锁再判断 stopped.
            return Ok(self.shutdown_ok.load(Ordering::Acquire));
        }
        // 该锁会被另一条执行 stop 的 Python 线程持有，而持锁线程会在 py.detach 里等待
        // writer.
        // 必须在等锁时释放 GIL，否则双方互等（见 lock_unblocked）；
        // 同时把
        // 用户 timeout 覆盖到等锁阶段，避免锁被挂死时无限等待.
        let limit = timeout.unwrap_or(self.shutdown_timeout);
        let deadline = timeout_deadline(limit)?;
        let _guard = lock_unblocked(py, &self.stop_lock, deadline)?;
        if self.stopped.load(Ordering::Acquire) {
            return Ok(self.shutdown_ok.load(Ordering::Acquire));
        }
        self.closed.store(true, Ordering::SeqCst);
        if !self.wait_for_producers(py, deadline) {
            // 仍有生产者停在临界区；不投 Stop，避免它们随后入队的记录丢失.
            // 已停在 TLS buffer 里的记录不能等 daemon 线程析构，先写 stderr.
            self.fallback_buffered_records();
            return Ok(false);
        }
        // closed 之前已接受的记录可能仍在生产者本地 buffer；
        // 先入队再投 Stop，让 FIFO 顺序
        // 保证 writer 能排空它们.
        // 队列满时在 deadline 内重试：关停时丢掉已接受的尾部正是
        // batching 要避免的情况.
        if !self.flush_all_buffers_until(py, true, deadline) {
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} could not enqueue all producer buffers during shutdown; remaining records will be written to stderr",
                    self.name
                ),
            );
            // 不能只打印告警：daemon 线程的 TLS buffer 可能永远不析构，
            // 这里显式取走并兜底.
            self.fallback_buffered_records();
        }
        // stop_requested 必须在生产者 buffer 全部入队之后再发布：
        // writer 以 `stop_requested && pending()==0` 作为收尾条件，
        // 提前发布会让它在 buffer 入队前退出，尾部记录只能落到 stderr，
        // 且排空调用会空转到 deadline（多等一个完整关停超时）.
        self.stop_requested.store(true, Ordering::Release);
        if !self.stop_issued.swap(true, Ordering::AcqRel) && self.tx.try_send(Msg::Stop).is_err() {
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} queue was full during shutdown; stop sentinel not delivered, writer will finish via the stop flag",
                    self.name
                ),
            );
        }
        // writer flush Python sink 时需要 GIL；
        // 等待 worker_done 必须释放 GIL.
        py.detach(|| {
            while !self.worker_done.load(Ordering::Acquire) {
                if Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        if self.worker_done.load(Ordering::Acquire) {
            self.stopped.store(true, Ordering::Release);
            let late = self.drain_after_exit(py, deadline);
            if late > 0 {
                self.warn(
                    WarnKind::Failure,
                    format!(
                        "logger {:?} shutdown left {late} records that could not be written to stderr",
                        self.name
                    ),
                );
            }
            if let Some(handle) = lock(&self.join).take() {
                // join 可能等待 writer 线程退出收尾；
                // 不要持 GIL 等.
                let _ = py.detach(|| handle.join());
            }
            // 最终 flush/close 失败必须让 stop() 返回 false，而不是“线程退出了就算成功”.
            Ok(self.shutdown_ok.load(Ordering::Acquire))
        } else {
            // 超时后 writer 仍可能活着，队列里也可能还有关闭前挤进来的记录。
            // 每次都尝试兜底.
            self.fallback_buffered_records();
            let _ = self.drain_for_timeout();
            self.timeout_counted.store(true, Ordering::Release);
            self.warn(
                WarnKind::Failure,
                format!(
                    "logger {:?} did not drain within {limit}s; remaining records were written to stderr",
                    self.name
                ),
            );
            Ok(false)
        }
    }

    /// fork 子进程：把所有状态标记为丢弃.
    ///
    /// 原因：先发布 `discarded` 让后续公开操作在取锁前短路；
    /// 全程尽量只用原子与
    /// `try_lock`，fork 瞬间其他线程持锁也不会卡死子进程.
    pub fn discard_after_fork(&self) {
        // 先发布 discarded：后续任何公开操作在取锁之前就能走惰性路径.
        self.discarded.store(true, Ordering::Release);
        self.closed.store(true, Ordering::Release);
        self.stop_requested.store(true, Ordering::Release);
        self.worker_done.store(true, Ordering::Release);
        self.stopped.store(true, Ordering::Release);
        self.handlers_closed.store(true, Ordering::Release);
        self.in_flight.store(0, Ordering::Release);
        // fork 子进程：fork 瞬间可能由其他线程持有这些 Mutex，子进程里永远无法释放.
        // 用 try_lock 跳过资源而不是死锁；
        // runtime 已关闭，不会通过继承的句柄再写数据.
        if let Ok(mut buffers) = self.buffers.try_lock() {
            buffers.clear();
        }
        let handlers = match self.handlers.try_lock() {
            Ok(current) => Arc::clone(&current),
            Err(_) => return,
        };
        let _ = Python::try_attach(|py| {
            for handler in handlers.iter() {
                if handler.null {
                    continue;
                }
                match handler.native.as_ref() {
                    Some(native) => {
                        if let Ok(mut sink) = native.inner.try_lock() {
                            sink.discard_after_fork();
                        }
                    }
                    None => {
                        let _ = handler.discard.call0(py);
                    }
                }
            }
        });
    }
}

/// logger 的运行时句柄：一个 writer 组，或 main/side/filtered 多个 lane.
///
/// 每个 lane 的队列、writer、pending 独立，lane 内顺序保证，跨 lane 顺序不保证.
/// `emit` 在多个 lane 活跃时按目标数复制文本；
/// 只有一组活跃时不复制.
pub struct RuntimeHandle {
    pub name: String,
    pub queue_size: usize,
    pub shutdown_timeout: f64,
    pub format: Arc<CompiledFormat>,
    pub date_fmt: String,
    main: Arc<RuntimeInner>,
    /// side 组只创建一次、永不移除；
    /// 用 OnceLock 读路径无锁，fork 子进程也不会继承
    /// 一个“locked”的 Mutex.`create_side` 在 add_lock 内 set.
    side: OnceLock<Arc<RuntimeInner>>,
    /// 初始带过滤器的 handler 独立 lane；只收带 FilterContext 的记录.
    /// 动态 addFilter 不迁移已有 handler，因此 main/side 仍可能含过滤器.
    filtered: OnceLock<Arc<RuntimeInner>>,
    options: Arc<RuntimeOptions>,
    rate_limit: Option<Arc<RateLimitState>>,
    isolation_enabled: bool,
    isolate: AtomicBool,
    /// side 组是否持有 native FileSinkCore（Python-only main 组后来加入文件 handler 时
    /// 创建）.
    /// 决定 emit 路由与 stop 顺序.
    side_native: AtomicBool,
    /// stop/drop 已开始：此后新记录直接走 stderr 兜底，避免只写进部分 lane.
    stopping: AtomicBool,
    add_lock: Mutex<()>,
    /// 异步 block 模式共用的有界 executor；`None` 时退回 `asyncio.to_thread`.
    async_runner: Option<Py<PyAny>>,
}

fn remaining_seconds(deadline: Instant) -> f64 {
    deadline
        .saturating_duration_since(Instant::now())
        .as_secs_f64()
}

impl RuntimeHandle {
    #[allow(clippy::too_many_arguments)]
    fn new(
        name: String,
        main: Arc<RuntimeInner>,
        side: Option<Arc<RuntimeInner>>,
        filtered: Option<Arc<RuntimeInner>>,
        options: Arc<RuntimeOptions>,
        isolation_enabled: bool,
        isolate: bool,
        async_runner: Option<Py<PyAny>>,
    ) -> Self {
        let side_cell = OnceLock::new();
        if let Some(side) = side {
            let _ = side_cell.set(side);
        }
        let filtered_cell = OnceLock::new();
        if let Some(filtered) = filtered {
            let _ = filtered_cell.set(filtered);
        }
        Self {
            name,
            queue_size: options.queue_size,
            shutdown_timeout: options.shutdown_timeout,
            format: Arc::clone(&options.format),
            date_fmt: options.date_fmt.clone(),
            main,
            side: side_cell,
            filtered: filtered_cell,
            rate_limit: options.rate_limit.clone(),
            options,
            isolation_enabled,
            isolate: AtomicBool::new(isolate),
            side_native: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            add_lock: Mutex::new(()),
            async_runner,
        }
    }

    /// 任一 writer 组是否有 handler 过滤器.
    ///
    /// 生产者据此决定是否保留原始 `msg`/`args`/`extra` 引用；
    /// 没有过滤器时热路径不保留任何 Python 上下文.
    pub fn has_handler_filters(&self) -> bool {
        self.main.has_handler_filters()
            || self
                .side
                .get()
                .is_some_and(|side| side.has_handler_filters())
            || self
                .filtered
                .get()
                .is_some_and(|filtered| filtered.has_handler_filters())
    }

    /// 刷新某个已挂载 handler 的过滤器快照.
    ///
    /// 返回值：任一 writer 组完成刷新即 `true`.
    /// 原因：isolation 下同一 handler 只属于其中一组，遍历以覆盖两种路由.
    pub fn refresh_handler_filters(&self, py: Python<'_>, handler: &Bound<'_, PyAny>) -> bool {
        let mut refreshed = false;
        for worker in self.workers() {
            refreshed |= worker.refresh_handler_filters(py, handler);
        }
        refreshed
    }

    /// 返回异步日志专用 executor 的新引用.
    pub fn async_runner(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.async_runner
            .as_ref()
            .map(|executor| executor.clone_ref(py))
    }

    fn side_worker(&self) -> Option<Arc<RuntimeInner>> {
        self.side.get().cloned()
    }

    fn filtered_worker(&self) -> Option<Arc<RuntimeInner>> {
        self.filtered.get().cloned()
    }

    /// 拒绝任一 writer 线程发起的控制操作.
    ///
    /// Python sink 在 writer 内执行；
    /// 如果它对自己的 logger 调用 `flush()`、`stop()` 或
    /// `add_handler()`，必须返回错误而不是自锁.
    fn check_caller(&self, operation: &str) -> PyResult<()> {
        let reentrant = self.main.is_worker_thread()
            || self
                .side_worker()
                .is_some_and(|side| side.is_worker_thread())
            || self
                .filtered_worker()
                .is_some_and(|filtered| filtered.is_worker_thread());
        if reentrant {
            return Err(PyRuntimeError::new_err(format!(
                "cannot call {operation}() from the writer thread of logger {:?}",
                self.name
            )));
        }
        Ok(())
    }

    /// 返回当前活跃的 writer 组：main, 以及 isolation 下的 side.
    pub fn workers(&self) -> Vec<Arc<RuntimeInner>> {
        let mut workers = vec![Arc::clone(&self.main)];
        if let Some(side) = self.side_worker() {
            workers.push(side);
        }
        if let Some(filtered) = self.filtered_worker() {
            workers.push(filtered);
        }
        workers
    }

    /// 当前是否实际拆成了两组 writer（配置了 isolation 且两组都有 handler）.
    pub fn is_isolated(&self) -> bool {
        self.isolate.load(Ordering::Acquire)
    }

    /// 调用方是否请求了 isolation（即使最终未拆分也保留原配置）.
    pub fn isolation_enabled(&self) -> bool {
        self.isolation_enabled
    }

    /// 限流不再丢记录：超过配额时释放 GIL，等待下一秒额度.
    /// 返回 false 表示运行期已关停.
    fn wait_rate(&self, py: Python<'_>) -> bool {
        let Some(limit) = &self.rate_limit else {
            return true;
        };
        loop {
            if self.stopping.load(Ordering::Acquire)
                || self.main.closed.load(Ordering::Acquire)
                || self.main.worker_done.load(Ordering::Acquire)
            {
                return false;
            }
            if limit.allow_n(now_secs(), 1) {
                return true;
            }
            py.detach(|| std::thread::sleep(Duration::from_millis(1)));
        }
    }

    /// 把一条记录投递到所有活跃组.
    ///
    /// 非 isolation 只走 main，不做 side 查找；
    /// isolation 且两组都活跃时克隆一次文本，
    /// 分别入队；
    /// 只有一组活跃时直接投递，不克隆.
    /// 两组都关闭时交给 main 统一计
    /// shutdown，避免同一条记录被计两次.
    pub fn emit(self: &Arc<Self>, py: Python<'_>, record: Record) -> bool {
        self.route_record(py, record, false, "log call")
    }

    /// `log.info(log_batch=True)` 的逐条批量投递；路由规则与 `emit` 一致.
    pub fn emit_batched(self: &Arc<Self>, py: Python<'_>, record: Record) -> bool {
        self.route_record(py, record, true, "batch log call")
    }

    /// 按 lane 是否活跃把一条记录投递到 main/side/filtered.
    ///
    /// `batched` 只切换目标入口，路由、重入检查与关停兜底共享同一份逻辑.
    /// 目标用栈上定长数组保存引用，避免每条日志一次 `Vec` 分配和 `Arc` 原子克隆.
    fn route_record(
        self: &Arc<Self>,
        py: Python<'_>,
        record: Record,
        batched: bool,
        operation: &str,
    ) -> bool {
        let side = self.side.get();
        let filtered = self.filtered.get();
        if record.text.len() > MAX_RECORD_BYTES {
            // 超长记录不能进入任何 lane：否则启用多 lane 后同一条记录会在 stderr
            // 兜底里重复多次. 这里统一兜底一次，并给出可操作的告警.
            let written = self.main.accept_fallback(std::slice::from_ref(&record));
            self.main.warn_lazy(WarnKind::Failure, || {
                format!(
                    "logger {:?} record is {} bytes, above MAX_RECORD_BYTES ({}); writing to stderr",
                    self.main.name,
                    record.text.len(),
                    MAX_RECORD_BYTES
                )
            });
            return written;
        }
        // 任意 writer 线程（不只本 logger 的）都不能再入队：sink 里给另一个 logger
        // 记日志会形成跨 logger 反馈环，两个 writer 在队列满时互相阻塞，且没有任何
        // 超时能解开.跨 logger 的记录同样走 stderr 兜底，至少不丢文本.
        if is_writer_thread() {
            let written = self.main.accept_fallback(std::slice::from_ref(&record));
            self.main.warn_lazy(WarnKind::Failure, || {
                format!(
                    "logger {:?} writer thread attempted a reentrant {operation} (possibly to another logger); writing to stderr",
                    self.main.name
                )
            });
            return written;
        }
        if self.stopping.load(Ordering::Acquire) {
            // 关停已开始：不能只投进尚未关闭的 lane，否则已关的 lane 会静默漏掉该记录.
            return self.main.accept_fallback(std::slice::from_ref(&record));
        }
        if !self.wait_rate(py) {
            return self.main.accept_fallback(std::slice::from_ref(&record));
        }
        // 限流可能睡到下一秒；期间 stop() 可能已置 stopping 并开始逐 lane 关停.
        // 复查一次，避免记录只投进尚未关闭的 lane，而错过已经关停的 lane.
        if self.stopping.load(Ordering::Acquire) {
            return self.main.accept_fallback(std::slice::from_ref(&record));
        }
        if side.is_none() && filtered.is_none() {
            // 默认单 lane 热路径：不再重复做 accepting/active 查询与数组填装.
            return if batched {
                self.main.emit_batched(py, record)
            } else {
                self.main.emit(py, record)
            };
        }
        // 非 isolation 时 side 为空，但 filtered lane 仍可能独立存在.
        let side = if self.isolate.load(Ordering::Acquire) {
            side
        } else {
            None
        };
        let main_accepting = self.main.accepting();
        let side_accepting = side.is_some_and(|worker| worker.accepting());
        let filtered_accepting = filtered.is_some_and(|worker| worker.accepting());
        if !main_accepting && !side_accepting && !filtered_accepting {
            // 所有组都已关停：交给 main 走 stderr 兜底.
            return if batched {
                self.main.emit_batched(py, record)
            } else {
                self.main.emit(py, record)
            };
        }
        let main_active = main_accepting && self.main.active();
        let side = side.filter(|worker| side_accepting && worker.active());
        let filtered = filtered.filter(|worker| filtered_accepting && worker.active());
        let mut targets: [Option<&Arc<RuntimeInner>>; 3] = [None; 3];
        let mut count = 0usize;
        if main_active {
            targets[count] = Some(&self.main);
            count += 1;
        }
        if let Some(worker) = side {
            targets[count] = Some(worker);
            count += 1;
        }
        if let Some(worker) = filtered {
            targets[count] = Some(worker);
            count += 1;
        }
        if count == 0 {
            // 所有组都不接收：交给 main 决定兜底，保持口径一致.
            return if batched {
                self.main.emit_batched(py, record)
            } else {
                self.main.emit(py, record)
            };
        }
        let last = count - 1;
        let mut source = Some(record);
        let mut any = false;
        for (index, worker) in targets
            .iter()
            .take(count)
            .filter_map(|item| *item)
            .enumerate()
        {
            let needs_filter = worker.has_handler_filters();
            let mut record = if index == last {
                match source.take() {
                    Some(record) => record,
                    None => break,
                }
            } else {
                match source.as_ref() {
                    Some(record) => clone_record_for_worker(py, record, needs_filter),
                    None => break,
                }
            };
            if !needs_filter {
                record.filter = None;
            }
            any |= if batched {
                worker.emit_batched(py, record)
            } else {
                worker.emit(py, record)
            };
        }
        any
    }

    /// 跨组汇总队列预算：`(记录数, 字节数, 记录峰值, 字节峰值)`.
    pub fn queue_budget(&self) -> (usize, usize, usize, usize) {
        let mut records = 0usize;
        let mut bytes = 0usize;
        let mut peak_records = 0usize;
        let mut peak_bytes = 0usize;
        for worker in self.workers() {
            let (current_records, current_bytes, worker_peak_records, worker_peak_bytes) =
                worker.queue_budget();
            records = records.saturating_add(current_records);
            bytes = bytes.saturating_add(current_bytes);
            peak_records = peak_records.saturating_add(worker_peak_records);
            peak_bytes = peak_bytes.saturating_add(worker_peak_bytes);
        }
        (records, bytes, peak_records, peak_bytes)
    }

    pub fn max_queued_bytes(&self) -> usize {
        self.options.max_queued_bytes
    }

    /// 记录一次失败告警；
    /// 转发给 main 组，复用同一套限频.
    pub fn fail_once(&self, message: String) {
        self.main.fail_once(message);
    }

    pub fn handlers_snapshot(&self) -> Arc<Vec<Arc<HandlerState>>> {
        let mut handlers = self.main.handlers_snapshot().as_ref().clone();
        if let Some(side) = self.side_worker() {
            handlers.extend(side.handlers_snapshot().iter().cloned());
        }
        if let Some(filtered) = self.filtered_worker() {
            handlers.extend(filtered.handlers_snapshot().iter().cloned());
        }
        Arc::new(handlers)
    }

    /// 挂载 handler 到所有活跃组.
    ///
    /// 参数：`handler` 是目标 handler；
    /// `timeout` 是共享等待预算.
    /// 返回值：所有必须挂载的组都确认成功为 `true`.
    /// 错误：`handler` 不是 `tracing_logger.protocol.Handler` 时抛 `TypeError`；
    /// writer 线程内调用会抛 `RuntimeError`.
    pub fn add_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.check_caller("add_handler")?;
        // 在挂载前校验协议类型：标准库 logging.Handler 也有 name/sink? 没有 sink，
        // 直接取属性只会得到 "'None' is not an instance of 'str'" 之类不可操作的错误.
        let handler_cls = py.import("tracing_logger.protocol")?.getattr("Handler")?;
        let bound = handler.bind(py);
        if !bound.is_instance(&handler_cls)? {
            return Err(PyTypeError::new_err(format!(
                "handler must be a tracing_logger.protocol.Handler, got {}; standard-library \
                 logging.Handler uses emit()/handle() and cannot be attached directly",
                type_name(bound)
            )));
        }
        if self.stopping.load(Ordering::Acquire) {
            return Ok(false);
        }
        if self.main.discarded()
            || self.side_worker().is_some_and(|side| side.discarded())
            || self
                .filtered_worker()
                .is_some_and(|filtered| filtered.discarded())
        {
            // fork 子进程：add_lock 可能被父进程线程持有，不能取锁.
            return Ok(false);
        }
        let deadline = timeout_deadline(timeout.unwrap_or(self.main.shutdown_timeout))?;
        let _guard = lock_unblocked(py, &self.add_lock, deadline)?;
        if self.stopping.load(Ordering::Acquire) {
            return Ok(false);
        }
        let bound = handler.bind(py);
        // 唯一性必须跨所有 lane 检查：带过滤器的 handler 可能直接进入 filtered lane，
        // 若只在目标 lane 内查重，就会允许与 main/side 中的 handler 重名或复用同一 sink.
        let name: String = bound.getattr("name")?.extract()?;
        let sink = bound.getattr("sink")?;
        let duplicate = self.handlers_snapshot().iter().any(|existing| {
            existing.name == name || std::ptr::eq(existing.sink.bind(py).as_ptr(), sink.as_ptr())
        });
        if duplicate {
            return Ok(false);
        }
        // 初始分 lane 后，动态加入的带过滤器 handler 只在 filtered lane 已存在时
        // 直接进入该 lane；否则保持原有 main/side 路由，不强行迁移.
        let has_filters = bound
            .getattr("filters")
            .ok()
            .and_then(|value| value.len().ok())
            .unwrap_or(0)
            > 0;
        if has_filters {
            if let Some(filtered) = self.filtered_worker() {
                return filtered.add_handler(py, handler, timeout);
            }
        }
        if !self.isolation_enabled {
            return self.main.add_handler(py, handler, timeout);
        }
        if !self.main.accepting() {
            // 关停已开始：不能再创建 side 组，否则它会活得比 stop 更久.
            return Ok(false);
        }
        let native = sink_is_native(&sink);
        if !self.is_isolated() {
            // isolation 已启用但当前只有一个 writer.
            // 只有 main 组是单一类型、且新 handler
            // 是另一类型时才拆组；
            // main 组本来就混合两种 handler（构建时未开 isolation）
            // 则保持原样，避免迁移记录.
            let states = self.main.handlers_snapshot();
            let main_has_native = states.iter().any(|existing| existing.is_native());
            let main_has_python = states.iter().any(|existing| !existing.is_native());
            let single_kind = main_has_native != main_has_python;
            if states.is_empty() || !single_kind || main_has_native == native {
                return self.main.add_handler(py, handler, timeout);
            }
            // 另一类型启动独立 side 组；
            // 不迁移已有 handler，切换期间不会丢记录或重复写.
            return self.create_side(py, bound, native);
        }
        if native == self.side_native.load(Ordering::Acquire) {
            if let Some(side) = self.side_worker() {
                return side.add_handler(py, handler, timeout);
            }
        }
        self.main.add_handler(py, handler, timeout)
    }

    /// 用单个 handler 创建可选 side 组.
    ///
    /// 两种场景共用：native-only logger 加第一个 Python handler，或 Python-only logger 加
    /// 第一个 native handler.`side_native` 告诉 emit/stop 该组是文件组还是 Python 组.
    fn create_side(
        &self,
        py: Python<'_>,
        bound: &Bound<'_, PyAny>,
        native: bool,
    ) -> PyResult<bool> {
        let state = Arc::new(HandlerState::from_py(py, bound)?);
        let label = if native { "native" } else { "python" };
        let side =
            RuntimeInner::spawn(format!("{}#{label}", self.name), vec![state], &self.options)?;
        if self.side.set(Arc::clone(&side)).is_err() {
            // add_lock 本应保证只 set 一次；
            // 若出现并发/状态损坏，宁可停掉新 side，
            // 也不要让一个没有路由的 writer 线程泄漏.
            let _ = side.stop(py, Some(self.options.shutdown_timeout));
            return Ok(false);
        }
        self.side_native.store(native, Ordering::Release);
        // Release 与 emit 的 acquire load 配对：看到 isolation=true 的线程一定能看到
        // side_native 和已发布的 side 组.
        self.isolate.store(true, Ordering::Release);
        if !self.main.accepting() {
            // 关停与创建 side 组并发：必须等 side 真正退出，0 秒超时可能只置了
            // closed 却让 writer 线程继续阻塞在 recv 上，导致线程泄漏.
            if !side
                .stop(py, Some(self.options.shutdown_timeout))
                .unwrap_or(false)
            {
                side.request_stop();
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// 从所有活跃组摘除 handler.
    ///
    /// 参数：`handler` 是目标 handler；
    /// `timeout` 是共享等待预算.
    /// 返回值：至少一组成功摘除为 `true`.
    pub fn remove_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.check_caller("remove_handler")?;
        if self.stopping.load(Ordering::Acquire) {
            return Ok(false);
        }
        if self.main.discarded()
            || self.side_worker().is_some_and(|side| side.discarded())
            || self
                .filtered_worker()
                .is_some_and(|filtered| filtered.discarded())
        {
            return Ok(false);
        }
        let deadline = timeout_deadline(timeout.unwrap_or(self.main.shutdown_timeout))?;
        let _guard = lock_unblocked(py, &self.add_lock, deadline)?;
        if self.stopping.load(Ordering::Acquire) {
            return Ok(false);
        }
        let target = handler.bind(py).as_ptr();
        let mut removed = false;
        let in_main = self
            .main
            .handlers_snapshot()
            .iter()
            .any(|existing| std::ptr::eq(existing.py.bind(py).as_ptr(), target));
        if in_main {
            removed |= self.main.remove_handler(
                py,
                handler.clone_ref(py),
                Some(remaining_seconds(deadline)),
            )?;
        }
        if let Some(side) = self.side_worker() {
            let in_side = side
                .handlers_snapshot()
                .iter()
                .any(|existing| std::ptr::eq(existing.py.bind(py).as_ptr(), target));
            if in_side {
                removed |= side.remove_handler(
                    py,
                    handler.clone_ref(py),
                    Some(remaining_seconds(deadline)),
                )?;
            }
        }
        if let Some(filtered) = self.filtered_worker() {
            let in_filtered = filtered
                .handlers_snapshot()
                .iter()
                .any(|existing| std::ptr::eq(existing.py.bind(py).as_ptr(), target));
            if in_filtered {
                removed |=
                    filtered.remove_handler(py, handler, Some(remaining_seconds(deadline)))?;
            }
        }
        Ok(removed)
    }

    /// 刷新所有组.
    /// 两组共享一个 deadline，避免总耗时变成 2×timeout.
    pub fn flush(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.check_caller("flush")?;
        let deadline = timeout_deadline(timeout.unwrap_or(self.shutdown_timeout))?;
        let mut ok = self.main.flush(py, Some(remaining_seconds(deadline)))?;
        if let Some(side) = self.side_worker() {
            ok &= side.flush(py, Some(remaining_seconds(deadline)))?;
        }
        if let Some(filtered) = self.filtered_worker() {
            ok &= filtered.flush(py, Some(remaining_seconds(deadline)))?;
        }
        Ok(ok)
    }

    /// 关停所有组.
    ///
    /// 先停 native 组：文件/错误日志必须先落盘；
    /// 慢速 Python 控制台不能先吃掉全部
    /// timeout.
    /// 若 native handler 被加到了 side 组（Python-only logger 后加文件 sink），
    /// 则先停 side.
    /// 两组共用同一 deadline.
    pub fn stop(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.check_caller("stop")?;
        let deadline = timeout_deadline(timeout.unwrap_or(self.shutdown_timeout))?;
        // 先关掉所有 lane 的新记录入口：随后逐组 stop 的间隙里不能再让生产者
        // 只投进仍接受的 lane，导致已关闭 lane 静默漏写.
        self.stopping.store(true, Ordering::Release);
        let mut ok;
        // filtered lane 可能混合 native/Python handler；先停它，避免慢过滤器
        // 吃掉全部预算，再按 native-first 规则停 main/side.
        ok = match self.filtered_worker() {
            Some(filtered) => filtered.stop(py, Some(remaining_seconds(deadline)))?,
            None => true,
        };
        if self.side_native.load(Ordering::Acquire) {
            ok &= match self.side_worker() {
                Some(side) => side.stop(py, Some(remaining_seconds(deadline)))?,
                None => true,
            };
            ok &= self.main.stop(py, Some(remaining_seconds(deadline)))?;
        } else {
            ok &= self.main.stop(py, Some(remaining_seconds(deadline)))?;
            if let Some(side) = self.side_worker() {
                ok &= side.stop(py, Some(remaining_seconds(deadline)))?;
            }
        }
        Ok(ok)
    }

    /// fork 子进程：通知所有组丢弃继承状态.
    pub fn discard_after_fork(&self) {
        self.main.discard_after_fork();
        if let Some(side) = self.side_worker() {
            side.discard_after_fork();
        }
        if let Some(filtered) = self.filtered_worker() {
            filtered.discard_after_fork();
        }
    }

    pub fn pending(&self) -> usize {
        self.workers().iter().map(|worker| worker.pending()).sum()
    }

    pub fn buffered_records(&self) -> usize {
        self.workers()
            .iter()
            .map(|worker| worker.buffered_records())
            .sum()
    }

    pub fn alive(&self) -> bool {
        self.workers().iter().all(|worker| worker.alive())
    }

    pub fn restarts(&self) -> usize {
        self.workers().iter().map(|worker| worker.restarts()).sum()
    }

    pub fn write_failures(&self) -> usize {
        self.workers()
            .iter()
            .map(|worker| worker.write_failures())
            .sum()
    }

    pub fn flush_failures(&self) -> usize {
        self.workers()
            .iter()
            .map(|worker| worker.flush_failures())
            .sum()
    }

    pub fn close_failures(&self) -> usize {
        self.workers()
            .iter()
            .map(|worker| worker.close_failures())
            .sum()
    }

    pub fn fallback_writes(&self) -> u64 {
        self.workers()
            .iter()
            .map(|worker| worker.fallback_writes())
            .sum()
    }

    /// 选择投递账本的代表 lane.
    ///
    /// 正常情况各 lane 的 emitted 相同；动态过滤器可能让 main 过滤记录而 filtered
    /// lane 实际写出，因此先比较 delivered，再比较 emitted，避免把已交付记录误报为
    /// filtered。跨 lane 各自交付不同子集时仍按代表 lane 统计，不承诺逐记录集合聚合。
    /// stderr 兜底只记在 main，因此没有 emitted 时也以 main 为准.
    fn accounting_worker(&self) -> Arc<RuntimeInner> {
        let workers = self.workers();
        let mut primary = Arc::clone(&self.main);
        let mut best = (0u64, 0u64);
        for worker in workers {
            let emitted: u64 = worker
                .emitted_counts()
                .into_iter()
                .fold(0u64, |sum, value| sum.saturating_add(value));
            let candidate = (worker.delivered(), emitted);
            if candidate > best {
                best = candidate;
                primary = worker;
            }
        }
        primary
    }

    pub fn accepted(&self) -> u64 {
        self.accounting_worker().accepted()
    }

    /// 至少一个 handler 成功写出的唯一记录数.
    pub fn delivered(&self) -> u64 {
        self.accounting_worker().delivered()
    }

    /// 被 handler 过滤器/级别区间排除、且没有触发兜底的唯一记录数.
    pub fn filtered(&self) -> u64 {
        self.accounting_worker().filtered()
    }

    /// 连 stderr 兜底都失败的唯一记录数.
    pub fn lost(&self) -> u64 {
        self.accounting_worker().lost()
    }

    pub fn sink_partial_failures(&self) -> u64 {
        self.workers()
            .iter()
            .map(|worker| worker.sink_partial_failures())
            .sum()
    }

    pub fn async_cancelled(&self) -> u64 {
        self.workers()
            .iter()
            .map(|worker| worker.async_cancelled())
            .sum()
    }

    /// 记录一条在 await 前被取消的异步记录.
    pub fn note_async_cancelled(&self) {
        self.main.note_async_cancelled();
    }

    /// logger 是否仍接受记录.`shutdown()` 之后 `isEnabledFor()` 应该返回 false，
    /// 否则业务代码会继续构造昂贵的消息，最后在 emit 时才被丢弃.
    pub fn is_accepting(&self) -> bool {
        !self.stopping.load(Ordering::Acquire)
            && (self.main.accepting()
                || self.side.get().is_some_and(|side| side.accepting())
                || self
                    .filtered
                    .get()
                    .is_some_and(|filtered| filtered.accepting()))
    }

    pub fn would_block(&self) -> bool {
        self.workers().iter().any(|worker| worker.would_block())
    }

    pub fn is_batching(&self) -> bool {
        self.main.is_batching()
            || self
                .side_worker()
                .is_some_and(|worker| worker.is_batching())
            || self
                .filtered
                .get()
                .is_some_and(|worker| worker.is_batching())
    }

    /// 按级别汇总已接受的记录数.
    ///
    /// 同一条记录会投递到每个活跃 lane；因此对每个级别取各 lane 的最大值，
    /// 而不是相加，否则启用 filtered lane 后 `health()["emitted"]` 会翻倍.
    pub fn emitted_counts(&self) -> [u64; 6] {
        let mut emitted = [0u64; 6];
        for worker in self.workers() {
            let worker_emitted = worker.emitted_counts();
            for (index, value) in worker_emitted.into_iter().enumerate() {
                emitted[index] = emitted[index].max(value);
            }
        }
        emitted
    }
}

/// Python 对象全部释放时的兜底.
///
/// 正常路径由 Python registry 显式 `stop()`；
/// 直接使用 `_core.Runtime` 的调用方可能不
/// stop 就丢对象.
/// 此时不能同步等待（drop 可能发生在任意线程/解释器收尾阶段），只发
/// 异步停止请求，让 writer 自己排空、flush、close 后退出.
impl Drop for RuntimeHandle {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.main.request_stop();
        if let Some(side) = self.side.get() {
            side.request_stop();
        }
        if let Some(filtered) = self.filtered.get() {
            filtered.request_stop();
        }
    }
}

/// Python 可见的 runtime 对象.
///
/// 构造时校验配置并启动 writer 组；
/// `emit/flush/stop/add_handler` 都委托给 RuntimeInner.
/// isolation 模式下内部有两个组，但对外仍是一个 Runtime.
#[pyclass(module = "tracing_logger._core", weakref)]
pub struct Runtime {
    inner: Arc<RuntimeHandle>,
    /// 异步 block 模式共用的有界 executor；`None` 时退回 `asyncio.to_thread`.
    async_runner: Option<Py<PyAny>>,
}

impl Runtime {
    /// 克隆内部运行时句柄，供 `Logger` 共享队列与 writer.
    pub fn inner(&self) -> Arc<RuntimeHandle> {
        Arc::clone(&self.inner)
    }

    /// 取异步日志专用 executor 的新引用.
    pub fn async_runner(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.async_runner
            .as_ref()
            .map(|executor| executor.clone_ref(py))
    }
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl Runtime {
    /// 创建 runtime 并启动 writer 组.
    ///
    /// 参数：`name` 是 logger 名；`handlers` 是初始 handler；`fmt`/`date_fmt` 是模板；
    /// `queue_size`/`max_queued_bytes` 是队列上限；
    /// `shutdown_timeout` 是关停预算；`worker_restarts`/`producer_batching`/`batch_size`/
    /// `batch_interval_ms` 控制 writer
    /// 重启与生产批处理；`isolate_python_sinks` 决定是否拆分文件/Python 两组 writer；
    /// `rate_limit` 是每秒入队上限.
    /// 错误：任一参数越界、模板非法、handler 重名/重复 sink 时抛 `ValueError`.
    /// 原因：所有校验集中在构造期，emit 热路径不再失败.
    #[new]
    #[pyo3(signature = (
        name,
        handlers,
        fmt,
        date_fmt,
        queue_size,
        shutdown_timeout,
        worker_restarts=1,
        producer_batching=false,
        batch_size=64,
        batch_interval_ms=1.0,
        isolate_python_sinks=false,
        max_queued_bytes=None,
        rate_limit=None,
        async_runner=None
    ))]
    fn new(
        py: Python<'_>,
        name: String,
        handlers: Vec<Py<PyAny>>,
        fmt: String,
        date_fmt: String,
        queue_size: usize,
        shutdown_timeout: f64,
        worker_restarts: usize,
        producer_batching: bool,
        batch_size: usize,
        batch_interval_ms: f64,
        isolate_python_sinks: bool,
        max_queued_bytes: Option<usize>,
        rate_limit: Option<u32>,
        async_runner: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        if queue_size == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_size must be > 0",
            ));
        }
        let max_queued_bytes = max_queued_bytes.unwrap_or_else(|| queue_size.saturating_mul(256));
        if max_queued_bytes == 0 || max_queued_bytes > MAX_PACKED_BYTES {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "max_queued_bytes exceeds the supported range",
            ));
        }
        if queue_size.saturating_add(batch_size.max(1)) > MAX_PACKED_RECORDS {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_size + batch_size exceeds the supported range",
            ));
        }
        if rate_limit == Some(0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "rate_limit must be > 0",
            ));
        }
        if shutdown_timeout <= 0.0 || Duration::try_from_secs_f64(shutdown_timeout).is_err() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "shutdown_timeout must be a positive finite number",
            ));
        }
        if batch_size == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "batch_size must be > 0",
            ));
        }
        if !batch_interval_ms.is_finite() || batch_interval_ms <= 0.0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "batch_interval_ms must be a positive finite number",
            ));
        }
        let batching = producer_batching;
        // 即使直接使用 _core.Runtime 也要钳位：低于 100µs 的定时器会忙循环.
        let batch_interval = Duration::from_secs_f64(batch_interval_ms.max(0.1) / 1000.0);
        let format = Arc::new(crate::format::compile_or_value_error(&fmt)?);
        let mut names = HashSet::new();
        let mut sinks: Vec<Py<PyAny>> = Vec::new();
        let mut states: Vec<Arc<HandlerState>> = Vec::with_capacity(handlers.len());
        for handler in &handlers {
            let bound = handler.bind(py);
            let state = HandlerState::from_py(py, bound)?;
            if !names.insert(state.name.clone()) {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "logger {name:?} has a duplicate handler name: {:?}",
                    state.name
                )));
            }
            if sinks
                .iter()
                .any(|sink| std::ptr::eq(sink.bind(py).as_ptr(), state.sink.bind(py).as_ptr()))
            {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "logger {name:?} cannot attach the same sink to two handlers"
                )));
            }
            sinks.push(state.sink.clone_ref(py));
            states.push(Arc::new(state));
        }
        let options = Arc::new(RuntimeOptions {
            queue_size,
            max_queued_bytes,
            budget: Arc::new(QueueBudget::new()),
            rate_limit: rate_limit.map(|limit| Arc::new(RateLimitState::new(limit))),
            shutdown_timeout,
            worker_restarts,
            batching,
            batch_size,
            batch_interval,
            format: Arc::clone(&format),
            date_fmt: date_fmt.clone(),
        });
        let mut filtered_states = Vec::new();
        let mut plain_states = Vec::new();
        for state in states {
            if state.has_filters() {
                filtered_states.push(state);
            } else {
                plain_states.push(state);
            }
        }
        let mut native_states = Vec::new();
        let mut python_states = Vec::new();
        for state in plain_states {
            if state.is_native() {
                native_states.push(state);
            } else {
                python_states.push(state);
            }
        }
        let isolate =
            isolate_python_sinks && !native_states.is_empty() && !python_states.is_empty();
        let (main_states, side_states) = if isolate {
            (native_states, python_states)
        } else {
            let mut all = native_states;
            all.extend(python_states);
            (all, Vec::new())
        };
        let main = RuntimeInner::spawn(name.clone(), main_states, &options)?;
        let side = if side_states.is_empty() {
            None
        } else {
            match RuntimeInner::spawn(format!("{name}#python"), side_states, &options) {
                Ok(side) => Some(side),
                Err(error) => {
                    // main 组已经启动；
                    // side 启动失败时必须让它真正收尾.
                    // 用 0 秒超时
                    // 可能只设置 closed，writer 仍持有 Arc 并阻塞在 recv，等于线程泄漏.
                    if !main
                        .stop(py, Some(options.shutdown_timeout))
                        .unwrap_or(false)
                    {
                        main.request_stop();
                    }
                    return Err(error);
                }
            }
        };
        let filtered = if filtered_states.is_empty() {
            None
        } else {
            match RuntimeInner::spawn(format!("{name}#filtered"), filtered_states, &options) {
                Ok(filtered) => Some(filtered),
                Err(error) => {
                    let timeout = Some(options.shutdown_timeout);
                    let _ = main.stop(py, timeout);
                    if let Some(side) = side.as_ref() {
                        let _ = side.stop(py, timeout);
                    }
                    return Err(error);
                }
            }
        };
        Ok(Self {
            inner: Arc::new(RuntimeHandle::new(
                name,
                main,
                side,
                filtered,
                options,
                isolate_python_sinks,
                isolate,
                async_runner.as_ref().map(|executor| executor.clone_ref(py)),
            )),
            async_runner,
        })
    }

    /// shutdown() 之后使用的永久关闭 runtime：写入走 stderr，不入队、不启线程.
    #[staticmethod]
    #[pyo3(signature = (fmt, date_fmt))]
    fn closed(fmt: String, date_fmt: String) -> PyResult<Self> {
        let format = Arc::new(crate::format::compile_or_value_error(&fmt)?);
        let options = Arc::new(RuntimeOptions {
            queue_size: 1,
            max_queued_bytes: usize::MAX,
            budget: Arc::new(QueueBudget::new()),
            rate_limit: None,
            shutdown_timeout: 0.0,
            worker_restarts: 0,
            batching: false,
            batch_size: 64,
            batch_interval: Duration::from_millis(1),
            format: Arc::clone(&format),
            date_fmt: date_fmt.clone(),
        });
        let (tx, rx) = bounded::<Msg>(1);
        let inner = Arc::new(RuntimeInner {
            name: "<closed>".to_string(),
            tx,
            rx,
            queue_size: 1,
            max_queued_bytes: usize::MAX,
            budget: Arc::clone(&options.budget),
            shutdown_timeout: 0.0,
            closed: AtomicBool::new(true),
            active_producers: AtomicUsize::new(0),
            sends_closed: AtomicBool::new(true),
            active_senders: AtomicUsize::new(0),
            stop_requested: AtomicBool::new(true),
            discarded: AtomicBool::new(true),
            worker_done: AtomicBool::new(true),
            pending: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            restarts: AtomicUsize::new(0),
            write_failures: AtomicUsize::new(0),
            flush_failures: AtomicUsize::new(0),
            close_failures: AtomicUsize::new(0),
            handlers: Mutex::new(Arc::new(Vec::new())),
            handler_filter_count: AtomicUsize::new(0),
            active: AtomicBool::new(false),
            handler_io: Mutex::new(()),
            handlers_closed: AtomicBool::new(true),
            handlers_close_ok: AtomicBool::new(true),
            shutdown_ok: AtomicBool::new(true),
            stop_lock: Mutex::new(()),
            stopped: AtomicBool::new(true),
            stop_issued: AtomicBool::new(true),
            timeout_counted: AtomicBool::new(false),
            emitted: std::array::from_fn(|_| AtomicU64::new(0)),
            fallback_writes: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            filtered: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            sink_partial_failures: AtomicU64::new(0),
            async_cancelled: AtomicU64::new(0),
            batching: false,
            batch_size: 64,
            batch_interval: Duration::from_millis(1),
            buffers_active: AtomicBool::new(false),
            buffers: Mutex::new(Vec::new()),
            runtime_id: NEXT_RUNTIME_ID.fetch_add(1, Ordering::Relaxed),
            warn_last: std::array::from_fn(|_| AtomicU64::new(0)),
            worker_restarts: 0,
            join: Mutex::new(None),
            format,
            date_fmt,
        });
        Ok(Self {
            inner: Arc::new(RuntimeHandle::new(
                "<closed>".to_string(),
                inner,
                None,
                None,
                options,
                false,
                false,
                None,
            )),
            async_runner: None,
        })
    }

    /// 当前 handler 快照；
    /// 返回新元组.
    #[getter]
    fn handlers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let snapshot = self.inner.handlers_snapshot();
        let items: Vec<Py<PyAny>> = snapshot
            .iter()
            .map(|handler| handler.py.clone_ref(py))
            .collect();
        Ok(PyTuple::new(py, items)?.unbind())
    }

    /// 队列中待处理记录数（批量消息按记录条数计）.
    #[getter]
    fn pending(&self) -> usize {
        self.inner.pending()
    }

    /// 所有 writer 组是否仍存活.
    #[getter]
    fn alive(&self) -> bool {
        self.inner.alive()
    }

    /// writer 异常退出后的累计重启次数.
    #[getter]
    fn restarts(&self) -> usize {
        self.inner.restarts()
    }

    /// handler 写入失败次数.
    #[getter]
    fn write_failures(&self) -> usize {
        self.inner.write_failures()
    }

    /// handler 刷新失败次数.
    #[getter]
    fn flush_failures(&self) -> usize {
        self.inner.flush_failures()
    }

    /// handler 关闭失败次数.
    #[getter]
    fn close_failures(&self) -> usize {
        self.inner.close_failures()
    }

    /// 部分落点失败次数：一批记录中至少一个 handler 写失败，但不是全部失败.
    #[getter]
    fn sink_partial_failures(&self) -> u64 {
        self.inner.sink_partial_failures()
    }

    /// 只能写到 stderr 兜底的记录批次数.
    #[getter]
    fn fallback_writes(&self) -> u64 {
        self.inner.fallback_writes()
    }

    /// 队列当前是否已满.
    #[getter]
    fn would_block(&self) -> bool {
        self.inner.would_block()
    }

    /// 配置的关停预算（秒）.
    #[getter]
    fn shutdown_timeout(&self) -> f64 {
        self.inner.shutdown_timeout
    }

    /// 刷新所有 writer 组；
    /// `timeout` 是总预算，`None` 用配置值.
    ///
    /// 返回值：全部排空并 flush 成功为 `true`.
    #[pyo3(signature = (timeout=None))]
    fn flush(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.inner.flush(py, timeout)
    }

    /// 关停 writer 组并 close handler；
    /// `timeout` 是总预算.
    ///
    /// 返回值：干净收尾为 `true`.
    #[pyo3(signature = (timeout=None))]
    fn stop(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.inner.stop(py, timeout)
    }

    /// 挂载 handler，等待 writer 确认；
    /// `timeout` 为 `None` 时用配置值.
    ///
    /// 错误：`handler` 不是本库 `Handler` 时抛 `TypeError`.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn add_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.inner.add_handler(py, handler, timeout)
    }

    /// 刷新已挂载 handler 的过滤器快照；`addFilter`/`removeFilter` 在挂载后调用.
    ///
    /// 返回值：找到该 handler 并刷新成功为 `true`；未挂载或已关停为 `false`.
    fn refresh_handler_filters(&self, py: Python<'_>, handler: Py<PyAny>) -> bool {
        self.inner.refresh_handler_filters(py, handler.bind(py))
    }

    /// 摘除 handler，等待 writer 确认；
    /// `timeout` 为 `None` 时用配置值.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn remove_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.inner.remove_handler(py, handler, timeout)
    }

    /// fork 子进程：丢弃继承的 writer/队列与句柄.
    fn discard_after_fork(&self) {
        self.inner.discard_after_fork();
    }

    /// 入队一条预格式化记录；
    /// 供 `Logger` 与异步 emit 辅助方法使用.
    ///
    /// 参数：`level_no` 是数值级别；
    /// `text` 是已渲染文本.
    /// 返回值：真正入队为 `true`；
    /// 关停/超限/限流时返回 `false`.
    fn emit(&self, py: Python<'_>, level_no: i32, text: String) -> bool {
        self.inner.emit(py, Record::plain(level_no, text))
    }

    /// 调试表示；
    /// 读取 pending/alive 不阻塞 writer.
    fn __repr__(&self) -> String {
        format!(
            "Runtime(name={:?}, pending={}, alive={})",
            self.inner.name,
            self.inner.pending(),
            self.inner.alive()
        )
    }
}

/// 把 Python 对象转成 Rust String；
/// 孤立代理项转成 `\udxxx` 文本，而不是 U+FFFD.
///
/// 参数：`value` 是任意 Python 对象.
/// 返回值：`str` 直接转换；
/// 其他对象调用 `str()`
/// 失败时返回空串.
pub fn py_string(value: &Bound<'_, PyAny>) -> String {
    crate::format::py_str(value)
}

/// 取 Python 对象的类型名，用于可操作的错误信息.
///
/// 参数：`value` 是任意 Python 对象.
/// 返回值：类型名；取不到时返回 `<unknown>`.
pub(crate) fn type_name(value: &Bound<'_, PyAny>) -> String {
    value
        .get_type()
        .name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "<unknown>".to_string())
}
