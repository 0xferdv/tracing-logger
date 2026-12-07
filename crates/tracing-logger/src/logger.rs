//! Python `Logger` 门面.
//!
//! 同步方法只做：级别过滤 -> 异常信息解析 -> caller 捕获（模板需要时）-> 格式化 ->
//! 入队.
//! 文件句柄、sink 锁和 writer 协调都不在这里.
//!
//! `a*` 方法返回 awaitable：调用时不格式化；
//! 只有在 await 时才渲染并入队，未 await
//! 的协程不产生日志. 异步背压走进程级有界 executor（Python 侧
//! `_offload_async_log`）；在途任务满时 await 等待槽位，不丢记录，也不阻塞
//! 事件循环.
//!
//! 字符串策略：孤立代理项（如 `surrogateescape` 解出的文件名）转成
//! `\udxxx` 文本，不替换成 U+FFFD，避免日志内容不可逆损坏.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pyo3::exceptions::{PyKeyError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyBytes, PyDict, PyFloat, PyFrozenSet, PyInt, PyList, PySet, PyString, PyTuple,
};

use crate::format::{self, CallerInfo, CompiledFormat};
use crate::py_runtime::{
    FilterContext, FilterRender, FilterSource, Record, Runtime, RuntimeHandle,
};

/// `extra=` 不允许覆盖的内置字段.
///
/// 与标准库 `LogRecord` 的保留属性同理：允许覆盖会让模板字段与 JSON 结构
/// 出现两个来源，排障时无法判断哪个值是真的.
const RESERVED_EXTRA_KEYS: &[&str] = &[
    "asctime",
    "msg",
    "args",
    "exc_info",
    "exc_text",
    "sinfo",
    "msecs",
    "process",
    "thread",
    "threadName",
    "module_chain",
    "lineno",
    "levelname",
    "message",
    "name",
    "filename",
    "module",
    "pathname",
    "funcName",
    "levelno",
    "created",
    "relativeCreated",
    "processName",
    "taskName",
    "schema",
    "time",
    "level",
    "logger",
    "pid",
    "file",
    "line",
    "exception",
    "exception_type",
    "exception_message",
];

/// 全局禁用阈值：`level_no <= DISABLE_LEVEL` 的记录直接跳过.
///
/// 与标准库 `logging.disable()` 一致，进程级生效；
/// 0 表示不额外禁用（默认），`disable(50)` 会连 CRITICAL 一起关掉.
static DISABLE_LEVEL: AtomicI32 = AtomicI32::new(0);

/// 设置全局禁用阈值，返回旧值.
pub fn set_disable_level(level: i32) -> i32 {
    DISABLE_LEVEL.swap(level, Ordering::Relaxed)
}

/// 当前级别是否被全局 `disable()` 拦下.
fn is_disabled(level_no: i32) -> bool {
    level_no <= DISABLE_LEVEL.load(Ordering::Relaxed)
}

/// 依次调用过滤器；任一返回假值即拒绝.
///
/// 参数：`record` 是 `logging.LogRecord`；`filters` 是对象列表.
/// 返回：全部通过为 `true`.
/// 错误：过滤器异常原样返回.
pub(crate) fn apply_filter_list(
    py: Python<'_>,
    record: &Bound<'_, PyAny>,
    filters: &[Py<PyAny>],
) -> PyResult<bool> {
    for filter in filters {
        let bound = filter.bind(py);
        let result = match bound.getattr("filter") {
            Ok(method) if method.is_callable() => method.call1((record,))?,
            _ => bound.call1((record,))?,
        };
        if !result.is_truthy()? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// 校验 `extra=` 的键类型与保留字.
///
/// 参数：`extra` 是调用方传入的字典；`None` 直接通过.
/// 错误：键不是字符串时返回 `TypeError`；覆盖内置字段时返回 `KeyError`
/// （与标准库一致，迁移代码常按 `KeyError` 兜底）.
fn validate_extra(extra: Option<&Bound<'_, PyDict>>) -> PyResult<()> {
    let Some(extra) = extra else {
        return Ok(());
    };
    for (key, _) in extra.iter() {
        let key = match key.cast::<pyo3::types::PyString>() {
            Ok(text) => match text.to_str() {
                // 普通键直接借用，避免 JSON 路径在预算检查前复制巨型键.
                Ok(text) => text,
                Err(_) => {
                    // 保留字全是 ASCII；含孤立代理项的键不可能命中保留字，
                    // 无需为了校验先分配 backslashreplace 文本.
                    continue;
                }
            },
            Err(_) => {
                return Err(PyTypeError::new_err(format!(
                    "extra keys must be strings, got {}",
                    crate::py_runtime::type_name(&key)
                )));
            }
        };
        if RESERVED_EXTRA_KEYS.contains(&key) {
            // 与标准库一致：extra 不能覆盖 LogRecord 字段/输出字段；
            // 标准库用 KeyError，迁移代码常按该类型兜底.
            return Err(PyKeyError::new_err(format!(
                "attempt to overwrite '{key}' in LogRecord"
            )));
        }
    }
    Ok(())
}

/// 构造标准库 `logging.LogRecord`.
///
/// 参数：`name` 是 logger 名；`msg`/`args` 是过滤后的消息；
/// `caller`/`exc_info`/`stack_info` 是调用时固定的上下文；`extra` 展开成记录属性.
/// 返回：新 `LogRecord`.
/// 原因：同步与异步路径共用同一套字段，避免两边行为漂移.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_filter_log_record<'py>(
    py: Python<'py>,
    name: &str,
    level_no: i32,
    msg: &Bound<'py, PyAny>,
    args: &Bound<'py, PyTuple>,
    caller: &CallerInfo,
    exc_info: Option<&Py<PyAny>>,
    stack_info: Option<&str>,
    extra: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    let kwargs = PyDict::new(py);
    kwargs.set_item("name", name)?;
    kwargs.set_item("level", level_no)?;
    kwargs.set_item("pathname", caller.pathname())?;
    kwargs.set_item("lineno", caller.lineno())?;
    kwargs.set_item("msg", msg)?;
    kwargs.set_item("args", args)?;
    kwargs.set_item("exc_info", exc_info.map(|info| info.bind(py)))?;
    kwargs.set_item("func", caller.func())?;
    kwargs.set_item("sinfo", stack_info)?;
    let record = py
        .import("logging")?
        .getattr("LogRecord")?
        .call((), Some(&kwargs))?;
    if let Some(extra) = extra {
        for (key, value) in extra.iter() {
            let key = key.cast::<pyo3::types::PyString>()?;
            let key = crate::format::string_to_rust(key)?;
            record.setattr(key, value)?;
        }
    }
    Ok(record)
}

/// 标准库 `LogRecord` 自带字段；过滤器新增的属性不在此列表时视为动态 extra.
const LOG_RECORD_FIELDS: &[&str] = &[
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "sinfo",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "taskName",
    "message",
];

/// 取出过滤器最终生效的 extra 字典.
///
/// 参数：`log_record` 是过滤器运行后的记录；`original` 是调用方传入的 extra.
/// 返回：按标准库语义从记录属性重建的 extra；没有动态字段时为 `None`.
/// 原因：标准库把 extra 展开成普通属性，不存在 `record.extra` 字段；
/// 这里只读取 `__dict__` 中的非内置属性，保证与自定义 Formatter 的模型一致.
pub(crate) fn record_extra<'py>(
    log_record: &Bound<'py, PyAny>,
    original: Option<&Bound<'py, PyDict>>,
) -> PyResult<Option<Bound<'py, PyDict>>> {
    let empty = PyDict::new(log_record.py());
    let original = original.unwrap_or(&empty);
    let had_original = original.len() > 0;
    let merged = original.copy()?;
    // 原始 extra 字段可能被过滤器改写或删除.
    for (key, _) in original.iter() {
        let Ok(key) = key.extract::<String>() else {
            continue;
        };
        match log_record.getattr(key.as_str()) {
            Ok(value) => merged.set_item(key, value)?,
            Err(_) => merged.del_item(key.as_str())?,
        }
    }
    // 过滤器新增的属性同样属于 extra；跳过 LogRecord 内置字段.
    if let Ok(record_dict) = log_record.getattr("__dict__") {
        if let Ok(record_dict) = record_dict.cast::<PyDict>() {
            for (key, value) in record_dict.iter() {
                let Ok(key) = key.extract::<String>() else {
                    continue;
                };
                if LOG_RECORD_FIELDS.contains(&key.as_str()) {
                    continue;
                }
                if original.contains(key.as_str())? {
                    continue;
                }
                merged.set_item(key, value)?;
            }
        }
    }
    if !had_original && merged.len() == 0 {
        return Ok(None);
    }
    Ok(Some(merged))
}

/// 估算一个 Python 对象的浅层内存占用.
///
/// 只覆盖常见容器/文本类型；任意对象按固定开销计.不递归遍历：
/// 深遍历会引入无界 CPU/递归风险，而且 `extra` 里嵌套的自定义对象本来就没有
/// 可证明的上界.该值是队列预算的估算依据，不是内存安全边界.
fn shallow_py_size(value: &Bound<'_, PyAny>) -> usize {
    if let Ok(text) = value.cast::<PyString>() {
        // Python str 每字符 1–4 字节；按 4 字节上界估算.
        return text.len().unwrap_or(0).saturating_mul(4);
    }
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return bytes.len().unwrap_or(0);
    }
    if let Ok(items) = value.cast::<PyList>() {
        return items.len().saturating_mul(16).saturating_add(64);
    }
    if let Ok(items) = value.cast::<PyTuple>() {
        return items.len().saturating_mul(16).saturating_add(64);
    }
    if let Ok(items) = value.cast::<PyDict>() {
        return items.len().saturating_mul(32).saturating_add(128);
    }
    128
}

/// 估算 handler 过滤器上下文的常驻字节数.
///
/// 参数：`message_len` 是已格式化正文长度；`extra` 用于按键与浅层值估算；
/// `stack_len` 是 stack_info 长度；`has_exc` 表示是否保留异常 tuple.
/// 返回：队列预算使用的保守估值.
/// 原因：Python 对象无法精确测量；至少把正文、extra 的键与常见值类型计入，
/// 避免启用过滤器后字节预算严重低估.嵌套在自定义对象里的数据仍可能超出估算，
/// `max_queued_bytes` 因此是预算而不是硬上限.
pub(crate) fn estimate_filter_bytes(
    message_len: usize,
    extra: Option<&Bound<'_, PyDict>>,
    stack_len: usize,
    has_exc: bool,
) -> usize {
    let extra_bytes = extra
        .map(|dict| {
            // 每项至少付出一个字典条目 + 指针的开销，再叠加键/值的浅层大小.
            let mut total = dict.len().saturating_mul(128);
            for (key, value) in dict.iter() {
                total = total
                    .saturating_add(shallow_py_size(key.as_any()))
                    .saturating_add(shallow_py_size(&value));
            }
            total
        })
        .unwrap_or(0);
    2048usize
        .saturating_add(message_len)
        .saturating_add(extra_bytes)
        .saturating_add(stack_len)
        .saturating_add(if has_exc { 512 } else { 0 })
}

/// 把过滤器最终生效的 args 保存成 handler 重渲染可用的 tuple.
///
/// 参数：`py` 是解释器；`args` 是原始 tuple 或过滤器写入的 Mapping/标量.
/// 返回：原始 tuple 原样保留；非 tuple 真值包成单元素 tuple，假值用空 tuple.
/// 原因：`FilterSource` 保持原有 tuple 存储以缩小改动面；`format_message` 对单元素
/// Mapping 会按标准库语义解包，空 Mapping 则保持原文.
fn filter_source_args(py: Python<'_>, args: &Bound<'_, PyAny>) -> PyResult<Py<PyTuple>> {
    if let Ok(tuple) = args.cast::<PyTuple>() {
        return Ok(tuple.clone().unbind());
    }
    if args.is_truthy()? {
        Ok(PyTuple::new(py, [args.clone()])?.unbind())
    } else {
        Ok(PyTuple::empty(py).unbind())
    }
}

/// Python 侧 `Logger` 门面.
///
/// 只持有不可变配置和运行时句柄；
/// 所有会阻塞的操作（添加/摘除 handler、flush、
/// stop）都转发给 `RuntimeHandle`，由 writer 线程协调.
/// 级别用原子值读取，
/// 热路径不加锁，也不访问注册表.
///
/// 参数：由 `Runtime` 构造并注入模板与日期格式；
/// 业务代码不应直接实例化.
#[pyclass(module = "tracing_logger._core")]
pub struct Logger {
    /// logger 名称；
    /// 用于模板渲染、JSON 字段与健康快照.
    name: String,
    /// logger 名哈希；前缀缓存键使用，避免每条记录重复计算.
    logger_hash: u64,
    /// 数值级别；
    /// Relaxed 读足够，级别变化不需要与记录发布建立同步关系.
    level: AtomicI32,
    /// `exception()` 是否附加 traceback.
    with_traceback: bool,
    /// ERROR/CRITICAL 是否自动捕获当前线程正在处理的异常.
    auto_exc_info: bool,
    /// 运行时句柄；
    /// logger 只借用队列/writer，不拥有它们.
    runtime: Arc<RuntimeHandle>,
    /// 编译后的模板；
    /// 构造时从运行时复制，之后保持不变，可跨线程共享.
    format: Arc<CompiledFormat>,
    /// 时间戳格式；
    /// 模板渲染时使用.
    date_fmt: String,
    /// 输出 JSON Lines 而不是文本模板.
    json: bool,
    /// `add_sink` 生成 handler 名称的序号，保证同一 logger 内不重名.
    handler_seq: AtomicUsize,
    /// 标准库风格的记录过滤器；空列表时热路径只读一个原子计数.
    filters: Mutex<Vec<Py<PyAny>>>,
    /// `filters` 的快速判空，避免每条日志都取锁.
    filter_count: AtomicUsize,
    /// 格式化或 `extra` 校验失败次数；
    /// `extra` 校验失败会抛回调用方，渲染失败只计数并写 stderr 诊断（stdlib
    /// `handleError` 语义），计数器让健康快照能对账.
    ///
    /// 与异步记录共享：`PendingRecord` 在 await 时格式化失败也计入同一计数器.
    format_failures: Arc<AtomicU64>,
}

#[allow(clippy::too_many_arguments)]
impl Logger {
    /// 是否注册了过滤器.
    ///
    /// 返回值：`true` 表示后续日志需要构造 `logging.LogRecord` 并调用 Python.
    /// 原因：过滤器是低频扩展点，用原子计数把零过滤器的热路径成本压到一次 load.
    fn has_filters(&self) -> bool {
        self.filter_count.load(Ordering::Acquire) > 0
    }

    /// 构造标准库 `logging.LogRecord`，供用户过滤器读取/判断.
    ///
    /// 参数：`caller` 是调用点；`extra` 会复制成 record 属性；
    /// `stack_info` 是已格式化的调用栈.
    /// 返回：新 `LogRecord`；构造失败时返回 Python 异常.
    /// 原因：直接复用标准库类型，`logging.Filter`、自定义 formatter 与生态代码无需适配.
    fn build_log_record<'py>(
        &self,
        py: Python<'py>,
        level_no: i32,
        msg: &Bound<'py, PyAny>,
        args: &Bound<'py, PyTuple>,
        caller: &CallerInfo,
        exc_info: Option<&Py<PyAny>>,
        stack_info: Option<&str>,
        extra: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        build_filter_log_record(
            py, &self.name, level_no, msg, args, caller, exc_info, stack_info, extra,
        )
    }

    /// 依次调用用户过滤器；任一返回假值即拒绝该记录.
    ///
    /// 参数：`record` 是标准库 `LogRecord`.
    /// 返回：全部过滤器通过为 `true`.
    /// 错误：过滤器抛出的异常原样传回调用方；不在日志热路径里吞掉用户错误.
    fn apply_filters(&self, py: Python<'_>, record: &Bound<'_, PyAny>) -> PyResult<bool> {
        let filters: Vec<Py<PyAny>> = {
            let guard = self
                .filters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.iter().map(|filter| filter.clone_ref(py)).collect()
        };
        apply_filter_list(py, record, &filters)
    }
    /// 解析显式 `exc_info`，或按 `auto_exc_info` 取当前线程正在处理的异常.
    ///
    /// 只有在 ERROR/CRITICAL 且没有显式传入时才调用 `sys.exc_info()`，避免每条普通
    /// 日志都进入 Python 调用.
    fn effective_exc_info(
        &self,
        py: Python<'_>,
        level_no: i32,
        provided: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<Py<PyAny>>> {
        if provided.is_some() {
            return format::normalize_exc_info(py, provided);
        }
        if self.auto_exc_info && (level_no == format::ERROR || level_no == format::CRITICAL) {
            return format::active_exc_info(py);
        }
        Ok(None)
    }

    /// 渲染一条同步记录.
    ///
    /// 参数：`level_no` 是数值级别；
    /// `msg`/`args` 是 Python 消息与参数
    /// `exc_info` 是已解析
    /// 的异常；
    /// `caller` 是调用点信息.
    /// 返回值：格式化成功时返回记录；
    /// 失败时返回异常，由 `log_at` 计数并按 stdlib `handleError` 语义输出诊断，
    /// 不向业务线程抛出.
    fn render_record(
        &self,
        py: Python<'_>,
        level_no: i32,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyAny>,
        exc_info: Option<Py<PyAny>>,
        caller: CallerInfo,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: Option<String>,
    ) -> PyResult<Record> {
        let message = if self.json {
            format::format_message_bounded(py, msg, args, format::MAX_SANITIZED_BYTES)?
        } else {
            format::format_message(py, msg, args)?
        };
        // 时间戳在调用线程采样一次；JSON 与 handler 过滤器重渲染共用它，
        // 保证同步、异步和不同 handler 的日志时间一致.
        let created_ns = format::now_ns();
        let message_len = message.len();
        // handler 过滤器需要原始 msg/args/extra；生产者只保存引用，
        // 真正构造 `LogRecord` 的时机推迟到某个挂了过滤器的 handler 实际写入时.
        // 这样没有过滤器的 handler 不付成本，过滤器也能按 stdlib 语义修改
        // `levelno` 后进入更高阈值的 handler.
        let filter_context = if self.runtime.has_handler_filters() {
            // 过滤器在写线程才构造 LogRecord；这里先浅拷贝 extra，
            // 保证调用返回后修改原字典不会改变已经“发出”的那条记录.
            let filter_extra = match extra {
                Some(dict) => Some(dict.copy()?.unbind()),
                None => None,
            };
            Some((
                created_ns,
                Arc::new(FilterContext::new(
                    FilterSource {
                        levelno: level_no,
                        logger_name: self.name.clone(),
                        msg: msg.clone().unbind(),
                        args: filter_source_args(py, args)?,
                        exc_info: exc_info.as_ref().map(|exc| exc.clone_ref(py)),
                        stack_info: stack_info.clone(),
                        extra: filter_extra.as_ref().map(|dict| dict.clone_ref(py)),
                        caller: caller.clone(),
                    },
                    FilterRender {
                        created_ns,
                        caller: caller.clone(),
                        include_traceback: self.with_traceback,
                        json: self.json,
                        logger_hash: self.logger_hash,
                        extra: filter_extra,
                        stack_info: stack_info.clone(),
                    },
                    estimate_filter_bytes(
                        message_len,
                        extra,
                        stack_info.as_deref().map(str::len).unwrap_or(0),
                        exc_info.is_some(),
                    ),
                )),
            ))
        } else {
            None
        };
        let filter = filter_context
            .as_ref()
            .map(|(_created_ns, context)| Arc::clone(context));
        if self.json {
            let mut message = message;
            if let Some(stack) = stack_info.as_deref() {
                if !stack.is_empty() {
                    message.push('\n');
                    message.push_str(stack);
                }
            }
            let text = render_json(
                py,
                created_ns,
                &self.name,
                level_no,
                message,
                caller,
                exc_info,
                self.with_traceback,
                extra,
            )?;
            return Ok(Record {
                levelno: level_no,
                text,
                filter,
            });
        }
        let input = format::RenderInput {
            logger_name: &self.name,
            logger_hash: self.logger_hash,
            levelno: level_no,
            message,
            caller,
            exc_info,
            include_traceback: self.with_traceback,
            extra: extra.map(|dict| dict.clone().unbind()),
            stack_info,
        };
        let text =
            format::render_with_created(py, &self.format, &self.date_fmt, input, created_ns)?;
        Ok(Record {
            levelno: level_no,
            text,
            filter,
        })
    }

    /// 同步写入路径.
    ///
    /// 顺序经过校准：级别过滤在格式化之前；
    /// caller 只在模板需要时捕获；
    /// 异常信息只在 ERROR/CRITICAL 解析.
    /// `extra` 校验失败仍抛回调用方（与 stdlib 的保留字段冲突语义一致）；
    /// 渲染/格式化失败计入 `format_failures` 并写 stderr 诊断，
    /// 不打断业务线程.
    fn log_at(
        &self,
        py: Python<'_>,
        level_no: i32,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        if level_no < self.level.load(Ordering::Relaxed) || is_disabled(level_no) {
            return Ok(());
        }
        if let Err(error) = validate_extra(extra) {
            self.format_failures.fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        let exc = match self.effective_exc_info(py, level_no, exc_info) {
            Ok(exc) => exc,
            Err(error) => {
                return Err(error);
            }
        };
        let filtered = self.has_filters();
        let caller = if self.json
            || self.format.needs.caller
            || filtered
            || self.runtime.has_handler_filters()
        {
            CallerInfo::capture(py, stack_level)
        } else {
            CallerInfo::default()
        };
        let mut stack = if stack_info {
            match format::stack_info(py, stack_level) {
                Ok(stack) => Some(stack),
                Err(error) => {
                    return Err(error);
                }
            }
        } else {
            None
        };
        let mut level_no = level_no;
        let mut exc = exc;
        let mut filtered_extra: Option<Bound<'_, PyDict>> = None;
        let filtered_pair = if filtered {
            let log_record = self.build_log_record(
                py,
                level_no,
                msg,
                args,
                &caller,
                exc.as_ref(),
                stack.as_deref(),
                extra,
            )?;
            if !self.apply_filters(py, &log_record)? {
                return Ok(());
            }
            // 标准库允许过滤器修改 LogRecord；msg/args/level_no 回写到渲染路径，
            // exc_info/stack_info/extra 同样回写，保证模板与 JSON 反映过滤结果.
            let filtered_level = log_record.getattr("levelno")?.extract::<i32>()?;
            let filtered_msg = log_record.getattr("msg")?;
            let filtered_args = log_record.getattr("args")?;
            let exc_value = log_record.getattr("exc_info")?;
            exc = format::normalize_exc_info(py, Some(&exc_value))?;
            let stack_value = log_record.getattr("stack_info")?;
            stack = if stack_value.is_none() {
                None
            } else {
                Some(format::py_str(&stack_value))
            };
            filtered_extra = record_extra(&log_record, extra)?;
            level_no = filtered_level;
            Some((filtered_msg, filtered_args))
        } else {
            None
        };
        let (msg, args): (&Bound<'_, PyAny>, &Bound<'_, PyAny>) = match &filtered_pair {
            Some((filtered_msg, filtered_args)) => (filtered_msg, filtered_args),
            None => (msg, args),
        };
        let render_extra: Option<&Bound<'_, PyDict>> = filtered_extra.as_ref().or(extra);
        let record =
            match self.render_record(py, level_no, msg, args, exc, caller, render_extra, stack) {
                Ok(record) => record,
                Err(error) => {
                    self.format_failures.fetch_add(1, Ordering::Relaxed);
                    report_format_failure(py, &error, &self.name, level_no, msg, args);
                    return Ok(());
                }
            };
        if log_batch {
            self.runtime.emit_batched(py, record);
        } else {
            self.runtime.emit(py, record);
        }
        Ok(())
    }

    /// 异步预捕获：调用时固定 caller 和异常，await 时才格式化/入队.
    ///
    /// 这样 `lineno` 仍指向业务代码，而不是 await 位置；
    /// 未 await 的协程不产生副作用.
    ///
    /// 参数：`level_no` 是数值级别；
    /// `msg`/`args` 是 Python 消息与参数
    /// `exc_info` 是
    /// 调用方显式传入的异常信息.
    /// 返回值：级别被过滤或异常解析失败时返回已完成的 `ReadyAwaitable`；
    /// 否则返回 `PendingRecord`（有 async runner 时包装为进程级有界 executor 调用；
    /// 直接构造的 Runtime 才退回 `asyncio.to_thread`）.
    fn prepare_async(
        &self,
        py: Python<'_>,
        level_no: i32,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        if level_no < self.level.load(Ordering::Relaxed) || is_disabled(level_no) {
            return ReadyAwaitable::ready(py);
        }
        let mut level_no = level_no;
        if let Err(error) = validate_extra(extra) {
            self.format_failures.fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        // 异步路径在 await 时才渲染；浅拷贝 extra，避免调用方在 await 前修改字典
        // 改变已经“发出”的这条记录.
        let extra = match extra {
            Some(dict) => match dict.copy() {
                Ok(copied) => Some(copied.unbind()),
                Err(error) => {
                    return Err(error);
                }
            },
            None => None,
        };
        let filtered = self.has_filters();
        let caller = if self.json
            || self.format.needs.caller
            || filtered
            || self.runtime.has_handler_filters()
        {
            CallerInfo::capture(py, stack_level)
        } else {
            CallerInfo::default()
        };
        // 异常信息与 stack_info 在调用时固定，延迟到 await 阶段会丢失原始调用点.
        let mut exc = match self.effective_exc_info(py, level_no, exc_info) {
            Ok(exc) => exc,
            Err(error) => {
                return Err(error);
            }
        };
        let mut stack = if stack_info {
            match format::stack_info(py, stack_level) {
                Ok(stack) => Some(stack),
                Err(error) => {
                    return Err(error);
                }
            }
        } else {
            None
        };
        let mut filtered_extra: Option<Bound<'_, PyDict>> = None;
        let filtered_pair = if filtered {
            let log_record = self.build_log_record(
                py,
                level_no,
                msg,
                args,
                &caller,
                exc.as_ref(),
                stack.as_deref(),
                extra.as_ref().map(|dict| dict.bind(py)),
            )?;
            if !self.apply_filters(py, &log_record)? {
                return ReadyAwaitable::ready(py);
            }
            let filtered_level = log_record.getattr("levelno")?.extract::<i32>()?;
            let filtered_msg = log_record.getattr("msg")?;
            let filtered_args = log_record.getattr("args")?;
            let exc_value = log_record.getattr("exc_info")?;
            exc = format::normalize_exc_info(py, Some(&exc_value))?;
            let stack_value = log_record.getattr("stack_info")?;
            stack = if stack_value.is_none() {
                None
            } else {
                Some(format::py_str(&stack_value))
            };
            filtered_extra = record_extra(&log_record, extra.as_ref().map(|dict| dict.bind(py)))?;
            level_no = filtered_level;
            Some((filtered_msg, filtered_args))
        } else {
            None
        };
        let extra = filtered_extra.map(|dict| dict.unbind()).or(extra);
        let (pending_msg, pending_args) = match filtered_pair {
            Some((filtered_msg, filtered_args)) => (filtered_msg.unbind(), filtered_args.unbind()),
            None => (msg.clone().unbind(), args.clone().into_any().unbind()),
        };
        let pending = PendingRecord {
            runtime: Arc::clone(&self.runtime),
            format: Arc::clone(&self.format),
            date_fmt: self.date_fmt.clone(),
            logger_name: self.name.clone(),
            logger_hash: self.logger_hash,
            levelno: level_no,
            msg: pending_msg,
            args: pending_args,
            exc_info: exc,
            created_ns: format::now_ns(),
            caller,
            json: self.json,
            include_traceback: self.with_traceback,
            log_batch,
            extra,
            stack_info: stack,
            done: AtomicBool::new(false),
            format_failures: Arc::clone(&self.format_failures),
        };
        let pending = Py::new(py, pending)?;
        // 队列满时背压. 每次异步调用都交给线程池，不能只在“当前看起来满”时
        // offload：检查与 emit_once 之间其他生产者可能填满队列，阻塞发送就会落到事件循环线程.
        // 优先使用进程级有界 executor，避免日志风暴占满 asyncio 默认线程池，
        // 把 ashutdown/aflush 一起饿死.
        if let Some(runner) = self.runtime.async_runner(py) {
            return runner.call1(py, (pending,));
        }
        let to_thread = py.import("asyncio")?.getattr("to_thread")?;
        Ok(to_thread.call1((pending,))?.unbind())
    }

    /// 为裸 sink 生成唯一的 `custom-<n>` handler 名.
    ///
    /// 参数：`_py` 只用于保持调用签名一致，当前实现不访问 Python 对象.
    /// 返回值：不与现有 handler 重名的名称.
    /// 原因：序号只增不减，即使同名 handler 被摘除也不复用，避免外部缓存按名索引时串味.
    fn resolve_sink_name(&self, _py: Python<'_>) -> PyResult<String> {
        let existing: std::collections::HashSet<String> = self
            .runtime
            .handlers_snapshot()
            .iter()
            .map(|handler| handler.name.clone())
            .collect();
        loop {
            let name = format!(
                "custom-{}",
                self.handler_seq.fetch_add(1, Ordering::Relaxed)
            );
            if !existing.contains(&name) {
                return Ok(name);
            }
        }
    }
}

/// 把纳秒时间戳渲染为带本地偏移的 RFC 3339 毫秒文本.
///
/// 参数：`created_ns` 是自 epoch 起的纳秒数.
/// 返回：固定三位毫秒的 RFC 3339 文本；零偏移使用 `Z`.
/// 原因：JSON 时间字段必须保持旧版 `chrono` 输出格式，不能直接使用 `jiff`
/// 默认 Display 中的 IANA 时区注解.
fn format_json_timestamp(created_ns: u128) -> String {
    use std::fmt::Write as _;

    let seconds = i64::try_from(created_ns / 1_000_000_000)
        .unwrap_or_else(|_| jiff::Timestamp::now().as_second());
    let nanos = i32::try_from(created_ns % 1_000_000_000).unwrap_or(0);
    let timestamp = jiff::Timestamp::new(seconds, nanos).unwrap_or_else(|_| jiff::Timestamp::now());
    let zoned = timestamp.to_zoned_datetime(jiff::tz::TimeZone::system());
    let mut out = zoned.strftime("%Y-%m-%dT%H:%M:%S").to_string();
    let _ = write!(out, ".{:03}", zoned.millisecond());
    let offset = zoned.offset().seconds();
    if offset == 0 {
        out.push('Z');
    } else {
        let sign = if offset < 0 { '-' } else { '+' };
        let absolute = offset.unsigned_abs();
        let _ = write!(
            out,
            "{sign}{:02}:{:02}",
            absolute / 3600,
            (absolute % 3600) / 60
        );
    }
    out
}

/// JSON 值序列化失败的原因.
#[derive(Debug)]
enum JsonFailure {
    /// 当前类型不能按 JSON 编码，调用方应退回字符串语义.
    Unsupported,
    /// 容器直接或间接引用自身；不能退回 repr，否则会隐藏循环引用.
    Circular,
    /// 继续写入会超过单条输出预算.
    Budget,
}

impl From<JsonFailure> for PyErr {
    fn from(failure: JsonFailure) -> Self {
        match failure {
            JsonFailure::Unsupported => PyValueError::new_err("value is not JSON serializable"),
            JsonFailure::Circular => PyValueError::new_err("circular reference detected"),
            JsonFailure::Budget => format::output_limit_error(),
        }
    }
}

/// 单个 dict 的唯一成员上限；同时限制线性索引与哈希表的条目数和元数据峰值.
const MAX_JSON_DICT_MEMBERS: usize = 65_536;

/// 已写入 dict 成员的位置；范围含前导逗号，替换时无需重排其他成员.
#[derive(Clone, Copy)]
struct JsonMember {
    /// 成员在输出中的起始偏移.
    start: usize,
    /// 成员在输出中的结束偏移（不含）.
    end: usize,
}

/// 单条 JSON 输出的有界写入器.
///
/// 所有文本都先核对剩余预算再追加；`out.len()` 因此始终不超过
/// [`format::MAX_SANITIZED_BYTES`]. 嵌套容器另有深度与环检测，避免递归栈溢出.
struct JsonWriter<'a> {
    out: &'a mut String,
    /// 本次写入器的字节预算；主写入器为单条记录上限，fallback 临时写入器为剩余额度.
    budget: usize,
}

impl<'a> JsonWriter<'a> {
    /// 当前剩余可写字节数.
    fn remaining(&self) -> usize {
        self.budget.saturating_sub(self.out.len())
    }

    /// 追加已有文本；超限时不写入.
    fn push_text(&mut self, text: &str) -> Result<(), JsonFailure> {
        if text.len() > self.remaining() {
            return Err(JsonFailure::Budget);
        }
        self.out.push_str(text);
        Ok(())
    }

    /// 追加一个 Unicode 字符；超限时不写入.
    fn push_char(&mut self, ch: char) -> Result<(), JsonFailure> {
        let mut encoded = [0u8; 4];
        self.push_text(ch.encode_utf8(&mut encoded))
    }

    /// 追加 JSON 字符串，包括首尾引号.
    fn push_json_string(&mut self, text: &str) -> Result<(), JsonFailure> {
        if text.len().saturating_add(2) > self.remaining() {
            return Err(JsonFailure::Budget);
        }
        self.push_text("\"")?;
        for ch in text.chars() {
            self.push_json_char(ch)?;
        }
        self.push_text("\"")
    }

    /// 追加 Python 字符串的 JSON 转义内容，不包含引号.
    fn push_py_string_contents(
        &mut self,
        py: Python<'_>,
        text: &Bound<'_, PyString>,
    ) -> Result<(), JsonFailure> {
        if let Ok(text) = text.to_str() {
            if text.len().saturating_add(2) > self.remaining() {
                return Err(JsonFailure::Budget);
            }
            for ch in text.chars() {
                self.push_json_char(ch)?;
            }
            return Ok(());
        }

        // 含孤立代理项时 to_str 会失败；逐字符读取避免 backslashreplace 先分配
        // 最多六倍于原字符串的临时字节缓冲.
        let len = text.len().map_err(|_| JsonFailure::Unsupported)?;
        if len > self.remaining() {
            return Err(JsonFailure::Budget);
        }
        for index in 0..len {
            let index =
                pyo3::ffi::Py_ssize_t::try_from(index).map_err(|_| JsonFailure::Unsupported)?;
            // SAFETY：text 是当前 GIL 下存活的 PyString，index 来自其自身长度且已成功窄化；
            // PyUnicode_ReadChar 只读取一个码点并返回 borrowed 值.
            let code = unsafe { pyo3::ffi::PyUnicode_ReadChar(text.as_ptr(), index) };
            if code == u32::MAX {
                let _ = PyErr::fetch(py);
                return Err(JsonFailure::Unsupported);
            }
            match char::from_u32(code) {
                Some(ch) => {
                    self.push_json_char(ch)?;
                }
                None if (0xd800..=0xdfff).contains(&code) => self.push_unicode_escape(code)?,
                None => return Err(JsonFailure::Unsupported),
            }
        }
        Ok(())
    }

    /// 追加 Python 字符串的 JSON 表示，包括引号.
    fn push_py_string(
        &mut self,
        py: Python<'_>,
        text: &Bound<'_, PyString>,
    ) -> Result<(), JsonFailure> {
        self.push_text("\"")?;
        self.push_py_string_contents(py, text)?;
        self.push_text("\"")
    }

    /// 追加经 backslashreplace 转换后的 Python 字符串 JSON 表示.
    ///
    /// extra 键与自定义对象 fallback 都先按 `string_to_rust` 语义把孤立代理项
    /// 变成字面量 `\ud800`，再按 JSON 转义；解析后因此保留字面量而不是代理项.
    fn push_py_string_backslashreplace(
        &mut self,
        py: Python<'_>,
        text: &Bound<'_, PyString>,
    ) -> Result<(), JsonFailure> {
        self.push_text("\"")?;
        if text.to_str().is_ok() {
            self.push_py_string_contents(py, text)?;
        } else {
            let len = text.len().map_err(|_| JsonFailure::Unsupported)?;
            if len > self.remaining() {
                return Err(JsonFailure::Budget);
            }
            for index in 0..len {
                let index =
                    pyo3::ffi::Py_ssize_t::try_from(index).map_err(|_| JsonFailure::Unsupported)?;
                // SAFETY：text 是当前 GIL 下存活的 PyString，index 来自其自身长度且已窄化.
                let code = unsafe { pyo3::ffi::PyUnicode_ReadChar(text.as_ptr(), index) };
                if code == u32::MAX {
                    let _ = PyErr::fetch(py);
                    return Err(JsonFailure::Unsupported);
                }
                if (0xd800..=0xdfff).contains(&code) {
                    self.push_text("\\\\u")?;
                    if self.remaining() < 4 {
                        return Err(JsonFailure::Budget);
                    }
                    let _ = write!(self.out, "{code:04x}");
                } else {
                    let ch = char::from_u32(code).ok_or(JsonFailure::Unsupported)?;
                    self.push_json_char(ch)?;
                }
            }
        }
        self.push_text("\"")
    }

    /// 追加一个 JSON 字符；非 ASCII 字符保留 UTF-8，控制字符使用短转义.
    fn push_json_char(&mut self, ch: char) -> Result<(), JsonFailure> {
        match ch {
            '"' => self.push_text("\\\""),
            '\\' => self.push_text("\\\\"),
            '\n' => self.push_text("\\n"),
            '\r' => self.push_text("\\r"),
            '\t' => self.push_text("\\t"),
            '\u{08}' => self.push_text("\\b"),
            '\u{0c}' => self.push_text("\\f"),
            other if other.is_control() || (0xd800..=0xdfff).contains(&(other as u32)) => {
                self.push_unicode_escape(other as u32)
            }
            other => self.push_char(other),
        }
    }

    /// 追加固定六字节的 `\uXXXX` 转义.
    fn push_unicode_escape(&mut self, code: u32) -> Result<(), JsonFailure> {
        if self.remaining() < 6 {
            return Err(JsonFailure::Budget);
        }
        let _ = write!(self.out, "\\u{code:04x}");
        Ok(())
    }

    /// 追加 Python repr 的字符串形式，用于 JSON 失败后的容器字符串兜底.
    fn push_py_repr_string(
        &mut self,
        py: Python<'_>,
        text: &Bound<'_, PyString>,
    ) -> Result<(), JsonFailure> {
        let quote = match text.to_str() {
            Ok(text) if text.contains('\'') && !text.contains('"') => '"',
            _ => '\'',
        };
        self.push_char(quote)?;
        if let Ok(text) = text.to_str() {
            if text.len().saturating_add(2) > self.remaining() {
                return Err(JsonFailure::Budget);
            }
            for ch in text.chars() {
                self.push_repr_char(ch, quote)?;
            }
        } else {
            let len = text.len().map_err(|_| JsonFailure::Unsupported)?;
            if len > self.remaining() {
                return Err(JsonFailure::Budget);
            }
            for index in 0..len {
                let index =
                    pyo3::ffi::Py_ssize_t::try_from(index).map_err(|_| JsonFailure::Unsupported)?;
                // SAFETY：与 push_py_string_contents 相同，index 来自 text 自身长度且已窄化.
                let code = unsafe { pyo3::ffi::PyUnicode_ReadChar(text.as_ptr(), index) };
                if code == u32::MAX {
                    let _ = PyErr::fetch(py);
                    return Err(JsonFailure::Unsupported);
                }
                if (0xd800..=0xdfff).contains(&code) {
                    self.push_unicode_escape(code)?;
                } else {
                    let ch = char::from_u32(code).ok_or(JsonFailure::Unsupported)?;
                    self.push_repr_char(ch, quote)?;
                }
            }
        }
        self.push_char(quote)
    }

    /// 追加 Python repr 中的一个字符.
    fn push_repr_char(&mut self, ch: char, quote: char) -> Result<(), JsonFailure> {
        match ch {
            '\\' => self.push_text("\\\\"),
            '\n' => self.push_text("\\n"),
            '\r' => self.push_text("\\r"),
            '\t' => self.push_text("\\t"),
            ch if ch == quote => {
                self.push_char('\\')?;
                self.push_char(ch)
            }
            ch if ch.is_control() || (0xd800..=0xdfff).contains(&(ch as u32)) => {
                let code = ch as u32;
                if code <= 0xff {
                    if self.remaining() < 4 {
                        return Err(JsonFailure::Budget);
                    }
                    let _ = write!(self.out, "\\x{code:02x}");
                    Ok(())
                } else if code <= 0xffff {
                    if self.remaining() < 6 {
                        return Err(JsonFailure::Budget);
                    }
                    let _ = write!(self.out, "\\u{code:04x}");
                    Ok(())
                } else if self.remaining() < 10 {
                    Err(JsonFailure::Budget)
                } else {
                    let _ = write!(self.out, "\\U{code:08x}");
                    Ok(())
                }
            }
            other => self.push_char(other),
        }
    }

    /// 追加 repr() 产生的原始文本；repr 通常很小，但仍复核预算.
    fn push_raw_repr(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
    ) -> Result<(), JsonFailure> {
        let text = value.repr().map_err(|_| JsonFailure::Unsupported)?;
        let text = text
            .cast::<PyString>()
            .map_err(|_| JsonFailure::Unsupported)?;
        match text.to_str() {
            Ok(text) => self.push_text(text),
            Err(_) => {
                let _ = py;
                Err(JsonFailure::Unsupported)
            }
        }
    }

    /// 追加 Python int 的 JSON 数字文本.
    fn push_json_int(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
    ) -> Result<(), JsonFailure> {
        if let Ok(value) = value.extract::<i64>() {
            return self.push_text(&value.to_string());
        }
        if let Ok(value) = value.extract::<u64>() {
            return self.push_text(&value.to_string());
        }
        let int_type = py
            .import("builtins")
            .map_err(|_| JsonFailure::Unsupported)?
            .getattr("int")
            .map_err(|_| JsonFailure::Unsupported)?;
        let bits = int_type
            .call_method1("__bit_length__", (value,))
            .ok()
            .and_then(|value| value.extract::<u64>().ok())
            .ok_or(JsonFailure::Unsupported)?;
        // 十进制位数小于 bit_length；四倍余量先拒绝明显超预算的大整数，
        // 避免 int->str 先分配巨型数字串.
        let max_bits = u64::try_from(self.remaining().saturating_mul(4)).unwrap_or(u64::MAX);
        if bits > max_bits {
            return Err(JsonFailure::Budget);
        }
        let repr = int_type
            .call_method1("__repr__", (value,))
            .map_err(|_| JsonFailure::Unsupported)?;
        let repr = repr
            .cast::<PyString>()
            .map_err(|_| JsonFailure::Unsupported)?;
        match repr.to_str() {
            Ok(text) => self.push_text(text),
            Err(_) => Err(JsonFailure::Unsupported),
        }
    }

    /// 追加 Python float 的 JSON 数字文本；NaN/Infinity 由调用方退回字符串.
    fn push_json_float(&mut self, value: &Bound<'_, PyAny>) -> Result<(), JsonFailure> {
        let number = value
            .extract::<f64>()
            .map_err(|_| JsonFailure::Unsupported)?;
        if !number.is_finite() {
            return Err(JsonFailure::Unsupported);
        }
        // Rust Debug 对有限 f64 产生最短 round-trip 文本，并保留 `1.0`/`-0.0`；
        // 不调用子类可能重写的 __repr__，与 json.dumps 的 float 编码一致.
        self.push_text(&format!("{number:?}"))
    }

    /// 序列化一个 JSON 值；不支持的类型返回 Unsupported，由上层整值回退为字符串.
    fn push_json_value(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        depth: usize,
        stack: &mut Vec<usize>,
    ) -> Result<(), JsonFailure> {
        if depth > 128 {
            return Err(JsonFailure::Unsupported);
        }
        if value.is_none() {
            return self.push_text("null");
        }
        if let Ok(value) = value.cast::<PyBool>() {
            return self.push_text(
                if value
                    .extract::<bool>()
                    .map_err(|_| JsonFailure::Unsupported)?
                {
                    "true"
                } else {
                    "false"
                },
            );
        }
        if value.cast::<PyInt>().is_ok() {
            return self.push_json_int(py, value);
        }
        if value.cast::<PyFloat>().is_ok() {
            return self.push_json_float(value);
        }
        if let Ok(text) = value.cast::<PyString>() {
            return self.push_py_string(py, text);
        }
        if let Ok(items) = value.cast::<PyList>() {
            return self.push_json_sequence(py, items.as_any(), depth, stack);
        }
        if let Ok(items) = value.cast::<PyTuple>() {
            return self.push_json_sequence(py, items.as_any(), depth, stack);
        }
        if let Ok(items) = value.cast::<PyDict>() {
            return self.push_json_dict(py, items, depth, stack);
        }
        Err(JsonFailure::Unsupported)
    }

    /// 序列化 list/tuple；括号与分隔符在写入前逐一计入预算.
    fn push_json_sequence(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        depth: usize,
        stack: &mut Vec<usize>,
    ) -> Result<(), JsonFailure> {
        let pointer = value.as_ptr() as usize;
        if stack.contains(&pointer) {
            return Err(JsonFailure::Circular);
        }
        stack.push(pointer);
        let result = (|| {
            self.push_text("[")?;
            let mut first = true;
            for item in value.try_iter().map_err(|_| JsonFailure::Unsupported)? {
                if !first {
                    self.push_text(",")?;
                }
                first = false;
                self.push_json_value(
                    py,
                    &item.map_err(|_| JsonFailure::Unsupported)?,
                    depth + 1,
                    stack,
                )?;
            }
            self.push_text("]")
        })();
        stack.pop();
        result
    }

    /// 序列化 dict；按转换后的 JSON 键保留最后一个值，并维持首次插入顺序.
    ///
    /// 键在写入时直接转成 JSON 文本，碰撞查找使用该规范表示；
    /// 因而 `1`/`"1"`、`None`/`"null"` 等与 `json.dumps` 一致.
    /// 冲突时只移动单个成员，不为整个嵌套容器复制第二份输出，
    /// 峰值额外内存受单成员大小与已有键集合约束.
    /// 唯一成员数封顶 `MAX_JSON_DICT_MEMBERS`，超限按不可序列化回退到有界 repr，
    /// 避免用输出字节预算间接允许数百万条索引元数据.
    fn push_json_dict(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyDict>,
        depth: usize,
        stack: &mut Vec<usize>,
    ) -> Result<(), JsonFailure> {
        let pointer = value.as_ptr() as usize;
        if stack.contains(&pointer) {
            return Err(JsonFailure::Circular);
        }
        stack.push(pointer);
        let result = (|| {
            self.push_text("{")?;
            let mut members: Vec<JsonMember> = Vec::new();
            let mut member_index: std::collections::HashMap<std::boxed::Box<str>, usize> =
                std::collections::HashMap::new();
            for (key, item) in value {
                // 先把键单独编码，碰撞时先移除旧成员再写新值；
                // 否则“旧大值 + 新小值”会短暂超过总预算，尽管最终 last-wins 对象可以容纳.
                let mut key_text = String::new();
                {
                    let mut key_writer = JsonWriter {
                        out: &mut key_text,
                        budget: self.budget,
                    };
                    key_writer.push_json_key(py, &key)?;
                }
                let collision = member_index.get(key_text.as_str()).copied();
                if collision.is_none() && members.len() >= MAX_JSON_DICT_MEMBERS {
                    return Err(JsonFailure::Unsupported);
                }
                let previous = collision.map(|index| members[index]);
                if let (Some(index), Some(previous)) = (collision, previous) {
                    let removed = previous.end - previous.start;
                    self.out.drain(previous.start..previous.end);
                    for member in members.iter_mut().skip(index + 1) {
                        member.start -= removed;
                        member.end -= removed;
                    }
                }
                let member_start = self.out.len();
                if !members.is_empty() {
                    self.push_text(",")?;
                }
                self.push_text(&key_text)?;
                self.push_text(":")?;
                let mark = self.out.len();
                match self.push_json_value(py, &item, depth + 1, stack) {
                    Ok(()) => {}
                    Err(JsonFailure::Unsupported) => {
                        self.out.truncate(mark);
                        self.push_fallback(py, &item)?;
                    }
                    Err(failure @ (JsonFailure::Budget | JsonFailure::Circular)) => {
                        return Err(failure)
                    }
                }
                let member_end = self.out.len();
                if let (Some(index), Some(previous)) = (collision, previous) {
                    let mut replacement = self.out[member_start..member_end].to_owned();
                    if index == 0 && replacement.starts_with(',') {
                        // 首成员没有前导逗号；替换文本生成时它已不再是首成员.
                        replacement.remove(0);
                    }
                    self.out.drain(member_start..member_end);
                    self.out.insert_str(previous.start, &replacement);
                    for member in members.iter_mut().skip(index + 1) {
                        member.start += replacement.len();
                        member.end += replacement.len();
                    }
                    members[index].start = previous.start;
                    members[index].end = previous.start + replacement.len();
                } else {
                    let index = members.len();
                    member_index.insert(std::boxed::Box::from(key_text.as_str()), index);
                    members.push(JsonMember {
                        start: member_start,
                        end: member_end,
                    });
                }
            }
            self.push_text("}")
        })();
        stack.pop();
        result
    }

    /// 序列化 dict 键；只接受 json.dumps 默认支持的基本类型.
    fn push_json_key(&mut self, py: Python<'_>, key: &Bound<'_, PyAny>) -> Result<(), JsonFailure> {
        if let Ok(text) = key.cast::<PyString>() {
            return self.push_py_string(py, text);
        }
        self.push_text("\"")?;
        if key.is_none() {
            self.push_text("null")?;
        } else if let Ok(value) = key.cast::<PyBool>() {
            self.push_text(
                if value
                    .extract::<bool>()
                    .map_err(|_| JsonFailure::Unsupported)?
                {
                    "true"
                } else {
                    "false"
                },
            )?;
        } else if key.cast::<PyInt>().is_ok() {
            self.push_json_int(py, key)?;
        } else if key.cast::<PyFloat>().is_ok() {
            self.push_json_float(key)?;
        } else {
            return Err(JsonFailure::Unsupported);
        }
        self.push_text("\"")
    }

    /// JSON 不支持当前值时构造有界字符串兜底.
    ///
    /// list/tuple/dict/set 直接写 Python repr，避免 str(container) 先复制完整容器；
    /// 自定义对象仍调用 str()，其结果在写入前复核，保持既有 fallback 语义.
    fn push_fallback(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
    ) -> Result<(), JsonFailure> {
        if value.cast::<PyString>().is_ok()
            || value.cast::<PyBytes>().is_ok()
            || value.cast::<PyInt>().is_ok()
            || value.cast::<PyFloat>().is_ok()
            || value.is_none()
            || value.cast::<PyBool>().is_ok()
        {
            let text = value.str().map_err(|_| JsonFailure::Unsupported)?;
            let text = text
                .cast::<PyString>()
                .map_err(|_| JsonFailure::Unsupported)?;
            return self.push_py_string_backslashreplace(py, text);
        }
        if value.cast::<PyList>().is_ok()
            || value.cast::<PyTuple>().is_ok()
            || value.cast::<PyDict>().is_ok()
            || value.cast::<PySet>().is_ok()
            || value.cast::<PyFrozenSet>().is_ok()
        {
            let mut repr = String::with_capacity(self.remaining().min(4096));
            let repr_result = {
                let mut repr_writer = JsonWriter {
                    out: &mut repr,
                    budget: self.remaining(),
                };
                repr_writer.push_py_repr(py, value, 0, &mut Vec::new())
            };
            match repr_result {
                Ok(()) => return self.push_json_string(&repr),
                Err(JsonFailure::Budget) => return Err(JsonFailure::Budget),
                Err(JsonFailure::Circular) => return Err(JsonFailure::Circular),
                Err(JsonFailure::Unsupported) => {
                    return self.push_json_string("<unserializable>");
                }
            }
        }
        match value.str() {
            Ok(text) => match text.cast::<PyString>() {
                Ok(text) => self.push_py_string_backslashreplace(py, text),
                Err(_) => self.push_json_string("<unserializable>"),
            },
            Err(_) => self.push_json_string("<unserializable>"),
        }
    }

    /// 有界写 Python repr，用于容器 fallback 与环占位.
    fn push_py_repr(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        depth: usize,
        stack: &mut Vec<usize>,
    ) -> Result<(), JsonFailure> {
        if depth > 64 {
            return Err(JsonFailure::Unsupported);
        }
        if value.is_none() {
            return self.push_text("None");
        }
        if let Ok(value) = value.cast::<PyBool>() {
            return self.push_text(
                if value
                    .extract::<bool>()
                    .map_err(|_| JsonFailure::Unsupported)?
                {
                    "True"
                } else {
                    "False"
                },
            );
        }
        if value.cast::<PyInt>().is_ok() {
            return self.push_json_int(py, value);
        }
        if value.cast::<PyFloat>().is_ok() {
            return self.push_raw_repr(py, value);
        }
        if let Ok(text) = value.cast::<PyString>() {
            return self.push_py_repr_string(py, text);
        }
        if let Ok(bytes) = value.cast::<PyBytes>() {
            if bytes.len().map_err(|_| JsonFailure::Unsupported)? > self.remaining() / 4 {
                return Err(JsonFailure::Budget);
            }
            return self.push_raw_repr(py, bytes.as_any());
        }
        if let Ok(items) = value.cast::<PyList>() {
            return self.push_py_repr_sequence(py, items.as_any(), "[", "]", depth, stack);
        }
        if let Ok(items) = value.cast::<PyTuple>() {
            return self.push_py_repr_sequence(py, items.as_any(), "(", ")", depth, stack);
        }
        if let Ok(items) = value.cast::<PyDict>() {
            let pointer = items.as_ptr() as usize;
            if stack.contains(&pointer) {
                return self.push_text("{...}");
            }
            stack.push(pointer);
            let result = (|| {
                self.push_text("{")?;
                let mut first = true;
                for (key, item) in items {
                    if !first {
                        self.push_text(", ")?;
                    }
                    first = false;
                    self.push_py_repr(py, &key, depth + 1, stack)?;
                    self.push_text(": ")?;
                    self.push_py_repr(py, &item, depth + 1, stack)?;
                }
                self.push_text("}")
            })();
            stack.pop();
            return result;
        }
        if value.cast::<PySet>().is_ok() || value.cast::<PyFrozenSet>().is_ok() {
            let pointer = value.as_ptr() as usize;
            if stack.contains(&pointer) {
                return self.push_text("{...}");
            }
            stack.push(pointer);
            let result = (|| {
                let frozen = value.cast::<PyFrozenSet>().is_ok();
                self.push_text(if frozen { "frozenset({" } else { "{" })?;
                let mut first = true;
                for item in value.try_iter().map_err(|_| JsonFailure::Unsupported)? {
                    if !first {
                        self.push_text(", ")?;
                    }
                    first = false;
                    self.push_py_repr(
                        py,
                        &item.map_err(|_| JsonFailure::Unsupported)?,
                        depth + 1,
                        stack,
                    )?;
                }
                if frozen {
                    self.push_text("})")
                } else {
                    self.push_text("}")
                }
            })();
            stack.pop();
            return result;
        }
        self.push_raw_repr(py, value)
    }

    /// 有界写 list/tuple 的 repr.
    fn push_py_repr_sequence(
        &mut self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        open: &str,
        close: &str,
        depth: usize,
        stack: &mut Vec<usize>,
    ) -> Result<(), JsonFailure> {
        let pointer = value.as_ptr() as usize;
        if stack.contains(&pointer) {
            return self.push_text("[...]");
        }
        stack.push(pointer);
        let result = (|| {
            self.push_text(open)?;
            let mut count = 0usize;
            for item in value.try_iter().map_err(|_| JsonFailure::Unsupported)? {
                if count > 0 {
                    self.push_text(", ")?;
                }
                count += 1;
                self.push_py_repr(
                    py,
                    &item.map_err(|_| JsonFailure::Unsupported)?,
                    depth + 1,
                    stack,
                )?;
            }
            if open == "(" && count == 1 {
                self.push_text(",")?;
            }
            self.push_text(close)
        })();
        stack.pop();
        result
    }
}

/// 把一条记录渲染为单行 JSON Lines.
///
/// schema 与常见采集器约定一致：`schema/time/level/logger/pid/thread/message`，
/// `file/line/module_chain` 可选，异常文本写入 `exception`.
/// 所有动态文本与嵌套 extra 在追加前检查 32 MiB 总预算；超限返回
/// `PyValueError`，不会先调用 `json.dumps` 分配完整中间字符串.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_json(
    py: Python<'_>,
    created_ns: u128,
    logger_name: &str,
    level_no: i32,
    message: String,
    caller: CallerInfo,
    exc_info: Option<Py<PyAny>>,
    include_traceback: bool,
    extra: Option<&Bound<'_, PyDict>>,
) -> PyResult<String> {
    if message.len().saturating_add(256) > format::MAX_SANITIZED_BYTES {
        return Err(format::output_limit_error());
    }
    let mut out = String::with_capacity(
        message
            .len()
            .saturating_add(256)
            .min(format::MAX_SANITIZED_BYTES),
    );
    let mut writer = JsonWriter {
        out: &mut out,
        budget: format::MAX_SANITIZED_BYTES,
    };
    writer.push_text("{\"schema\":1,\"time\":")?;
    writer.push_json_string(&format_json_timestamp(created_ns))?;
    writer.push_text(",\"level\":")?;
    writer.push_json_string(format::level_name(py, level_no).as_ref())?;
    writer.push_text(",\"logger\":")?;
    writer.push_json_string(logger_name)?;
    writer.push_text(",\"pid\":")?;
    writer.push_text(&std::process::id().to_string())?;
    writer.push_text(",\"thread\":")?;
    // SAFETY: PyThread_get_thread_ident 只读取当前解释器线程标识，无前置条件.
    let thread = unsafe { pyo3::ffi::PyThread_get_thread_ident() };
    // `c_ulong` 在 LP64 平台就是 u64、在 Windows 是 u32；转换只在后者非平凡，
    // 但 clippy 只能按单个 target 判断，统一放行以免 Linux CI 报 useless_conversion.
    #[allow(clippy::useless_conversion)]
    let thread = u64::from(thread);
    writer.push_text(&thread.to_string())?;
    writer.push_text(",\"message\":")?;
    writer.push_json_string(&message)?;
    if !caller.filename().is_empty() {
        writer.push_text(",\"file\":")?;
        writer.push_json_string(caller.filename())?;
        writer.push_text(",\"line\":")?;
        writer.push_text(&caller.lineno().to_string())?;
        writer.push_text(",\"module_chain\":")?;
        writer.push_json_string(caller.module_chain())?;
    }
    if let Some(exc) = exc_info {
        let bound = exc.bind(py);
        let text = if include_traceback {
            format::format_exception_bounded(py, bound, writer.remaining())?
        } else {
            format::format_exception_only_bounded(py, bound, writer.remaining())?
        };
        writer.push_text(",\"exception\":")?;
        writer.push_json_string(&text)?;
        if let Ok(tuple) = bound.cast::<PyTuple>() {
            if let Ok(exc_type) = tuple.get_item(0) {
                if let Ok(type_name) = exc_type.getattr("__name__") {
                    if let Ok(type_name) = type_name.cast::<PyString>() {
                        writer.push_text(",\"exception_type\":")?;
                        writer.push_py_string(py, type_name)?;
                    }
                }
            }
            if let Ok(exc_value) = tuple.get_item(1) {
                if let Ok(message) = exc_value.str() {
                    if let Ok(message) = message.cast::<PyString>() {
                        writer.push_text(",\"exception_message\":")?;
                        writer.push_py_string_backslashreplace(py, message)?;
                    }
                }
            }
        }
    }
    if let Some(extra) = extra {
        for (key, value) in extra.iter() {
            let key = key.cast::<PyString>()?;
            writer.push_text(",")?;
            writer.push_py_string_backslashreplace(py, key)?;
            writer.push_text(":")?;
            let mark = writer.out.len();
            match writer.push_json_value(py, &value, 0, &mut Vec::new()) {
                Ok(()) => {}
                Err(JsonFailure::Unsupported) => {
                    writer.out.truncate(mark);
                    writer.push_fallback(py, &value)?;
                }
                Err(failure @ (JsonFailure::Budget | JsonFailure::Circular)) => {
                    return Err(failure.into())
                }
            }
        }
    }
    writer.push_text("}")?;
    Ok(out)
}

#[pymethods]
#[allow(non_snake_case)]
#[allow(clippy::too_many_arguments)]
impl Logger {
    /// 创建一个绑定到运行时的日志门面.
    ///
    /// 参数：
    /// - `name`：logger 名称，用于模板与健康快照；
    /// - `runtime`：提供队列、writer 与 stderr 兜底的运行时；
    /// - `level`：初始级别，接受标准库级别名或数值；
    /// - `with_traceback`：`exception()` 是否附加 traceback；
    /// - `auto_exc_info`：ERROR/CRITICAL 是否自动捕获当前异常；
    /// - `json`：是否输出 JSON Lines.
    /// 返回值：构造成功的 `Logger`.
    /// 错误：`level` 无法解析时返回 `ValueError`.
    /// 原因：模板在构造时从运行时复制，渲染热路径不再获取运行时锁.
    #[new]
    #[pyo3(signature = (name, runtime, *, level, with_traceback=true, auto_exc_info=true, json=false))]
    fn new(
        py: Python<'_>,
        name: String,
        runtime: PyRef<'_, Runtime>,
        level: &Bound<'_, PyAny>,
        with_traceback: bool,
        auto_exc_info: bool,
        json: bool,
    ) -> PyResult<Self> {
        let level = crate::resolve_level(py, level)?;
        let inner = runtime.inner();
        // 让 handler 的 addFilter/removeFilter 能直接刷新该运行时，
        // 不再只依赖 registry 是否仍持有条目；弱引用由 Python 侧维护.
        py.import("tracing_logger.protocol")?
            .call_method1("_register_runtime", (runtime,))?;
        let format = Arc::clone(&inner.format);
        let date_fmt = inner.date_fmt.clone();
        // 进程名只影响 `%(processName)s` 文本；multiprocessing 不可用时应回退，
        // 不能因为附属字段失败而拒绝创建 logger.
        let _ = format::refresh_process_state(py);
        let logger_hash = format::fnv1a(&name);
        Ok(Self {
            name,
            logger_hash,
            level: AtomicI32::new(level),
            with_traceback,
            auto_exc_info,
            runtime: inner,
            format,
            date_fmt,
            json,
            handler_seq: AtomicUsize::new(1),
            filters: Mutex::new(Vec::new()),
            filter_count: AtomicUsize::new(0),
            format_failures: Arc::new(AtomicU64::new(0)),
        })
    }

    /// logger 名称（只读）.
    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    /// 当前数值级别；
    /// 读取是无锁原子操作.
    #[getter]
    fn level(&self) -> i32 {
        self.level.load(Ordering::Relaxed)
    }

    /// 设置数值级别；
    /// 解析失败返回 `ValueError`.
    #[setter(level)]
    fn assign_level(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let level = crate::resolve_level(py, value)?;
        self.level.store(level, Ordering::Relaxed);
        Ok(())
    }

    /// 当前 handler 快照；
    /// 返回新元组，调用方修改不影响运行时.
    #[getter]
    fn handlers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let snapshot = self.runtime.handlers_snapshot();
        let items: Vec<Py<PyAny>> = snapshot
            .iter()
            .map(|handler| handler.py.clone_ref(py))
            .collect();
        Ok(PyTuple::new(py, items)?.unbind())
    }

    /// 当前 sink 快照，顺序与 `handlers` 一致.
    #[getter]
    fn sinks(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let snapshot = self.runtime.handlers_snapshot();
        let mut items: Vec<Py<PyAny>> = Vec::with_capacity(snapshot.len());
        for handler in snapshot.iter() {
            items.push(handler.sink.clone_ref(py));
        }
        Ok(PyTuple::new(py, items)?.unbind())
    }

    /// 判断该级别在关停前是否会被接收.
    ///
    /// 返回值：级别达到门限且运行时仍在接收记录时为 `true`.
    /// 原因：shutdown 后返回 `false`，业务侧可据此跳过昂贵消息的构造.
    fn isEnabledFor(&self, level: i32) -> bool {
        // shutdown 之后返回 false：业务侧不应继续构造最终只能走 stderr 兜底的昂贵消息.
        // 全局 disable() 与标准库一样优先于 logger 自身级别.
        level >= self.level.load(Ordering::Relaxed)
            && !is_disabled(level)
            && self.runtime.is_accepting()
    }

    /// 返回当前生效的数值级别.
    fn getEffectiveLevel(&self) -> i32 {
        self.level.load(Ordering::Relaxed)
    }

    /// 设置级别；
    /// 接受标准库级别名或数值，解析失败返回 `ValueError`.
    fn set_level(&self, py: Python<'_>, level: &Bound<'_, PyAny>) -> PyResult<()> {
        let resolved = crate::resolve_level(py, level)?;
        self.level.store(resolved, Ordering::Relaxed);
        Ok(())
    }

    /// `set_level` 的兼容别名，对齐标准库 `logging.Logger.setLevel`.
    fn setLevel(&self, py: Python<'_>, level: &Bound<'_, PyAny>) -> PyResult<()> {
        self.set_level(py, level)
    }

    /// 注册一个标准库风格过滤器.
    ///
    /// 参数：`filter` 可以是 `logging.Filter` 实例，或接收 `LogRecord` 的可调用对象.
    /// 说明：过滤器按注册顺序调用，任一返回假值即丢弃该记录；过滤器抛出的异常
    /// 会传回调用方，不会被日志系统吞掉.
    fn add_filter(&self, filter: Py<PyAny>) {
        let mut guard = self
            .filters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.push(filter);
        self.filter_count.store(guard.len(), Ordering::Release);
    }

    /// 标准库命名别名.
    fn addFilter(&self, filter: Py<PyAny>) {
        self.add_filter(filter);
    }

    /// 按对象身份移除过滤器.
    ///
    /// 参数：`filter` 必须是注册时的同一个对象.
    /// 返回：移除成功为 `true`；未找到为 `false`.
    fn remove_filter(&self, filter: &Bound<'_, PyAny>) -> bool {
        let mut guard = self
            .filters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let before = guard.len();
        guard.retain(|existing| existing.as_ptr() != filter.as_ptr());
        let removed = guard.len() != before;
        self.filter_count.store(guard.len(), Ordering::Release);
        removed
    }

    /// 标准库命名别名.
    fn removeFilter(&self, filter: &Bound<'_, PyAny>) -> bool {
        self.remove_filter(filter)
    }

    /// 是否存在过滤器.
    fn hasFilters(&self) -> bool {
        self.has_filters()
    }

    /// 当前过滤器快照（标准库同名属性）.
    #[getter]
    fn filters(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        let guard = self
            .filters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.iter().map(|filter| filter.clone_ref(py)).collect()
    }

    /// fork 子进程专用：只尝试取锁，绝不阻塞.
    ///
    /// 参数：`py` 是子进程解释器.
    /// 返回：锁可用时的过滤器快照；父进程 fork 瞬间正持锁时返回空列表.
    /// 原因：fork 后其他线程消失，继承下来的锁可能永远不释放；子进程宁可少复制
    /// 一次过滤器，也不能在 atfork 回调里永久挂起.
    fn filters_after_fork(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        match self.filters.try_lock() {
            Ok(guard) => guard.iter().map(|filter| filter.clone_ref(py)).collect(),
            Err(_) => Vec::new(),
        }
    }

    /// 对给定 `LogRecord` 应用全部过滤器（标准库 `Logger.filter` 语义）.
    fn filter(&self, py: Python<'_>, record: &Bound<'_, PyAny>) -> PyResult<bool> {
        self.apply_filters(py, record)
    }

    /// 返回运行时健康快照（字典）.
    ///
    /// 返回字段：
    /// - `name`/`level`：logger 身份与当前级别；
    /// - `alive`/`restarts`：writer 是否存活与异常重启次数；
    /// - `pending`/`buffered`/`queue_*`：队列与生产者批缓冲的占用；
    /// - `emitted`/`by_level`：投递计数；
    /// - `write_failures`/`flush_failures`/`close_failures`：落盘失败计数；
    /// - `format_failures`：格式化/`extra` 校验失败次数（渲染失败写 stderr 诊断，
    ///   `extra` 校验失败抛回调用方）；
    /// - `async_cancelled`：未 await 就被 close()/GC 的异步记录数；
    /// - `rollovers`：所有 handler 的轮转次数之和；
    /// - `handlers`/`handler_stats`/`workers`：逐 handler 与逐 writer 明细.
    /// 原因：排障需要不拿写锁就能读到一致的内存快照，因此只做原子读取与短锁复制.
    fn health(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let snapshot = self.runtime.handlers_snapshot();
        let mut rollovers: u64 = 0;
        let mut names: Vec<String> = Vec::with_capacity(snapshot.len());
        let handler_stats = PyList::empty(py);
        for handler in snapshot.iter() {
            names.push(handler.name.clone());
            let stats = PyDict::new(py);
            stats.set_item("name", handler.name.as_str())?;
            stats.set_item("kind", handler.kind.as_str())?;
            stats.set_item("native", handler.is_native())?;
            stats.set_item("writes", handler.writes.load(Ordering::Relaxed))?;
            stats.set_item("errors", handler.write_errors.load(Ordering::Relaxed))?;
            stats.set_item("flush_errors", handler.flush_errors.load(Ordering::Relaxed))?;
            stats.set_item("close_errors", handler.close_errors.load(Ordering::Relaxed))?;
            let io_backend = if handler.is_null() {
                "null"
            } else {
                match handler.native.as_ref() {
                    Some(native) => {
                        py.detach(|| crate::py_runtime::lock(&native.inner).io_backend_label())
                    }
                    None => "python",
                }
            };
            stats.set_item("io_backend", io_backend)?;
            handler_stats.append(stats)?;
            match handler.native.as_ref() {
                Some(native) => {
                    // writer 可能正在大写入/轮转；
                    // 持 GIL 等文件锁会冻结所有 Python 线程.
                    let count = py.detach(|| crate::py_runtime::lock(&native.inner).rollover_count);
                    rollovers = rollovers.saturating_add(count);
                }
                None => {
                    let count = handler
                        .sink
                        .bind(py)
                        .getattr("rollover_count")
                        .and_then(|value| value.extract::<u64>())
                        .unwrap_or(0);
                    rollovers = rollovers.saturating_add(count);
                }
            }
        }
        let dict = PyDict::new(py);
        dict.set_item("schema", 1)?;
        dict.set_item("name", self.name.as_str())?;
        dict.set_item(
            "level",
            format::level_name(py, self.level.load(Ordering::Relaxed)).into_owned(),
        )?;
        dict.set_item("alive", self.runtime.alive())?;
        dict.set_item("pending", self.runtime.pending())?;
        dict.set_item("buffered", self.runtime.buffered_records())?;
        dict.set_item("queue_capacity", self.runtime.queue_size)?;
        dict.set_item("queue_byte_capacity", self.runtime.max_queued_bytes())?;
        let (queued_records, queued_bytes, peak_queued_records, peak_queued_bytes) =
            self.runtime.queue_budget();
        dict.set_item("queued_records", queued_records)?;
        dict.set_item("queued_bytes", queued_bytes)?;
        dict.set_item("peak_queued_records", peak_queued_records)?;
        dict.set_item("peak_queued_bytes", peak_queued_bytes)?;
        dict.set_item("batching", self.runtime.is_batching())?;
        dict.set_item("restarts", self.runtime.restarts())?;
        dict.set_item("write_failures", self.runtime.write_failures())?;
        dict.set_item("flush_failures", self.runtime.flush_failures())?;
        dict.set_item("close_failures", self.runtime.close_failures())?;
        dict.set_item("fallback_writes", self.runtime.fallback_writes())?;
        // accepted/delivered/filtered/lost 是“每组 writer”独立记账：
        // isolation 下同一条记录会分别计入两个组，这是投递口径而不是唯一记录口径.
        dict.set_item("accepted", self.runtime.accepted())?;
        dict.set_item("delivered", self.runtime.delivered())?;
        dict.set_item("filtered", self.runtime.filtered())?;
        dict.set_item("lost", self.runtime.lost())?;
        dict.set_item(
            "sink_partial_failures",
            self.runtime.sink_partial_failures(),
        )?;
        dict.set_item("async_cancelled", self.runtime.async_cancelled())?;
        dict.set_item(
            "format_failures",
            self.format_failures.load(Ordering::Relaxed),
        )?;
        dict.set_item("rollovers", rollovers)?;
        dict.set_item("handlers", names)?;
        dict.set_item("handler_stats", handler_stats)?;
        let emitted = self.runtime.emitted_counts();
        let by_level = PyDict::new(py);
        let mut emitted_total = 0u64;
        for (index, count) in emitted.iter().enumerate() {
            by_level.set_item(crate::py_runtime::LEVEL_LABELS[index], *count)?;
            emitted_total = emitted_total.saturating_add(*count);
        }
        dict.set_item("emitted", emitted_total)?;
        dict.set_item("by_level", by_level)?;
        dict.set_item("isolation", self.runtime.is_isolated())?;
        dict.set_item("isolation_enabled", self.runtime.isolation_enabled())?;
        let workers = PyList::empty(py);
        for worker in self.runtime.workers() {
            let item = PyDict::new(py);
            item.set_item("name", worker.name.as_str())?;
            item.set_item("active", worker.active())?;
            item.set_item("pending", worker.pending())?;
            item.set_item("buffered", worker.buffered_records())?;
            item.set_item("alive", worker.alive())?;
            item.set_item("restarts", worker.restarts())?;
            item.set_item("write_failures", worker.write_failures())?;
            item.set_item("flush_failures", worker.flush_failures())?;
            item.set_item("close_failures", worker.close_failures())?;
            item.set_item("fallback_writes", worker.fallback_writes())?;
            item.set_item("accepted", worker.accepted())?;
            item.set_item("delivered", worker.delivered())?;
            item.set_item("filtered", worker.filtered())?;
            item.set_item("lost", worker.lost())?;
            item.set_item("sink_partial_failures", worker.sink_partial_failures())?;
            let worker_emitted = worker.emitted_counts();
            item.set_item("emitted", worker_emitted.iter().sum::<u64>())?;
            workers.append(item)?;
        }
        dict.set_item("workers", workers)?;
        Ok(dict.into_any().unbind())
    }

    /// 挂载一个已命名的 handler.
    ///
    /// 参数：`handler` 是 `tracing_logger.protocol.Handler`；
    /// `timeout` 是等待 writer
    /// 确认的秒数，`None` 用运行时默认值.
    /// 返回值：writer 确认挂载时为 `true`.
    /// 错误：`handler` 不是 `tracing_logger.protocol.Handler` 时抛 `TypeError`；
    /// 在 writer 线程内调用会抛 `RuntimeError`，避免写线程等待自身.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn add_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        self.runtime.add_handler(py, handler, timeout)
    }

    /// 摘除一个已命名的 handler.
    ///
    /// 参数：`handler` 是待摘除的 `Handler`，也可以传 handler 名字符串；
    /// `timeout` 是等待 writer 确认的秒数.
    /// 返回值：找到并成功摘除时为 `true`.
    /// 错误：在 writer 线程内调用会抛 `RuntimeError`.
    /// 原因：摘除通过 writer 消息在批次之后执行，保证不会与在途写入竞争.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn remove_handler(
        &self,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<bool> {
        if let Ok(name) = handler.bind(py).extract::<String>() {
            let snapshot = self.runtime.handlers_snapshot();
            if let Some(found) = snapshot.iter().find(|item| item.name == name) {
                return self
                    .runtime
                    .remove_handler(py, found.py.clone_ref(py), timeout);
            }
            return Ok(false);
        }
        self.runtime.remove_handler(py, handler, timeout)
    }

    /// 用自动生成的名称挂载一个裸 sink.
    ///
    /// 参数：`sink` 需实现 `matches/write/flush/close`；
    /// 如果传入的是 `Handler`，则直接按已命名 handler 挂载；
    /// `timeout` 同 `add_handler`.
    /// 返回值：挂载成功为 `true`.
    /// 错误：sink 不满足协议时抛 `ValueError`.
    #[pyo3(signature = (sink, *, timeout=None))]
    fn add_sink(&self, py: Python<'_>, sink: Py<PyAny>, timeout: Option<f64>) -> PyResult<bool> {
        let handler_cls = py.import("tracing_logger.protocol")?.getattr("Handler")?;
        if sink.bind(py).is_instance(&handler_cls)? {
            return self.runtime.add_handler(py, sink, timeout);
        }
        let name = self.resolve_sink_name(py)?;
        let handler = handler_cls.call1((name, sink))?;
        self.runtime.add_handler(py, handler.unbind(), timeout)
    }

    /// 摘除与给定 sink 对象相同的 handler.
    ///
    /// 参数：`sink` 是之前挂载的同一个 Python 对象；
    /// `timeout` 同 `remove_handler`.
    /// 返回值：找到并摘除时为 `true`，否则为 `false`.
    #[pyo3(signature = (sink, *, timeout=None))]
    fn remove_sink(&self, py: Python<'_>, sink: Py<PyAny>, timeout: Option<f64>) -> PyResult<bool> {
        let snapshot = self.runtime.handlers_snapshot();
        for handler in snapshot.iter() {
            if std::ptr::eq(handler.sink.bind(py).as_ptr(), sink.bind(py).as_ptr()) {
                return self
                    .runtime
                    .remove_handler(py, handler.py.clone_ref(py), timeout);
            }
        }
        Ok(false)
    }

    /// 等待队列排空并刷新所有 sink.
    ///
    /// 参数：`timeout` 是总等待预算（秒）；
    /// `None` 用运行时默认值.
    /// 返回值：预算内全部排空且刷新成功为 `true`.
    /// 原因：flush 必须经由 writer 线程执行，生产者线程不能直接碰文件.
    #[pyo3(signature = (*, timeout=None))]
    fn flush(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        self.runtime.flush(py, timeout)
    }

    /// 记录 DEBUG 级别日志.
    ///
    /// 参数：`msg` 支持 `%` 模板；
    /// `args` 是模板参数
    /// `exc_info` 为 true/异常元组/None，
    /// `None` 时按 `auto_exc_info` 与级别决定是否附加异常栈.
    /// `extra` 为模板里的自定义 `%(field)s` 提供值；
    /// `stack_info=True` 在消息后追加当前调用栈；
    /// `stack_level` 控制 caller/栈从第几层开始，语义与标准库一致.
    /// `log_batch=True` 使用生产者本地批量缓冲；进程被 SIGKILL/os._exit 硬退出时，
    /// 尚未刷入队列的尾部记录无法落盘，关键记录请用 `log_batch=False` 或先 `flush()`.
    /// 错误：`extra` 校验失败会计入 `health()["format_failures"]` 并抛回调用方；
    /// 渲染失败同样计数，但按 stdlib `handleError` 语义写 stderr 诊断，
    /// 不打断业务线程.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn debug(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::DEBUG,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 记录 INFO 级别日志；
    /// 参数与 `debug` 相同.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn info(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::INFO,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 记录 WARNING 级别日志；
    /// 参数与 `debug` 相同.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn warning(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::WARNING,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 记录 ERROR 级别日志；
    /// 参数与 `debug` 相同.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn error(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::ERROR,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 记录 CRITICAL 级别日志；
    /// 参数与 `debug` 相同.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn critical(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::CRITICAL,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// `warning` 的别名，对齐标准库 logging API.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn warn(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::WARNING,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// `critical` 的别名，对齐标准库 logging API.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn fatal(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        self.log_at(
            py,
            format::CRITICAL,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 记录 ERROR 并附加当前异常栈.
    ///
    /// 参数：`msg`/`args` 同 `debug`；
    /// `exc_info` 显式传入时优先.
    /// 行为：`with_traceback=False` 时显式传 `False`，避免 `auto_exc_info`
    /// 在 ERROR 级别又附加一次栈.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    #[pyo3(
        text_signature = "(msg, *args, exc_info=True, log_batch=False, extra=None, stack_info=False, stack_level=1)"
    )]
    fn exception(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        let effective = match exc_info {
            Some(value) => Some(value.clone()),
            None => Some(PyBool::new(py, true).to_owned().into_any()),
        };
        self.log_at(
            py,
            format::ERROR,
            msg,
            args,
            effective.as_ref(),
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 按显式级别记录日志.
    ///
    /// 参数：`level` 接受级别名或数值；
    /// 其余同 `debug`.
    /// 错误：非法级别返回 `ValueError`.
    #[pyo3(signature = (level, msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn log(
        &self,
        py: Python<'_>,
        level: &Bound<'_, PyAny>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<()> {
        let level = crate::resolve_level(py, level)?;
        self.log_at(
            py,
            level,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 入队一条已经完成格式化的文本.
    ///
    /// 参数：`level` 接受级别名或数值；`text` 是最终文本，不再解释其中的 `%` 占位符；
    /// `extra` 只在 JSON 模式下作为结构化字段输出.
    /// 返回：真正入队为 `true`；级别过滤、关停或写线程重入时为 `false`.
    /// 错误：非法级别、非法 `extra` 或 JSON 渲染失败时返回 Python 异常.
    /// 原因：标准库 handler 已经执行过 formatter，直接复用文本可避免双重格式化.
    #[pyo3(signature = (level, text, *, extra=None))]
    fn log_preformatted(
        &self,
        py: Python<'_>,
        level: &Bound<'_, PyAny>,
        text: String,
        extra: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let mut level_no = crate::resolve_level(py, level)?;
        if level_no < self.level.load(Ordering::Relaxed) || is_disabled(level_no) {
            return Ok(false);
        }
        if let Err(error) = validate_extra(extra) {
            self.format_failures.fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        let mut text = text;
        let render_extra = if self.has_filters() {
            let caller = CallerInfo::capture(py, 1);
            let msg = PyString::new(py, &text);
            let args = PyTuple::empty(py);
            let record = self.build_log_record(
                py,
                level_no,
                msg.as_any(),
                &args,
                &caller,
                None,
                None,
                extra,
            )?;
            if !self.apply_filters(py, &record)? {
                return Ok(false);
            }
            level_no = record.getattr("levelno")?.extract::<i32>()?;
            text = record.call_method0("getMessage")?.extract::<String>()?;
            record_extra(&record, extra)?
        } else {
            extra.cloned()
        };
        let text = if self.json {
            match render_json(
                py,
                format::now_ns(),
                &self.name,
                level_no,
                text,
                CallerInfo::default(),
                None,
                false,
                render_extra.as_ref(),
            ) {
                Ok(text) => text,
                Err(error) => {
                    self.format_failures.fetch_add(1, Ordering::Relaxed);
                    return Err(error);
                }
            }
        } else {
            text
        };
        Ok(self.runtime.emit(py, Record::plain(level_no, text)))
    }

    /// 异步 DEBUG：返回 awaitable，格式化与入队发生在 await 时.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn adebug(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::DEBUG,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 INFO：返回 awaitable，格式化与入队发生在 await 时.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn ainfo(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::INFO,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 WARNING：返回 awaitable，格式化与入队发生在 await 时.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn awarning(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::WARNING,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 ERROR：返回 awaitable，格式化与入队发生在 await 时.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn aerror(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::ERROR,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 CRITICAL：返回 awaitable，格式化与入队发生在 await 时.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn acritical(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::CRITICAL,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 WARNING 别名，对齐标准库 logging API.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn awarn(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::WARNING,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 CRITICAL 别名，对齐标准库 logging API.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn afatal(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        self.prepare_async(
            py,
            format::CRITICAL,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 ERROR 并附加异常栈；
    /// 异常 tuple 在调用时捕获，await 时再渲染.
    #[pyo3(signature = (msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    #[pyo3(
        text_signature = "(msg, *args, exc_info=True, log_batch=False, extra=None, stack_info=False, stack_level=1)"
    )]
    fn aexception(
        &self,
        py: Python<'_>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        // traceback 只控制是否展开栈；异常类型与消息仍要输出，
        // 不能像旧实现那样把整条异常信息一起丢掉.
        let effective = match exc_info {
            Some(value) => Some(value.clone()),
            None => Some(PyBool::new(py, true).to_owned().into_any()),
        };
        self.prepare_async(
            py,
            format::ERROR,
            msg,
            args,
            effective.as_ref(),
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步按显式级别记录；
    /// 参数与 `log` 相同.
    #[pyo3(signature = (level, msg, *args, exc_info=None, log_batch=false, extra=None, stack_info=false, stack_level=1))]
    fn alog(
        &self,
        py: Python<'_>,
        level: &Bound<'_, PyAny>,
        msg: &Bound<'_, PyAny>,
        args: &Bound<'_, PyTuple>,
        exc_info: Option<&Bound<'_, PyAny>>,
        log_batch: bool,
        extra: Option<&Bound<'_, PyDict>>,
        stack_info: bool,
        stack_level: usize,
    ) -> PyResult<Py<PyAny>> {
        let level = crate::resolve_level(py, level)?;
        self.prepare_async(
            py,
            level,
            msg,
            args,
            exc_info,
            log_batch,
            extra,
            stack_info,
            stack_level,
        )
    }

    /// 异步 `flush`；
    /// 使用运行时配置的专用 executor，避免占用 asyncio 默认线程池.
    #[pyo3(signature = (*, timeout=None))]
    fn aflush(slf: PyRef<'_, Self>, py: Python<'_>, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        let runtime = Arc::clone(&slf.runtime);
        let this = Self::this_object(slf, py)?;
        let bound = this.bind(py).getattr("flush")?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("timeout", timeout)?;
        let partial = py.import("functools")?.getattr("partial")?;
        let positional = PyTuple::new(py, [bound])?;
        let pending = partial.call(&positional, Some(&kwargs))?;
        Self::async_call(py, &runtime, pending)
    }

    /// 异步 `add_handler`；
    /// 等待 writer 确认的操作放到线程池执行.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn aadd_handler(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let runtime = Arc::clone(&slf.runtime);
        let this = Self::this_object(slf, py)?;
        Self::to_thread_with_timeout(
            py,
            &runtime,
            this.bind(py).getattr("add_handler")?,
            handler,
            timeout,
        )
    }

    /// 异步 `remove_handler`；
    /// 等待 writer 确认的操作放到线程池执行.
    #[pyo3(signature = (handler, *, timeout=None))]
    fn aremove_handler(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        handler: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let runtime = Arc::clone(&slf.runtime);
        let this = Self::this_object(slf, py)?;
        Self::to_thread_with_timeout(
            py,
            &runtime,
            this.bind(py).getattr("remove_handler")?,
            handler,
            timeout,
        )
    }

    /// 异步 `add_sink`；
    /// 挂载确认放到线程池执行.
    #[pyo3(signature = (sink, *, timeout=None))]
    fn aadd_sink(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        sink: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let runtime = Arc::clone(&slf.runtime);
        let this = Self::this_object(slf, py)?;
        Self::to_thread_with_timeout(
            py,
            &runtime,
            this.bind(py).getattr("add_sink")?,
            sink,
            timeout,
        )
    }

    /// 异步 `remove_sink`；
    /// 摘除确认放到线程池执行.
    #[pyo3(signature = (sink, *, timeout=None))]
    fn aremove_sink(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        sink: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let runtime = Arc::clone(&slf.runtime);
        let this = Self::this_object(slf, py)?;
        Self::to_thread_with_timeout(
            py,
            &runtime,
            this.bind(py).getattr("remove_sink")?,
            sink,
            timeout,
        )
    }

    /// `tracing_logger.catch` 的绑定版本，自动把当前 logger 作为 `log` 参数.
    ///
    /// 参数：`kwargs` 透传给 `catch`，例如 `default`/`reraise`/`handler`/`message`.
    /// 返回值：装饰器.
    #[pyo3(signature = (**kwargs))]
    fn catch(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let function = py.import("tracing_logger.catch")?.getattr("catch")?;
        let this = slf.into_pyobject(py)?.into_any();
        let empty = PyDict::new(py);
        let kwargs = kwargs.unwrap_or(&empty);
        Ok(function.call((this,), Some(kwargs))?.unbind())
    }

    /// `tracing_logger.acatch` 的绑定版本，自动把当前 logger 作为 `log` 参数.
    ///
    /// 参数：`kwargs` 透传给 `acatch`.
    /// 返回值：异步装饰器.
    #[pyo3(signature = (**kwargs))]
    fn acatch(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let function = py.import("tracing_logger.catch")?.getattr("acatch")?;
        let this = slf.into_pyobject(py)?.into_any();
        let empty = PyDict::new(py);
        let kwargs = kwargs.unwrap_or(&empty);
        Ok(function.call((this,), Some(kwargs))?.unbind())
    }

    /// 调试用表示；
    /// 不展开 handler 内部状态，避免触发额外锁.
    fn __repr__(&self) -> String {
        format!(
            "Logger(name={:?}, level={}, handlers={})",
            self.name,
            self.level.load(Ordering::Relaxed),
            self.runtime.handlers_snapshot().len()
        )
    }
}

#[allow(clippy::too_many_arguments)]
impl Logger {
    /// 把 `PyRef` 转换成所有 Python 方法共用的 `Py<PyAny>`，供 `asyncio.to_thread`
    /// 以绑定方法形式调用.
    fn this_object(slf: PyRef<'_, Self>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(slf.into_pyobject(py)?.into_any().unbind())
    }

    /// 在运行时配置的 executor 中执行无参 callable；未配置时退回默认线程池.
    ///
    /// 参数：`py` 是解释器；`runtime` 决定异步隔离策略；`pending` 是延迟执行的调用.
    /// 返回：等待 `pending` 完成的 awaitable.
    /// 原因：异步控制操作不能占用 asyncio 默认线程池，否则日志风暴会饿死
    /// `aflush`/`ashutdown` 等同样需要关停屏障的操作.
    fn async_call(
        py: Python<'_>,
        runtime: &Arc<RuntimeHandle>,
        pending: Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        if let Some(runner) = runtime.async_runner(py) {
            return runner.call1(py, (pending,));
        }
        let to_thread = py.import("asyncio")?.getattr("to_thread")?;
        Ok(to_thread.call1((pending,))?.unbind())
    }

    /// 在默认线程池执行 `function(argument)`，并透传 `timeout`.
    ///
    /// 参数：`function` 是绑定方法；
    /// `argument` 是它的单一位置参数
    /// `timeout` 是
    /// `asyncio.to_thread` 的等待上限.
    /// 返回值：等待该线程结果的 awaitable.
    /// 原因：添加/摘除 handler 需要等 writer 确认，不能阻塞事件循环线程.
    fn to_thread_with_timeout(
        py: Python<'_>,
        runtime: &Arc<RuntimeHandle>,
        function: Bound<'_, PyAny>,
        argument: Py<PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("timeout", timeout)?;
        let positional = PyTuple::new(py, [function.unbind(), argument])?;
        let partial = py.import("functools")?.getattr("partial")?;
        let pending = partial.call(&positional, Some(&kwargs))?;
        Self::async_call(py, runtime, pending)
    }
}

/// 生成不会复制任意大对象的诊断摘要.
///
/// 参数：`value` 是原始消息或参数.
/// 返回：小标量保留可读 repr，其余只保留类型与长度.
/// 原因：预算失败时原始消息可能本身超过 32 MiB；诊断若再 repr 一次会制造
/// 第二份巨型分配并阻塞 stderr.
fn diagnostic_value(value: &Bound<'_, PyAny>) -> String {
    if let Ok(text) = value.cast::<PyString>() {
        return match text.len() {
            Ok(len) if len <= 4096 => format!("{:?}", format::string_lossy_escaped(text)),
            Ok(len) => format!("<str {len} chars>"),
            Err(_) => "<str>".to_string(),
        };
    }
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return match bytes.len() {
            Ok(len) => format!("<bytes {len} bytes>"),
            Err(_) => "<bytes>".to_string(),
        };
    }
    if let Ok(items) = value.cast::<PyTuple>() {
        let mut summary = Vec::with_capacity(items.len().min(4));
        for item in items.iter().take(4) {
            summary.push(diagnostic_value(&item));
        }
        if items.len() > 4 {
            summary.push("...".to_string());
        }
        return format!("({})", summary.join(", "));
    }
    format!("<{}>", crate::py_runtime::type_name(value))
}

/// 按 stdlib `handleError` 语义输出格式化失败诊断，不向业务抛异常.
///
/// 参数：
/// - `py` 是当前解释器；
/// - `error` 是渲染异常；
/// - `logger_name`/`level_no` 是调用点信息；
/// - `msg`/`args` 是原始模板与参数，只写入有界摘要.
///
/// 原因：`%` 格式化错误（例如 `%d` 收到字符串）在标准库中由 `handleError`
/// 写到 stderr，不会打断业务线程；日志库也不应因为一条坏记录抛异常.
/// 解释器收尾或 `sys.stderr` 被替换成坏流时退回 Rust 进程 stderr；
/// 两种通道都失败也只能放弃，异常本身已经计入 `format_failures`.
fn report_format_failure(
    py: Python<'_>,
    error: &PyErr,
    logger_name: &str,
    level_no: i32,
    msg: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
) {
    let message = diagnostic_value(msg);
    let arguments = diagnostic_value(args);
    let report = format!(
        "--- Logging error ---\nlogger: {logger_name}\nlevel: {level_no}\nmessage: {message}\narguments: {arguments}\nerror: {error}\n"
    );
    let written = py.import("sys").and_then(|sys| {
        let stderr = sys.getattr("stderr")?;
        stderr.call_method1("write", (report.as_str(),))?;
        stderr.call_method0("flush")
    });
    if written.is_err() {
        eprint!("{report}");
    }
}

/// 级别被过滤时返回的已完成 awaitable.await 立即结束，不分配 PendingRecord.
#[pyclass(module = "tracing_logger._core")]
pub struct ReadyAwaitable;

impl ReadyAwaitable {
    /// 构造一个已完成的 awaitable，不分配 `PendingRecord`.
    fn ready(py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(Py::new(py, Self)?.into_any())
    }
}

#[pymethods]
#[allow(non_snake_case)]
impl ReadyAwaitable {
    /// 自身就是迭代器，供 `await` 直接驱动.
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// 实现协程协议要求的 `__iter__`.
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// 立即结束迭代，表示 await 已经完成.
    fn __next__(&self) -> Option<()> {
        None
    }

    /// 协程兼容的空操作：调用方丢弃 awaitable 时可能调用 `close()`.
    fn close(&self) {}
}

/// `await log.ainfo(...)` 的延迟记录.
///
/// caller 位置和异常 tuple 在调用时捕获；
/// 格式化/入队只在首次 await 时执行一次.
/// `done` 用原子 swap 保证重复 await 或 `close()` 后 await 不会重复写入.
#[pyclass(module = "tracing_logger._core")]
pub struct PendingRecord {
    /// 目标运行时；
    /// await 时可能已关停，`emit` 会走 stderr 兜底.
    runtime: Arc<RuntimeHandle>,
    /// 编译后的模板，与创建它的 logger 共享.
    format: Arc<CompiledFormat>,
    /// 时间格式，与创建它的 logger 一致.
    date_fmt: String,
    /// logger 名；
    /// 用于失败告警与 JSON 字段.
    logger_name: String,
    /// logger 名哈希；避免 await 时重新扫描名称.
    logger_hash: u64,
    /// 数值级别；
    /// 构造时已通过级别过滤.
    levelno: i32,
    /// 原始消息对象；
    /// 保留到 await 时才格式化，避免在事件循环线程做 `%` 解析.
    msg: Py<PyAny>,
    /// 模板参数；
    /// 保留过滤器写入的 Mapping，与 `msg` 一同延迟处理.
    args: Py<PyAny>,
    /// 调用时固定的异常 tuple；
    /// await 时直接渲染，不会捕获 await 位置的异常.
    exc_info: Option<Py<PyAny>>,
    /// 调用时采样的纳秒时间戳；
    /// await 时才渲染，但日志时间必须反映业务调用时刻.
    created_ns: u128,
    /// 调用时捕获的 caller 位置，保证日志行号指向业务代码.
    caller: CallerInfo,
    /// 是否输出 JSON Lines；必须随调用点固定，不能 await 时再看 logger 状态.
    json: bool,
    /// 异常是否包含栈帧；与 logger 配置一致.
    include_traceback: bool,
    /// 是否使用内部批量入队.
    log_batch: bool,
    /// 调用时固定的 `extra=` 字段.
    extra: Option<Py<PyDict>>,
    /// 调用时预捕获的 `stack_info` 文本.
    stack_info: Option<String>,
    /// 是否已写出；
    /// swap 保证并发 await/close 只有一方真正 emit.
    done: AtomicBool,
    /// 与创建它的 logger 共享的格式化失败计数；await 时渲染失败也计入.
    format_failures: Arc<AtomicU64>,
}

impl PendingRecord {
    /// 首次 await 时真正格式化并入队；
    /// 重复 await 直接返回.
    ///
    /// 参数：`py` 是当前 GIL 句柄.
    /// 返回值：格式化失败时按 stdlib `handleError` 语义写 stderr 诊断并计数，
    /// 不向 await 方抛出；解释器状态错误仍可能返回异常.
    /// 原因：`done` 用 swap 而非 load+store，保证并发 await/close 下只有一方执行写入.
    fn emit_once(&self, py: Python<'_>) -> PyResult<()> {
        if self.done.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let result = self.emit_once_inner(py);
        if let Err(error) = result {
            self.format_failures.fetch_add(1, Ordering::Relaxed);
            report_format_failure(
                py,
                &error,
                &self.logger_name,
                self.levelno,
                self.msg.bind(py),
                self.args.bind(py),
            );
        }
        Ok(())
    }

    /// `emit_once` 的实际渲染/入队步骤；失败由外层统一计数.
    fn emit_once_inner(&self, py: Python<'_>) -> PyResult<()> {
        let message = if self.json {
            format::format_message_bounded(
                py,
                self.msg.bind(py),
                self.args.bind(py),
                format::MAX_SANITIZED_BYTES,
            )?
        } else {
            format::format_message(py, self.msg.bind(py), self.args.bind(py))?
        };
        let created_ns = self.created_ns;
        let filter_context = if self.runtime.has_handler_filters() {
            Some(Arc::new(FilterContext::new(
                FilterSource {
                    levelno: self.levelno,
                    logger_name: self.logger_name.clone(),
                    msg: self.msg.clone_ref(py),
                    args: filter_source_args(py, self.args.bind(py))?,
                    exc_info: self.exc_info.as_ref().map(|exc| exc.clone_ref(py)),
                    stack_info: self.stack_info.clone(),
                    extra: self.extra.as_ref().map(|dict| dict.clone_ref(py)),
                    caller: self.caller.clone(),
                },
                FilterRender {
                    created_ns,
                    caller: self.caller.clone(),
                    include_traceback: self.include_traceback,
                    json: self.json,
                    logger_hash: self.logger_hash,
                    extra: self.extra.as_ref().map(|dict| dict.clone_ref(py)),
                    stack_info: self.stack_info.clone(),
                },
                estimate_filter_bytes(
                    message.len(),
                    self.extra.as_ref().map(|dict| dict.bind(py)),
                    self.stack_info.as_deref().map(str::len).unwrap_or(0),
                    self.exc_info.is_some(),
                ),
            )))
        } else {
            None
        };
        let input = format::RenderInput {
            logger_name: &self.logger_name,
            logger_hash: self.logger_hash,
            levelno: self.levelno,
            message,
            caller: self.caller.clone(),
            exc_info: self.exc_info.as_ref().map(|exc| exc.clone_ref(py)),
            include_traceback: self.include_traceback,
            extra: self.extra.as_ref().map(|dict| dict.clone_ref(py)),
            stack_info: self.stack_info.clone(),
        };
        let text = if self.json {
            let extra = self.extra.as_ref().map(|dict| dict.bind(py));
            let mut message = input.message;
            if let Some(stack) = input.stack_info.as_deref() {
                if !stack.is_empty() {
                    message.push('\n');
                    message.push_str(stack);
                }
            }
            match render_json(
                py,
                created_ns,
                &self.logger_name,
                self.levelno,
                message,
                input.caller,
                input.exc_info,
                input.include_traceback,
                extra,
            ) {
                Ok(text) => text,
                Err(error) => {
                    return Err(error);
                }
            }
        } else {
            match format::render_with_created(py, &self.format, &self.date_fmt, input, created_ns) {
                Ok(text) => text,
                Err(error) => {
                    return Err(error);
                }
            }
        };
        let record = Record {
            levelno: self.levelno,
            text,
            filter: filter_context,
        };
        if self.log_batch {
            self.runtime.emit_batched(py, record);
        } else {
            self.runtime.emit(py, record);
        }
        Ok(())
    }
}

#[pymethods]
#[allow(non_snake_case)]
impl PendingRecord {
    /// 自身就是迭代器，首次 `__next__` 时写出记录.
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// 实现协程协议要求的 `__iter__`.
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// 驱动一次写出并立即结束：日志 await 不产生返回值.
    fn __next__(&self, py: Python<'_>) -> PyResult<Option<()>> {
        self.emit_once(py)?;
        Ok(None)
    }

    /// 异步 executor 的提交入口（`run_in_executor` 调用）.
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        self.emit_once(py)
    }

    /// 关闭但不写出，语义等同于从未 await 的协程.
    fn close(&self) {
        if !self.done.swap(true, Ordering::AcqRel) {
            self.runtime.note_async_cancelled();
        }
    }
}

impl Drop for PendingRecord {
    fn drop(&mut self) {
        // 从未 await、任务取消或 executor 拒绝调度时，记录不会产生副作用；
        // 但必须可观测，不能让“未 await 的协程”变成无账可查的黑洞.
        if !self.done.load(Ordering::Acquire) {
            self.runtime.note_async_cancelled();
        }
    }
}
