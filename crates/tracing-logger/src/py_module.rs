//! PyO3 模块 `_core`：Rust 对 Python 暴露的最小面.
//!
//! 注册表/生命周期、配置校验、`Handler`/`Sink` 协议留在 Python：它们是冷路径和扩展点，
//! 靠近用户 API 更易维护.
//! 这里只导出性能敏感和需要原生句柄的类型.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyString};

use crate::{format, lock, logger, py_runtime, py_sink};

/// 把用户传入的级别名/数值解析为 i32.
///
/// 参数：`py` 是解释器句柄；
/// `level` 是 Python 对象（字符串、整数或类似对象）.
/// 返回值：数值级别.
/// 错误：bool、超出 32 位范围的整数、未知级别名返回 `ValueError`.
/// 规则：
/// - 拒绝 bool（Python 里 bool 是 int 子类，`True` 会被误当成 1）；
/// - 整数直接检查 32 位范围；
/// - 字符串先查 `logging.getLevelNamesMapping()`，Python 3.10 回退到 `_nameToLevel`，
///   因此 `logging.addLevelName` 注册的自定义级别也能解析.
pub fn resolve_level(py: Python<'_>, level: &Bound<'_, PyAny>) -> PyResult<i32> {
    if level.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err(format!(
            "log level must not be a bool: {}",
            level.repr()?.to_string_lossy()
        )));
    }
    if let Ok(value) = level.extract::<i64>() {
        return i32::try_from(value).map_err(|_| {
            PyValueError::new_err(format!(
                "log level is outside the 32-bit integer range: {value}"
            ))
        });
    }
    // 标准级别名走常量匹配，避免每次 `log("INFO", ...)` 都 import logging
    // 并查询级别映射；自定义级别仍走 logging 映射.
    if let Ok(text) = level.cast::<PyString>() {
        if let Ok(name) = text.to_str() {
            let name = name.trim();
            if name.eq_ignore_ascii_case("DEBUG") {
                return Ok(10);
            }
            if name.eq_ignore_ascii_case("INFO") {
                return Ok(20);
            }
            if name.eq_ignore_ascii_case("WARNING") || name.eq_ignore_ascii_case("WARN") {
                return Ok(30);
            }
            if name.eq_ignore_ascii_case("ERROR") {
                return Ok(40);
            }
            if name.eq_ignore_ascii_case("CRITICAL") || name.eq_ignore_ascii_case("FATAL") {
                return Ok(50);
            }
        }
    }
    let name = py_runtime::py_string(level);
    let key = name.trim().to_uppercase();
    let logging = py.import("logging")?;
    // Python 3.10 没有 getLevelNamesMapping；
    // _nameToLevel 是同一张表，也包含
    // logging.addLevelName 注册的自定义级别.
    let mapping = match logging.call_method0("getLevelNamesMapping") {
        Ok(mapping) => mapping,
        Err(_) => logging.getattr("_nameToLevel")?,
    };
    let mapping = mapping.cast::<PyDict>()?;
    if let Some(value) = mapping.get_item(key.as_str())? {
        return value.extract::<i32>();
    }
    Err(PyValueError::new_err(format!(
        "unknown log level: {name:?}"
    )))
}

/// Python 可见的 `resolve_level`；
/// 转发到 crate 内部实现.
///
/// 参数：`py` 是解释器句柄；
/// `level` 是级别名或数值.
/// 错误：同 [`resolve_level`].
#[pyfunction]
#[pyo3(name = "resolve_level")]
fn resolve_level_py(py: Python<'_>, level: &Bound<'_, PyAny>) -> PyResult<i32> {
    resolve_level(py, level)
}

/// 全局禁用低于等于 `level` 的日志，语义对齐 `logging.disable(level)`.
///
/// 参数：`level` 是级别名或数值.
/// 返回值：无.
/// 错误：级别无法解析时返回 `ValueError`.
#[pyfunction]
fn disable(py: Python<'_>, level: &Bound<'_, PyAny>) -> PyResult<()> {
    let resolved = resolve_level(py, level)?;
    logger::set_disable_level(resolved);
    Ok(())
}

/// 校验 `%` 模板语法，供 `LoggerConfig` 构造期提前报错.
///
/// 参数：`fmt` 是日志模板.
/// 错误：模板无法编译时抛 `ValueError`（与 `Runtime` 构造同一套规则）.
#[pyfunction]
fn validate_format(fmt: &str) -> PyResult<()> {
    format::compile_or_value_error(fmt).map(|_| ())
}

/// 标记当前进程已经 fork，禁用依赖父进程线程池的压缩路径.
#[pyfunction]
fn after_fork() {
    py_runtime::reset_writer_thread_after_fork();
    crate::compress::note_after_fork();
}

/// 注册 `_core` 模块的类型、函数与常量.
///
/// 参数：`m` 是 PyO3 模块对象.
/// 错误：任一类型/函数注册失败时返回 Python 异常.
/// 原因：只暴露原生类型和上限常量；
/// 业务与配置逻辑留在 Python 层，便于演进.
#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    // 把 relativeCreated 的起点锚定到模块导入时刻.
    format::start_relative_ns();
    m.add_class::<logger::Logger>()?;
    m.add_class::<logger::PendingRecord>()?;
    m.add_class::<logger::ReadyAwaitable>()?;
    m.add_class::<py_runtime::Runtime>()?;
    m.add_class::<py_sink::FileSinkCore>()?;
    m.add_class::<py_sink::FileLock>()?;
    m.add_class::<py_sink::NullSink>()?;
    m.add_class::<lock::RawInstanceLock>()?;
    m.add(
        "InstanceLockedError",
        py.get_type::<lock::InstanceLockedError>(),
    )?;
    m.add_function(wrap_pyfunction!(py_sink::encoding_supported, m)?)?;
    m.add_function(wrap_pyfunction!(py_sink::encoding_errors_supported, m)?)?;
    m.add_function(wrap_pyfunction!(validate_format, m)?)?;
    m.add_function(wrap_pyfunction!(after_fork, m)?)?;
    m.add_function(wrap_pyfunction!(py_runtime::is_writer_thread, m)?)?;
    m.add_function(wrap_pyfunction!(resolve_level_py, m)?)?;
    m.add_function(wrap_pyfunction!(disable, m)?)?;
    // 把队列上限暴露给 Python 配置层，让越界参数在 LoggerConfig 构造时就给出明确错误，
    // 而不是等到 _core.Runtime 启动阶段才失败.
    m.add("MAX_QUEUE_SIZE", crate::runtime::MAX_QUEUE_SIZE)?;
    m.add("MAX_QUEUE_RECORDS", crate::runtime::MAX_QUEUE_RECORDS)?;
    m.add("MAX_QUEUED_BYTES", crate::runtime::MAX_QUEUE_BYTES)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
