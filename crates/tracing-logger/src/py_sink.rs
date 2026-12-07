//! Python 可见的原生文件 sink.
//!
//! `FileSinkCore` 只是 `Arc<Mutex<FileSinkInner>>` 的 PyO3 包装：writer 线程和 Python
//! 查询共享同一份句柄，`logger.handlers` 返回的对象能看到实时 rollover/size.
//!
//! 只支持 UTF-8：其他编码（utf-16 的 BOM/状态、ascii/latin1 的别名语义）走 Python
//! 回退实现，避免逐行写破坏编码状态.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString};

use crate::compress::Compression;
use crate::file_lock::SharedFileLock;
use crate::rotation;

/// Windows 行尾；
/// 原生路径按字节写，不做文本换行转换.
#[cfg(windows)]
const LINE_BREAK: &str = "\r\n";
/// Unix 行尾.
#[cfg(not(windows))]
const LINE_BREAK: &str = "\n";

/// 判断编码标签是否是 UTF-8 的常见写法.
///
/// 参数：`label` 是 Python 编码名.
/// 返回值：大小写/连字符不敏感地匹配 `utf-8`/`utf8`/`utf_8`/`u8`.
fn is_utf8_label(label: &str) -> bool {
    matches!(
        label.trim().to_ascii_lowercase().as_str(),
        "utf-8" | "utf8" | "utf_8" | "u8"
    )
}

/// 原生 sink 只支持 UTF-8：它直接写 UTF-8 字节且不取 GIL.
///
/// `utf-16` 的 BOM/状态、`ascii`/`latin1` 的别名语义无法逐行复现，统一走 Python
/// `FileSink` 回退.
pub fn is_encoding_supported(label: &str) -> bool {
    is_utf8_label(label)
}

/// 判断编码错误处理器是否保证产生有效 UTF-8.
///
/// `surrogateescape`/`surrogatepass` 与用户自定义处理器可能写出非 UTF-8 字节；
/// 原生 sink 的 `String` 接口无法保留这些字节，必须走 Python 文本流回退.
fn is_encoding_errors_supported(label: &str) -> bool {
    matches!(
        label,
        "strict" | "ignore" | "replace" | "backslashreplace" | "namereplace" | "xmlcharrefreplace"
    )
}

pub use crate::sink::FileSinkInner;

/// 获取内部锁；
/// 锁中毒时继续使用内部值.
///
/// 原因：锁只保护文件 sink 状态，持锁线程 panic 后状态通常仍可安全使用.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 把 Python 传入的轮转参数翻译成核心 `Rotation`.
///
/// 参数：`when`/`interval`/`at_time`/`utc`/`keep`/`max_bytes` 与 `rotation::build` 一致.
/// 返回值：轮转策略；
/// 全部为 `None` 时返回 `None`（单文件追加）.
/// 错误：参数非法时返回 `ValueError`.
fn build_py(
    when: Option<&str>,
    interval: i64,
    at_time: Option<(u8, u8, u8)>,
    utc: bool,
    keep: usize,
    max_bytes: Option<u64>,
) -> PyResult<Option<rotation::Rotation>> {
    rotation::build(when, interval, at_time, utc, keep, max_bytes).map_err(PyValueError::new_err)
}

/// Python 可见的原生文件句柄.
///
/// writer 线程和 Python 查询共享同一个 `Arc<Mutex<FileSinkInner>>`：`logger.handlers`
/// 拿到的对象看到的就是当前活动文件、轮转次数和大小，而不是构造时的快照.
#[pyclass(module = "tracing_logger._core")]
pub struct FileSinkCore {
    inner: Arc<Mutex<FileSinkInner>>,
    path: PathBuf,
    encoding: String,
    encoding_errors: String,
    min_level: Option<i32>,
    max_level: Option<i32>,
}

impl FileSinkCore {
    /// 克隆内部 `Arc`，供 runtime 的 `HandlerState` 共享同一份文件句柄.
    pub fn arc(&self) -> Arc<Mutex<FileSinkInner>> {
        Arc::clone(&self.inner)
    }

    /// 返回构造时的级别区间 `(min_level, max_level)`.
    pub fn level_bounds(&self) -> (Option<i32>, Option<i32>) {
        (self.min_level, self.max_level)
    }
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl FileSinkCore {
    /// 创建原生文件 sink.
    ///
    /// 参数：`path` 是活动日志路径；
    /// `when`/`interval`/`at_time`/`utc`/`keep`/`max_bytes`
    /// 描述轮转；`encoding` 必须是 UTF-8；`min_level`/`max_level` 是级别区间；
    /// `flush_each`/`buffer_size`/`sync_on_flush`/`sync_each_batch` 控制持久化；
    /// `compression` 是归档压缩算法；
    /// `follow_symlinks` 控制是否允许跟随符号链接.
    /// 错误：编码不支持、轮转参数非法、`keep=0`、压缩算法未知或打开文件失败时抛异常.
    /// 原因：构造期完成全部校验，writer 热路径不再做参数检查.
    #[new]
    #[pyo3(signature = (
        path,
        *,
        when=None,
        interval=1,
        at_time=None,
        utc=false,
        keep=3,
        max_bytes=None,
        encoding="utf-8",
        encoding_errors="backslashreplace",
        min_level=None,
        max_level=None,
        flush_each=true,
        buffer_size=65536,
        compression=None,
        sync_on_flush=false,
        follow_symlinks=false,
        sync_each_batch=false
    ))]
    fn new(
        py: Python<'_>,
        path: String,
        when: Option<String>,
        interval: i64,
        at_time: Option<(u8, u8, u8)>,
        utc: bool,
        keep: usize,
        max_bytes: Option<u64>,
        encoding: &str,
        encoding_errors: &str,
        min_level: Option<i32>,
        max_level: Option<i32>,
        flush_each: bool,
        buffer_size: usize,
        compression: Option<&str>,
        sync_on_flush: bool,
        follow_symlinks: bool,
        sync_each_batch: bool,
    ) -> PyResult<Self> {
        if keep == 0 {
            return Err(PyValueError::new_err("keep must be > 0"));
        }
        let rotation = build_py(when.as_deref(), interval, at_time, utc, keep, max_bytes)?;
        if !is_encoding_supported(encoding) {
            return Err(PyValueError::new_err(format!(
                "native FileSinkCore supports UTF-8 only; use FileSink (Python fallback) for {encoding:?}"
            )));
        }
        py.import("codecs")?
            .call_method1("lookup_error", (encoding_errors,))?;
        if !is_encoding_errors_supported(encoding_errors) {
            return Err(PyValueError::new_err(format!(
                "native FileSinkCore requires a UTF-8-safe encoding error handler; use FileSink (Python fallback) for {encoding_errors:?}"
            )));
        }
        let compression = match compression {
            Some(label) => Some(Compression::from_label(label).ok_or_else(|| {
                PyValueError::new_err(format!(
                    "unsupported compression codec: {label:?}; expected gzip / zstd / lz4"
                ))
            })?),
            None => None,
        };
        let mut inner = FileSinkInner::with_sync(
            PathBuf::from(&path),
            rotation,
            min_level,
            max_level,
            flush_each,
            buffer_size,
            compression,
            sync_on_flush,
            follow_symlinks,
            LINE_BREAK.as_bytes().to_vec(),
        )
        .map_err(PyValueError::new_err)?;
        inner.sync_each_batch = sync_each_batch;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            path: PathBuf::from(path),
            encoding: encoding.to_string(),
            encoding_errors: encoding_errors.to_string(),
            min_level,
            max_level,
        })
    }

    /// 判断数值级别是否落在本 sink 的区间内.
    ///
    /// 参数：`level_no` 是标准库数值级别.
    /// 返回值：`[min_level, max_level)` 内为 `true`.
    fn matches(&self, level_no: i32) -> bool {
        if let Some(min) = self.min_level {
            if level_no < min {
                return false;
            }
        }
        if let Some(max) = self.max_level {
            if level_no >= max {
                return false;
            }
        }
        true
    }

    /// 直接写一条.
    ///
    /// 参数：`py` 是解释器句柄；
    /// `text` 是最终文本（不含行尾）.
    /// 错误：文件写入/轮转失败时抛 `OSError`.
    /// 释放 GIL 后再取 sink 锁：writer 线程可能正在做一次大写入或轮转，
    /// 持 GIL 等文件 I/O 会冻结解释器里的所有 Python 线程.
    fn write(&self, py: Python<'_>, text: &Bound<'_, PyString>) -> PyResult<()> {
        let text = crate::format::string_to_rust_with_errors(text, &self.encoding_errors)?;
        py.detach(|| lock(&self.inner).write(&text))
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 批量写文本；
    /// 整批一次加锁，释放 GIL 后执行 I/O.
    ///
    /// 参数：`py` 是解释器句柄；
    /// `texts` 是最终文本列表.
    /// 错误：任一写入/轮转失败或文本无法按 `encoding_errors` 编码时抛异常.
    fn write_many(&self, py: Python<'_>, texts: &Bound<'_, PyList>) -> PyResult<()> {
        let mut converted = Vec::with_capacity(texts.len());
        for item in texts.iter() {
            let text = item.cast::<PyString>()?;
            converted.push(crate::format::string_to_rust_with_errors(
                text,
                &self.encoding_errors,
            )?);
        }
        py.detach(|| lock(&self.inner).write_strings(&converted))
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 刷新文件缓冲并等待在途压缩.
    ///
    /// 错误：flush 失败时抛 `OSError`；
    /// 错误由调用方决定是否上报.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| lock(&self.inner).flush())
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 关闭并上报最终 flush 失败；
    /// 旧实现吞掉错误会让 Python 侧误以为数据已落盘.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| lock(&self.inner).close_checked())
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// fork 子进程：丢弃继承的文件句柄与压缩任务.
    ///
    /// 原因：fork 子进程里锁可能被其他线程持有；
    /// `try_lock` 避免子进程死锁，
    /// 拿不到时直接跳过资源回收.
    fn discard_after_fork(&self) {
        // fork 子进程里锁可能被其他线程持有；
        // try_lock 避免子进程死锁.
        if let Ok(mut sink) = self.inner.try_lock() {
            sink.discard_after_fork();
        }
    }

    /// 活动日志路径（只读）.
    #[getter]
    fn path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }

    /// 成功轮转次数；
    /// 获取时释放 GIL，避免等文件锁冻结解释器.
    #[getter]
    fn rollover_count(&self, py: Python<'_>) -> u64 {
        py.detach(|| lock(&self.inner).rollover_count)
    }

    /// 轮转失败次数；
    /// 失败期间记录继续写入当前文件（不会停写）.
    #[getter]
    fn rollover_errors(&self, py: Python<'_>) -> u64 {
        py.detach(|| lock(&self.inner).rollover_errors)
    }

    /// 当前活动文件字节数.
    #[getter]
    fn size(&self, py: Python<'_>) -> u64 {
        py.detach(|| lock(&self.inner).current_size())
    }

    /// 级别下界（含）；
    /// `None` 表示不限.
    #[getter]
    fn min_level(&self) -> Option<i32> {
        self.min_level
    }

    /// 级别上界（不含）；
    /// `None` 表示不限.
    #[getter]
    fn max_level(&self) -> Option<i32> {
        self.max_level
    }

    /// 构造时使用的编码标签.
    #[getter]
    fn encoding(&self) -> String {
        self.encoding.clone()
    }

    /// 构造时使用的编码错误处理器.
    #[getter]
    fn encoding_errors(&self) -> String {
        self.encoding_errors.clone()
    }

    /// 当前实际使用的写入后端（`buffered`/`io_uring`/`iocp`/`unopened`）.
    ///
    /// 获取时释放 GIL，避免等文件锁冻结解释器.
    #[getter]
    fn io_backend(&self, py: Python<'_>) -> &'static str {
        py.detach(|| lock(&self.inner).io_backend_label())
    }

    /// 调试表示；
    /// 只显示路径，不读取活动文件状态.
    fn __repr__(&self) -> String {
        format!("FileSinkCore(path={:?})", self.path.to_string_lossy())
    }
}

/// 跨进程日志文件协调锁.
///
/// Python 回退文件 sink（自定义轮转/非 UTF-8 编码）用它和原生 sink、其他进程
/// 串行化“轮转 + 追加”.协调锁文件为 `<目录>/.<文件名>.wlock`；阻塞获取时释放 GIL，
/// 避免等锁期间冻结解释器里的其他线程.
/// `create=False` 用于锁住已存在的归档（压缩/移位协调），不会凭空创建文件.
#[pyclass(module = "tracing_logger._core")]
pub struct FileLock {
    inner: SharedFileLock,
    /// 被锁文件的路径；`compress` 需要用它推导归档名.
    path: std::path::PathBuf,
    /// 构造时是否允许创建锁文件；`__repr__` 之外只做提示.
    created: bool,
}

#[pymethods]
impl FileLock {
    /// 打开锁文件，不立即加锁.
    ///
    /// 参数：`path` 是锁文件或归档路径；
    /// `create=False` 时要求文件已存在（用于归档锁）.
    /// 错误：父目录创建或文件打开失败时抛 `OSError`.
    #[new]
    #[pyo3(signature = (path, *, create = true))]
    fn new(path: String, create: bool) -> PyResult<Self> {
        let opened = if create {
            SharedFileLock::open(&path)
        } else {
            SharedFileLock::open_existing(&path)
        };
        opened
            .map(|inner| Self {
                inner,
                path: PathBuf::from(path),
                created: create,
            })
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 阻塞获取排他锁；不可嵌套（同一句柄重复获取不会计数）.
    ///
    /// 错误：系统调用失败时抛 `OSError`.
    fn acquire(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.inner.acquire())
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 非阻塞获取排他锁；已被其他进程/句柄持有时返回 `False`.
    ///
    /// 错误：系统调用失败时抛 `OSError`.
    fn try_acquire(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.inner.try_acquire())
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    /// 释放锁；未持有时是空操作.
    fn release(&self) {
        self.inner.release();
    }

    /// 通过当前持锁句柄压缩该文件，并把源文件改名为唯一隐藏名.
    ///
    /// 参数：`codec` 是 `gzip`/`zstd`/`lz4`；调用方必须已持有排他锁.
    /// 返回值：`(压缩目标路径, 待删源路径)`；调用方释放锁后删除第二项.
    /// 错误：codec 未启用或编码/rename 失败；失败时源文件保持原名.
    /// 原因：Windows 的字节范围锁对同一文件的其他句柄同样生效，
    /// Python 侧按路径重新打开会读到 `ERROR_LOCK_VIOLATION`；
    /// 压缩必须在 Rust 侧复用持锁句柄，改名在锁内完成，删除交给释放锁后的调用方.
    fn compress(&self, py: Python<'_>, codec: &str) -> PyResult<(String, String)> {
        let codec = Compression::from_label(codec)
            .ok_or_else(|| PyValueError::new_err(format!("unknown compression codec: {codec}")))?;
        let (target, purge) = py
            .detach(|| -> std::io::Result<(PathBuf, PathBuf)> {
                let target = codec.compress_file_from(&self.path, self.inner.file())?;
                let purge = crate::sink::rename_to_purge(&self.path)?;
                Ok((target, purge))
            })
            .map_err(|error| PyOSError::new_err(error.to_string()))?;
        Ok((
            target.to_string_lossy().into_owned(),
            purge.to_string_lossy().into_owned(),
        ))
    }

    /// 调试表示；不暴露锁文件句柄.
    fn __repr__(&self) -> &'static str {
        if self.created {
            "FileLock()"
        } else {
            "FileLock(existing)"
        }
    }
}

/// Python 可见的空落点.
///
/// 记录进入 writer 后只做计数，不取 GIL、不分配输出缓冲；
/// 适合关闭输出但保留队列/健康统计的场景，也用作吞吐基线.
/// `write`/`write_many` 保留协议方法，便于自定义代码把它当普通 sink 使用.
#[pyclass(module = "tracing_logger._core")]
pub struct NullSink;

#[pymethods]
impl NullSink {
    /// 创建空落点.
    #[new]
    fn new() -> Self {
        Self
    }

    /// 接受所有级别；writer 的原生路径会直接跳过逐条匹配.
    fn matches(&self, _level_no: i32) -> bool {
        true
    }

    /// 直接调用时丢弃一行文本.
    fn write(&self, _text: &str) {}

    /// 直接调用时丢弃一批文本.
    fn write_many(&self, _texts: Vec<String>) {}

    /// 无缓冲可刷新.
    fn flush(&self) {}

    /// 无资源可关闭.
    fn close(&self) {}

    /// fork 子进程无需丢弃任何句柄.
    fn discard_after_fork(&self) {}

    /// 调试表示.
    fn __repr__(&self) -> &'static str {
        "NullSink()"
    }
}

/// Python 可见的编码能力查询.
///
/// 参数：`label` 是编码名.
/// 返回值：原生 sink 是否支持该编码（目前仅 UTF-8 家族）.
#[pyfunction]
pub fn encoding_supported(label: &str) -> bool {
    is_encoding_supported(label)
}

/// Python 可见的编码错误处理器能力查询.
///
/// 参数：`label` 是 Python codecs 错误处理器名.
/// 返回值：该处理器是否保证产生有效 UTF-8；自定义与 surrogate 处理器返回 `false`.
#[pyfunction]
pub fn encoding_errors_supported(label: &str) -> bool {
    is_encoding_errors_supported(label)
}
