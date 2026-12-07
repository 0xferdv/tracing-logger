//! 日志行格式化（Python 绑定专用）.
//!
//! 模板在 logger 构造时编译成 `Piece` 列表，运行时只遍历一次；
//! `Fields` 标记模板实际
//! 需要的字段，未使用的 caller/线程名/进程名不会采集.
//!
//! 输出语义：
//! - `module_chain` 取调用方模块路径最后三段，用 `::` 连接；
//! - header 中的换行转义为字面量 `\n`，防止一条日志伪造多行；
//! - 整个输出的 `\r` 和 ESC 都转义，防止日志注入；
//! - traceback 帧保留物理换行，只压平异常消息本身.
//!
//! 性能约束：默认模板每条记录不做 message/caller 的额外克隆；
//! 时间戳文本按线程+秒缓存为 `Arc<str>`，命中只增加引用计数.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PySet, PyString, PyTuple};

/// DEBUG 数值级别，与 Python `logging.DEBUG` 一致.
pub const DEBUG: i32 = 10;
/// INFO 数值级别，与 Python `logging.INFO` 一致.
pub const INFO: i32 = 20;
/// WARNING 数值级别，与 Python `logging.WARNING` 一致.
pub const WARNING: i32 = 30;
/// ERROR 数值级别，与 Python `logging.ERROR` 一致.
pub const ERROR: i32 = 40;
/// CRITICAL 数值级别，与 Python `logging.CRITICAL` 一致.
pub const CRITICAL: i32 = 50;

/// 格式化器内置字段；
/// 模板里的其他字段会编译为 `Extra`，由调用时的 `extra=` 提供.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Field {
    /// `%(asctime)s`：本地时间文本，受 `date_fmt` 控制.
    Asctime,
    /// `%(msecs)03d`：当前秒内的毫秒数.
    Msecs,
    /// `%(process)d`：进程 ID.
    Process,
    /// `%(thread)d`：线程 ID.
    Thread,
    /// `%(threadName)s`：线程名.
    ThreadName,
    /// `%(module_chain)s`：调用方模块链，取最后三段.
    ModuleChain,
    /// `%(lineno)d`：调用方行号.
    Lineno,
    /// `%(levelname)s`：级别名，如 `INFO`.
    LevelName,
    /// `%(message)s`：已格式化的正文.
    Message,
    /// `%(name)s`：logger 名称.
    Name,
    /// `%(filename)s`：调用方文件名（含扩展名）.
    Filename,
    /// `%(module)s`：调用方模块名（去扩展名）.
    Module,
    /// `%(pathname)s`：调用方完整路径.
    Pathname,
    /// `%(funcName)s`：调用方函数名.
    FuncName,
    /// `%(levelno)d`：数值级别.
    LevelNo,
    /// `%(created)f`：Unix 时间戳（秒，浮点）.
    Created,
    /// `%(relativeCreated)d`：相对进程启动的毫秒数.
    RelativeCreated,
    /// `%(processName)s`：进程名.
    ProcessName,
    /// `%(taskName)s`：asyncio 任务名；
    /// 非任务上下文为空.
    TaskName,
    /// 模板里未内置、调用时由 `extra=` 提供的字段；
    /// 下标指向 `CompiledFormat::extra_specs`.
    Extra(u32),
}

impl Field {
    /// 按模板字段名解析为枚举；
    /// 大小写敏感，与标准库 `logging` 一致.
    ///
    /// 参数：`name` 是 `%` 模板中的字段名（不含括号）.
    /// 返回值：已知字段返回枚举，未知字段返回 `None`，由调用方登记为 `Extra`.
    fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "asctime" => Self::Asctime,
            "msecs" => Self::Msecs,
            "process" => Self::Process,
            "thread" => Self::Thread,
            "threadName" => Self::ThreadName,
            "module_chain" => Self::ModuleChain,
            "lineno" => Self::Lineno,
            "levelname" => Self::LevelName,
            "message" => Self::Message,
            "name" => Self::Name,
            "filename" => Self::Filename,
            "module" => Self::Module,
            "pathname" => Self::Pathname,
            "funcName" => Self::FuncName,
            "levelno" => Self::LevelNo,
            "created" => Self::Created,
            "relativeCreated" => Self::RelativeCreated,
            "processName" => Self::ProcessName,
            "taskName" => Self::TaskName,
            _ => return None,
        })
    }
}

/// 模板实际需要的可选字段标记；
/// 未使用的 caller/线程名/进程名不采集.
#[derive(Clone, Copy, Default, Debug)]
pub struct Needs {
    /// 需要时间文本.
    pub asctime: bool,
    /// 需要级别名.
    pub level_name: bool,
    /// 需要 logger 名.
    pub name: bool,
    /// 需要线程名.
    pub thread_name: bool,
    /// 需要进程名.
    pub process_name: bool,
    /// 需要 asyncio 任务名.
    pub task_name: bool,
    /// 需要调用点（文件/行号/函数/模块链）.
    pub caller: bool,
}

/// `%` 转换的 flags.
#[derive(Clone, Copy, Default, Debug)]
struct Flags {
    /// `-`：左对齐.
    left: bool,
    /// `0`：数值按零填充.
    zero: bool,
    /// `+`：正数显式带 `+`.
    plus: bool,
    /// 空格：正数前留一个空格.
    space: bool,
    /// `#`：保留进制前缀/小数点.
    alt: bool,
}

/// 编译后的模板片段.
#[derive(Clone, Debug)]
enum Piece {
    /// 不含转换符的字面量文本.
    Text(String),
    /// 一个 `%(field)[flags][width][.precision]conv` 转换.
    Field {
        /// 目标字段.
        field: Field,
        /// 转换 flags.
        flags: Flags,
        /// 最小宽度；
        /// `None` 表示不补齐.
        width: Option<usize>,
        /// 字符串截断/浮点精度.
        precision: Option<usize>,
        /// 转换符：`s`/`d`/`i`/`u`/`f`/`e`/`g`/`x`/`X`/`o`/`r`/`c`.
        conv: char,
    },
}

/// 模板里由 `extra=` 提供的动态字段.
///
/// `fmt` 已包含完整 flags/宽度/精度/转换符（例如 `%5.2s`）；
/// 渲染时直接交给 Python `%` 运算，保证任意对象的转换语义与标准库一致.
#[derive(Debug)]
struct ExtraSpec {
    /// `%(<name>)s` 中的字段名.
    name: Box<str>,
    /// 可直接用于 Python `%` 的格式串.
    fmt: Box<str>,
}

/// 编译后的模板；
/// 不可变，可被同一 logger 的多个线程共享.
#[derive(Debug)]
pub struct CompiledFormat {
    /// 按源顺序排列的文本与字段片段.
    pieces: Vec<Piece>,
    /// 模板实际引用的动态字段.
    extra_specs: Vec<ExtraSpec>,
    /// 模板实际引用的可选字段，用于跳过不必要的采集.
    pub needs: Needs,
    /// `%(message)s` 是最后一个字段时的片段下标；
    /// 命中时可以把 message 之前的 header 缓存成前缀.
    fast_message: Option<usize>,
    /// 模板唯一 id；用于区分前缀缓存，避免指针复用时串用其他模板的头.
    cache_id: u64,
}

/// 单个字段宽度上限，防止模板把单条日志放大到不受控大小.
const MAX_FIELD_WIDTH: usize = 64 * 1024;
/// 单个数值精度上限，避免模板驱动超大零填充缓冲.
const MAX_FIELD_PRECISION: usize = 4096;
/// 一个模板所有字段补齐量的总上限.
const MAX_FORMAT_PADDING_BYTES: usize = 1024 * 1024;

/// 模板 id 分配器.
static NEXT_FORMAT_ID: AtomicU64 = AtomicU64::new(1);

impl CompiledFormat {
    /// 把 `%` 模板编译为片段列表.
    ///
    /// 参数：`fmt` 是用户模板字符串.
    /// 返回值：可复用的编译结果.
    /// 错误：非法 flags/宽度/精度或未知转换符时返回错误文本；
    /// 未知字段名会登记为 `Extra`，运行时从 `extra=` 取值.
    /// 原因：把解析开销放在 logger 构造期，热路径只做一次线性遍历.
    pub fn compile(fmt: &str) -> Result<Self, String> {
        if fmt.len() > MAX_SANITIZED_BYTES {
            return Err(format!("log format exceeds {MAX_SANITIZED_BYTES} bytes"));
        }
        let mut pieces = Vec::new();
        let mut literal = String::new();
        let mut needs = Needs::default();
        let mut extra_specs: Vec<ExtraSpec> = Vec::new();
        let mut padding_budget = 0usize;
        let mut iter = fmt.char_indices().peekable();

        while let Some((_, ch)) = iter.next() {
            if ch != '%' {
                literal.push(ch);
                continue;
            }
            match iter.next() {
                Some((_, '%')) => literal.push('%'),
                Some((_, '(')) => {
                    let mut name = String::new();
                    loop {
                        match iter.next() {
                            Some((_, ')')) => break,
                            Some((_, c)) => name.push(c),
                            None => {
                                return Err(format!(
                                    "log format is missing ')' after %({name}: {fmt:?}"
                                ));
                            }
                        }
                    }
                    let known = Field::from_name(&name);
                    let mut flags = Flags::default();
                    while let Some(&(_, c)) = iter.peek() {
                        match c {
                            '-' => flags.left = true,
                            '0' => flags.zero = true,
                            '+' => flags.plus = true,
                            ' ' => flags.space = true,
                            '#' => flags.alt = true,
                            _ => break,
                        }
                        iter.next();
                    }
                    let mut width_digits = String::new();
                    while let Some(&(_, c)) = iter.peek() {
                        if c.is_ascii_digit() {
                            width_digits.push(c);
                            iter.next();
                        } else {
                            break;
                        }
                    }
                    let width = if width_digits.is_empty() {
                        None
                    } else {
                        let width = width_digits
                            .parse::<usize>()
                            .map_err(|_| format!("invalid log format width: {width_digits:?}"))?;
                        if width > MAX_FIELD_WIDTH {
                            return Err(format!(
                                "log format width exceeds {MAX_FIELD_WIDTH}: {width_digits:?}"
                            ));
                        }
                        Some(width)
                    };
                    let mut precision = None;
                    if let Some(&(_, '.')) = iter.peek() {
                        iter.next();
                        let mut digits = String::new();
                        while let Some(&(_, c)) = iter.peek() {
                            if c.is_ascii_digit() {
                                digits.push(c);
                                iter.next();
                            } else {
                                break;
                            }
                        }
                        let parsed_precision = if digits.is_empty() {
                            // Python 的 `%.s` / `%(field).s` 等价于精度 0.
                            0
                        } else {
                            digits
                                .parse::<usize>()
                                .map_err(|_| format!("invalid log format precision: {digits:?}"))?
                        };
                        if parsed_precision > MAX_FIELD_PRECISION {
                            return Err(format!(
                                "log format precision exceeds {MAX_FIELD_PRECISION}: {digits:?}"
                            ));
                        }
                        padding_budget = padding_budget
                            .checked_add(width.unwrap_or(0).saturating_add(parsed_precision))
                            .filter(|budget| *budget <= MAX_FORMAT_PADDING_BYTES)
                            .ok_or_else(|| {
                                format!(
                                    "log format padding budget exceeds {MAX_FORMAT_PADDING_BYTES} bytes"
                                )
                            })?;
                        precision = Some(parsed_precision);
                    }
                    padding_budget = padding_budget
                        .checked_add(width.unwrap_or(0))
                        .filter(|budget| *budget <= MAX_FORMAT_PADDING_BYTES)
                        .ok_or_else(|| {
                            format!("log format padding budget exceeds {MAX_FORMAT_PADDING_BYTES} bytes")
                        })?;
                    let Some((_, conv)) = iter.next() else {
                        return Err(format!(
                            "log format is missing a conversion specifier after %({name}): {fmt:?}"
                        ));
                    };
                    if !matches!(
                        conv,
                        's' | 'd'
                            | 'i'
                            | 'u'
                            | 'f'
                            | 'F'
                            | 'e'
                            | 'E'
                            | 'g'
                            | 'G'
                            | 'x'
                            | 'X'
                            | 'o'
                            | 'c'
                    ) {
                        return Err(format!(
                            "unsupported log format conversion %({name}){conv}; supported: s/d/i/u/f/F/e/E/g/G/x/X/o/c"
                        ));
                    }
                    let field = match known {
                        Some(field) => field,
                        None => {
                            // 未内置字段由调用时的 `extra=` 提供；不在编译期拒绝，
                            // 否则 `%(request_id)s` 这类标准库用法无法迁移.
                            let index = u32::try_from(extra_specs.len()).map_err(|_| {
                                "log format contains too many extra fields".to_string()
                            })?;
                            let mut spec = String::from("%");
                            if flags.left {
                                spec.push('-');
                            }
                            if flags.zero {
                                spec.push('0');
                            }
                            if flags.plus {
                                spec.push('+');
                            }
                            if flags.space {
                                spec.push(' ');
                            }
                            if flags.alt {
                                spec.push('#');
                            }
                            if let Some(width) = width {
                                spec.push_str(&width.to_string());
                            }
                            if let Some(precision) = precision {
                                spec.push('.');
                                spec.push_str(&precision.to_string());
                            }
                            spec.push(conv);
                            extra_specs.push(ExtraSpec {
                                name: name.into_boxed_str(),
                                fmt: spec.into_boxed_str(),
                            });
                            Field::Extra(index)
                        }
                    };
                    if !literal.is_empty() {
                        pieces.push(Piece::Text(std::mem::take(&mut literal)));
                    }
                    match field {
                        Field::Asctime => needs.asctime = true,
                        Field::LevelName => needs.level_name = true,
                        Field::Name => needs.name = true,
                        Field::ThreadName => needs.thread_name = true,
                        Field::ProcessName => needs.process_name = true,
                        Field::TaskName => needs.task_name = true,
                        Field::ModuleChain
                        | Field::Lineno
                        | Field::Filename
                        | Field::Module
                        | Field::Pathname
                        | Field::FuncName => needs.caller = true,
                        _ => {}
                    }
                    pieces.push(Piece::Field {
                        field,
                        flags,
                        width,
                        precision,
                        conv,
                    });
                }
                Some((_, other)) => {
                    return Err(format!(
                        "'%' in log format must be followed by a field name or '%': %{other}; format: {fmt:?}"
                    ));
                }
                None => return Err(format!("log format ends with a lone '%': {fmt:?}")),
            }
        }
        if !literal.is_empty() {
            pieces.push(Piece::Text(literal));
        }
        // 前缀缓存只适用于「message 是最后一个 s 字段，且没有随时钟连续变化的字段」。
        // 默认模板正好满足，命中后每条记录只做 header 追加和 message 复制.
        let mut message_count = 0usize;
        let mut message_index = None;
        let mut volatile = false;
        for (index, piece) in pieces.iter().enumerate() {
            if let Piece::Field {
                field,
                width,
                precision,
                conv,
                ..
            } = piece
            {
                match field {
                    Field::Message => {
                        message_count += 1;
                        message_index = Some(index);
                        if *conv != 's' || width.is_some() || precision.is_some() {
                            volatile = true;
                        }
                    }
                    Field::Created
                    | Field::RelativeCreated
                    | Field::ThreadName
                    | Field::ProcessName
                    | Field::TaskName => volatile = true,
                    _ => {}
                }
            }
        }
        // 动态 extra 字段不在前缀缓存 key 里，含这类字段时关闭 header 缓存，
        // 否则同一行日志可能复用到别的 extra 值.
        let volatile = volatile || !extra_specs.is_empty();
        let fast_message = (!volatile
            && message_count == 1
            && message_index == Some(pieces.len().saturating_sub(1)))
        .then_some(message_index)
        .flatten();
        Ok(Self {
            pieces,
            extra_specs,
            needs,
            fast_message,
            cache_id: NEXT_FORMAT_ID.fetch_add(1, Ordering::Relaxed),
        })
    }
}

/// 调用点信息.
///
/// 静态部分按代码对象缓存在 `Arc<CallerStatic>` 中；每条记录只克隆一个 `Arc`
/// 和行号，避免为文件名/模块链/函数名做多次引用计数.
#[derive(Clone, Default, Debug)]
pub struct CallerInfo {
    /// 调用点行号；
    /// 必须每次从 frame 读取.
    lineno: i32,
    /// 调用点静态信息的唯一 id，供前缀缓存 key 使用；避免 code 指针复用时串缓存.
    caller_id: u64,
    /// 代码对象对应的静态信息；无 frame 时为 None.
    static_info: Option<Arc<CallerStatic>>,
}

impl CallerInfo {
    /// 源文件名（含扩展名）.
    pub fn filename(&self) -> &str {
        self.static_info
            .as_ref()
            .map(|info| info.filename.as_ref())
            .unwrap_or("")
    }

    /// 完整路径.
    pub fn pathname(&self) -> &str {
        self.static_info
            .as_ref()
            .map(|info| info.pathname.as_ref())
            .unwrap_or("")
    }

    /// 调用点行号.
    pub fn lineno(&self) -> i32 {
        self.lineno
    }

    /// 调用方函数名.
    pub fn func(&self) -> &str {
        self.static_info
            .as_ref()
            .map(|info| info.func.as_ref())
            .unwrap_or("")
    }

    /// 调用方模块链，取最后三段.
    pub fn module_chain(&self) -> &str {
        self.static_info
            .as_ref()
            .map(|info| info.module_chain.as_ref())
            .unwrap_or("")
    }
}

/// 按代码对象缓存的不变信息.
///
/// `_code` 强引用代码对象，保证用作 HashMap key 的指针地址不会被回收后复用；
/// 缓存
/// 上限 `CALLER_CACHE_LIMIT`，超过后整体清空，避免长进程无限增长.
#[derive(Debug)]
struct CallerStatic {
    _code: Py<PyAny>,
    /// 代码对象地址，热路径比较用.
    code: usize,
    /// 静态信息唯一 id；跨 code 指针复用保持缓存区分.
    id: u64,
    filename: Arc<str>,
    pathname: Arc<str>,
    func: Arc<str>,
    module_chain: Arc<str>,
}

thread_local! {
    /// 调用点静态信息缓存，key 是 Python code 对象地址.
    static CALLER_CACHE: RefCell<HashMap<usize, Arc<CallerStatic>>> =
        RefCell::new(HashMap::new());
    /// 最近一次命中的调用点；热循环通常反复从同一行打日志，命中后不再查 HashMap.
    static LAST_CALLER: RefCell<Option<Arc<CallerStatic>>> = const { RefCell::new(None) };
}

/// 调用点缓存条目上限；
/// 超过后整体清空，避免长进程无限增长.
const CALLER_CACHE_LIMIT: usize = 1024;

/// 调用点静态信息 id 分配器.
static NEXT_CALLER_ID: AtomicU64 = AtomicU64::new(1);

/// 取模块路径最后三段，用 `::` 连接.
///
/// 参数：`module` 是 Python 模块全名，如 `pkg.sub.mod`.
/// 返回值：`pkg::sub::mod` 的最多三段形式.
/// 原因：完整模块路径通常很长，后三段足以定位来源，同时避免每条日志分配超长字符串.
fn module_chain_of(module: &str) -> String {
    let parts: Vec<&str> = module.split('.').filter(|part| !part.is_empty()).collect();
    let start = parts.len().saturating_sub(3);
    parts[start..].join("::")
}

impl CallerInfo {
    /// 读取调用 logger 方法的 Python 帧.
    ///
    /// Rust 方法不会压入 Python 帧，因此 `PyEval_GetFrame()` 正好指向模板
    /// `%(lineno)s` / `%(module_chain)s` 应使用的调用方.
    /// 相比固定 `sys._getframe(3)` 深度，
    /// 这里不会因 C 层调用改变栈深度而退化成 `?`.
    ///
    /// 参数：`py` 是当前 Python 解释器；`stack_level` 与标准库同义，
    /// 1 表示日志调用点，2 表示调用方的调用方.
    /// 返回值：调用点信息；
    /// 无法取得帧时返回默认值.
    pub fn capture(py: Python<'_>, stack_level: usize) -> Self {
        let Some(frame) = frame_at(py, stack_level) else {
            return Self::default();
        };
        Self::from_frame(&frame)
    }

    /// 从指定 Python frame 构造调用点信息.
    ///
    /// 参数：`frame` 是 Python frame 对象.
    /// 返回值：行号每次读取；
    /// 文件名/函数/模块链按 code 对象缓存.
    /// 原因：只有 `f_lineno` 会随执行位置变化，其余信息在同一代码对象内不变，
    /// 缓存后每条日志只做几次引用计数.
    pub fn from_frame(frame: &Bound<'_, PyAny>) -> Self {
        let py = frame.py();
        let frame_ptr = frame.as_ptr().cast::<pyo3::ffi::PyFrameObject>();
        // SAFETY：frame 是仍在作用域内的 Python frame 对象；PyFrame_GetLineNumber
        // 只读取当前行号，不解引用 Rust 内存，也不会释放 frame.
        let lineno = unsafe { pyo3::ffi::PyFrame_GetLineNumber(frame_ptr) };
        // SAFETY：PyFrame_GetCode 返回新的强引用；用 Bound::from_owned_ptr 接管，
        // 函数返回时自动 DECREF。frame 有效时返回值非空或为 null.
        let code_ptr = unsafe { pyo3::ffi::PyFrame_GetCode(frame_ptr) };
        if code_ptr.is_null() {
            return Self {
                lineno,
                ..Self::default()
            };
        }
        let code = unsafe { Bound::from_owned_ptr(py, code_ptr.cast()) };
        let key = code.as_ptr() as usize;
        // 热循环通常反复从同一行打日志：先比较最近一次调用点，命中时只克隆一个 Arc.
        let last = LAST_CALLER.with(|cell| {
            cell.borrow()
                .as_ref()
                .and_then(|info| (info.code == key).then(|| Arc::clone(info)))
        });
        let static_info = match last {
            Some(info) => Some(info),
            None => {
                let cached = CALLER_CACHE.with(|cache| cache.borrow().get(&key).cloned());
                if let Some(info) = cached.as_ref() {
                    LAST_CALLER.with(|cell| *cell.borrow_mut() = Some(Arc::clone(info)));
                }
                cached
            }
        };
        if let Some(static_info) = static_info {
            return Self {
                lineno,
                caller_id: static_info.id,
                static_info: Some(static_info),
            };
        }

        let filename = code
            .getattr("co_filename")
            .map(|value| py_str(&value))
            .unwrap_or_default();
        let func = code
            .getattr("co_name")
            .map(|value| py_str(&value))
            .unwrap_or_default();
        let module = frame
            .getattr("f_globals")
            .ok()
            .and_then(|globals| globals.cast_into::<PyDict>().ok())
            .and_then(|globals| globals.get_item("__name__").ok().flatten())
            .map(|value| py_str(&value))
            .unwrap_or_default();
        let module = if module.is_empty() {
            PathLike::stem(&filename)
        } else {
            module
        };
        let module_chain = module_chain_of(&module);
        let filename: Arc<str> = Arc::from(filename);
        let func: Arc<str> = Arc::from(func);
        let module_chain: Arc<str> = Arc::from(module_chain);
        let static_info = Arc::new(CallerStatic {
            _code: code.clone().unbind(),
            code: key,
            id: NEXT_CALLER_ID.fetch_add(1, Ordering::Relaxed),
            filename: Arc::from(PathLike::basename(&filename)),
            pathname: Arc::clone(&filename),
            func: Arc::clone(&func),
            module_chain: Arc::clone(&module_chain),
        });
        CALLER_CACHE.with(|cache| {
            let mut cache = cache.borrow_mut();
            if cache.len() >= CALLER_CACHE_LIMIT {
                cache.clear();
            }
            cache.insert(key, Arc::clone(&static_info));
        });
        LAST_CALLER.with(|cell| *cell.borrow_mut() = Some(Arc::clone(&static_info)));
        Self {
            lineno,
            caller_id: static_info.id,
            static_info: Some(static_info),
        }
    }
}

fn caller_frame<'py>(py: Python<'py>) -> Option<Bound<'py, PyAny>> {
    // SAFETY：调用点持有 GIL；PyEval_GetFrame 返回当前线程栈顶 frame 的借用引用，
    // 不转移所有权. 下面的 from_borrowed_ptr 会自行 INCREF，避免 frame 被提前回收.
    let ptr = unsafe { pyo3::ffi::PyEval_GetFrame() };
    if ptr.is_null() {
        None
    } else {
        // C API 返回借用引用；
        // Bound 会自行持有强引用.
        Some(unsafe { Bound::from_borrowed_ptr(py, ptr.cast::<pyo3::ffi::PyObject>()) })
    }
}

/// 沿 `f_back` 走 `stack_level - 1` 层，取标准库 `stack_level` 语义下的调用帧.
///
/// 参数：`py` 是解释器；`stack_level` 小于 1 时按 1 处理.
/// 返回值：目标帧；栈浅于 `stack_level` 时停在最外层帧.
fn frame_at<'py>(py: Python<'py>, stack_level: usize) -> Option<Bound<'py, PyAny>> {
    let mut frame = caller_frame(py)?;
    for _ in 1..stack_level.max(1) {
        match frame.getattr("f_back") {
            Ok(back) if !back.is_none() => frame = back,
            _ => break,
        }
    }
    Some(frame)
}

/// 按标准库 `stack_info=True` 的格式生成当前调用栈文本.
///
/// 参数：`py` 是解释器；`stack_level` 与调用点采集一致.
/// 返回值：以 `Stack (most recent call last):` 开头的多行文本；
/// 取不到帧时为空串.
/// 原因：只在显式请求时调用 Python `traceback`，不进入普通日志热路径.
pub fn stack_info(py: Python<'_>, stack_level: usize) -> PyResult<String> {
    let Some(frame) = frame_at(py, stack_level) else {
        return Ok(String::new());
    };
    let traceback = py.import("traceback")?;
    let lines: Vec<String> = traceback
        .call_method1("format_stack", (frame,))?
        .extract()?;
    let mut out = String::from("Stack (most recent call last):");
    for line in lines {
        out.push('\n');
        out.push_str(line.trim_end_matches('\n'));
    }
    Ok(out)
}

/// 纯字符串路径辅助函数；
/// 这里不访问文件系统.
struct PathLike;

impl PathLike {
    /// 返回路径最后一段.
    ///
    /// 参数：`path` 是 Unix 或 Windows 风格路径.
    /// 返回值：最后一个分隔符之后的文件名；
    /// 空路径返回空串.
    fn basename(path: &str) -> String {
        path.rsplit(['/', '\\']).next().unwrap_or("").to_string()
    }

    /// 去掉扩展名，保留文件名主体.
    ///
    /// 参数：`path` 是文件路径.
    /// 返回值：`app.py` -> `app`；
    /// 以点开头的隐藏文件保持原名.
    /// 原因：与 Python `os.path.splitext` 的常见行为对齐，避免把 `.env` 截成空串.
    fn stem(path: &str) -> String {
        let base = Self::basename(path);
        match base.rfind('.') {
            Some(index) if index > 0 => base[..index].to_string(),
            _ => base,
        }
    }
}

/// 渲染过程中的字段值.
enum Value<'a> {
    /// 尽量借用：默认模板直接从 `Values` 读取 message/asctime/levelname/caller，
    /// 每条记录不再克隆这些字符串.
    Str(Cow<'a, str>),
    /// 有符号整数，保留原值避免格式化前溢出.
    Int(i64),
    /// 无符号整数，超过 `i64::MAX` 时仍可正确格式化.
    UInt(u64),
    /// 浮点数；
    /// 非有限值由格式化分支单独处理.
    Float(f64),
}

impl<'a> Value<'a> {
    /// 转成可写文本；
    /// 整数/浮点在这里才分配字符串.
    ///
    /// 返回值：借用或拥有的文本.
    fn as_text(&self) -> Cow<'a, str> {
        match self {
            Self::Str(value) => value.clone(),
            Self::Int(value) => Cow::Owned(value.to_string()),
            Self::UInt(value) => Cow::Owned(value.to_string()),
            Self::Float(value) => Cow::Owned(format!("{value}")),
        }
    }

    /// 尝试按 Python `%d/%i/%u/%x` 语义取整数.
    ///
    /// 返回值：可转换时返回 `Some`；
    /// 字符串字段返回 `None`，由调用方报转换错误.
    /// 细节：浮点向零截断；
    /// 无符号值超出 `i64` 时拒绝，避免静默回绕.
    fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::UInt(value) => i64::try_from(*value).ok(),
            // Python `%d` 对 float 先截断（向零取整）.
            Self::Float(value) => Some(*value as i64),
            // 与 Python 一致：数字转换符不接受字符串（stdlib 抛 TypeError）.
            Self::Str(_) => None,
        }
    }

    /// 尝试按 Python `%f/%e/%g` 语义取浮点.
    ///
    /// 返回值：可转换时返回 `Some`；
    /// 字符串字段返回 `None`.
    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::UInt(value) => Some(*value as f64),
            Self::Float(value) => Some(*value),
            Self::Str(_) => None,
        }
    }
}

/// 按 Python `%` 语义补齐宽度.
///
/// 参数：`text` 是已转换的文本；`width` 是最小宽度；`flags` 控制对齐/零填充；
/// `numeric` 表示零填充是否适用；
/// `sign_len` 是符号/进制前缀长度.
/// 返回值：必要时返回新字符串，否则原样返回以保持借用.
/// 细节：零填充插在符号或 `0x` 前缀之后，与 Python 一致.
fn pad<'a>(
    text: Cow<'a, str>,
    width: Option<usize>,
    flags: Flags,
    numeric: bool,
    sign_len: usize,
) -> Cow<'a, str> {
    let Some(width) = width else {
        return text;
    };
    let len = text.chars().count();
    if len >= width {
        return text;
    }
    let fill = width - len;
    if flags.left {
        return Cow::Owned(format!("{text}{}", " ".repeat(fill)));
    }
    if numeric && flags.zero {
        // 零填充要放在符号/进制前缀之后.
        let (prefix, rest) = text.split_at(sign_len.min(text.len()));
        return Cow::Owned(format!("{prefix}{}{rest}", "0".repeat(fill)));
    }
    Cow::Owned(format!("{}{text}", " ".repeat(fill)))
}

/// 数字转换符收到非数值字段时的错误.
///
/// 参数：`conv` 是触发错误的转换符.
/// 返回值：`ValueError`，信息里带转换符，便于定位模板.
fn conversion_error(conv: char) -> PyErr {
    PyValueError::new_err(format!(
        "log format conversion %{conv} requires a numeric or boolean scalar field; field is not numeric"
    ))
}

/// 浮点数/科学计数法的 `+` / 空格标志；
/// 负数保持 `-`，inf/nan 也按 Python 加符号.
fn apply_float_sign(text: &mut String, flags: Flags) {
    if text.starts_with('-') {
        return;
    }
    if flags.plus {
        text.insert(0, '+');
    } else if flags.space {
        text.insert(0, ' ');
    }
}

/// 直接把简单整数转换写入输出，避免中间 `String` 与 `format!`.
///
/// 只处理没有精度限制的 `d/i/u`；复杂 flags/精度回退到通用路径.
/// 返回值：已处理为 true；需要通用路径为 false.
fn render_integer_into(
    out: &mut String,
    conv: char,
    value: &Value<'_>,
    flags: Flags,
    width: Option<usize>,
    precision: Option<usize>,
) -> PyResult<bool> {
    if precision.is_some() || !matches!(conv, 'd' | 'i' | 'u') {
        return Ok(false);
    }
    let number = value.as_i64().ok_or_else(|| conversion_error(conv))?;
    let negative = number < 0;
    let magnitude = number.unsigned_abs();
    let sign = if negative {
        "-"
    } else if flags.plus {
        "+"
    } else if flags.space {
        " "
    } else {
        ""
    };
    let digits = if magnitude == 0 {
        1
    } else {
        magnitude.ilog10() as usize + 1
    };
    let total = sign.len() + digits;
    let padding = width.unwrap_or(0).saturating_sub(total);
    if flags.left {
        out.push_str(sign);
        let _ = write!(out, "{magnitude}");
        for _ in 0..padding {
            out.push(' ');
        }
    } else if flags.zero {
        out.push_str(sign);
        for _ in 0..padding {
            out.push('0');
        }
        let _ = write!(out, "{magnitude}");
    } else {
        for _ in 0..padding {
            out.push(' ');
        }
        out.push_str(sign);
        let _ = write!(out, "{magnitude}");
    }
    Ok(true)
}

/// 渲染单个字段转换.
///
/// 参数：`conv` 是转换符；
/// `value` 是字段值
/// `flags`/`width`/`precision` 来自模板.
/// 返回值：转换并补齐后的文本，尽量借用原值.
/// 错误：数字转换符遇到字符串、未知转换符时返回 `ValueError`.
fn render_value<'a>(
    conv: char,
    value: &Value<'a>,
    flags: Flags,
    width: Option<usize>,
    precision: Option<usize>,
) -> PyResult<Cow<'a, str>> {
    let rendered = match conv {
        's' => {
            let mut text = value.as_text();
            if let Some(precision) = precision {
                if text.chars().count() > precision {
                    text = Cow::Owned(text.chars().take(precision).collect());
                }
            }
            pad(text, width, flags, false, 0)
        }
        'd' | 'i' | 'u' => {
            let number = value.as_i64().ok_or_else(|| conversion_error(conv))?;
            let negative = number < 0;
            // 精度是“最少位数”，在符号之后补零；
            // i64::MIN 也要能取绝对值.
            let mut digits = number.unsigned_abs().to_string();
            if let Some(precision) = precision {
                if digits.len() < precision {
                    digits.insert_str(0, &"0".repeat(precision - digits.len()));
                }
            }
            let sign = if negative {
                "-"
            } else if flags.plus {
                "+"
            } else if flags.space {
                " "
            } else {
                ""
            };
            let text = format!("{sign}{digits}");
            pad(Cow::Owned(text), width, flags, true, sign.len())
        }
        'x' | 'X' | 'o' => {
            let number = value.as_i64().ok_or_else(|| conversion_error(conv))?;
            // Python 的 `%x`/`%o` 对负数输出 `-` + 绝对值的进制表示.
            let negative = number < 0;
            let magnitude = number.unsigned_abs();
            let mut digits = match conv {
                'x' => format!("{magnitude:x}"),
                'X' => format!("{magnitude:X}"),
                _ => format!("{magnitude:o}"),
            };
            if let Some(precision) = precision {
                if digits.len() < precision {
                    digits.insert_str(0, &"0".repeat(precision - digits.len()));
                }
            }
            let prefix = if flags.alt {
                match conv {
                    'o' => "0o",
                    'x' => "0x",
                    _ => "0X",
                }
            } else {
                ""
            };
            let sign = if negative {
                "-"
            } else if flags.plus {
                "+"
            } else if flags.space {
                " "
            } else {
                ""
            };
            let text = format!("{sign}{prefix}{digits}");
            // 零填充必须落在符号/进制前缀之后.
            let prefix_len = sign.len() + prefix.len();
            pad(Cow::Owned(text), width, flags, true, prefix_len)
        }
        'f' | 'F' => {
            let number = value.as_f64().ok_or_else(|| conversion_error(conv))?;
            let precision = precision.unwrap_or(6);
            let mut text = match non_finite_text(number, conv == 'F') {
                Some(text) => text,
                None => {
                    let mut text = format!("{:.*}", precision, number);
                    // `#` 在精度为 0 时保留小数点：`%#.0f` 20 -> "20.".
                    if flags.alt && !text.contains('.') {
                        text.push('.');
                    }
                    text
                }
            };
            apply_float_sign(&mut text, flags);
            let sign = usize::from(matches!(text.as_bytes().first(), Some(b'+' | b'-' | b' ')));
            pad(Cow::Owned(text), width, flags, true, sign)
        }
        'e' | 'E' => {
            let number = value.as_f64().ok_or_else(|| conversion_error(conv))?;
            let precision = precision.unwrap_or(6);
            let mut text = match non_finite_text(number, conv == 'E') {
                Some(text) => text,
                // Rust 的 `{:e}` 指数没有 `+`/补零（`1.5e2`），Python 是 `1.500000e+02`.
                None => {
                    let mut text = normalize_exponent(&format!("{:.*e}", precision, number));
                    if flags.alt {
                        if let Some(position) = text.find('e') {
                            if !text[..position].contains('.') {
                                text.insert(position, '.');
                            }
                        }
                    }
                    text
                }
            };
            if conv == 'E' {
                text = text.to_uppercase();
            }
            apply_float_sign(&mut text, flags);
            let sign = usize::from(matches!(text.as_bytes().first(), Some(b'+' | b'-' | b' ')));
            pad(Cow::Owned(text), width, flags, true, sign)
        }
        'g' | 'G' => {
            let number = value.as_f64().ok_or_else(|| conversion_error(conv))?;
            let mut text = python_general(number, precision, conv == 'G', flags.alt);
            apply_float_sign(&mut text, flags);
            let sign = usize::from(matches!(text.as_bytes().first(), Some(b'+' | b'-' | b' ')));
            pad(Cow::Owned(text), width, flags, true, sign)
        }
        'c' => {
            let text = match value {
                Value::Str(text) => {
                    // Python `%c` 接受长度为 1 的字符串.
                    let mut chars = text.chars();
                    match (chars.next(), chars.next()) {
                        (Some(ch), None) => ch.to_string(),
                        _ => {
                            return Err(PyValueError::new_err(
                                "%c requires a string field with exactly one character",
                            ))
                        }
                    }
                }
                Value::Int(_) | Value::UInt(_) => {
                    let number = value.as_i64().ok_or_else(|| conversion_error(conv))?;
                    let code = u32::try_from(number)
                        .ok()
                        .and_then(char::from_u32)
                        .ok_or_else(|| {
                            PyValueError::new_err("%c integer is outside the Unicode range")
                        })?;
                    code.to_string()
                }
                Value::Float(_) => {
                    return Err(PyValueError::new_err("%c does not accept float fields"));
                }
            };
            pad(Cow::Owned(text), width, flags, false, 0)
        }
        _ => value.as_text(),
    };
    Ok(rendered)
}

/// `%e`/`%E`：Rust 的指数是 `e2`，Python 是 `e+02`.
fn normalize_exponent(raw: &str) -> String {
    match raw.split_once('e') {
        Some((mantissa, exponent)) => {
            let exponent = exponent.parse::<i32>().unwrap_or(0);
            format!("{mantissa}e{exponent:+03}")
        }
        None => raw.to_string(),
    }
}

/// Python `%f/%e/%g` 对 nan/inf 的输出（`%F/%E/%G` 全大写）.
fn non_finite_text(value: f64, upper: bool) -> Option<String> {
    let text = if value.is_nan() {
        if upper {
            "NAN"
        } else {
            "nan"
        }
    } else if value.is_infinite() {
        match (value.is_sign_negative(), upper) {
            (true, true) => "-INF",
            (true, false) => "-inf",
            (false, true) => "INF",
            (false, false) => "inf",
        }
    } else {
        return None;
    };
    Some(text.to_string())
}

/// 去掉小数部分末尾的 0（以及孤立的小数点）.
fn trim_trailing_zeros(text: &str) -> String {
    if !text.contains('.') {
        return text.to_string();
    }
    let mut text = text.to_string();
    while text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    if text.is_empty() || text == "-" {
        text.push('0');
    }
    text
}

/// Python `%g` 语义：`precision` 是**有效数字位数**（默认 6），指数 < -4 或
/// >= precision 时切科学计数法，末尾零去掉（`#` 标志保留）.
fn python_general(value: f64, precision: Option<usize>, upper: bool, alt: bool) -> String {
    if let Some(text) = non_finite_text(value, upper) {
        return text;
    }
    let precision = precision.unwrap_or(6).max(1);
    // 先用 precision-1 位小数得到“四舍五入后的有效数字 + 指数”，再按 Python 规则
    // 决定定点还是科学计数法；
    // 避免 `9.999999` 这类值在边界上判错.
    let scientific = format!("{:.*e}", precision - 1, value);
    let (mantissa, exponent) = match scientific.split_once('e') {
        Some((mantissa, exponent)) => (mantissa.to_string(), exponent.parse::<i32>().unwrap_or(0)),
        None => (scientific.clone(), 0),
    };
    let text = if exponent < -4 || exponent >= precision as i32 {
        let mantissa = if alt {
            if mantissa.contains('.') {
                mantissa
            } else {
                format!("{mantissa}.")
            }
        } else {
            trim_trailing_zeros(&mantissa)
        };
        format!("{mantissa}e{exponent:+03}")
    } else {
        let decimals = (precision as i32 - 1 - exponent).max(0) as usize;
        let rounded = scientific.parse::<f64>().unwrap_or(value);
        let fixed = format!("{:.*}", decimals, rounded);
        if alt {
            // `%#.0g` / `%#g` 需要保留小数点.
            if fixed.contains('.') {
                fixed
            } else {
                format!("{fixed}.")
            }
        } else {
            trim_trailing_zeros(&fixed)
        }
    };
    if upper {
        text.to_uppercase()
    } else {
        text
    }
}

// 秒级时间戳文本的线程本地缓存.
// Windows 上 strftime 较慢；
// 行格式只到秒，缓存命中与重新格式化等价.
// 用 Arc<str> 避免每次命中复制字符串.
thread_local! {
    static TIME_CACHE: RefCell<Option<(i64, String, Arc<str>)>> = const { RefCell::new(None) };
}

/// 格式化 `%(asctime)s`，按线程与秒缓存.
///
/// 参数：`py` 是解释器句柄；
/// `date_fmt` 是用户时间格式
/// `created` 是 Unix 秒.
/// 返回值：共享的时间文本；
/// 同一线程同一秒、同一格式直接复用.
/// 错误：`time.localtime`/`strftime` 调用失败时返回 Python 异常.
fn format_asctime(py: Python<'_>, date_fmt: &str, created: f64) -> PyResult<Arc<str>> {
    // Python 的 time.strftime 在 Windows 上不支持 %f；datetime 支持微秒.
    // %f 每个记录都可能不同，不能走按秒缓存.
    if date_fmt.contains("%f") {
        let datetime = py.import("datetime")?;
        let value = datetime
            .getattr("datetime")?
            .call_method1("fromtimestamp", (created,))?
            .call_method0("astimezone")?;
        let text = value.call_method1("strftime", (date_fmt,))?;
        return Ok(Arc::from(py_str(&text)));
    }
    let second = created.floor() as i64;
    let cached = TIME_CACHE.with(|cell| {
        let borrow = cell.borrow();
        borrow
            .as_ref()
            .and_then(|(cached_second, cached_fmt, text)| {
                (*cached_second == second && cached_fmt == date_fmt).then(|| Arc::clone(text))
            })
    });
    if let Some(text) = cached {
        return Ok(text);
    }
    let time = py.import("time")?;
    let local = time.call_method1("localtime", (created,))?;
    let text: Arc<str> = Arc::from(py_str(&time.call_method1("strftime", (date_fmt, local))?));
    TIME_CACHE
        .with(|cell| *cell.borrow_mut() = Some((second, date_fmt.to_string(), Arc::clone(&text))));
    Ok(text)
}

/// FNV-1a 64 位哈希，用于判断时间格式是否变化.
///
/// 参数：`text` 是任意字符串.
/// 返回值：稳定哈希；
/// 这里不追求抗碰撞，只用于缓存 key.
pub(crate) fn fnv1a(text: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// 进程名缓存：`(pid, name)`.
/// pid 变化（fork 后）会让缓存失效，子进程重新查询.
static PROCESS_NAME: OnceLock<Mutex<(u32, Arc<str>)>> = OnceLock::new();

thread_local! {
    /// 每线程进程名缓存；fork 后 pid 变化会自然失效，避免每条记录抢全局 Mutex.
    static PROCESS_NAME_TLS: RefCell<Option<(u32, Arc<str>)>> = const { RefCell::new(None) };
}
/// 进程启动时刻（Unix 纳秒），`relativeCreated` 的基准.
static START_NS: OnceLock<u128> = OnceLock::new();

/// 当前 Unix 纳秒.
///
/// 返回值：自 epoch 起的纳秒数；
/// 系统时钟早于 epoch 时返回 0.
pub(crate) fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0)
}

/// 返回进程启动时刻（Unix 纳秒），首次调用时惰性记录.
pub fn start_relative_ns() -> u128 {
    *START_NS.get_or_init(now_ns)
}

/// 刷新缓存的 multiprocessing 进程名；
/// 建 logger 和 fork 后调用，热路径不再逐条 import.
///
/// 参数：`py` 是解释器句柄.
/// 错误：import `multiprocessing` 失败时返回 Python 异常；
/// 取不到名字时回退
/// `MainProcess`.
pub fn refresh_process_state(py: Python<'_>) -> PyResult<()> {
    let pid = std::process::id();
    let value = py
        .import("multiprocessing")?
        .call_method0("current_process")?
        .getattr("name")?;
    let name: Arc<str> = Arc::from(py_str(&value));
    let slot = PROCESS_NAME.get_or_init(|| Mutex::new((pid, Arc::clone(&name))));
    if let Ok(mut guard) = slot.lock() {
        *guard = (pid, Arc::clone(&name));
    }
    PROCESS_NAME_TLS.with(|cell| *cell.borrow_mut() = Some((pid, name)));
    Ok(())
}

/// 取当前进程名；
/// 缓存命中时不进入 Python.
///
/// 参数：`py` 是解释器句柄.
/// 返回值：multiprocessing 进程名；
/// 查询失败回退 `MainProcess`.
/// 原因：fork 子进程 pid 变化，必须重新查询，不能继承父进程缓存.
fn process_name(py: Python<'_>) -> Arc<str> {
    let pid = std::process::id();
    if let Some((cached_pid, name)) = PROCESS_NAME_TLS.with(|cell| cell.borrow().clone()) {
        if cached_pid == pid {
            return name;
        }
    }
    if let Some(slot) = PROCESS_NAME.get() {
        if let Ok(guard) = slot.lock() {
            if guard.0 == pid {
                let name = Arc::clone(&guard.1);
                PROCESS_NAME_TLS.with(|cell| *cell.borrow_mut() = Some((pid, Arc::clone(&name))));
                return name;
            }
        }
    }
    let name: Arc<str> = py
        .import("multiprocessing")
        .and_then(|module| module.call_method0("current_process"))
        .and_then(|process| process.getattr("name"))
        .map(|value| Arc::<str>::from(py_str(&value)))
        .unwrap_or_else(|_| Arc::<str>::from("MainProcess"));
    let slot = PROCESS_NAME.get_or_init(|| Mutex::new((pid, Arc::clone(&name))));
    if let Ok(mut guard) = slot.lock() {
        *guard = (pid, Arc::clone(&name));
    }
    PROCESS_NAME_TLS.with(|cell| *cell.borrow_mut() = Some((pid, Arc::clone(&name))));
    name
}

/// 标准级别名缓存条目.
///
/// `key` 复用 Python int 对象，`name` 保存上次观察到的名字对象.
/// `logging.addLevelName()` 会原地修改 `_levelToName`，因此必须比较值的对象身份，
/// 不能只缓存字典指针或字符串内容.
struct StandardLevelName {
    level: i32,
    key: Py<PyInt>,
    name: Option<Py<PyString>>,
    /// 当前名字仍等于编译期静态名时可借用；动态修改后为 `None`.
    static_name: Option<&'static str>,
}

thread_local! {
    /// 标准级别的 Python 注册表与名字快照；每线程独立，避免共享缓存锁.
    static STANDARD_LEVEL_REGISTRY: RefCell<Option<Py<PyDict>>> = const { RefCell::new(None) };
    /// 五个标准级别的键与当前名字对象；首次使用后不再分配.
    static STANDARD_LEVEL_NAMES: RefCell<Vec<StandardLevelName>> = const { RefCell::new(Vec::new()) };
}

/// 返回数值级别对应的级别名.
///
/// 参数：`py` 是解释器句柄；
/// `level` 是数值级别.
/// 返回值：标准级别直接借用静态字符串，自定义级别才拥有字符串；
/// 标准级别通过注册表值对象身份检测 `logging.addLevelName()` 的即时修改.
pub fn level_name(py: Python<'_>, level: i32) -> Cow<'static, str> {
    level_name_cow(py, level)
}

/// 标准级别直接借用静态字符串（默认模板每条记录都要 levelname，避免一次分配）；
/// 自定义级别每次查询 Python logging，保证 `logging.addLevelName()` 的运行时修改立即可见.
fn level_name_cow(py: Python<'_>, level: i32) -> Cow<'static, str> {
    let standard = match level {
        DEBUG => Some("DEBUG"),
        INFO => Some("INFO"),
        WARNING => Some("WARNING"),
        ERROR => Some("ERROR"),
        CRITICAL => Some("CRITICAL"),
        _ => None,
    };
    let Some(standard) = standard else {
        let name = py
            .import("logging")
            .and_then(|logging| logging.call_method1("getLevelName", (level,)))
            .map(|value| py_str(&value))
            .unwrap_or_else(|_| format!("Level {level}"));
        return Cow::Owned(name);
    };

    let registry: Option<Py<PyDict>> = STANDARD_LEVEL_REGISTRY.with(|slot| {
        slot.borrow()
            .as_ref()
            .map(|registry| registry.clone_ref(py))
    });
    let registry = match registry {
        Some(registry) => Some(registry),
        None => {
            let loaded = py
                .import("logging")
                .and_then(|logging| logging.getattr("_levelToName"))
                .and_then(|value| value.cast_into::<PyDict>().map_err(Into::into))
                .ok()
                .map(|value| value.unbind());
            if let Some(registry) = loaded.as_ref() {
                STANDARD_LEVEL_REGISTRY.with(|slot| {
                    *slot.borrow_mut() = Some(registry.clone_ref(py));
                });
            }
            loaded
        }
    };
    let Some(registry) = registry else {
        return Cow::Borrowed(standard);
    };
    let key = STANDARD_LEVEL_NAMES.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(entry) = cache.iter().find(|entry| entry.level == level) {
            return entry.key.clone_ref(py);
        }
        let key = PyInt::new(py, level).unbind();
        cache.push(StandardLevelName {
            level,
            key: key.clone_ref(py),
            name: None,
            static_name: None,
        });
        key
    });
    let current = registry
        .bind(py)
        .get_item(key.bind(py))
        .ok()
        .flatten()
        .and_then(|value| value.cast_into::<PyString>().ok());
    let unchanged = current.as_ref().is_some_and(|current| {
        STANDARD_LEVEL_NAMES.with(|cache| {
            cache.borrow().iter().any(|entry| {
                entry.level == level
                    && entry
                        .name
                        .as_ref()
                        .is_some_and(|name| name.as_ptr() == current.as_ptr())
            })
        })
    });
    if unchanged {
        let static_name = STANDARD_LEVEL_NAMES.with(|cache| {
            cache.borrow().iter().find_map(|entry| {
                (entry.level == level)
                    .then_some(entry.static_name)
                    .flatten()
            })
        });
        if let Some(static_name) = static_name {
            return Cow::Borrowed(static_name);
        }
    }
    let name = match current {
        Some(current) => {
            let static_name = current
                .to_str()
                .ok()
                .filter(|text| *text == standard)
                .map(|_| standard);
            STANDARD_LEVEL_NAMES.with(|cache| {
                let mut cache = cache.borrow_mut();
                if let Some(entry) = cache.iter_mut().find(|entry| entry.level == level) {
                    entry.name = Some(current.clone().unbind());
                    entry.static_name = static_name;
                }
            });
            string_lossy_escaped(&current)
        }
        None => standard.to_string(),
    };
    Cow::Owned(name)
}

/// 单条输出转义后的硬上限.
///
/// 控制字符会扩张为 `\u{..}`/`\x1b` 等文本；
/// 没有上限时一条超大 traceback/消息可以
/// 放大数倍并长期占用队列.
/// 超过上限时截断并追加可见标记.
pub(crate) const MAX_SANITIZED_BYTES: usize = 32 * 1024 * 1024;
/// 超过上限后追加的可见标记，提示该行已被截断.
const TRUNCATED_MARKER: &[u8] = b"...[truncated]";

/// 判断文本是否包含需要转义的 C0/C1 控制字符（`\n`/`\t` 除外）.
fn needs_sanitize(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if (byte < 0x20 && byte != b'\n' && byte != b'\t') || byte == 0x7f {
            return true;
        }
        if byte == 0xc2
            && bytes
                .get(index + 1)
                .is_some_and(|next| (0x80..=0x9f).contains(next))
        {
            return true;
        }
        index += 1;
    }
    false
}

/// 把控制字符转义成 `\u{..}` 文本.
///
/// 参数：`ch` 是待转义字符；
/// `out` 接收 UTF-8 字节.
/// 原因：绕过 Python 的 repr 直接写字节，避免为每个控制字符临时分配字符串.
fn push_escaped_unicode(ch: char, out: &mut Vec<u8>) {
    // 小写十六进制字符表；
    // 避免 `format!` 为每个控制字符分配临时字符串.
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.extend_from_slice(b"\\u{");
    let mut value = ch as u32;
    let mut digits = [0u8; 8];
    let mut count = 0usize;
    if value == 0 {
        digits[0] = b'0';
        count = 1;
    } else {
        while value != 0 {
            digits[count] = HEX[(value & 0xf) as usize];
            count += 1;
            value >>= 4;
        }
    }
    while count != 0 {
        count -= 1;
        out.push(digits[count]);
    }
    out.push(b'}');
}

/// 就地转义最终输出中的控制字符，并限制单条记录大小.
///
/// 参数：`out` 是即将入队的整行（可能含 traceback 物理换行）.
/// 行为：保留 `\n`/`\t`；
/// `\r`、ESC 与其他控制字符转义
/// 超过上限时截断并追加
/// 可见标记，防止一条超大消息放大数倍后长期占用队列.
/// 原因：日志可能包含不可信输入，未转义的 CR/ESC 可伪造日志行或操纵终端.
fn sanitize_final_output(out: &mut String) {
    if !needs_sanitize(out) && out.len() <= MAX_SANITIZED_BYTES {
        return;
    }
    let mut sanitized = Vec::with_capacity(out.len().min(MAX_SANITIZED_BYTES));
    let limit = MAX_SANITIZED_BYTES;
    for ch in out.chars() {
        let before = sanitized.len();
        match ch {
            '\n' | '\t' => sanitized.push(ch as u8),
            '\r' => sanitized.extend_from_slice(b"\\r"),
            '\x1b' => sanitized.extend_from_slice(b"\\x1b"),
            other if other.is_control() => push_escaped_unicode(other, &mut sanitized),
            other => {
                let mut buffer = [0u8; 4];
                sanitized.extend_from_slice(other.encode_utf8(&mut buffer).as_bytes());
            }
        }
        if sanitized.len() > limit {
            sanitized.truncate(before);
            sanitized.extend_from_slice(TRUNCATED_MARKER);
            break;
        }
    }
    *out = String::from_utf8(sanitized).expect("sanitizer only emits valid UTF-8");
}

/// 把 Python `str` 转成 Rust `String`，保留孤立代理项的可读信息.
///
/// 参数：`value` 是当前 GIL 下有效的 Python `str`（含子类）.
/// 返回：可安全写入 Rust `String` 的文本.
/// 错误：编码失败时返回 Python 异常.
/// 原因：`PyString::to_string_lossy` 会把孤立代理项变成 U+FFFD，日志因此
/// 不可逆损坏；这里先取 UTF-8 快路径，失败时调用 CPython 的
/// `encode("utf-8", "backslashreplace")`，把代理项写成 `\ud800` 文本，
/// 与默认 `encoding_errors="backslashreplace"` 的落盘结果一致.
pub(crate) fn string_to_rust(value: &Bound<'_, PyString>) -> PyResult<String> {
    match value.to_str() {
        Ok(text) => Ok(text.to_owned()),
        Err(_) => {
            // SAFETY：value 是当前 GIL 下有效的 str；PyUnicode_AsEncodedString
            // 返回新引用，失败时返回 null 并设置异常，由 from_owned_ptr_or_err 转成 PyErr.
            let encoded = unsafe {
                Bound::from_owned_ptr_or_err(
                    value.py(),
                    pyo3::ffi::PyUnicode_AsEncodedString(
                        value.as_ptr(),
                        c"utf-8".as_ptr(),
                        c"backslashreplace".as_ptr(),
                    ),
                )?
            };
            let bytes = encoded.cast::<PyBytes>()?;
            // backslashreplace 的输出只包含原始合法 UTF-8 与 ASCII 转义，
            // from_utf8_lossy 不会再有替换，保留它只作为极端情况的安全网.
            Ok(String::from_utf8_lossy(bytes.as_bytes()).into_owned())
        }
    }
}

/// 按指定错误处理器把 Python `str` 转成 UTF-8 `String`.
///
/// 参数：`value` 是 Python 字符串；`errors` 是 Python codecs 错误处理器名.
/// 返回：可安全写入 Rust `String` 的文本.
/// 错误：编码或错误处理器非法时返回 Python 异常.
/// 原因：原生文件 sink 只支持 UTF-8，但仍须遵守调用方选择的
/// `strict`/`backslashreplace`/`ignore` 语义，不能硬编码替换策略.
pub(crate) fn string_to_rust_with_errors(
    value: &Bound<'_, PyString>,
    errors: &str,
) -> PyResult<String> {
    if errors == "backslashreplace" {
        return string_to_rust(value);
    }
    // SAFETY：value 是存活且独占借用的 PyString，当前线程持有 GIL；
    // "utf-8" 是静态 NUL 结尾字符串，errors 的 CString 存活到调用返回；
    // 返回指针由 Bound::from_owned_ptr_or_err 接管，空指针转为 Python 异常.
    let encoded = unsafe {
        Bound::from_owned_ptr_or_err(
            value.py(),
            pyo3::ffi::PyUnicode_AsEncodedString(
                value.as_ptr(),
                c"utf-8".as_ptr(),
                std::ffi::CString::new(errors)
                    .map_err(|error| PyValueError::new_err(error.to_string()))?
                    .as_ptr(),
            ),
        )?
    };
    let bytes = encoded.cast::<PyBytes>()?;
    String::from_utf8(bytes.as_bytes().to_vec())
        .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))
}

/// 与 [`string_to_rust`] 相同，但编码失败时退回 U+FFFD 而不是抛异常.
///
/// 用于“日志不能因为一个坏字符再次失败”的路径，例如异常文本/线程名；
/// 消息正文仍走可失败的 `string_to_rust`，把错误交给调用方.
pub(crate) fn string_lossy_escaped(value: &Bound<'_, PyString>) -> String {
    string_to_rust(value).unwrap_or_else(|_| value.to_string_lossy().into_owned())
}

/// 在调用线程中延迟执行 `msg % args`，不在 writer 线程格式化.
///
/// 与标准库 `logging` 一致：只有一个 Mapping 参数时先解包再取模，支持
/// `logger.info("%(key)s", {"key": value})`；过滤器直接把 `record.args`
/// 改成 Mapping 时也直接使用该 Mapping.
///
/// 参数：`py` 是解释器；
/// `msg` 是格式字符串；
/// `args` 是位置参数元组或过滤器写入的 Mapping.
/// 返回值：格式化后的文本.
/// 错误：`%` 格式化异常原样返回，由 `logger` 计数并按 stdlib `handleError` 语义
/// 输出诊断，不向业务线程抛出.
/// 原因：格式化可能在 producer 线程做 Python 调用，必须发生在入队之前.
pub fn format_message(
    py: Python<'_>,
    msg: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
) -> PyResult<String> {
    format_message_impl(py, msg, args, None)
}

/// JSON 路径使用的有界消息格式化.
///
/// 参数：`py` 是解释器；`msg`/`args` 同 [`format_message`]；
/// `limit` 是格式化前后共用的字节上限.
/// 返回：不超过 `limit` 的 UTF-8 文本.
/// 错误：输入字符串、格式中可证明的超大宽度/精度或最终结果超限时返回
/// `PyValueError`；Python `%` 异常原样返回.
/// 原因：先检查可直接读取的 Python 字符串，避免已知巨型输入先复制进 Rust 字符串；
/// CPython 会在分配结果前按内建宽度/数值精度扩展，因此还须在调用前累计其最小输出；
/// 其余结果在进入 JSON 渲染前复核.
pub(crate) fn format_message_bounded(
    py: Python<'_>,
    msg: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
    limit: usize,
) -> PyResult<String> {
    format_message_impl(py, msg, args, Some(limit))
}

/// `format_message` 与有界变体的共同实现.
fn format_message_impl(
    py: Python<'_>,
    msg: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
    limit: Option<usize>,
) -> PyResult<String> {
    if let Some(limit) = limit {
        ensure_py_string_fits(msg, limit)?;
    }
    if let Ok(tuple) = args.cast::<PyTuple>() {
        if tuple.is_empty() {
            // 无参数时不必调用 `str()`：PyString 直接取 UTF-8，避免每条记录多一次
            // Python 调用与临时对象；非 str 仍走 `str()`，错误必须向上传播，不能像
            // 字段格式化那样静默降级.
            // 只对“精确 str”走 UTF-8 快路径；str 子类可能重写 `__str__`，
            // 必须仍然调用 Python 的 `str()` 保持 logging 语义.
            if msg.is_exact_instance_of::<PyString>() {
                let text = msg.cast::<PyString>()?;
                return string_to_rust(text);
            }
            if let Some(limit) = limit {
                ensure_message_str_fits(py, msg, limit)?;
            }
            let rendered = msg.str()?;
            return ensure_text_fits(string_to_rust(&rendered)?, limit);
        }
        if let Some(limit) = limit {
            for item in tuple {
                ensure_py_string_fits(&item, limit)?;
            }
        }
        let text = if msg.is_exact_instance_of::<PyString>() {
            // 精确 str 的 str() 恒等；直接借用，省掉每次格式化一次 Python 调用.
            msg.clone()
        } else {
            msg.str()?.into_any()
        };
        if tuple.len() == 1 {
            let first = tuple.get_item(0)?;
            // 与 stdlib 一致：只要单个参数是 Mapping 就解包，不要求它 truthy.
            // 空 dict 也要走 mapping 分支，否则 `log.info("plain", {})` 会被误当成
            // 普通参数传给 `%` 并抛 "not all arguments converted".
            if is_mapping(py, &first) {
                let rendered = percent_format(py, &text, &first, limit)?;
                return ensure_text_fits(rendered, limit);
            }
        }
        let rendered = percent_format(py, &text, tuple, limit)?;
        return ensure_text_fits(rendered, limit);
    }

    // 过滤器可以直接赋值 `record.args = mapping`，不必再包一层 tuple.
    // 标准库 LogRecord.getMessage() 对假值 args 不做取模，因此空 Mapping 保持原文.
    let text = if msg.is_exact_instance_of::<PyString>() {
        msg.clone()
    } else {
        msg.str()?.into_any()
    };
    if !args.is_truthy()? {
        if let Some(limit) = limit {
            ensure_message_str_fits(py, &text, limit)?;
        }
        return ensure_text_fits(string_to_rust(text.cast::<PyString>()?)?, limit);
    }
    let rendered = percent_format(py, &text, args, limit)?;
    ensure_text_fits(rendered, limit)
}

/// 在复制前检查 Python 字符串按当前 UTF-8/backslashreplace 策略编码后的字节数.
fn ensure_py_string_fits(value: &Bound<'_, PyAny>, limit: usize) -> PyResult<()> {
    let Ok(text) = value.cast::<PyString>() else {
        return Ok(());
    };
    if let Ok(text) = text.to_str() {
        if text.len() > limit {
            return Err(output_limit_error());
        }
        return Ok(());
    }

    // 含孤立代理项时不能借用 UTF-8；逐码点计算 backslashreplace 的实际长度，
    // 避免先分配最多六倍于原字符串的临时编码缓冲.
    let len = text.len()?;
    let mut encoded_len = 0usize;
    for index in 0..len {
        let index = pyo3::ffi::Py_ssize_t::try_from(index)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        // SAFETY：text 是当前 GIL 下存活的 PyString，index 来自其自身长度且已窄化；
        // PyUnicode_ReadChar 只读取一个码点并返回 borrowed 值.
        let code = unsafe { pyo3::ffi::PyUnicode_ReadChar(text.as_ptr(), index) };
        if code == u32::MAX {
            return Err(PyErr::fetch(value.py()));
        }
        let width = if (0xd800..=0xdfff).contains(&code) {
            6
        } else {
            char::from_u32(code)
                .map(|ch| ch.len_utf8())
                .ok_or_else(|| PyValueError::new_err("invalid Unicode code point in log message"))?
        };
        encoded_len = encoded_len
            .checked_add(width)
            .filter(|total| *total <= limit)
            .ok_or_else(output_limit_error)?;
    }
    Ok(())
}

/// 复核已经由 CPython 或 Rust 生成的文本预算.
fn ensure_text_fits(text: String, limit: Option<usize>) -> PyResult<String> {
    if limit.is_some_and(|limit| text.len() > limit) {
        return Err(output_limit_error());
    }
    Ok(text)
}

/// 追加文本前检查预算，避免先分配再拒绝.
fn append_limited(out: &mut String, text: &str, limit: usize) -> PyResult<()> {
    if out.len().saturating_add(text.len()) > limit {
        return Err(output_limit_error());
    }
    out.push_str(text);
    Ok(())
}

/// 有界地把 CR 替换成字面量 `\r`；无预算时保留零分配替换路径.
fn replace_cr_bounded(text: String, limit: Option<usize>) -> PyResult<String> {
    let Some(limit) = limit else {
        return Ok(text.replace('\r', "\\r"));
    };
    let mut out = String::with_capacity(text.len().min(limit));
    for ch in text.chars() {
        match ch {
            '\r' => append_limited(&mut out, "\\r", limit)?,
            other => {
                let mut encoded = [0u8; 4];
                append_limited(&mut out, other.encode_utf8(&mut encoded), limit)?;
            }
        }
    }
    Ok(out)
}

/// 有界压平普通异常消息中的物理换行，保持既有 traceback 结构语义.
fn flatten_exception_bounded(text: String, limit: usize) -> PyResult<String> {
    let mut out = String::with_capacity(text.len().min(limit));
    let mut in_message = false;
    for line in text.lines() {
        let structural = line.starts_with("Traceback (most recent call last):")
            || line.starts_with("During handling of the above exception")
            || line.starts_with("The above exception was the direct cause")
            || (!in_message && (line.starts_with("  File \"") || line.starts_with("    ")));
        if !out.is_empty() {
            if in_message && !structural {
                append_limited(&mut out, "\\n", limit)?;
            } else {
                append_limited(&mut out, "\n", limit)?;
            }
        }
        if in_message && !structural {
            let sanitized =
                replace_cr_bounded(line.to_string(), Some(limit.saturating_sub(out.len())))?;
            append_limited(&mut out, &sanitized, limit)?;
        } else {
            append_limited(&mut out, line, limit)?;
        }
        in_message = !structural;
    }
    Ok(out)
}

/// 统一的单条输出预算错误，避免诊断文本泄漏原始巨型内容.
pub(crate) fn output_limit_error() -> PyErr {
    PyValueError::new_err("rendered JSON log record exceeds the 32 MiB output limit")
}

/// 无参数消息在内建 `str()` 前保守检查 repr/str 分配下界.
fn ensure_message_str_fits(py: Python<'_>, value: &Bound<'_, PyAny>, limit: usize) -> PyResult<()> {
    if repr_size_lower_bound(py, value, 0, &mut Vec::new(), limit, b's') > limit {
        return Err(output_limit_error());
    }
    Ok(())
}

/// 在 CPython 分配格式化结果前，核对内建宽度/精度与字面量造成的输出下界.
///
/// 参数：`format` 是消息格式；`args` 是 tuple、Mapping 或标量；`limit` 是剩余字节预算.
/// 返回：能够证明输出不超限时为 `Ok(())`；格式语法错误交给 CPython 原样报告.
/// 错误：可证明的宽度、数值精度或字面量超过预算时返回统一 `PyValueError`.
/// 原因：`PyUnicode_Format` 先分配完整结果，事后检查无法阻止 `%1000000000s`；
/// 字符串宽度按每码点最多四字节保守计费，数值精度按最少位数计费.
/// 自定义 `__index__`/`__str__` 的内部分配无法由 Rust 证明有界，仍由结果复核兜底.
fn ensure_percent_format_fits(
    py: Python<'_>,
    format: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
    limit: usize,
) -> PyResult<()> {
    let Ok(format) = format.cast::<PyString>() else {
        return Ok(());
    };
    let Ok(format) = format.to_str() else {
        return Ok(());
    };
    let bytes = format.as_bytes();
    let tuple = args.cast::<PyTuple>().ok();
    let mapping = if tuple.is_none() && is_mapping(py, args) {
        Some(args)
    } else {
        None
    };
    let scalar = if tuple.is_none() && mapping.is_none() {
        Some(args)
    } else {
        None
    };
    let mut arg_index = 0usize;
    let mut minimum = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            minimum = minimum
                .checked_add(1)
                .filter(|total| *total <= limit)
                .ok_or_else(output_limit_error)?;
            index += 1;
            continue;
        }
        index += 1;
        if bytes.get(index) == Some(&b'%') {
            minimum = minimum
                .checked_add(1)
                .filter(|total| *total <= limit)
                .ok_or_else(output_limit_error)?;
            index += 1;
            continue;
        }
        let mut mapped_key = None;
        if bytes.get(index) == Some(&b'(') {
            let start = index + 1;
            let Some(end) = format[start..].find(')') else {
                return Ok(());
            };
            mapped_key = Some(&format[start..start + end]);
            index = start + end + 1;
        } else if tuple.is_none() && mapping.is_some() {
            // 非 tuple 的 mapping 不支持位置转换；让 CPython 报告原异常.
            return Ok(());
        }
        while matches!(bytes.get(index), Some(b'-' | b'+' | b' ' | b'#' | b'0')) {
            index += 1;
        }
        let mut consumed_stars = false;
        let width = if bytes.get(index) == Some(&b'*') {
            consumed_stars = true;
            index += 1;
            let value = star_argument(py, tuple, &mut arg_index)?;
            value.and_then(|value| usize::try_from(value.unsigned_abs()).ok())
        } else {
            let start = index;
            while bytes.get(index).is_some_and(u8::is_ascii_digit) {
                index += 1;
            }
            (start != index).then(|| parse_saturating_decimal(&bytes[start..index]))
        };
        let mut precision = None;
        if bytes.get(index) == Some(&b'.') {
            index += 1;
            precision = if bytes.get(index) == Some(&b'*') {
                consumed_stars = true;
                index += 1;
                let value = star_argument(py, tuple, &mut arg_index)?;
                value.and_then(|value| (value >= 0).then_some(value as usize))
            } else {
                let start = index;
                while bytes.get(index).is_some_and(u8::is_ascii_digit) {
                    index += 1;
                }
                Some(if start == index {
                    0
                } else {
                    parse_saturating_decimal(&bytes[start..index])
                })
            };
        }
        // CPython 接受 h/l/L 长度修饰；消息格式化不区分其宽度.
        while matches!(bytes.get(index), Some(b'h' | b'l' | b'L')) {
            index += 1;
        }
        let Some(conv) = bytes.get(index).copied() else {
            return Ok(());
        };
        index += 1;
        let value = if let Some(mapped_key) = mapped_key {
            let source = if let Some(tuple) = tuple {
                tuple.get_item(0).ok()
            } else {
                mapping.cloned()
            };
            source.and_then(|source| source.get_item(mapped_key).ok())
        } else if let Some(tuple) = tuple {
            tuple.get_item(arg_index).ok()
        } else if arg_index == 0 {
            scalar.cloned()
        } else {
            None
        };
        if !mapped_key.is_none() || !consumed_stars {
            arg_index += 1;
        }
        let numeric = matches!(
            conv,
            b'd' | b'i' | b'u' | b'x' | b'X' | b'o' | b'f' | b'F' | b'e' | b'E' | b'g' | b'G'
        );
        let known_nonnumeric = value.as_ref().is_some_and(|value| {
            value.cast::<PyString>().is_ok() || value.is_none() && conv == b's'
        });
        let string_value = value
            .as_ref()
            .and_then(|value| value.cast::<PyString>().ok())
            .and_then(|text| text.to_str().ok());
        let width_bytes = width.map_or(0, |width| {
            if matches!(conv, b's' | b'r' | b'a' | b'c') {
                if let Some(text) = string_value {
                    // 宽度补齐字符永远是 ASCII 空格，已有字符串按真实 UTF-8 长度计费.
                    width.saturating_sub(text.chars().count())
                } else {
                    width.saturating_mul(4)
                }
            } else {
                width
            }
        });
        let precision_bytes = if numeric && !known_nonnumeric {
            // 数值宽度与精度取较大值而非相加；额外 32 字节覆盖符号、小数点与指数.
            precision.unwrap_or(0).saturating_add(32)
        } else {
            0
        };
        let integer_bytes = if matches!(
            conv,
            b'd' | b'i' | b'u' | b'x' | b'X' | b'o' | b's' | b'r' | b'a'
        ) {
            value
                .as_ref()
                .and_then(|value| integer_digits_lower_bound(py, value, conv))
                .unwrap_or(0)
        } else {
            0
        };
        let repr_bytes = if matches!(conv, b's' | b'r' | b'a') {
            value.as_ref().map_or(0, |value| {
                repr_size_lower_bound(py, value, 0, &mut Vec::new(), limit, conv)
            })
        } else {
            0
        };
        minimum = minimum
            .checked_add(
                width_bytes
                    .max(precision_bytes)
                    .max(integer_bytes)
                    .max(repr_bytes),
            )
            .filter(|total| *total <= limit)
            .ok_or_else(output_limit_error)?;
        if conv == b'c' {
            // `%c` 至少产生一个码点，宽度为 0 时也不能漏算.
            minimum = minimum
                .checked_add(1)
                .filter(|total| *total <= limit)
                .ok_or_else(output_limit_error)?;
        }
    }
    Ok(())
}

/// 用内置 int 的位宽估算十进制/八/十六进制转换的最小输出字节数.
///
/// 参数：`py` 是解释器；`value` 是待转换对象；`conv` 是整数或字符串转换符.
/// 返回：内置 `int`（含子类）的保守下界；其他对象或查询失败返回 `None`.
/// 原因：大整数转文本同样先分配完整结果；`bits * 30103 / 100000` 是十进制位数下界，
/// 八/十六进制分别按三/四位一组计算，避免调用可能被重写的转换方法；
/// `%s/%r/%a` 也按十进制估算，引号与转义至多增加常数倍.
fn integer_digits_lower_bound(py: Python<'_>, value: &Bound<'_, PyAny>, conv: u8) -> Option<usize> {
    if value.cast::<PyInt>().is_err() {
        return None;
    }
    let int_type = py.import("builtins").ok()?.getattr("int").ok()?;
    let bits = int_type
        .getattr("__bit_length__")
        .ok()?
        .call1((value,))
        .ok()?
        .extract::<u64>()
        .ok()?;
    let digits = match conv {
        b'o' => bits.div_ceil(3),
        b'x' | b'X' => bits.div_ceil(4),
        _ => bits.saturating_mul(30103) / 100000,
    };
    usize::try_from(digits).ok()
}

/// 保守估算内建对象 repr/str 在 `%s/%r/%a` 中的最小分配量.
///
/// 参数：`value` 是待转换对象；`depth` 限制预检递归；`stack` 检测环；
/// `limit` 是剩余预算，超过即提前返回 `limit + 1`.
/// 返回：可证明的输出下界；自定义对象或超深/环结构返回 0，交给结果复核.
/// 原因：bytes、容器与控制字符/非 ASCII 字符串的 repr 会在 CPython 内部分配，
/// 不能只检查原始字符串长度；逐字符最坏倍率避免为预检再复制一份文本.
fn repr_size_lower_bound(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    depth: usize,
    stack: &mut Vec<usize>,
    limit: usize,
    conv: u8,
) -> usize {
    if depth > 32 {
        return 0;
    }
    if let Ok(text) = value.cast::<PyString>() {
        if let Ok(text) = text.to_str() {
            return text
                .chars()
                .try_fold(2usize, |total, ch| {
                    total.checked_add(repr_char_factor(ch, conv))
                })
                .unwrap_or(limit + 1)
                .min(limit + 1);
        }
        return 0;
    }
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return bytes
            .len()
            .unwrap_or(0)
            .saturating_mul(4)
            .saturating_add(2)
            .min(limit + 1);
    }
    if value.cast::<PyInt>().is_ok() {
        return integer_digits_lower_bound(py, value, b'd').unwrap_or(0);
    }
    let pointer = value.as_ptr() as usize;
    if stack.contains(&pointer) {
        return 0;
    }
    stack.push(pointer);
    let mut total = 2usize;
    let result = if let Ok(items) = value.cast::<PyList>() {
        for item in items {
            total = total.saturating_add(repr_size_lower_bound(
                py,
                &item,
                depth + 1,
                stack,
                limit,
                conv,
            ));
            total = total.saturating_add(2);
            if total > limit {
                break;
            }
        }
        total.min(limit + 1)
    } else if let Ok(items) = value.cast::<PyTuple>() {
        for item in items {
            total = total.saturating_add(repr_size_lower_bound(
                py,
                &item,
                depth + 1,
                stack,
                limit,
                conv,
            ));
            total = total.saturating_add(2);
            if total > limit {
                break;
            }
        }
        total.min(limit + 1)
    } else if let Ok(items) = value.cast::<PyDict>() {
        for (key, item) in items {
            total = total
                .saturating_add(repr_size_lower_bound(
                    py,
                    &key,
                    depth + 1,
                    stack,
                    limit,
                    conv,
                ))
                .saturating_add(repr_size_lower_bound(
                    py,
                    &item,
                    depth + 1,
                    stack,
                    limit,
                    conv,
                ))
                .saturating_add(4);
            if total > limit {
                break;
            }
        }
        total.min(limit + 1)
    } else if value.cast::<PySet>().is_ok() || value.is_instance_of::<pyo3::types::PyFrozenSet>() {
        let items = match value.try_iter() {
            Ok(items) => items,
            Err(_) => {
                stack.pop();
                return 0;
            }
        };
        for item in items {
            let item = match item {
                Ok(item) => item,
                Err(_) => break,
            };
            total = total.saturating_add(repr_size_lower_bound(
                py,
                &item,
                depth + 1,
                stack,
                limit,
                conv,
            ));
            total = total.saturating_add(2);
            if total > limit {
                break;
            }
        }
        total.min(limit + 1)
    } else {
        0
    };
    stack.pop();
    result
}

/// 单个字符在指定转换下的最坏 UTF-8 字节数（引号由调用方另计）.
fn repr_char_factor(ch: char, conv: u8) -> usize {
    if conv == b's' {
        return ch.len_utf8();
    }
    let code = ch as u32;
    if code > 0x7f {
        if conv == b'r' && !ch.is_control() {
            // repr 保留可打印 Unicode；控制字符的 \u/\U 形式由下一分支覆盖.
            return ch.len_utf8();
        }
        // `\Uxxxxxxxx` 加转义反斜线，覆盖 ascii() 的最长形式.
        return 10;
    }
    if ch.is_control() || matches!(ch, '\\' | '\'' | '"') {
        if matches!(ch, '\n' | '\r' | '\t' | '\\' | '\'' | '"') {
            2
        } else {
            4
        }
    } else {
        1
    }
}

/// 无溢出地解析十进制宽度；超过机器整数时饱和到 `usize::MAX`.
fn parse_saturating_decimal(digits: &[u8]) -> usize {
    digits.iter().fold(0usize, |value, digit| {
        value
            .saturating_mul(10)
            .saturating_add(usize::from(digit - b'0'))
    })
}

/// 读取星号宽度/精度对应的 Python 整数，并区分正负溢出.
///
/// tuple 按消费顺序取值；mapping 不支持星号参数，直接交给 CPython 报错.
/// 返回值：可表示为有符号机器整数时返回原值；巨大正数返回预算错误，
/// 巨大负数保留给 CPython 报告其原生溢出异常.
fn star_argument(
    py: Python<'_>,
    tuple: Option<&Bound<'_, PyTuple>>,
    arg_index: &mut usize,
) -> PyResult<Option<i64>> {
    let Some(tuple) = tuple else {
        return Ok(None);
    };
    let value = tuple.get_item(*arg_index)?;
    *arg_index += 1;
    let Ok(value) = value.cast::<PyInt>() else {
        // 自定义 __index__ 可能产生副作用；不能为了预检额外调用一次而改变语义.
        return Ok(None);
    };
    let mut overflow = 0;
    // SAFETY：value 是当前 GIL 下存活的 PyInt；输出参数位于栈上，
    // 函数不保留指针，溢出时不设置 Python 异常.
    let number = unsafe { pyo3::ffi::PyLong_AsLongLongAndOverflow(value.as_ptr(), &mut overflow) };
    if overflow > 0 {
        return Err(output_limit_error());
    }
    if overflow < 0 {
        return Ok(None);
    }
    if number == -1 && PyErr::occurred(py) {
        return Err(PyErr::fetch(py));
    }
    Ok(Some(number))
}

/// 直接调用 CPython 的 `PyUnicode_Format`，避免每次 `%` 都走方法查找.
///
/// 参数：`py` 是解释器；`format` 必须是 str；`args` 是 tuple 或 mapping；
/// `limit` 为 `Some` 时先做不分配大结果的宽度/精度预检.
/// 返回：格式化后的 UTF-8 文本.
/// 错误：CPython `%` 运算抛出的异常原样返回.
fn percent_format(
    py: Python<'_>,
    format: &Bound<'_, PyAny>,
    args: &Bound<'_, PyAny>,
    limit: Option<usize>,
) -> PyResult<String> {
    if let Some(limit) = limit {
        ensure_percent_format_fits(py, format, args, limit)?;
    }
    // SAFETY：format/args 都是当前 GIL 下有效的 Python 对象；PyUnicode_Format
    // 返回新引用，失败时返回 null 并设置异常.
    let result = unsafe { pyo3::ffi::PyUnicode_Format(format.as_ptr(), args.as_ptr()) };
    let result = unsafe { Bound::from_owned_ptr_or_err(py, result) }?;
    let text = result.cast::<PyString>()?;
    string_to_rust(text)
}

/// 判断值是否实现 `collections.abc.Mapping`.
///
/// 参数：`py` 是解释器；
/// `value` 是待检查对象.
/// 返回值：`dict` 或任何 `Mapping` 实例为 `true`.
/// 原因：stdlib 对单参数 Mapping 走解包分支，空 dict 也必须走 mapping，
/// 否则 `log.info("plain", {})` 会被误传给 `%` 并报参数不匹配.
fn is_mapping(py: Python<'_>, value: &Bound<'_, PyAny>) -> bool {
    if value.cast::<PyDict>().is_ok() {
        return true;
    }
    // 单参数日志最常见的是标量；这些类型不可能是 Mapping，
    // 先做 C 层类型判断，避免每次 `log.info("%s", n)` 都 import collections.abc.
    if value.is_none()
        || value.is_exact_instance_of::<PyString>()
        || value.is_exact_instance_of::<PyBool>()
        || value.is_exact_instance_of::<PyInt>()
        || value.is_exact_instance_of::<PyFloat>()
    {
        return false;
    }
    py.import("collections.abc")
        .and_then(|module| module.getattr("Mapping"))
        .and_then(|mapping| {
            py.import("builtins")?
                .call_method1("isinstance", (value, mapping))?
                .extract::<bool>()
        })
        .unwrap_or(false)
}

/// 按 `logging.Logger._log` 的规则规范化 exc_info，再构造记录.
pub fn normalize_exc_info(
    py: Python<'_>,
    exc: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<Py<PyAny>>> {
    let Some(exc) = exc else {
        return Ok(None);
    };
    if exc.is_none() {
        return Ok(None);
    }
    if let Ok(flag) = exc.cast::<PyBool>() {
        if !flag.extract::<bool>()? {
            return Ok(None);
        }
        let info = py.import("sys")?.call_method0("exc_info")?;
        let tuple = info.cast_into::<PyTuple>()?;
        // 故意保留 (None, None, None)：stdlib 在 except 外调用 exception() 时输出
        // `NoneType: None`，这里保持一致.
        return Ok(Some(tuple.into_any().unbind()));
    }
    if exc.is_instance_of::<pyo3::exceptions::PyBaseException>() {
        let traceback = exc.getattr("__traceback__")?;
        let tuple = PyTuple::new(py, [exc.get_type().into_any(), exc.clone(), traceback])?;
        return Ok(Some(tuple.into_any().unbind()));
    }
    if exc.is_instance_of::<PyTuple>() {
        return Ok(Some(exc.clone().unbind()));
    }
    if exc.is_truthy()? {
        // 其他 truthy 值按 stdlib 语义：使用当前正在处理的异常.
        let info = py.import("sys")?.call_method0("exc_info")?;
        let tuple = info.cast_into::<PyTuple>()?;
        return Ok(Some(tuple.into_any().unbind()));
    }
    Ok(None)
}

/// 当前线程正在处理的异常；
/// 不在 except 块内返回 None.
///
/// `LoggerConfig(auto_exc_info=True)` 用它让 error/critical 自动展开活动 traceback，
/// 调用方不必显式传 `exc_info=True`.
pub fn active_exc_info(py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
    let mut type_ptr: *mut pyo3::ffi::PyObject = std::ptr::null_mut();
    let mut value_ptr: *mut pyo3::ffi::PyObject = std::ptr::null_mut();
    let mut traceback_ptr: *mut pyo3::ffi::PyObject = std::ptr::null_mut();
    // SAFETY：调用点持有 GIL；PyErr_GetExcInfo 返回当前线程正在处理的异常，
    // 三个输出参数收到新引用（或在没有异常时为空指针），下面的 Bound 接管所有权.
    unsafe {
        pyo3::ffi::PyErr_GetExcInfo(&mut type_ptr, &mut value_ptr, &mut traceback_ptr);
    }
    if type_ptr.is_null() {
        drop_owned_ptr(py, value_ptr);
        drop_owned_ptr(py, traceback_ptr);
        return Ok(None);
    }
    // SAFETY：type_ptr 非空时是 PyErr_GetExcInfo 返回的新引用，交给 Bound 管理.
    let exception_type = unsafe { Bound::from_owned_ptr(py, type_ptr.cast()) };
    if exception_type.is_none() {
        // 理论上 type 为 None 时 value/tb 也为空；防御性释放非空引用，避免泄漏.
        drop_owned_ptr(py, value_ptr);
        drop_owned_ptr(py, traceback_ptr);
        return Ok(None);
    }
    // SAFETY：value/traceback 可能为空；非空时同样是新引用.
    let exception_value = if value_ptr.is_null() {
        py.None().into_bound(py)
    } else {
        unsafe { Bound::from_owned_ptr(py, value_ptr.cast()) }
    };
    let traceback = if traceback_ptr.is_null() {
        py.None().into_bound(py)
    } else {
        unsafe { Bound::from_owned_ptr(py, traceback_ptr.cast()) }
    };
    let tuple = PyTuple::new(py, [exception_type, exception_value, traceback])?;
    Ok(Some(tuple.into_any().unbind()))
}

/// 释放 `PyErr_GetExcInfo` 返回但不会被消费的新引用.
fn drop_owned_ptr(py: Python<'_>, ptr: *mut pyo3::ffi::PyObject) {
    if !ptr.is_null() {
        // SAFETY：调用方确认 ptr 是 PyErr_GetExcInfo 返回的新引用；Bound 析构时 DECREF.
        unsafe {
            drop(Bound::from_owned_ptr(py, ptr.cast()));
        }
    }
}

pub fn format_exception_only(py: Python<'_>, exc_info: &Bound<'_, PyAny>) -> PyResult<String> {
    format_exception_only_impl(py, exc_info, None)
}

/// JSON 路径使用的有界异常文本格式化.
///
/// 参数：`py` 是解释器；`exc_info` 是规范化的异常 tuple；`limit` 是字节上限.
/// 返回：不超过 `limit` 的异常文本.
/// 错误：异常参数或最终文本超限时返回 `PyValueError`；Python 调用失败原样返回.
/// 原因：普通异常的大消息通常位于 `args` 中，先检查它可避免 traceback 模块先复制
/// 巨型字符串；traceback 输出后再复核总长度，覆盖源码行等额外文本.
pub(crate) fn format_exception_only_bounded(
    py: Python<'_>,
    exc_info: &Bound<'_, PyAny>,
    limit: usize,
) -> PyResult<String> {
    format_exception_only_impl(py, exc_info, Some(limit))
}

fn format_exception_only_impl(
    py: Python<'_>,
    exc_info: &Bound<'_, PyAny>,
    limit: Option<usize>,
) -> PyResult<String> {
    if let Some(limit) = limit {
        ensure_exception_input_fits(exc_info, limit, 0)?;
    }
    let tuple = exc_info.cast::<PyTuple>()?;
    let exc_type = tuple.get_item(0)?;
    let exc_value = tuple.get_item(1)?;
    let traceback = py.import("traceback")?;
    let parts = traceback
        .getattr("format_exception_only")?
        .call1((exc_type, exc_value))?;
    let mut text = String::new();
    for part in parts.try_iter()? {
        let part = part?;
        if let Some(limit) = limit {
            ensure_py_string_fits(&part, limit.saturating_sub(text.len()))?;
        }
        text.push_str(&py_str(&part));
    }
    while text.ends_with('\n') {
        text.pop();
    }
    replace_cr_bounded(text, limit)
}

/// 渲染 traceback.
///
/// 普通异常：帧行保留，异常消息中的换行压平成 `\n`，保证一条物理日志只对应一个
/// header；
/// ExceptionGroup：保留结构化树，因为压平会破坏 `|` 缩进语义.
pub fn format_exception(py: Python<'_>, exc_info: &Bound<'_, PyAny>) -> PyResult<String> {
    format_exception_impl(py, exc_info, None)
}

/// JSON 路径使用的有界 traceback 格式化.
///
/// 参数：`py` 是解释器；`exc_info` 是规范化的异常 tuple；`limit` 是字节上限.
/// 返回：不超过 `limit` 的异常文本.
/// 错误：异常参数或最终文本超限时返回 `PyValueError`；Python 调用失败原样返回.
pub(crate) fn format_exception_bounded(
    py: Python<'_>,
    exc_info: &Bound<'_, PyAny>,
    limit: usize,
) -> PyResult<String> {
    format_exception_impl(py, exc_info, Some(limit))
}

fn format_exception_impl(
    py: Python<'_>,
    exc_info: &Bound<'_, PyAny>,
    limit: Option<usize>,
) -> PyResult<String> {
    if let Some(limit) = limit {
        ensure_exception_input_fits(exc_info, limit, 0)?;
    }
    let tuple = exc_info.cast::<PyTuple>()?;
    let tb_type = tuple.get_item(0)?;
    let tb_value = tuple.get_item(1)?;
    let tb_trace = tuple.get_item(2)?;
    let traceback = py.import("traceback")?;
    let parts = traceback
        .getattr("format_exception")?
        .call1((tb_type, tb_value, tb_trace))?;
    let mut text = String::new();
    for part in parts.try_iter()? {
        let part = part?;
        if let Some(limit) = limit {
            ensure_py_string_fits(&part, limit.saturating_sub(text.len()))?;
        }
        text.push_str(&py_str(&part));
    }
    // 标准库 `Formatter.formatException` 在调用自定义 `formatException` 前会去掉末尾换行；
    // 这里保持一致，让 sink 只补一个行尾.
    if text.ends_with('\n') {
        text.pop();
    }
    // ExceptionGroup 的 traceback 已经用 `|` 前缀和嵌套帧表达结构；
    // 压平会破坏分组树，
    // 因此保留物理换行（traceback 打印机给用户消息续行加 `|`，不会伪造新的 header）.
    //
    // header 不一定在第一行：except 内抛出或 raise ... from 的 group 会排在上下文
    // traceback 之后；
    // 嵌套 group 还会带 `| Exception Group Traceback` 前缀.
    // 逐行扫描.
    let is_exception_group = text
        .lines()
        .any(|line| line.contains("Exception Group Traceback"));
    if is_exception_group {
        return replace_cr_bounded(text, limit);
    }
    if let Some(limit) = limit {
        return flatten_exception_bounded(text, limit);
    }
    let mut out: Vec<String> = Vec::new();
    let mut in_message = false;
    // `lines()` 会丢弃末尾的空元素，traceback 后不会多出空行.
    for line in text.lines() {
        if line.starts_with("Traceback (most recent call last):")
            || line.starts_with("During handling of the above exception")
            || line.starts_with("The above exception was the direct cause")
        {
            in_message = false;
            out.push(line.to_string());
            continue;
        }
        if !in_message && (line.starts_with("  File \"") || line.starts_with("    ")) {
            out.push(line.to_string());
            continue;
        }
        if in_message && !out.is_empty() {
            let sanitized = line.replace('\r', "\\r");
            if let Some(last) = out.last_mut() {
                last.push_str("\\n");
                last.push_str(&sanitized);
            }
        } else {
            out.push(line.to_string());
            in_message = true;
        }
    }
    ensure_text_fits(out.join("\n"), limit)
}

/// 递归检查异常参数中可直接读取的字符串，避免 traceback 先复制巨型消息.
///
/// 只做预检，不调用用户 `__str__`/`__repr__`；自定义对象的内部分配无法从 Rust 侧
/// 证明有界，最终文本仍由有界 formatter 复核.
fn ensure_exception_input_fits(
    exc_info: &Bound<'_, PyAny>,
    limit: usize,
    depth: usize,
) -> PyResult<()> {
    if depth > 32 {
        return Ok(());
    }
    let Ok(tuple) = exc_info.cast::<PyTuple>() else {
        return ensure_py_string_fits(exc_info, limit);
    };
    if tuple.len() > 1 {
        ensure_exception_value_fits(&tuple.get_item(1)?, limit, depth)
    } else {
        Ok(())
    }
}

/// 检查异常值及其嵌套容器中的字符串字节数.
fn ensure_exception_value_fits(
    value: &Bound<'_, PyAny>,
    limit: usize,
    depth: usize,
) -> PyResult<()> {
    if depth > 32 {
        return Ok(());
    }
    if value.is_instance_of::<pyo3::exceptions::PyBaseException>() {
        if let Ok(args) = value.getattr("args") {
            return ensure_exception_value_fits(&args, limit, depth + 1);
        }
    }
    if value.cast::<PyString>().is_ok() {
        return ensure_py_string_fits(value, limit);
    }
    if let Ok(items) = value.cast::<PyTuple>() {
        for item in items {
            ensure_exception_value_fits(&item, limit, depth + 1)?;
        }
    } else if let Ok(items) = value.cast::<PyList>() {
        for item in items {
            ensure_exception_value_fits(&item, limit, depth + 1)?;
        }
    } else if let Ok(items) = value.cast::<PyDict>() {
        for (key, item) in items {
            ensure_exception_value_fits(&key, limit, depth + 1)?;
            ensure_exception_value_fits(&item, limit, depth + 1)?;
        }
    }
    Ok(())
}

/// 渲染一行所需的全部值.
/// 可选字段只在模板确实需要时才采集.
struct Values {
    /// 时间文本；
    /// 模板未引用时为 `None`.
    asctime: Option<Arc<str>>,
    /// 当前秒内毫秒数.
    msecs: i64,
    /// 进程 ID.
    process: i64,
    /// multiprocessing 进程名；
    /// 未引用时为空串.
    process_name: Arc<str>,
    /// 线程 ID.
    thread: u64,
    /// 线程名；
    /// 未引用时为空串.
    thread_name: String,
    /// asyncio 任务名；
    /// 非任务上下文为 `None`.
    task_name: Option<String>,
    /// 级别名；
    /// 标准级别借用静态字符串.
    level_name: Cow<'static, str>,
    /// 已格式化的正文.
    message: String,
    /// logger 名；
    /// 未引用时为空串.
    name: String,
    /// 调用点信息；
    /// 未引用时为默认值.
    caller: CallerInfo,
    /// 数值级别.
    level_no: i32,
    /// Unix 秒（浮点）.
    created: f64,
    /// 相对进程启动的毫秒数.
    relative_created: f64,
}

/// `render` 的输入；
/// 由调用方在采样 caller/异常后组装.
pub struct RenderInput<'a> {
    /// logger 名.
    pub logger_name: &'a str,
    /// logger 名的稳定哈希；构造 logger 时计算一次，避免每条记录重复扫描.
    pub logger_hash: u64,
    /// 数值级别.
    pub levelno: i32,
    /// 已格式化的正文.
    pub message: String,
    /// 调用点信息.
    pub caller: CallerInfo,
    /// 已规范化的异常 tuple；
    /// `None` 表示不输出 traceback.
    pub exc_info: Option<Py<PyAny>>,
    /// 异常是否包含栈帧；`false` 时只输出 `类型: 消息`.
    pub include_traceback: bool,
    /// `extra=` 提供、模板动态引用的字段；
    /// 未使用时为 `None`.
    pub extra: Option<Py<PyDict>>,
    /// 调用时预先格式化的 `stack_info` 文本；
    /// 未请求时为 `None`.
    pub stack_info: Option<String>,
}

/// 解析模板里的动态 `extra` 字段.
///
/// 参数：`py` 是解释器；`format` 是编译后的模板；`extra` 是调用方传入的字典.
/// 返回值：按 `format.extra_specs` 顺序排列的已格式化文本.
/// 错误：模板需要 extra 但调用方未提供、或缺少某个键时返回 `ValueError`；
/// 具体转换（`%s/%d/%f` 等）交给 Python `%` 运算，语义与标准库一致.
#[allow(clippy::too_many_arguments)]
fn resolve_extra(
    py: Python<'_>,
    format: &CompiledFormat,
    extra: Option<&Bound<'_, PyDict>>,
) -> PyResult<Vec<String>> {
    if format.extra_specs.is_empty() {
        return Ok(Vec::new());
    }
    let Some(extra) = extra else {
        let names: Vec<&str> = format
            .extra_specs
            .iter()
            .map(|spec| spec.name.as_ref())
            .collect();
        return Err(PyValueError::new_err(format!(
            "log format requires extra fields {names:?}; pass extra={{...}}"
        )));
    };
    let mut values = Vec::with_capacity(format.extra_specs.len());
    let mut total_bytes = 0usize;
    for spec in &format.extra_specs {
        let Some(value) = extra.get_item(spec.name.as_ref())? else {
            return Err(PyValueError::new_err(format!(
                "log format field %({})s is missing from extra",
                spec.name
            )));
        };
        let fmt = PyString::new(py, &spec.fmt);
        let args = PyTuple::new(py, [value])?;
        let rendered = fmt.call_method1("__mod__", (args,))?;
        let text = match rendered.cast::<PyString>() {
            Ok(text) => string_to_rust(text)?,
            Err(_) => py_str(&rendered),
        };
        total_bytes = total_bytes
            .checked_add(text.len())
            .filter(|total| *total <= MAX_SANITIZED_BYTES)
            .ok_or_else(|| {
                PyValueError::new_err("rendered log record exceeds the 32 MiB output limit")
            })?;
        values.push(text);
    }
    Ok(values)
}

/// 渲染 header + traceback.
///
/// `created` 在调用线程采样，保证日志时间反映业务调用时刻而不是 writer 落盘时刻.
/// 只有模板需要的字段才采集；
/// 值与输出之间用 `Cow` 借用，避免默认格式多次复制 message.
///
/// 参数：`py` 是解释器；`format` 是编译后的模板；`date_fmt` 是时间格式；
/// `input` 是本次记录的渲染输入.
/// 返回值：已转义、可直接入队的整行文本.
/// 错误：字段转换或 Python 调用失败时返回异常，由上层计入
/// `health()["format_failures"]` 并抛回调用方.
/// 用调用时采样时刻渲染一条记录.
///
/// 参数：`created_ns` 是该记录首次渲染时采样的纳秒时间戳.
/// 用途：同步、异步与 handler 过滤器重渲染共用同一时间戳，而不是把
/// await/落盘时刻当作日志时间.
pub(crate) fn render_with_created(
    py: Python<'_>,
    format: &CompiledFormat,
    date_fmt: &str,
    input: RenderInput<'_>,
    created_ns: u128,
) -> PyResult<String> {
    render_impl(py, format, date_fmt, input, created_ns)
}

/// `render_with_created` 的实现.
fn render_impl(
    py: Python<'_>,
    format: &CompiledFormat,
    date_fmt: &str,
    input: RenderInput<'_>,
    created_ns: u128,
) -> PyResult<String> {
    let extra_values = resolve_extra(py, format, input.extra.as_ref().map(|dict| dict.bind(py)))?;
    // 默认模板等「message 在末尾」的模板：缓存 message 之前的 header，
    // 命中时跳过时间/caller/模板遍历，只做一次前缀追加和 message 复制.
    if format.fast_message.is_some() && !date_fmt.contains("%f") && !format.needs.level_name {
        // SAFETY：PyThread_get_thread_ident 返回当前 OS 线程标识，只读且不涉及
        // GIL 状态；调用点已持有 `py`（GIL），满足 CPython 对该 API 的要求.
        let thread = unsafe { pyo3::ffi::PyThread_get_thread_ident() } as u64;
        let millis = if format.needs.asctime
            || format.pieces.iter().any(|piece| {
                matches!(
                    piece,
                    Piece::Field {
                        field: Field::Msecs,
                        ..
                    }
                )
            }) {
            (created_ns / 1_000_000) as u64
        } else {
            // 纯静态 header 不按毫秒分裂，否则每秒 1000 条会复制同一前缀 1000 份.
            0
        };
        let key = PrefixKey {
            cache_id: format.cache_id,
            level: input.levelno,
            millis,
            thread,
            pid: std::process::id(),
            caller: input.caller.caller_id,
            lineno: input.caller.lineno(),
            logger: input.logger_hash,
        };
        let cached = PREFIX_CACHE.with(|cache| cache.borrow().entries.get(&key).cloned());
        let prefix = match cached {
            Some(prefix) => prefix,
            None => {
                let prefix_input = RenderInput {
                    logger_name: input.logger_name,
                    logger_hash: input.logger_hash,
                    levelno: input.levelno,
                    message: String::new(),
                    caller: input.caller.clone(),
                    exc_info: None,
                    include_traceback: true,
                    extra: None,
                    stack_info: None,
                };
                let text = render_at(py, format, date_fmt, prefix_input, created_ns, &[])?;
                let prefix: Arc<str> = Arc::from(text);
                // 大 header 保留单条输出即可；缓存它只会按毫秒复制数 MB 副本.
                if prefix.len() <= PREFIX_ENTRY_MAX_BYTES {
                    PREFIX_CACHE.with(|cache| {
                        let mut cache = cache.borrow_mut();
                        if cache.bytes.saturating_add(prefix.len()) > PREFIX_CACHE_MAX_BYTES {
                            cache.entries.clear();
                            cache.bytes = 0;
                        }
                        if cache.entries.len() >= PREFIX_CACHE_LIMIT {
                            cache.entries.clear();
                            cache.bytes = 0;
                        }
                        cache.bytes = cache.bytes.saturating_add(prefix.len());
                        cache.entries.insert(key, Arc::clone(&prefix));
                    });
                }
                prefix
            }
        };
        let message = input.message;
        if prefix.len().saturating_add(message.len()) > MAX_SANITIZED_BYTES {
            return Err(PyValueError::new_err(
                "rendered log record exceeds the 32 MiB output limit",
            ));
        }
        let out = if prefix.is_empty() {
            // 纯 %(message)s 模板：直接复用已格式化的 message，避免再分配/复制一次.
            message
        } else {
            let mut out = String::with_capacity(prefix.len().saturating_add(message.len()));
            out.push_str(&prefix);
            out.push_str(&message);
            out
        };
        return finish_output(
            py,
            out,
            input.exc_info.as_ref(),
            input.include_traceback,
            input.stack_info.as_deref(),
        );
    }
    render_at(py, format, date_fmt, input, created_ns, &extra_values)
}

/// 前缀缓存 key.
///
/// 覆盖所有会影响 message 之前 header 的因素：模板、级别、毫秒、线程、进程、
/// 调用方代码对象/行号和 logger 名.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PrefixKey {
    cache_id: u64,
    level: i32,
    millis: u64,
    thread: u64,
    pid: u32,
    caller: u64,
    lineno: i32,
    logger: u64,
}

/// 线程本地前缀缓存；条目数与总字节数双重封顶.
#[derive(Default)]
struct PrefixCache {
    entries: HashMap<PrefixKey, Arc<str>>,
    bytes: usize,
}

thread_local! {
    /// 每条线程独立的 header 前缀缓存；
    /// 超过任一边界后整体清空，避免长进程无限增长.
    static PREFIX_CACHE: RefCell<PrefixCache> = RefCell::new(PrefixCache::default());
}

/// 前缀缓存条目上限.
const PREFIX_CACHE_LIMIT: usize = 4096;
/// 单线程前缀缓存总字节上限.
const PREFIX_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;
/// 超过该大小的单条前缀不缓存，避免少量巨型 header 耗尽全部预算.
const PREFIX_ENTRY_MAX_BYTES: usize = 64 * 1024;

/// 限制单条渲染结果的峰值大小.
///
/// 参数：`out` 是当前已拼接的模板输出.
/// 返回：未超过 32 MiB 时为 `Ok(())`.
/// 错误：重复引用大字段导致输出超限时返回 `ValueError`.
/// 原因：模板可在运行期重复引用同一个大消息，必须逐段检查，不能等全部拼接后才发现.
fn ensure_render_budget(out: &str) -> PyResult<()> {
    if out.len() > MAX_SANITIZED_BYTES {
        return Err(PyValueError::new_err(
            "rendered log record exceeds the 32 MiB output limit",
        ));
    }
    Ok(())
}

/// 渲染 header + traceback 的完整路径.
///
/// `created_ns` 由调用方采样，保证前缀缓存与慢路径使用同一时刻.
#[allow(clippy::too_many_arguments)]
fn render_at(
    py: Python<'_>,
    format: &CompiledFormat,
    date_fmt: &str,
    input: RenderInput<'_>,
    created_ns: u128,
    extra_values: &[String],
) -> PyResult<String> {
    let created = created_ns as f64 / 1_000_000_000.0;
    let start = start_relative_ns();
    let need = &format.needs;
    let stack_info = input.stack_info;

    let asctime = if need.asctime {
        Some(format_asctime(py, date_fmt, created)?)
    } else {
        None
    };
    // SAFETY：PyThread_get_thread_ident 返回当前 OS 线程标识，只读且不涉及
    // GIL 状态；
    // 调用点已持有 `py`（GIL），满足 CPython 对该 API 的要求.
    let thread = unsafe { pyo3::ffi::PyThread_get_thread_ident() } as u64;
    let thread_name = if need.thread_name {
        let value = py
            .import("threading")?
            .call_method0("current_thread")?
            .getattr("name")?;
        py_str(&value)
    } else {
        String::new()
    };
    let process_name = if need.process_name {
        process_name(py)
    } else {
        Arc::from("")
    };
    let task_name = if need.task_name {
        current_task_name(py)
    } else {
        None
    };

    let level_name = if need.level_name {
        level_name_cow(py, input.levelno)
    } else {
        Cow::Borrowed("")
    };
    let name = if need.name {
        input.logger_name.to_string()
    } else {
        String::new()
    };

    let values = Values {
        asctime,
        msecs: ((created_ns / 1_000_000) % 1000) as i64,
        process: i64::from(std::process::id()),
        process_name,
        thread,
        thread_name,
        task_name,
        level_name,
        message: input.message,
        name,
        caller: input.caller,
        level_no: input.levelno,
        created,
        relative_created: (created_ns.saturating_sub(start)) as f64 / 1_000_000.0,
    };

    let mut out = String::with_capacity(160 + values.message.len());
    for piece in &format.pieces {
        match piece {
            Piece::Text(text) => out.push_str(text),
            Piece::Field {
                field,
                flags,
                width,
                precision,
                conv,
            } => {
                if let Field::Extra(index) = field {
                    // 值已经由 Python `%` 按完整 flags/宽度/精度格式化，直接追加；
                    // 不能再走一次数值/宽度转换.
                    if let Some(text) = extra_values.get(*index as usize) {
                        out.push_str(text);
                    }
                    ensure_render_budget(&out)?;
                    continue;
                }
                let value = field_value(*field, &values);
                if !render_integer_into(&mut out, *conv, &value, *flags, *width, *precision)? {
                    out.push_str(&render_value(*conv, &value, *flags, *width, *precision)?);
                }
            }
        }
        ensure_render_budget(&out)?;
    }
    finish_output(
        py,
        out,
        input.exc_info.as_ref(),
        input.include_traceback,
        stack_info.as_deref(),
    )
}

/// 对已拼好的 header/message 做换行转义、`stack_info`/traceback 追加和最终控制字符清洗.
fn finish_output(
    py: Python<'_>,
    mut out: String,
    exc_info: Option<&Py<PyAny>>,
    include_traceback: bool,
    stack_info: Option<&str>,
) -> PyResult<String> {
    // 一次扫描同时判断换行和控制字符；普通 ASCII 日志只扫一遍.
    let (has_newline, needs_sanitize) = output_flags(&out);
    if has_newline {
        out = out.replace('\n', "\\n");
    }

    let mut appended = false;
    if let Some(stack_info) = stack_info {
        if !stack_info.is_empty() {
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            out.push_str(stack_info);
            appended = true;
        }
    }
    if let Some(exc_info) = exc_info {
        let text = if include_traceback {
            format_exception(py, exc_info.bind(py))?
        } else {
            format_exception_only(py, exc_info.bind(py))?
        };
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(&indent_exception_continuations(text));
        appended = true;
    }
    if appended {
        // stack/traceback 可能带真实换行/控制字符，必须走清洗路径.
        sanitize_final_output(&mut out);
    } else if needs_sanitize || out.len() > MAX_SANITIZED_BYTES {
        // header/message 没有控制字符且未超长时，跳过第二次全量扫描.
        sanitize_final_output(&mut out);
    }
    Ok(out)
}

/// 给异常文本里“位于行首、却不是 traceback 结构”的续行加缩进.
///
/// 参数：`text` 是 `format_exception`/`format_exception_only` 的输出.
/// 返回值：续行被缩进的文本.
/// 原因：异常消息 `str(exc)` 可以包含换行；不加处理时
/// `raise ValueError("ok\n[2026-...] [INFO] fake")` 会在日志里伪造一条完整记录.
/// Python 生成的 traceback 结构行（`Traceback...` / `During handling...` /
/// 带缩进的帧与源码行）保持不变；其余列首行统一加两个空格，
/// 使任何注入内容都不再以记录 header 的形式出现在物理行首.
/// 这样做保留了多行 traceback 的可读性，而不是把整段压成一行.
fn indent_exception_continuations(text: String) -> String {
    const STRUCTURAL: [&str; 3] = [
        "Traceback (most recent call last):",
        "During handling of the above exception",
        "The above exception was the direct cause",
    ];
    let mut result = String::with_capacity(text.len() + 16);
    let mut first = true;
    for line in text.split_inclusive('\n') {
        let structural = line.starts_with(' ')
            || line.starts_with('\t')
            || STRUCTURAL.iter().any(|prefix| line.starts_with(prefix));
        if !first && !structural {
            result.push_str("  ");
        }
        result.push_str(line);
        first = false;
    }
    result
}

/// 扫描输出，返回 `(是否含换行, 是否需要转义控制字符)`.
///
/// 与 `needs_sanitize` 规则一致：换行/制表符本身可保留，其他 C0/C1 控制字符
/// 需要转义；换行单独返回，供 header 转义逻辑复用同一次扫描.
fn output_flags(text: &str) -> (bool, bool) {
    let mut has_newline = false;
    let mut needs_sanitize = false;
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\n' {
            has_newline = true;
        } else if (byte < 0x20 && byte != b'\t') || byte == 0x7f {
            needs_sanitize = true;
        }
        if byte == 0xc2
            && bytes
                .get(index + 1)
                .is_some_and(|next| (0x80..=0x9f).contains(next))
        {
            needs_sanitize = true;
        }
        index += 1;
    }
    (has_newline, needs_sanitize)
}

/// 把枚举字段映射为渲染值.
///
/// 参数：`field` 是模板字段；
/// `values` 是本次记录已采集的值.
/// 返回值：尽量借用 `values` 的 `Value`.
/// 原因：默认模板的字段全部可借用，只有 `module` 需要截取新字符串.
fn field_value<'a>(field: Field, values: &'a Values) -> Value<'a> {
    match field {
        Field::Asctime => Value::Str(Cow::Borrowed(values.asctime.as_deref().unwrap_or(""))),
        Field::Msecs => Value::Int(values.msecs),
        Field::Process => Value::Int(values.process),
        Field::Thread => Value::UInt(values.thread),
        Field::ThreadName => Value::Str(Cow::Borrowed(&values.thread_name)),
        Field::ModuleChain => Value::Str(Cow::Borrowed(values.caller.module_chain())),
        Field::Lineno => Value::Int(i64::from(values.caller.lineno())),
        Field::LevelName => Value::Str(Cow::Borrowed(values.level_name.as_ref())),
        Field::Message => Value::Str(Cow::Borrowed(&values.message)),
        Field::Name => Value::Str(Cow::Borrowed(&values.name)),
        Field::Filename => Value::Str(Cow::Borrowed(values.caller.filename())),
        Field::Module => Value::Str(Cow::Owned(PathLike::stem(values.caller.filename()))),
        Field::Pathname => Value::Str(Cow::Borrowed(values.caller.pathname())),
        Field::FuncName => Value::Str(Cow::Borrowed(values.caller.func())),
        Field::LevelNo => Value::Int(i64::from(values.level_no)),
        Field::Created => Value::Float(values.created),
        Field::RelativeCreated => Value::Float(values.relative_created),
        Field::ProcessName => Value::Str(Cow::Borrowed(values.process_name.as_ref())),
        Field::TaskName => Value::Str(Cow::Borrowed(values.task_name.as_deref().unwrap_or("None"))),
        // 动态字段在 render_at 里直接追加，不会走到这里.
        Field::Extra(_) => Value::Str(Cow::Borrowed("")),
    }
}

/// 取当前 asyncio 任务名.
///
/// 参数：`py` 是解释器.
/// 返回值：任务名；
/// 没有运行中的事件循环或不在任务上下文时返回 `None`.
/// 原因：先探测 `_get_running_loop()`，避免 `current_task()` 在无循环时抛异常；
/// 该字段只在模板引用 `%(taskName)s` 时采集.
fn current_task_name(py: Python<'_>) -> Option<String> {
    // 没有事件循环时 `_get_running_loop()` 返回 None，避免走 `current_task()` 的异常路径.
    let asyncio = py.import("asyncio").ok()?;
    let get_loop = asyncio
        .getattr("_get_running_loop")
        .or_else(|_| asyncio.getattr("events")?.getattr("_get_running_loop"))
        .ok()?;
    let loop_ = get_loop.call0().ok()?;
    if loop_.is_none() {
        return None;
    }
    let task = asyncio.call_method1("current_task", (loop_,)).ok()?;
    if task.is_none() {
        return None;
    }
    task.call_method0("get_name")
        .ok()
        .map(|value| py_str(&value))
}

/// 编译模板并把编译错误转换为 Python `ValueError`.
///
/// 参数：`fmt` 是用户模板.
/// 返回值：可复用的编译结果.
/// 错误：模板非法时返回 `ValueError`.
pub fn compile_or_value_error(fmt: &str) -> PyResult<CompiledFormat> {
    CompiledFormat::compile(fmt).map_err(PyValueError::new_err)
}

/// 宽松转换 Python 对象为文本，孤立代理项转成 `\udxxx` 文本.
///
/// 参数：`value` 是任意 Python 对象.
/// 返回值：`str` 直接转换；
/// 其他对象调用 `str()`
/// 两者都失败时返回空串.
/// 原因：异常文本、线程/进程名等路径不能因为一个坏字符再次失败；
/// 但不能像旧实现那样把代理项替换成 U+FFFD，否则日志内容不可逆损坏.
pub fn py_str(value: &Bound<'_, PyAny>) -> String {
    match value.cast::<PyString>() {
        Ok(text) => string_lossy_escaped(text),
        Err(_) => value
            .str()
            .map(|text| string_lossy_escaped(&text))
            .unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::{non_finite_text, normalize_exponent, python_general, trim_trailing_zeros};

    #[test]
    fn template_width_precision_and_total_budget_are_bounded() {
        assert!(super::CompiledFormat::compile("%(message)65536s").is_ok());
        assert!(super::CompiledFormat::compile("%(message)65537s").is_err());
        assert!(super::CompiledFormat::compile("%(message).4096s").is_ok());
        assert!(super::CompiledFormat::compile("%(message).4097s").is_err());
        assert!(super::CompiledFormat::compile("%(message).999999999999999999999s").is_err());
        assert!(super::CompiledFormat::compile("%(message).s").is_ok());
        assert!(super::CompiledFormat::compile(&"%(message)65536s".repeat(17)).is_err());
        assert!(super::CompiledFormat::compile(&"%(message)s".repeat(3)).is_ok());
        assert!(super::ensure_render_budget(&"x".repeat(super::MAX_SANITIZED_BYTES + 1)).is_err());
    }

    /// 期望值全部来自 CPython 3.12 的 `'%e' % value` / `'%g' % value`.
    #[test]
    fn exponents_match_python() {
        assert_eq!(normalize_exponent(&format!("{:.6e}", 0.0)), "0.000000e+00");
        assert_eq!(
            normalize_exponent(&format!("{:.6e}", -0.0)),
            "-0.000000e+00"
        );
        assert_eq!(
            normalize_exponent(&format!("{:.6e}", 1234.5)),
            "1.234500e+03"
        );
        assert_eq!(
            normalize_exponent(&format!("{:.6e}", 0.00001)),
            "1.000000e-05"
        );
        assert_eq!(
            normalize_exponent(&format!("{:.6e}", 1e300)),
            "1.000000e+300"
        );
    }

    #[test]
    fn general_format_matches_python() {
        let cases: &[(f64, Option<usize>, bool, &str)] = &[
            (0.0, None, false, "0"),
            (9.9999999, None, false, "10"),
            (100000.0, None, false, "100000"),
            (1000000.0, None, false, "1e+06"),
            (0.0001, None, false, "0.0001"),
            (0.00001, None, false, "1e-05"),
            (-0.0, None, false, "-0"),
            (1234.5, None, false, "1234.5"),
            (9.9999999, Some(1), false, "1e+01"),
            (1.0, None, true, "1.00000"),
            (f64::INFINITY, None, false, "inf"),
            (f64::NAN, None, false, "nan"),
        ];
        for (value, precision, alt, expected) in cases {
            assert_eq!(
                python_general(*value, *precision, false, *alt),
                *expected,
                "value={value:?} precision={precision:?} alt={alt}"
            );
        }
        assert_eq!(python_general(f64::NAN, None, true, false), "NAN");
        assert_eq!(python_general(f64::INFINITY, None, true, false), "INF");
        assert_eq!(
            non_finite_text(-f64::INFINITY, false).as_deref(),
            Some("-inf")
        );
        assert_eq!(trim_trailing_zeros("0.00000"), "0");
        assert_eq!(trim_trailing_zeros("-0.00010"), "-0.0001");
        assert_eq!(trim_trailing_zeros("100000"), "100000");
    }

    use proptest::prelude::*;

    proptest! {
        /// 任意模板（含孤立 `%`、超长宽度、控制字符）只能返回 Ok/Err，不能 panic.
        ///
        /// 模板来自配置文件/用户输入，解析器越界或数值转换失败必须走错误路径；
        /// 一 panic 就会在 logger 构造期把整个应用带崩.
        #[test]
        fn compile_never_panics_on_arbitrary_templates(fmt in any::<String>()) {
            let _ = super::CompiledFormat::compile(&fmt);
        }

        /// 任意输入经过最终转义后，不得残留可伪造日志行/操纵终端的原始控制字符.
        #[test]
        fn sanitize_leaves_no_raw_control_characters(mut text in any::<String>()) {
            super::sanitize_final_output(&mut text);
            for ch in text.chars() {
                prop_assert!(
                    !ch.is_control() || ch == '\n' || ch == '\t',
                    "raw control character survived sanitize: {:?}",
                    ch
                );
            }
            prop_assert!(
                text.len() <= super::MAX_SANITIZED_BYTES + super::TRUNCATED_MARKER.len()
            );
        }

        /// 未触发截断时重复转义必须幂等.
        ///
        /// handler 过滤器会按修改后的 LogRecord 重新渲染记录；如果转义不幂等，
        /// 第二次渲染会把 `\r` 文本再转义成 `\\r`，日志内容被破坏.
        #[test]
        fn sanitize_is_idempotent_below_the_limit(mut once in any::<String>()) {
            super::sanitize_final_output(&mut once);
            prop_assume!(once.len() <= super::MAX_SANITIZED_BYTES);
            let mut twice = once.clone();
            super::sanitize_final_output(&mut twice);
            prop_assert_eq!(once, twice);
        }
    }
}
