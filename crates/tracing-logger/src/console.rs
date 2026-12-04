//! 终端落点.
//!
//! 与 Python 包保持同一套级别配色：DEBUG 青、INFO 白、WARNING 亮黄、ERROR 亮红整行、
//! CRITICAL 白字红底整行.
//! 非 ERROR 级别只给级别标签着色，避免整行转义序列影响复制.
//!
//! 输出按批聚合：一批一次 `lock + write_all + flush`.
//! 这样既保留终端实时可见性，又
//! 不会把高吞吐变成每行两次系统调用.

use std::env;
use std::io::{self, IsTerminal, Write};

use crate::level::Level;
use crate::record::Record;
use crate::runtime::{Sink, SinkError};

/// 控制台颜色模式.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColorMode {
    /// 根据终端和环境变量自动判断.
    Auto,
    /// 强制启用 ANSI 颜色.
    Always,
    /// 强制关闭颜色.
    Never,
}

/// 控制台输出流.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsoleStream {
    /// 标准输出.
    Stdout,
    /// 标准错误.
    Stderr,
}

/// 控制台输出目标.
///
/// 输出按批聚合，每批一次 lock/write/flush；
/// 颜色只作用于级别标签或整行.
#[derive(Clone, Debug)]
pub struct ConsoleSink {
    /// 输出流；
    /// stdout 与 stderr 分别加锁，互不阻塞.
    stream: ConsoleStream,
    /// 调用方配置的颜色模式；
    /// 健康/诊断时回读.
    color: ColorMode,
    /// 实际是否启用颜色；
    /// 构造时解析环境变量与终端能力后固定.
    enabled: bool,
}

impl ConsoleSink {
    /// 创建控制台输出目标.
    ///
    /// 参数：`stream` 是输出流；
    /// `color` 是颜色模式.
    /// 返回值：已判断颜色能力的 sink.
    /// 优先级：显式 `Always`/`Never` > `NO_COLOR` > `FORCE_COLOR` > 终端探测.
    /// 原因：环境变量只在构造时读取一次，热路径不再访问环境.
    pub fn new(stream: ConsoleStream, color: ColorMode) -> Self {
        let enabled = match color {
            ColorMode::Always => true,
            ColorMode::Never => false,
            ColorMode::Auto => {
                if env::var_os("NO_COLOR").is_some() {
                    false
                } else if env::var_os("FORCE_COLOR")
                    .is_some_and(|value| !value.is_empty() && value != "0")
                {
                    true
                } else {
                    match stream {
                        ConsoleStream::Stdout => io::stdout().is_terminal(),
                        ConsoleStream::Stderr => io::stderr().is_terminal(),
                    }
                }
            }
        };
        if enabled {
            enable_windows_vt();
        }
        Self {
            stream,
            color,
            enabled,
        }
    }

    /// 创建 stdout 输出目标，颜色自动判断.
    pub fn stdout() -> Self {
        Self::new(ConsoleStream::Stdout, ColorMode::Auto)
    }

    /// 创建 stderr 输出目标，颜色自动判断.
    pub fn stderr() -> Self {
        Self::new(ConsoleStream::Stderr, ColorMode::Auto)
    }

    /// 返回配置的颜色模式.
    pub fn color_mode(&self) -> ColorMode {
        self.color
    }

    /// 返回当前是否实际启用颜色.
    pub fn color_enabled(&self) -> bool {
        self.enabled
    }
}

impl Sink for ConsoleSink {
    /// 控制台只输出正文，不需要记录时间戳.
    fn needs_timestamp(&self) -> bool {
        false
    }

    /// 写单条记录；
    /// 转调 `write_batch`，保持同一套加锁/刷新语义.
    ///
    /// 错误：写 stdout/stderr 失败时返回 `SinkError`，由 writer 计入写失败.
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        self.write_batch(&[record])
    }

    /// 批量写记录：一批一次 lock + write_all + flush.
    ///
    /// 参数：`records` 是同级别过滤后的记录切片；
    /// 空批次直接返回.
    /// 返回：全部写入并 flush 成功时为 `Ok(())`.
    /// 错误：底层流写入或 flush 失败.
    /// 原因：逐行 flush 会把高吞吐变成每行两次系统调用；
    /// 批末 flush 仍保证终端实时可见.
    fn write_batch(&self, records: &[&Record]) -> Result<(), SinkError> {
        if records.is_empty() {
            return Ok(());
        }
        // 每批只做一次 lock/write/flush，而不是逐行；
        // 批末仍然 flush，控制台 tail 立刻
        // 可见.
        // 这样只去掉高吞吐下中间每一行的锁和系统调用开销.
        let mut output =
            String::with_capacity(records.iter().map(|record| record.message.len() + 1).sum());
        if self.enabled {
            for record in records {
                output.push_str(&colorize(&record.message, record.level));
                output.push('\n');
            }
        } else {
            for record in records {
                output.push_str(&record.message);
                output.push('\n');
            }
        }
        match self.stream {
            ConsoleStream::Stdout => {
                let mut stream = io::stdout().lock();
                stream.write_all(output.as_bytes())?;
                stream.flush()?;
            }
            ConsoleStream::Stderr => {
                let mut stream = io::stderr().lock();
                stream.write_all(output.as_bytes())?;
                stream.flush()?;
            }
        }
        Ok(())
    }

    /// 刷新所选输出流；
    /// `close` 复用该实现.
    fn flush(&self) -> Result<(), SinkError> {
        match self.stream {
            ConsoleStream::Stdout => io::stdout().flush()?,
            ConsoleStream::Stderr => io::stderr().flush()?,
        }
        Ok(())
    }

    /// 控制台 sink 不拥有终端，关闭等同于刷新；
    /// 之后仍可继续写.
    fn close(&self) -> Result<(), SinkError> {
        self.flush()
    }
}

/// ANSI 复位序列；
/// 每个着色片段末尾都必须追加，避免颜色泄漏到后续输出.
const RESET: &str = "\x1b[0m";

/// 返回级别对应的 ANSI 起始序列.
///
/// 参数：`level` 是记录级别.
/// 返回值：静态转义序列，不分配.
fn style(level: Level) -> &'static str {
    match level {
        Level::Debug => "\x1b[36m",
        Level::Info => "\x1b[37m",
        Level::Warning => "\x1b[1;33m",
        Level::Error => "\x1b[1;31m",
        Level::Critical => "\x1b[1;37;41m",
    }
}

/// 给一行文本着色.
///
/// 参数：`text` 是已格式化的日志行；
/// `level` 是记录级别.
/// 返回值：带 ANSI 序列的新字符串.
/// 规则：ERROR/CRITICAL 整行着色；
/// 其余级别只给 `::LEVEL]` 标签着色，
/// 避免转义序列混进正文影响复制与 grep.
fn colorize(text: &str, level: Level) -> String {
    let style = style(level);
    if matches!(level, Level::Error | Level::Critical) {
        return format!("{style}{text}{RESET}");
    }
    let marker = format!("::{}]", level.as_str());
    if text.contains(&marker) {
        return text.replacen(&marker, &format!("::{style}{}{RESET}]", level.as_str()), 1);
    }
    format!("{style}[{}]{RESET} {text}", level.as_str())
}

/// 在 Windows 控制台启用 ANSI 转义解析.
///
/// 原因：Windows 10 之前的控制台默认把 `\x1b[...` 原样打印成乱码；
/// 显式打开
/// `ENABLE_VIRTUAL_TERMINAL_PROCESSING` 后颜色才可用.
/// 失败时静默忽略：颜色只是
/// 体验增强，不能影响日志输出本身.
#[cfg(windows)]
fn enable_windows_vt() {
    use windows_sys::Win32::System::Console::{
        GetConsoleMode, GetStdHandle, SetConsoleMode, ENABLE_VIRTUAL_TERMINAL_PROCESSING,
        STD_ERROR_HANDLE, STD_OUTPUT_HANDLE,
    };

    for handle_id in [STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
        // SAFETY：GetStdHandle/GetConsoleMode/SetConsoleMode 都是只读或幂等的
        // 控制台 API；
        // 句柄无效时返回 0，代码随后跳过设置，不会解引用空指针.
        unsafe {
            let handle = GetStdHandle(handle_id);
            let mut mode = 0u32;
            if GetConsoleMode(handle, &mut mode) != 0 {
                let _ = SetConsoleMode(handle, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING);
            }
        }
    }
}

/// 非 Windows 平台无需启用 VT；
/// 保留同名函数让构造路径无需条件编译.
#[cfg(not(windows))]
fn enable_windows_vt() {}
