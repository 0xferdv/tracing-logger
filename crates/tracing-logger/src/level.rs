//! 日志级别.
//!
//! 数值与 Python `logging` 对齐（10/20/30/40/50），方便 Python 与 Rust 共用阈值；
//! `tracing::Level::TRACE` 在 layer 中映射为 `Debug`，因为本 crate 不暴露 TRACE.

use std::fmt;

/// 五个对外级别，数值与 Python logging 一致.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(i32)]
pub enum Level {
    /// 调试信息，对应数值 10.
    Debug = 10,
    /// 普通信息，对应数值 20.
    Info = 20,
    /// 警告，对应数值 30.
    Warning = 30,
    /// 错误，对应数值 40.
    Error = 40,
    /// 严重错误，对应数值 50.
    Critical = 50,
}

impl Level {
    /// 全部级别，按严重度从低到高排列.
    pub const ALL: [Level; 5] = [
        Level::Debug,
        Level::Info,
        Level::Warning,
        Level::Error,
        Level::Critical,
    ];

    /// 返回 Python logging 兼容的数值级别.
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    /// 返回文本模板使用的级别名.
    pub const fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warning => "WARNING",
            Level::Error => "ERROR",
            Level::Critical => "CRITICAL",
        }
    }

    /// 把任意整数映射到最近的合法级别.
    ///
    /// 小于 INFO 的一律 Debug，大于等于 CRITICAL 的一律 Critical；
    /// 中间值向上取整到
    /// 标准级别.
    /// 用于接收 Python 传入的 int 级别.
    pub fn from_i32(value: i32) -> Self {
        if value < Level::Info.as_i32() {
            Level::Debug
        } else if value < Level::Warning.as_i32() {
            Level::Info
        } else if value < Level::Error.as_i32() {
            Level::Warning
        } else if value < Level::Critical.as_i32() {
            Level::Error
        } else {
            Level::Critical
        }
    }

    /// 解析级别名，支持 WARN/FATAL 别名，大小写和首尾空白不敏感.
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_uppercase().as_str() {
            "DEBUG" => Some(Level::Debug),
            "INFO" => Some(Level::Info),
            "WARNING" | "WARN" => Some(Level::Warning),
            "ERROR" => Some(Level::Error),
            "CRITICAL" | "FATAL" => Some(Level::Critical),
            _ => None,
        }
    }

    /// 计数器数组使用的稠密下标（0..4）.
    pub const fn index(self) -> usize {
        match self {
            Level::Debug => 0,
            Level::Info => 1,
            Level::Warning => 2,
            Level::Error => 3,
            Level::Critical => 4,
        }
    }
}

impl fmt::Display for Level {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl std::str::FromStr for Level {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_name(value).ok_or_else(|| format!("unknown level: {value:?}"))
    }
}
