//! tracing-logger 单 crate 入口.
//!
//! 模块边界：
//! - [`runtime`]：有界队列 + writer 线程 + sink 扇出；
//!   核心并发逻辑都在这里.
//! - [`sink`] / [`rotation`] / [`compress`]：文件落点、轮转策略、归档压缩.
//! - [`console`]：终端落点；
//!   按级别着色，INFO 为白色.
//! - [`record`] / [`level`]：跨 sink 传递的不可变记录与级别.
//! - `python` feature：PyO3 绑定、Python 格式化、Python 专用 writer 适配.
//! - `tracing` feature：`tracing_subscriber::Layer` 适配.
//!
//! 默认 feature 不包含 PyO3、tracing 或压缩 codec；
//! wheel 通过 maturin 启用
//! `python` + `compression`.
//! 三种构建共享同一套 runtime/sink/rotation/compress 实现.

/// 队列字节预算的估算与上限校验；
/// 供 runtime/sink 判定单条记录成本.
mod budget;
/// 异步写批次的连续完成前缀计算.
mod completion;
/// 归档压缩 codec；
/// 由 Cargo feature 控制是否编译，未启用时返回结构化错误.
pub mod compress;
/// 终端落点；
/// 负责级别着色与 Windows VT 序列启用.
pub mod console;
/// 跨进程日志文件协调锁；
/// 多个进程写同一文件时串行化追加与轮转.
pub(crate) mod file_lock;
/// 级别类型与解析；
/// `Level` 同时用于结构化记录和 tracing 适配.
pub mod level;
/// 跨 sink 传递的不可变记录、字段与元数据.
pub mod record;
/// 轮转策略；
/// 时间/大小/组合三种，只做计划不改文件.
pub mod rotation;
/// 有界队列运行时、writer 线程与 sink 扇出.
pub mod runtime;
/// 文件落点；
/// 轮转、压缩、fsync 与权限策略都在这里.
pub mod sink;

/// Linux io_uring 文件写入后端（feature `io-uring`）.
#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod uring;

/// Windows Overlapped I/O + IOCP 文件写入后端.
#[cfg(windows)]
mod iocp;

// 常用类型在 crate 根重导出，调用方不必记住模块路径.
pub use compress::{strip_suffix, with_extension, Compression};
pub use console::{ColorMode, ConsoleSink, ConsoleStream};
pub use level::Level;
pub use record::{intern_static, Field, FieldValue, Metadata, Record};
pub use rotation::{build, Rotation, SizeRotation, TimeRotation, Trigger};
pub use runtime::{
    is_writer_thread, BatchProducer, BuildError, Logger, LoggerBuilder, LoggerSnapshot,
    RecordBatch, Sink, SinkConfig, SinkError, SinkStat, MAX_PREFORMATTED_BLOCK_BYTES,
    MAX_QUEUE_BYTES, MAX_QUEUE_RECORDS, MAX_QUEUE_SIZE, MAX_RECORD_BYTES,
};
pub use sink::{FileSink, FileSinkOptions, IoBackend};

// Python 绑定只在 `python` feature 下编译：wheel 需要 PyO3，纯 Rust 构建不拖入.
#[cfg(feature = "python")]
mod format;
#[cfg(feature = "python")]
mod lock;
#[cfg(feature = "python")]
mod logger;
#[cfg(feature = "python")]
mod py_module;
#[cfg(feature = "python")]
mod py_runtime;
#[cfg(feature = "python")]
mod py_sink;

/// 把 Python 级别对象（名称、数值或 `logging` 级别）解析为数值级别.
#[cfg(feature = "python")]
pub use py_module::resolve_level;

// tracing 适配同样是可选 feature，避免纯 Python 用户承担该依赖.
#[cfg(feature = "tracing")]
pub mod layer;

#[cfg(feature = "tracing")]
pub use layer::TracingLayer;
