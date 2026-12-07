//! 文件落点：懒打开、UTF-8 直接写、大小/时间轮转、归档清理和后台压缩.
//!
//! 线程模型：
//! - `FileSinkInner` 由 `FileSink` 的 `Mutex` 保护，可被多个线程直接调用；
//! - runtime 使用时只有 writer 线程会进入，因此热路径没有跨线程争用；
//! - `FileSink` 本身不创建消费线程，顺序由调用方保证.
//!
//! 写入策略：
//! - 无轮转：一批记录编码进复用的 `scratch`，一次 `write_all`；
//! - 有轮转：逐条判断大小/时间，但整批只采样一次时钟、整批 flush 一次；
//! - `flush_each` 控制的是“每个 writer 批次结束 flush”，不是每条记录一次系统调用.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
#[cfg(not(all(target_os = "linux", feature = "io-uring")))]
use std::sync::atomic::Ordering;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::atomic::{AtomicU64, AtomicU8};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::compress::{try_acquire_compression_slot, Compression, MAX_GLOBAL_COMPRESSION_JOBS};
use crate::file_lock::{CoordinationGuard, SharedFileLock};
use crate::level::Level;
use crate::record::Record;
use crate::rotation::Rotation;
use crate::runtime::{Sink, SinkError};

/// Windows 行尾；
/// 按字节写入，避免每条记录重复编码.
#[cfg(windows)]
const LINE_BREAK: &str = "\r\n";
/// Unix 行尾.
#[cfg(not(windows))]
const LINE_BREAK: &str = "\n";

/// 单次 io_uring 回退告警开关.
///
/// `Auto` 在禁 io_uring 的容器里会为每个文件重复失败；进程级只告警一次，
/// 后续文件静默回退，避免健康输出被刷屏.
#[cfg(all(target_os = "linux", feature = "io-uring"))]
static URING_FALLBACK_WARNED: AtomicBool = AtomicBool::new(false);

/// 单个文件 sink 允许同时运行的后台压缩任务数.
///
/// gzip 任务内部还会使用 rayon，zstd 任务会开 2–4 个 worker.
/// 若不设上限，短轮转间隔
/// 会让线程数随归档数增长；
/// 达到上限时保留未压缩归档，数据不丢.
const MAX_COMPRESSION_JOBS: usize = 2;
/// 告警队列上限.
/// 坏磁盘/权限错误可能每次轮转都失败，不能无限增长.
const MAX_WARNINGS: usize = 64;
/// 崩溃残留 `.tmp` 的清理间隔：每 60 秒最多扫描一次目录，避免每次轮转全目录遍历.
const TEMP_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
/// 有轮转时，多条记录先在内存中拼到该大小再写一次.
/// 大小轮转仍逐条判断阈值，但不再
/// 每条记录两次 `BufWriter::write_all`；
/// 256 KiB 足以摊薄调用开销，又不会形成大内存峰值.
const ROTATION_BUFFER_MAX: usize = 256 * 1024;
/// 用户可配置的单 sink 缓冲上限；与单条记录上限一致，避免配置错误触发 OOM.
const MAX_FILE_BUFFER_BYTES: usize = 16 * 1024 * 1024;
/// 可重放待写缓冲的硬上限；持续写失败时拒绝新记录而不是无限增长.
const MAX_REPLAY_BUFFER_BYTES: usize = crate::runtime::MAX_RECORD_BYTES + 64 * 1024;
/// 轮转失败后的重试间隔.
/// 失败期间继续写当前文件，不能让“归档改名失败”演变成
/// “之后每条记录都失败”：磁盘/权限/杀软锁文件可能在数秒内自行恢复，而日志不能停.
const ROTATION_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// 跨进程协调锁等待超过该秒数时告警（锁本身仍然阻塞等待，不丢日志）.
const SLOW_COORDINATION_SECONDS: Duration = Duration::from_secs(1);

/// 文件 sink 的无锁健康快照.
///
/// 字段由写路径原子发布；健康查询不需要等待持锁的磁盘 I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileSinkHealth {
    /// 实际后端标签：`unopened`/`buffered`/`io_uring`/`iocp`.
    pub io_backend: &'static str,
    /// 成功轮转次数.
    pub rollover_count: u64,
    /// 轮转失败次数.
    pub rollover_errors: u64,
    /// 当前逻辑字节数，包含尚未 flush 的正文.
    pub size: u64,
}

#[derive(Default)]
struct FileSinkHealthState {
    io_backend: AtomicU8,
    rollover_count: AtomicU64,
    rollover_errors: AtomicU64,
    size: AtomicU64,
}

/// 单文件 sink 的写入状态.
///
/// 所有状态都只在持锁期间访问：文件句柄、轮转计划、缓冲与压缩任务.
/// 轮转、归档清理和
/// 压缩都在 `&mut self` 上发生，因此这里不需要内部可变性，也不会出现半轮转状态.
pub struct FileSinkInner {
    /// 构造进程 PID；用于阻止 fork 子进程 Drop 刷新继承的父进程缓冲.
    owner_pid: u32,
    /// 无锁健康状态，与 writer 状态分离.
    health: Arc<FileSinkHealthState>,
    /// 当前活动文件路径.
    pub path: PathBuf,
    /// `None` 表示单文件追加，不轮转.
    rotation: Option<Rotation>,
    /// 平台行尾：Windows 为 `\r\n`，其他平台为 `\n`.
    /// 按字节写入，避免重复编码.
    line_break: Vec<u8>,
    /// 可选的级别过滤，供直接调用 `write_at` 的调用方使用；
    /// runtime 侧还会在 SinkConfig
    /// 再过滤一次.
    /// 级别下界（含），供直接调用方使用.
    pub min_level: Option<i32>,
    /// 级别上界（不含），供直接调用方使用.
    pub max_level: Option<i32>,
    /// 每个 writer 批次结束是否 flush.
    /// 不是每条记录一次 flush.
    flush_each: bool,
    /// 显式 `flush()/close()` 时是否 fsync.
    /// 写批次本身不 fsync.
    sync_on_flush: bool,
    /// 每个 writer 批次 flush 后是否立即 fsync.
    /// 审计级持久化，吞吐显著下降.
    pub(crate) sync_each_batch: bool,
    /// 是否允许活动日志路径跟随符号链接.
    /// 默认 false，防止可写日志目录中的预置 symlink
    /// 把追加流重定向到任意文件.
    #[cfg_attr(not(unix), allow(dead_code))]
    follow_symlinks: bool,
    /// `BufWriter` 容量；
    /// 小值减少内存，大值减少系统调用.
    buffer_size: usize,
    /// 文件 I/O 后端.
    io_backend: IoBackend,
    /// 归档压缩算法；
    /// `None` 表示轮转后保留明文归档.
    compression: Option<Compression>,
    /// 后台压缩任务.
    /// 时间轮转可能同时有多个；
    /// 大小轮转在移动归档名前会 join 它们.
    compression_jobs: Vec<std::thread::JoinHandle<(PathBuf, io::Result<PathBuf>)>>,
    /// 与 `compression_jobs` 下标一一对应的源归档路径.
    /// 用于在清理 stale 归档时跳过
    /// 仍在压缩的文件，避免在 Windows 上删除打开中的文件，或让压缩线程最后 rename 失败.
    compression_sources: Vec<PathBuf>,
    /// 当前打开的文件写入后端；
    /// 懒打开，首次写入前为 None.
    writer: Option<WriterBackend>,
    /// 无轮转路径的复用编码缓冲，避免每批分配.
    scratch: Vec<u8>,
    /// 测试注入：下一次 `write_buffer` 返回错误，用于验证迭代器尾部不被丢弃.
    #[cfg(test)]
    fail_next_write_buffer: bool,
    /// 当前活动文件已写字节数（含行尾）；
    /// 用于大小轮转判断.
    size: u64,
    /// 轮转次数，供健康检查.
    pub rollover_count: u64,
    /// 轮转失败次数（改名/刷新失败）.
    /// 失败不会中止后续写入，但会进入退避窗口.
    pub rollover_errors: u64,
    /// 轮转退避截止时间：失败后在这之前不再尝试轮转，避免每条记录都重复一次
    /// 失败的 rename（Windows 上 rename 可能被 AV 锁定数分钟）.
    rotation_retry_at: Option<Instant>,
    /// 下一次 `open()` 是否需要按新文件 mtime 重锚时间轮转计划.
    ///
    /// 只在检测到活动文件身份变化（其他进程完成轮转）时置位；
    /// 正常懒打开仍走“只锚定一次”的 `on_open`，重启语义不变.
    reanchor_on_open: bool,
    /// 最近告警，最多 `MAX_WARNINGS` 条.
    warnings: Vec<String>,
    /// 超过告警上限后被省略的条数.
    warnings_dropped: u64,
    /// 上次临时文件清理时间，用于节流目录扫描.
    last_temp_cleanup: Option<Instant>,
    /// 跨进程协调锁；打开活动文件时按真实路径创建.
    /// 所有写入批次都在锁内完成“长度重定位 + 轮转 + 写入 + flush”，
    /// 允许多个进程安全追加同一文件，而不是只靠单实例锁拒绝第二个进程.
    /// 用 `Arc` 保存：加锁守卫只需要借用锁本身，不必借用整个 sink.
    coordination: Option<Arc<SharedFileLock>>,
    /// 归档命名空间锁；仅在启用压缩时打开.
    ///
    /// 轮转的“扫描归档 → 移位”与压缩的“生成 `.N.gz` → 移除明文名”都在
    /// 这把锁内完成，保证两侧看到的归档目录状态一致.
    archive_namespace: Option<Arc<SharedFileLock>>,
}

impl FileSinkInner {
    /// 创建 sink；
    /// `sync_on_flush`/`follow_symlinks`/`sync_each_batch` 使用安全默认值.
    ///
    /// 参数：`path` 是活动日志路径；
    /// `rotation` 是轮转策略
    /// `min_level`/`max_level` 是级别
    /// 区间；
    /// `flush_each` 决定每批是否 flush
    /// `buffer_size` 是 BufWriter 容量
    /// `compression` 是归档压缩算法；
    /// `line_break` 是写入的行尾字节.
    /// 返回值：尚未打开文件句柄的 sink 状态.
    /// 错误：压缩算法在当前构建中未启用时返回错误.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: PathBuf,
        rotation: Option<Rotation>,
        min_level: Option<i32>,
        max_level: Option<i32>,
        flush_each: bool,
        buffer_size: usize,
        compression: Option<Compression>,
        line_break: Vec<u8>,
    ) -> Result<Self, String> {
        Self::with_sync(
            path,
            rotation,
            min_level,
            max_level,
            flush_each,
            buffer_size,
            compression,
            false,
            false,
            line_break,
        )
    }

    /// 与 [`Self::new`] 相同，额外支持显式 `flush()`/`close()` 时 fsync.
    #[allow(clippy::too_many_arguments)]
    pub fn with_sync(
        path: PathBuf,
        rotation: Option<Rotation>,
        min_level: Option<i32>,
        max_level: Option<i32>,
        flush_each: bool,
        buffer_size: usize,
        compression: Option<Compression>,
        sync_on_flush: bool,
        follow_symlinks: bool,
        line_break: Vec<u8>,
    ) -> Result<Self, String> {
        if buffer_size == 0 {
            return Err("buffer_size must be > 0".to_string());
        }
        if buffer_size > MAX_FILE_BUFFER_BYTES {
            return Err(format!(
                "buffer_size must be <= {MAX_FILE_BUFFER_BYTES} bytes"
            ));
        }
        if path.as_os_str().is_empty() {
            return Err("log path must not be empty".to_string());
        }
        // 相对路径在构造时固定到当前目录；否则进程 chdir 后会切换输出文件，
        // 却继续持有旧目录的协调锁.
        let path = if path.is_absolute() {
            path
        } else {
            std::env::current_dir()
                .map_err(|error| format!("failed to resolve log path: {error}"))?
                .join(path)
        };
        if line_break.is_empty() {
            return Err(
                "line_break must not be empty (records would be concatenated without separators)"
                    .to_string(),
            );
        }
        validate_rotation(rotation.as_ref())?;
        if let Some(codec) = compression {
            if !codec.is_available() {
                return Err(format!(
                    "compression codec {} is not enabled; enable feature {:?}",
                    codec.feature_name(),
                    codec.feature_name()
                ));
            }
        }
        Ok(Self {
            owner_pid: std::process::id(),
            health: Arc::new(FileSinkHealthState::default()),
            path,
            rotation,
            line_break,
            min_level,
            max_level,
            flush_each,
            sync_on_flush,
            sync_each_batch: false,
            follow_symlinks,
            buffer_size,
            io_backend: IoBackend::Auto,
            compression,
            compression_jobs: Vec::new(),
            compression_sources: Vec::new(),
            writer: None,
            scratch: Vec::new(),
            #[cfg(test)]
            fail_next_write_buffer: false,
            size: 0,
            rollover_count: 0,
            rollover_errors: 0,
            rotation_retry_at: None,
            reanchor_on_open: false,
            warnings: Vec::new(),
            warnings_dropped: 0,
            last_temp_cleanup: None,
            coordination: None,
            archive_namespace: None,
        })
    }

    /// 返回不依赖内部 Mutex 的健康快照.
    ///
    /// 返回：后端标签、轮转计数与逻辑大小.
    /// 原因：磁盘 I/O 可能持锁数十秒，监控查询不能因此阻塞.
    pub fn health_snapshot(&self) -> FileSinkHealth {
        let labels = ["unopened", "buffered", "io_uring", "iocp"];
        let index = self.health.io_backend.load(Ordering::Acquire) as usize;
        FileSinkHealth {
            io_backend: labels[index.min(labels.len() - 1)],
            rollover_count: self.health.rollover_count.load(Ordering::Relaxed),
            rollover_errors: self.health.rollover_errors.load(Ordering::Relaxed),
            size: self.health.size.load(Ordering::Relaxed),
        }
    }

    /// 当前是否为 fork 子进程.
    ///
    /// 返回：构造后进程 ID 改变时为 `true`.
    /// 原因：子进程不能刷新或 join 父进程遗留的 I/O 状态.
    pub fn is_inherited_after_fork(&self) -> bool {
        self.owner_pid != std::process::id()
    }

    /// 更新逻辑大小并发布无锁健康快照.
    fn set_size(&mut self, size: u64) {
        self.size = size;
        self.publish_size();
    }

    /// 发布当前逻辑大小；健康查询不获取 writer 锁.
    fn publish_size(&self) {
        self.health.size.store(
            self.size.saturating_add(self.scratch.len() as u64),
            Ordering::Relaxed,
        );
    }

    /// 确保当前 writer 仍指向配置路径对应的活动文件.
    ///
    /// 参数：无.
    /// 返回：路径可打开且身份一致时为 `Ok(())`.
    /// 错误：路径打不开或身份校验失败.
    /// 原因：显式 flush/close 也必须先检查身份，否则会把缓冲写进已 unlink 的旧 inode.
    fn ensure_writer_matches_path(&mut self) -> std::io::Result<()> {
        if self.writer.is_none() {
            self.open()?;
        }
        #[cfg(windows)]
        let snapshot = match path_snapshot(&self.path) {
            Ok(snapshot) => Some(snapshot),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        #[cfg(not(windows))]
        let snapshot = match fs::metadata(&self.path) {
            Ok(metadata) => Some((metadata.len(), path_identity(&metadata, &self.path))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let Some((_len, path_identity)) = snapshot else {
            return self.reopen_after_external_rotation();
        };
        let handle_identity = self.writer.as_ref().and_then(WriterBackend::identity);
        if path_identity.is_some() && handle_identity.is_some() && path_identity != handle_identity
        {
            return self.reopen_after_external_rotation();
        }
        Ok(())
    }

    /// 把可重放缓冲交给当前后端，并只移除已确认写出的前缀.
    ///
    /// 错误：写入或刷新失败时保留尚未提交的字节，供下次重试.
    fn flush_pending(&mut self) -> std::io::Result<()> {
        if self.scratch.is_empty() {
            return Ok(());
        }
        self.ensure_writer_matches_path()?;
        let (persisted, write_error, flush_error) = {
            let writer = self
                .writer
                .as_mut()
                .ok_or_else(|| io::Error::other("log file is not open"))?;
            let (submitted, write_error) = writer.write_prefix(&self.scratch);
            let (persisted, flush_error) = if writer.needs_drain() {
                let (persisted, flush_error) = writer.flush_prefix();
                (completed_after_write(submitted, persisted), flush_error)
            } else {
                let flush_error = if write_error.is_none() {
                    writer.flush().err()
                } else {
                    None
                };
                (submitted, flush_error)
            };
            (persisted, write_error, flush_error)
        };
        let persisted = persisted.min(self.scratch.len());
        self.size = self.size.saturating_add(persisted as u64);
        self.scratch.drain(..persisted);
        self.publish_size();
        if let Some(error) = write_error {
            return Err(error);
        }
        if let Some(error) = flush_error {
            return Err(error);
        }
        Ok(())
    }

    /// 设置文件 I/O 后端.
    ///
    /// 参数：`backend` 是 `Auto`/`Buffered`/`Uring`.
    /// 错误：文件已经打开，或当前构建不支持 io_uring 却强制 `Uring` 时返回错误.
    /// 原因：后端只能在首次打开文件前切换；运行中切换会破坏未完成写的记账.
    pub fn set_io_backend(&mut self, backend: IoBackend) -> Result<(), String> {
        if self.writer.is_some() {
            return Err("cannot change io_backend after the log file is opened".to_string());
        }
        if backend == IoBackend::Uring && !IoBackend::uring_supported() {
            return Err("io_backend=uring requires Linux and the `io-uring` feature".to_string());
        }
        self.io_backend = backend;
        Ok(())
    }

    /// 判断数值级别是否落在配置区间内.
    ///
    /// 参数：`level_no` 是 Python 风格的数值级别.
    /// 返回值：两端均未配置时恒为 true.
    pub fn matches(&self, level_no: i32) -> bool {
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

    /// 追加一条已格式化文本，自动补行尾.
    ///
    /// 参数：`text` 是不含行尾的日志正文.
    /// 返回值：写入、flush 或轮转失败时的 I/O 错误.
    pub fn write(&mut self, text: &str) -> std::io::Result<()> {
        self.write_many(&[text])
    }

    /// 批量写入.
    ///
    /// 分支选择：
    /// - 无轮转：所有行编码进 `scratch`，一次 `write_all`；
    ///   这是吞吐最高的路径.
    /// - 有轮转：每行都要按“当前大小 + 本行字节数”判断是否切文件，因此逐行写；
    ///   但时钟每批只取一次，`flush` 每批只做一次.
    ///
    /// 错误语义：返回 `Err` 表示至少一条记录未完整写入；
    /// 调用方（runtime）会把本批
    /// 计为 write_error.
    /// 已经写出的前几行不会回滚.
    pub fn write_many(&mut self, texts: &[&str]) -> std::io::Result<()> {
        if texts.is_empty() {
            return Ok(());
        }
        self.write_iter(texts.iter().copied())
    }

    /// 直接写字符串迭代器，避免调用方先收集 `Vec<&str>`.
    pub(crate) fn write_texts<'a>(
        &mut self,
        texts: impl Iterator<Item = &'a str>,
    ) -> std::io::Result<()> {
        self.write_iter(texts)
    }

    /// 直接写 `String` 批次，避免 Python 绑定层再构造 `Vec<&str>`.
    #[cfg(feature = "python")]
    pub(crate) fn write_strings(&mut self, texts: &[String]) -> std::io::Result<()> {
        if texts.is_empty() {
            return Ok(());
        }
        self.write_iter(texts.iter().map(String::as_str))
    }

    /// 直接写 `Record` 批次，避免 FileSink 为每批构造一次 `Vec<&str>`.
    pub fn write_records(&mut self, records: &[&Record]) -> std::io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.write_iter(records.iter().map(|record| &*record.message))
    }

    /// 直接写 `Record` 连续切片，避免 runtime 先构造 `Vec<&Record>`.
    pub(crate) fn write_record_slice(&mut self, records: &[Record]) -> std::io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.write_iter(records.iter().map(|record| &*record.message))
    }

    /// 批量写入的公共实现.
    ///
    /// 分支选择：
    /// - 无轮转：所有行编码进 `scratch`，一次 `write_all`；
    ///   这是吞吐最高的路径.
    /// - 有轮转：每行都要按“当前大小 + 本行字节数”判断是否切文件，因此逐行写；
    ///   但时钟每批只取一次，`flush` 每批只做一次.
    ///
    /// 错误语义：返回 `Err` 表示至少一条记录未完整写入；
    /// 调用方（runtime）会把本批
    /// 计为 write_error.
    /// 已经写出的前几行不会回滚.
    fn write_iter<'a, I>(&mut self, texts: I) -> std::io::Result<()>
    where
        I: Iterator<Item = &'a str>,
    {
        // 顺手回收已结束的压缩任务，不阻塞 writer；
        // 压缩失败/成功通过 warnings 上报.
        self.collect_compression(false);
        self.open()?;
        // 所有写入批次都在跨进程锁内完成：先按磁盘实际长度重定位，
        // 再轮转/写入；批次结束前把本批数据交给内核（轮转配置下还要 flush），
        // 否则另一个进程可能在我们缓存的 offset 上追加，造成覆盖.
        let coordination = self
            .coordination
            .as_ref()
            .cloned()
            .ok_or_else(|| io::Error::other("log coordination lock is not initialized"))?;
        let mut warned_second = 0u64;
        let _guard = CoordinationGuard::acquire_with_warning(&coordination, |waited| {
            let second = waited.as_secs();
            if second >= SLOW_COORDINATION_SECONDS.as_secs() && second > warned_second {
                warned_second = second;
                self.warn(format!(
                    "waited {:.1}s for the cross-process log lock ({}); another process may be stuck or the filesystem is slow",
                    waited.as_secs_f64(),
                    self.path.display()
                ));
            }
        })?;
        self.sync_with_disk()?;
        self.write_iter_locked(texts)
    }

    /// 本批结束是否需要显式 flush.
    ///
    /// 除了用户配置的 `flush_each`，还有两类强制刷新：
    /// - 配置了轮转：另一进程可能在我们仍持有用户态缓冲时轮转文件，
    ///   缓冲数据随后会写进已改名的归档，可能被 keep 清理提前淘汰；
    /// - 使用 IOCP/io_uring：异步写必须在释放协调锁之前完成，
    ///   否则另一进程会在同一 offset 上追加.
    fn batch_needs_flush(&self) -> bool {
        self.flush_each
            || self.rotation.is_some()
            || self.writer.as_ref().is_some_and(WriterBackend::needs_drain)
    }

    /// 保留首个错误，同时允许后续记录继续尝试写出.
    fn remember_first_error(first_error: &mut Option<io::Error>, error: io::Error) {
        if first_error.is_none() {
            *first_error = Some(error);
        }
    }

    /// 协调锁内执行实际写入（调用方已持有锁并完成长度重定位）.
    fn write_iter_locked<'a, I>(&mut self, texts: I) -> std::io::Result<()>
    where
        I: Iterator<Item = &'a str>,
    {
        let flush = self.batch_needs_flush();
        let mut first_error = None;

        if self.rotation.is_none() {
            // scratch 同时是可重放的待写缓冲：身份变化时丢弃旧句柄而不是先 flush 到
            // 已 unlink 的 inode；新文件打开后完整重放，第一条缓冲记录不会丢失.
            if self.scratch.capacity() == 0 {
                self.scratch.reserve(self.buffer_size);
            }
            for text in texts {
                let payload = text.len().saturating_add(self.line_break.len());
                if self.scratch.len().saturating_add(payload) > MAX_REPLAY_BUFFER_BYTES {
                    if let Err(error) = self.flush_pending() {
                        Self::remember_first_error(&mut first_error, error);
                    }
                }
                if self.scratch.len().saturating_add(payload) > MAX_REPLAY_BUFFER_BYTES {
                    // 有界重放契约：持久写失败时不能无限保留后续记录；
                    // 返回错误明确报告本批未完整接受，而不是静默吞掉迭代器尾部.
                    Self::remember_first_error(
                        &mut first_error,
                        io::Error::other(
                            "pending log buffer is full after a write failure; record rejected to keep memory bounded",
                        ),
                    );
                    continue;
                }
                self.scratch.extend_from_slice(text.as_bytes());
                self.scratch.extend_from_slice(&self.line_break);
            }
            self.publish_size();
            if flush || self.sync_each_batch || self.scratch.len() >= self.buffer_size.max(1024) {
                if let Err(error) = self.flush_pending() {
                    self.resync_size();
                    Self::remember_first_error(&mut first_error, error);
                }
            }
            if self.sync_each_batch {
                if let Err(error) = self.sync_batch() {
                    Self::remember_first_error(&mut first_error, error);
                }
            }
            return match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            };
        }
        // 上一批部分写失败时，scratch 保留未提交后缀；本批必须从该后缀继续，
        // 不能在入口清空，否则错误返回后仍会静默丢失日志.
        // 轮转路径每批只取一次时钟；大小阈值仍逐条精确判断.
        let now = now_secs();
        let now_instant = Instant::now();
        // 上一次轮转失败后先写当前文件；退避窗口内不再尝试 rename.
        let mut rotation_allowed = self
            .rotation_retry_at
            .is_none_or(|retry_at| now_instant >= retry_at);
        let mut buffer = std::mem::take(&mut self.scratch);
        let result = {
            for text in texts {
                let payload = text.len().saturating_add(self.line_break.len());
                let payload_u64 = payload as u64;
                let logical = self.size.saturating_add(buffer.len() as u64);
                let should_roll = rotation_allowed
                    && logical > 0
                    && self
                        .rotation
                        .as_mut()
                        .map(|rotation| {
                            rotation.should_rollover(logical.saturating_add(payload_u64), now)
                        })
                        .unwrap_or(false);
                if should_roll {
                    if let Err(error) = self.write_buffer(&mut buffer) {
                        Self::remember_first_error(&mut first_error, error);
                    } else if let Err(error) = self.rollover() {
                        Self::remember_first_error(&mut first_error, error);
                    }
                    // rollover 因“目标已存在/rename 失败”跳过时会设置退避窗口.
                    // 本批剩余记录不再逐条重试，否则一次失败会放大成每条一次 rename.
                    if self.rotation_retry_at.is_some() {
                        rotation_allowed = false;
                    }
                } else if buffer.len().saturating_add(payload) > ROTATION_BUFFER_MAX {
                    if let Err(error) = self.write_buffer(&mut buffer) {
                        Self::remember_first_error(&mut first_error, error);
                    }
                }
                if buffer.len().saturating_add(payload) > MAX_REPLAY_BUFFER_BYTES {
                    if let Err(error) = self.write_buffer(&mut buffer) {
                        Self::remember_first_error(&mut first_error, error);
                    }
                    if buffer.len().saturating_add(payload) > MAX_REPLAY_BUFFER_BYTES {
                        Self::remember_first_error(
                            &mut first_error,
                            io::Error::other(
                                "pending rotation buffer is full after a write failure; record rejected to keep memory bounded",
                            ),
                        );
                        continue;
                    }
                }
                buffer.extend_from_slice(text.as_bytes());
                buffer.extend_from_slice(&self.line_break);
                if buffer.len() >= ROTATION_BUFFER_MAX {
                    if let Err(error) = self.write_buffer(&mut buffer) {
                        Self::remember_first_error(&mut first_error, error);
                    }
                }
            }
            if let Err(error) = self.write_buffer(&mut buffer) {
                Self::remember_first_error(&mut first_error, error);
            }
            if flush || self.sync_each_batch {
                if let Err(error) = self.flush_writer() {
                    Self::remember_first_error(&mut first_error, error);
                }
            }
            if self.sync_each_batch {
                if let Err(error) = self.sync_batch() {
                    Self::remember_first_error(&mut first_error, error);
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        };
        self.scratch = buffer;
        self.publish_size();
        if result.is_err() {
            self.resync_size();
        }
        result
    }

    /// 在协调锁内把本进程缓存的 offset/size 与磁盘对齐.
    ///
    /// 处理三种情况：
    /// - 活动文件已被另一个进程轮转走（路径身份变化）：关闭旧句柄（先把用户态缓冲
    ///   写到旧文件，数据不丢）并重新打开路径；
    /// - 另一个进程追加了数据：把长度同步给原生后端，避免我们按旧 offset 覆盖；
    /// - 文件被外部 `copytruncate` 截断：原生后端必须把 offset 拉回新长度.
    fn sync_with_disk(&mut self) -> io::Result<()> {
        // Windows 用一次只读属性句柄同时取长度与文件身份；
        // `fs::metadata` 内部也要打开一次句柄但不暴露 file index，
        // 再用 `path_identity` 打开第二次会把每批写成两次 CreateFile.
        #[cfg(windows)]
        let (len, path_identity) = match path_snapshot(&self.path) {
            Ok(snapshot) => snapshot,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return self.reopen_after_external_rotation();
            }
            Err(error) => return Err(error),
        };
        #[cfg(not(windows))]
        let (len, path_identity) = {
            let metadata = match fs::metadata(&self.path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return self.reopen_after_external_rotation();
                }
                Err(error) => return Err(error),
            };
            (metadata.len(), path_identity(&metadata, &self.path))
        };
        let handle_identity = self.writer.as_ref().and_then(WriterBackend::identity);
        let same_file = match (path_identity, handle_identity) {
            (Some(path), Some(handle)) => path == handle,
            // 平台拿不到文件身份时按同一文件处理，只做长度同步.
            _ => true,
        };
        if !same_file {
            return self.reopen_after_external_rotation();
        }
        if let Some(writer) = self.writer.as_mut() {
            writer.sync_size(len, &mut self.size, 0)?;
            self.publish_size();
        } else {
            self.set_size(len);
        }
        Ok(())
    }

    /// 检测到活动文件被其他进程轮转后，关闭旧句柄并按新文件重锚时间表.
    ///
    /// 返回值：重新打开成功时为 `Ok(())`.
    /// 原因：只调用 `open()` 会沿用过期的 `rollover_at`，
    /// 使输掉轮转竞争的进程永远认定自己该轮转、每秒重试一次；
    /// 重锚后它按新文件的下一个边界继续，与获胜进程收敛到同一时间表.
    fn reopen_after_external_rotation(&mut self) -> io::Result<()> {
        // 旧句柄可能指向已 unlink 的 inode；绝不能把可重放缓冲 flush 到旧文件.
        // 后端在本批开始前已排空，这里直接丢弃句柄并保留 scratch.
        drop(self.writer.take());
        self.reanchor_on_open = true;
        let result = self.open();
        if result.is_err() {
            // 打开失败时把重锚意图留到下一批；否则会沿用过期的轮转边界，
            // 退化成每秒重试已存在的目标.
            self.reanchor_on_open = true;
        }
        result
    }

    /// 把轮转路径的临时缓冲写入当前文件，并更新 size.
    fn write_buffer(&mut self, buffer: &mut Vec<u8>) -> std::io::Result<()> {
        if buffer.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        if self.fail_next_write_buffer {
            self.fail_next_write_buffer = false;
            return Err(io::Error::other("injected write failure"));
        }
        let (written, error) = match self.writer.as_mut() {
            Some(writer) => writer.write_buffer_prefix(buffer),
            None => return Err(io::Error::other("log file is not open")),
        };
        let written = written.min(buffer.len());
        buffer.drain(..written);
        self.set_size(self.size.saturating_add(written as u64));
        if let Some(error) = error {
            // 部分写失败：size 只增加确认完成的前缀，剩余缓冲由调用方保留.
            self.resync_size();
            return Err(error);
        }
        Ok(())
    }

    /// 写失败后按文件实际长度重算 size（部分写会使增量记账失真）.
    fn resync_size(&mut self) {
        if let Ok(metadata) = fs::metadata(&self.path) {
            self.set_size(metadata.len());
        }
    }

    /// 刷新 `BufWriter`，把用户态缓冲交给内核.
    ///
    /// 错误：底层写入失败时原样返回；
    /// 调用方决定是否计数.
    fn flush_writer(&mut self) -> std::io::Result<()> {
        if let Some(writer) = self.writer.as_mut() {
            writer.flush()?;
        }
        Ok(())
    }

    /// 可选持久化屏障.
    /// 只在显式 `flush()`/`close()` 调用；
    /// 每批 fsync 会把吞吐压到磁盘
    /// 延迟，不是普通文件日志该有的行为.
    fn sync_writer(&mut self) -> std::io::Result<()> {
        if self.sync_on_flush {
            self.sync_batch()?;
        }
        Ok(())
    }

    /// 对当前文件执行 `sync_data`，不做额外的 flush.
    ///
    /// 错误：文件未打开时是空操作；
    /// 底层 fsync 失败时返回错误.
    fn sync_batch(&mut self) -> std::io::Result<()> {
        if let Some(writer) = self.writer.as_mut() {
            writer.sync_data()?;
        }
        Ok(())
    }

    /// 懒打开文件.
    ///
    /// 打开时读取现有文件长度，供大小轮转使用；
    /// 如果配置了时间轮转，用文件 mtime 作为
    /// 调度锚点，使进程重启后不会把轮转周期重置为“从当前时刻重新计时”.
    fn open(&mut self) -> std::io::Result<()> {
        if self.writer.is_some() {
            return Ok(());
        }
        let reanchor = std::mem::take(&mut self.reanchor_on_open);
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        // 协调锁按真实路径命名：目录别名/junction/符号链接解析到同一把锁，
        // 否则两个别名会各自拿到一把锁，仍会互相覆盖.
        if self.coordination.is_none() {
            self.coordination = Some(Arc::new(SharedFileLock::open(coordination_path(
                &self.path,
            )?)?));
        }
        if self.rotation.is_some() && self.archive_namespace.is_none() {
            self.archive_namespace = Some(Arc::new(SharedFileLock::open(archive_namespace_path(
                &self.path,
            )?)?));
        }
        if !self.follow_symlinks {
            // Unix 侧还有 O_NOFOLLOW 兜底；这里先给出一致的、可操作的错误.
            // Windows 没有 O_NOFOLLOW，必须显式拒绝文件符号链接，否则可写日志目录里
            // 预置的链接会把日志写到目录之外.
            // 注意：这是“检查后打开”的尽力防护，检查与 open 之间仍有竞态；
            // 父目录链接/junction 不在此检查范围内，高安全场景应在受控目录里建日志.
            if let Ok(metadata) = fs::symlink_metadata(&self.path) {
                if metadata.file_type().is_symlink() {
                    return Err(io::Error::other(format!(
                        "refusing to follow a symbolic link at {} (set follow_symlinks=True to allow it)",
                        self.path.display()
                    )));
                }
            }
        }
        let metadata = fs::metadata(&self.path).ok();
        self.set_size(metadata.as_ref().map(|meta| meta.len()).unwrap_or(0));
        if let Some(rotation) = self.rotation.as_mut() {
            let started_at = metadata
                .as_ref()
                .and_then(|metadata| metadata.modified().ok())
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs_f64())
                .unwrap_or(0.0);
            if reanchor {
                // 外部轮转后的重开：按新活动文件重算边界；
                // 文件不存在（删除后重建）时用当前时间.
                rotation.reanchor(if started_at > 0.0 {
                    started_at
                } else {
                    now_secs()
                });
            } else if metadata.is_some() {
                rotation.on_open(started_at);
            }
        }
        let mut options = OpenOptions::new();
        options.create(true).append(true).read(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // 创建时即使用 0600，避免新文件在下面的 chmod 前按 umask 短暂可读.
            options.mode(0o600);
            if !self.follow_symlinks {
                options.custom_flags(libc::O_NOFOLLOW);
            }
        }
        let file = options.open(&self.path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // 旧文件可能由更宽松的 umask 创建；
            // 打开后统一收紧.权限收紧失败不能静默：
            // 否则日志可能保持全局可读，监控/审计需要知道这一降级.
            if let Err(error) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
                self.warn(format!(
                    "failed to restrict log file permissions to 0600: {} - {error}",
                    self.path.display()
                ));
            }
        }
        self.writer = Some(self.open_writer(file)?);
        let backend = match self.writer.as_ref() {
            Some(WriterBackend::Buffered(_)) => 1,
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Some(WriterBackend::Uring(_)) => 2,
            #[cfg(windows)]
            Some(WriterBackend::Iocp(_)) => 3,
            None => 0,
        };
        self.health.io_backend.store(backend, Ordering::Release);
        Ok(())
    }

    /// 按配置选择 buffered 或 Linux io_uring 后端.
    ///
    /// `Auto` 在 io_uring 初始化失败（旧内核、seccomp、RLIMIT）时回退 buffered 并告警；
    /// 显式 `Uring` 则把错误返回给首次写入，避免静默降级.
    ///
    /// 注意：io_uring/IOCP 后端按打开时缓存的文件长度做显式 offset 写入，
    /// 要求一个文件只有一个写入者；两个 sink/进程写同一路径会互相覆盖.
    /// 单实例锁与路径去重就是为了保证这个前提，不能绕过.
    fn open_writer(&mut self, file: File) -> io::Result<WriterBackend> {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            match self.io_backend {
                IoBackend::Buffered => {}
                IoBackend::Uring => {
                    return crate::uring::UringWriter::new(&file)
                        .map(|writer| WriterBackend::Uring(Box::new(writer)));
                }
                IoBackend::Auto => match crate::uring::UringWriter::new(&file) {
                    Ok(writer) => return Ok(WriterBackend::Uring(Box::new(writer))),
                    Err(error) => {
                        if !URING_FALLBACK_WARNED.swap(true, Ordering::Relaxed) {
                            self.warn(format!(
                                "io_uring unavailable for {}: {error}; falling back to buffered write (further fallbacks are silent)",
                                self.path.display()
                            ));
                        }
                    }
                },
            }
        }
        #[cfg(windows)]
        {
            if self.io_backend != IoBackend::Buffered {
                match crate::iocp::IocpWriter::new(&file) {
                    Ok(writer) => return Ok(WriterBackend::Iocp(Box::new(writer))),
                    Err(error) => {
                        self.warn(format!(
                            "IOCP unavailable for {}: {error}; falling back to buffered write",
                            self.path.display()
                        ));
                    }
                }
            }
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            if self.io_backend == IoBackend::Uring {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "io_backend=uring requires Linux and the `io-uring` feature",
                ));
            }
        }
        // io_uring 初始化会清除共享描述符的 O_APPEND；无论失败发生在哪个阶段，
        // 退回 BufWriter 前都必须恢复追加语义，否则会从位置 0 覆盖已有日志.
        #[cfg(unix)]
        ensure_append(&file)?;
        Ok(WriterBackend::Buffered(BufWriter::with_capacity(
            self.buffer_size.max(1024),
            file,
        )))
    }

    /// 刷新屏障.
    ///
    /// 必须先等待在途压缩结束，否则 `flush()` 返回时归档可能还是 `.tmp`；
    /// 然后 flush
    /// 文件缓冲；
    /// `sync_on_flush=true` 时再 fsync.
    /// 写路径不会走到 fsync.
    pub fn flush(&mut self) -> std::io::Result<()> {
        // `flush()` 是用户和测试依赖的屏障：归档压缩仍在写/rename 时不能返回.
        // 写路径本身不阻塞.
        self.collect_compression(true);
        self.flush_pending()?;
        self.flush_writer()?;
        self.sync_writer()
    }

    /// 关闭文件并等待所有归档压缩线程结束.
    ///
    /// 压缩线程持有归档临时文件，进程退出前必须 join，否则可能留下半成品 `.tmp`.
    /// 与旧版不同，这里返回最终 flush 的错误：否则磁盘满时“关停成功”会掩盖数据丢失.
    pub fn close_checked(&mut self) -> io::Result<()> {
        let flushed = self.close_stream();
        // 关停不能留下压缩线程：它们持有归档临时文件，不 join 可能留下半成品.
        self.collect_compression(true);
        flushed
    }

    /// 兼容旧 API：关闭并等待压缩，flush 错误只记录 warning.
    /// 需要感知错误的调用方用 [`Self::close_checked`].
    pub fn close(&mut self) {
        let _ = self.close_checked();
    }
    /// 只 flush 并关闭文件句柄，不等待归档压缩（供 rollover 内部使用）.
    fn close_stream(&mut self) -> io::Result<()> {
        let pending = match self.flush_pending() {
            Err(error) if !self.scratch.is_empty() => {
                // 保留 writer 和未写后缀，故障恢复后 close_checked 可以重试.
                self.warn(format!(
                    "failed to flush while closing log file (pending bytes retained for retry): {} - {error}",
                    self.path.display()
                ));
                return Err(error);
            }
            other => other,
        };
        let Some(mut writer) = self.writer.take() else {
            return pending;
        };
        let mut result = pending.and_then(|()| writer.flush());
        if result.is_ok() && self.sync_on_flush {
            result = writer.sync_data();
        }
        // drop backend 会关闭 fd；BufWriter 会再尝试一次 flush（忽略错误）.
        drop(writer);
        if let Err(error) = &result {
            self.warn(format!(
                "failed to flush while closing log file: {} - {error}",
                self.path.display()
            ));
        }
        result
    }

    /// 回收后台压缩任务.
    ///
    /// `blocking=false` 用于写路径：只 join 已经结束的任务，不能因为某个大归档还在压缩
    /// 就阻塞 writer.`blocking=true` 用于 flush/close 与大小轮转：
    /// 它们是归档目录的屏障. 轮转在持 `.wlock` 时 join；压缩提交只等 `.alock`，
    /// 不请求 `.wlock`，因此两者不会互等.
    fn collect_compression(&mut self, blocking: bool) {
        if blocking {
            let jobs = std::mem::take(&mut self.compression_jobs);
            self.compression_sources.clear();
            for handle in jobs {
                self.reap_compression(handle);
            }
            return;
        }
        let mut index = 0;
        while index < self.compression_jobs.len() {
            if self.compression_jobs[index].is_finished() {
                let handle = self.compression_jobs.swap_remove(index);
                self.compression_sources.swap_remove(index);
                self.reap_compression(handle);
            } else {
                index += 1;
            }
        }
    }

    /// 记录一条轮转/压缩告警，超过上限后只累加省略计数.
    ///
    /// 参数：`message` 是给运维看的失败原因.
    /// 原因：坏磁盘或权限错误可能每次轮转都失败，告警队列必须有界；
    /// 被省略的条数仍可通过 `take_warnings` 的统计感知.
    fn warn(&mut self, message: String) {
        if self.warnings.len() < MAX_WARNINGS {
            self.warnings.push(message);
        } else {
            self.warnings_dropped = self.warnings_dropped.saturating_add(1);
        }
    }

    /// join 一个已结束的压缩任务，并把失败转成告警.
    ///
    /// 参数：`handle` 是压缩线程句柄.
    /// 原因：压缩失败时源明文归档仍在；
    /// 只记告警而不中断写入，数据不会丢.
    fn reap_compression(
        &mut self,
        handle: std::thread::JoinHandle<(PathBuf, io::Result<PathBuf>)>,
    ) {
        match handle.join() {
            Ok((_, Ok(_))) => {}
            Ok((archive, Err(error))) => self.warn(format!(
                "archive compression failed (source kept): {} - {error}",
                archive.display()
            )),
            Err(_) => self.warn(
                "archive compression thread panicked (plaintext source kept; no automatic retry)"
                    .to_string(),
            ),
        }
    }

    /// 把本次轮转产生的归档交给后台线程压缩.
    ///
    /// 时间轮转的归档名带新时间戳，可以同时压缩多个.
    /// 压缩编码在锁外进行；最终把临时文件提交为 `.N.gz` 并移除明文名
    /// 的命名空间变更在归档命名空间锁（`.alock`）内完成，因此轮转的
    /// “扫描 → 移位”不会看到半提交状态（详见 `rollover` 与 `Compression::finalize_temp`）.
    /// 并发上限或归档锁被占用时本轮放弃压缩且没有后续重试：明文归档仍完整可读，
    /// 由 keep 清理策略正常淘汰，但“开启压缩后每个归档最终都是压缩文件”不成立.
    fn start_compression(&mut self, archive: PathBuf) {
        let codec = match self.compression {
            Some(codec) => codec,
            None => return,
        };
        self.collect_compression(false);
        if self.compression_jobs.len() >= MAX_COMPRESSION_JOBS {
            // 每个压缩线程还可能使用 rayon/zstd 的内部线程；
            // 轮转速度超过压缩速度时
            // 不能无限加线程.
            // 保留明文归档不丢数据，交给 keep 清理策略自然淘汰.
            self.warn(format!(
                "compression job limit ({MAX_COMPRESSION_JOBS}) reached; archive left uncompressed: {}",
                archive.display()
            ));
            return;
        }
        let thread_path = archive.clone();
        let result_path = archive.clone();
        // 在协调锁内锁住源归档：其他进程移位 `.1/.2` 前会探测这把锁，
        // 压缩期间它们不会把源文件改名，压缩完成后的删除也就不会误删新归档.
        let source_lock = match SharedFileLock::open_existing(&archive) {
            Ok(lock) => lock,
            Err(error) => {
                self.warn(format!(
                    "cannot open archive for compression (left uncompressed): {} - {error}",
                    archive.display()
                ));
                return;
            }
        };
        match source_lock.try_acquire() {
            Ok(true) => {}
            Ok(false) => {
                // 另一个进程已在压缩同名归档（多进程同时轮转的罕见窗口）：
                // 本轮不重复压缩，归档保持明文，由 keep 清理策略淘汰.
                self.warn(format!(
                    "archive is already being compressed by another process; leaving it uncompressed: {}",
                    archive.display()
                ));
                return;
            }
            Err(error) => {
                self.warn(format!(
                    "cannot lock archive for compression (left uncompressed): {} - {error}",
                    archive.display()
                ));
                return;
            }
        }
        let Some(slot) = try_acquire_compression_slot() else {
            self.warn(format!(
                "process-wide compression job limit ({MAX_GLOBAL_COMPRESSION_JOBS}) reached; archive left uncompressed: {}",
                archive.display()
            ));
            return;
        };
        // 提交阶段与轮转共用归档命名空间锁；长耗时的编码仍在锁外完成.
        // 线程内用独立句柄重新打开，见下方注释.
        let namespace_path = match archive_namespace_path(&self.path) {
            Ok(path) => path,
            Err(error) => {
                self.warn(format!(
                    "cannot resolve archive namespace lock path (archive left uncompressed): {} - {error}",
                    archive.display()
                ));
                return;
            }
        };
        let spawned = std::thread::Builder::new()
            .name("tracing-log-compress".to_string())
            .stack_size(512 * 1024)
            .spawn(move || {
                let _slot = slot;
                // 压缩目标写完后源文件还持着跨进程锁：先把它改成一个唯一隐藏名，
                // 再放锁、删除. 直接按原路径删除会与“放锁后另一个进程轮转出新 .1”
                // 竞态，误删新归档；Windows 上字节范围锁也不允许锁内删除.
                let result = (|| -> io::Result<(PathBuf, PathBuf)> {
                    // 必须通过持锁句柄读取：Windows 的字节范围锁对同一文件的其他
                    // 句柄同样生效，按路径重新打开会在第一个字节处报 ERROR_LOCK_VIOLATION.
                    let temporary = codec.compress_to_temp(&thread_path, source_lock.file())?;
                    // 提交阶段与所有进程的轮转共用协调锁：生成 `.N.gz` 与移除明文名
                    // 必须对“扫描归档 → 移位 → 新建活动文件”的整个序列原子，
                    // 否则轮转可能按旧快照移位，随后压缩用同编号覆盖另一个归档，
                    // 被覆盖归档里的记录会永久丢失.
                    // 写线程在持协调锁时不会 join 压缩线程（rollover 只做 try_lock），
                    // 因此这里阻塞获取锁不会形成互等.
                    let commit = (|| -> io::Result<(PathBuf, PathBuf)> {
                        // 用独立句柄重新打开归档命名空间锁：同一 open file description
                        // 上重复 flock 不会与自身互斥，必须让写线程与压缩线程通过不同
                        // 句柄竞争；Windows 上同一进程的第二个句柄访问已被锁定的字节范围
                        // 同样会被阻塞.
                        let lock = SharedFileLock::open(&namespace_path)?;
                        let _commit = CoordinationGuard::acquire(&lock)?;
                        let target = temporary.commit()?;
                        rename_to_purge(&thread_path).map(|purge| (target, purge))
                    })();
                    commit
                })();
                // 锁必须在改名之后、删除之前释放：改名才是让源归档从轮转命名空间
                // 消失的原子动作.
                let result = match result {
                    Ok((target, purge)) => {
                        drop(source_lock);
                        fs::remove_file(&purge).map(|()| target)
                    }
                    Err(error) => {
                        drop(source_lock);
                        Err(error)
                    }
                };
                (result_path, result)
            });
        match spawned {
            Ok(handle) => {
                self.compression_jobs.push(handle);
                self.compression_sources.push(archive);
            }
            Err(error) => {
                // 线程创建失败时不在 writer 线程里同步压缩：大归档会把 writer 阻塞数秒，
                // 队列迅速打满并让生产者全部阻塞在背压上.
                // 保留明文归档，至少数据完整.
                self.warn(format!(
                    "failed to start compression thread (archive left uncompressed): {} - {error}",
                    archive.display()
                ));
            }
        }
    }

    /// 执行一次轮转.
    ///
    /// 顺序：计算归档改名步骤 -> 必要时等待压缩 -> 关闭当前文件 -> rename -> 启动新
    /// 归档压缩 -> 清理过期归档 -> 重新打开活动文件.
    ///
    /// 失败语义（企业环境里 rename 失败很常见：杀软锁文件、只读盘、目标已存在）：
    /// - 刷新失败：当前批数据可能没落盘，返回 Err 让 runtime 计入 write_error；
    /// - 目标已存在 / rename 失败：**不覆盖、不中止日志**.
    ///   记录继续写入当前文件，
    ///   并进入 1 秒退避，避免每条记录都重试一次失败的 syscall.
    ///
    /// 旧实现直接 `?` 返回，且不推进轮转状态，导致一次 rename 失败之后所有记录
    /// 都会重新判定“该轮转”并再次失败，文件 sink 永久停写.
    /// 轮转目标已存在时跳过本次轮转，并按时间策略推进或进入退避.
    ///
    /// 参数：`target` 是冲突归档路径；`now` 是本次轮转使用的 UNIX 秒.
    /// 返回：重新打开活动文件成功时为 `Ok(())`.
    /// 错误：重新打开活动文件失败.
    /// 原因：预检与 no-replace 发布都可能观察到目标存在，必须共享同一收敛策略.
    fn skip_existing_rotation_target(
        &mut self,
        target: &std::path::Path,
        now: f64,
    ) -> std::io::Result<()> {
        if self.rotation.as_ref().is_some_and(Rotation::time_named) {
            if let Some(rotation) = self.rotation.as_mut() {
                rotation.advance(now);
            }
            self.rotation_retry_at = None;
            self.warn(format!(
                "time archive already exists (another writer completed this rotation); advancing the schedule: {}",
                target.display()
            ));
        } else {
            self.backoff_rotation();
            self.warn(format!(
                "rotation target already exists; skipping rotation and continuing with the current file: {}",
                target.display()
            ));
        }
        self.open()
    }

    fn rollover(&mut self) -> std::io::Result<()> {
        if self.rotation.is_none() {
            return Ok(());
        }
        // 大小轮转要移动已有归档：先 join 本进程的在途压缩.
        // 压缩提交需要 `.alock`，而这里尚未持有它，所以 join 不会互等；
        // 其他进程的压缩由归档排他锁探测（下面 try_lock 失败即整体退避）.
        if self
            .rotation
            .as_ref()
            .is_some_and(|rotation| rotation.shifts_archives())
        {
            self.collect_compression(true);
        }
        // 从扫描到 rename 结束都持有归档命名空间锁：压缩的提交（生成 `.N.gz`、
        // 移除明文名）必须与轮转计划互斥，否则轮转可能按旧快照移位，
        // 随后压缩用同编号覆盖另一个归档，被覆盖归档里的记录会永久丢失.
        // 守卫借用本地 Arc 而不是 `self`，否则后续对 sink 的可变操作会冲突.
        let namespace_lock = self.archive_namespace.as_ref().cloned();
        let _namespace = match namespace_lock.as_deref() {
            Some(lock) => Some(CoordinationGuard::acquire(lock)?),
            None => None,
        };
        if let Some(rotation) = self.rotation.clone() {
            if rotation.shifts_archives() {
                // keep 调小或目录中已有超范围归档时，先清理阻塞移位目标的旧文件；
                // 否则有限的 keep 窗口会撞上已存在的 `.keep+1` 并永久退避.
                let archives = rotation.archives(&self.path);
                let stale = rotation.stale(&self.path, &archives);
                self.cleanup_stale_archives(stale);
            }
        }
        let steps = match self.rotation.as_ref() {
            Some(rotation) => rotation.archive_steps(&self.path),
            None => return Ok(()),
        };
        // 时间命名的目标可能已被另一个进程轮转并压缩：明文目标不存在，
        // 但同名的 `.gz/.zst/.lz4` 已存在. 此时不能再把当前活动文件改名成
        // 旧的明文名（会与压缩归档重复且内容跨间隔），应推进时间表.
        if self.rotation.as_ref().is_some_and(Rotation::time_named) {
            for (source, target) in steps.iter() {
                if source.exists() && !target.exists() && compressed_archive_exists(target) {
                    if let Some(rotation) = self.rotation.as_mut() {
                        rotation.advance(now_secs());
                    }
                    self.rotation_retry_at = None;
                    self.warn(format!(
                        "time archive already exists in compressed form (another writer completed this rotation); advancing the schedule: {}",
                        target.display()
                    ));
                    return Ok(());
                }
            }
        }
        // 先整体预检，再执行 rename：否则多步移动中途遇到“目标已存在”会留下编号空洞，
        // 下一次轮转还可能把已经移动过的归档再移一次.
        // 预检必须按执行顺序模拟：
        // `.1 -> .2` 的 `.2` 可能正是前一步 `.2 -> .3` 的来源，不能在“当前磁盘”
        // 上直接判冲突.
        let mut occupied: std::collections::HashSet<PathBuf> = steps
            .iter()
            .filter(|(source, _)| source.exists())
            .map(|(source, _)| source.clone())
            .collect();
        let mut conflict = None;
        for (source, target) in steps.iter() {
            if !occupied.contains(source) {
                continue;
            }
            if occupied.contains(target) {
                conflict = Some(target.clone());
                break;
            }
            occupied.remove(source);
            occupied.insert(target.clone());
        }
        if let Some(target) = conflict {
            // 时间命名下目标已存在，说明另一个进程已经完成了同一间隔的轮转
            // （例如两边同时越过边界，对方先 rename）。此时不能退避重试：
            // 时间表必须前进到下一间隔，否则本进程会永远卡在这个已存在的目标上.
            if self.rotation.as_ref().is_some_and(Rotation::time_named) {
                if let Some(rotation) = self.rotation.as_mut() {
                    rotation.advance(now_secs());
                }
                self.rotation_retry_at = None;
                self.warn(format!(
                    "time archive already exists (another writer completed this rotation); advancing the schedule: {}",
                    target.display()
                ));
                return Ok(());
            }
            self.backoff_rotation();
            self.warn(format!(
                "rotation target already exists; skipping rotation and continuing with the current file: {}",
                target.display()
            ));
            return Ok(());
        }

        // 移位前锁住本轮所有将被改名的归档.另一个进程的压缩线程会一直持有源归档
        // 的排他锁；探测失败就整体退避，不能把对方正在压缩的 `.1` 改名——
        // 否则对方压缩完成后按旧路径删除源文件，会删掉我们刚生成的新 `.1`.
        // 锁在函数返回时统一释放，覆盖整个 rename 序列.
        let mut archive_locks: Vec<SharedFileLock> = Vec::with_capacity(steps.len());
        let mut busy: Option<(PathBuf, io::Error)> = None;
        for (source, _) in steps.iter() {
            if source == &self.path || !source.exists() {
                continue;
            }
            match SharedFileLock::open_existing(source) {
                Ok(lock) => match lock.try_acquire() {
                    Ok(true) => archive_locks.push(lock),
                    Ok(false) => {
                        busy = Some((
                            source.clone(),
                            io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "archive is locked by another process",
                            ),
                        ));
                        break;
                    }
                    Err(error) => {
                        busy = Some((source.clone(), error));
                        break;
                    }
                },
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    busy = Some((source.clone(), error));
                    break;
                }
            }
        }
        if let Some((source, error)) = busy {
            self.backoff_rotation();
            self.warn(format!(
                "archive cannot be shifted while another process compresses it; skipping rotation and continuing with the current file: {} - {error}",
                source.display()
            ));
            return Ok(());
        }

        // 先关闭（flush）当前文件；
        // 失败说明缓冲里的数据没有可靠落盘，此时 rename 会把
        // “半写”的文件变成归档.
        // 当前批按写失败上报，但 sink 本身保持可用.
        if let Err(error) = self.close_stream() {
            self.backoff_rotation();
            self.warn(format!(
                "flush before rotation failed (batch counted as a write error; continuing with the current file): {} - {error}",
                self.path.display()
            ));
            self.open()?;
            return Err(error);
        }

        // 预检只用于快速收敛；真正发布必须使用 no-replace 原语，堵住
        // check-then-rename 竞态，也避免 Windows std::rename 静默替换目标.
        for (source, target) in steps.iter() {
            if !source.exists() {
                continue;
            }
            if target.exists() {
                self.skip_existing_rotation_target(target, now_secs())?;
                return Ok(());
            }
            match crate::compress::rename_noreplace(source, target) {
                Ok(true) => {}
                Ok(false) => {
                    self.skip_existing_rotation_target(target, now_secs())?;
                    return Ok(());
                }
                Err(error) => {
                    self.backoff_rotation();
                    self.warn(format!(
                        "rotation rename failed; skipping rotation and continuing with the current file: {} -> {} - {error}",
                        source.display(),
                        target.display()
                    ));
                    self.open()?;
                    return Ok(());
                }
            }
        }
        // 移位完成后不再需要源归档锁；保留它们会让同一进程清理新命名时误判为忙碌，
        // 导致 keep 永久失效.
        drop(archive_locks);

        let new_archive = steps.last().map(|(_, target)| target.clone());
        if let (Some(_), Some(archive)) = (self.compression, new_archive) {
            if archive.exists() {
                self.start_compression(archive);
            }
        }
        self.cleanup_temps();
        if let Some(rotation) = self.rotation.as_mut() {
            let archives = rotation.archives(&self.path);
            let stale = rotation.stale(&self.path, &archives);
            rotation.advance(now_secs());
            self.rollover_count = self.rollover_count.saturating_add(1);
            self.health
                .rollover_count
                .store(self.rollover_count, Ordering::Relaxed);
            self.cleanup_stale_archives(stale);
        }
        self.rotation_retry_at = None;
        if let Err(error) = self.open() {
            self.backoff_rotation();
            return Err(error);
        }
        Ok(())
    }

    /// 删除超出保留窗口的归档；活跃压缩或锁竞争时保留到下一轮.
    ///
    /// 参数：`stale` 是本轮命名空间扫描得到的过期归档.
    /// 返回：无；单个删除失败只告警，不阻断轮转.
    fn cleanup_stale_archives(&mut self, stale: Vec<PathBuf>) {
        for path in stale {
            // 正在压缩的归档不能删：Linux 上压缩线程还能读到已打开的文件，但最后
            // remove/rename 会失败并留下孤儿归档；Windows 上删除打开中的文件会失败.
            if self
                .compression_sources
                .iter()
                .any(|source| source == &path)
            {
                continue;
            }
            // 与压缩/移位使用同一协议：拿不到归档锁说明另一个进程正在压缩
            // 或准备移位这个归档，本轮保留，下一轮再清理.
            let lock = match SharedFileLock::open_existing(&path) {
                Ok(lock) => lock,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    self.warn(format!(
                        "cannot lock an old archive for cleanup (skipped): {} - {error}",
                        path.display()
                    ));
                    continue;
                }
            };
            match lock.try_acquire() {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    self.warn(format!(
                        "cannot lock an old archive for cleanup (skipped): {} - {error}",
                        path.display()
                    ));
                    continue;
                }
            }
            let removed = fs::remove_file(&path);
            drop(lock);
            if let Err(error) = removed {
                if error.kind() != std::io::ErrorKind::NotFound {
                    self.warn(format!(
                        "failed to remove archive (skipped): {} - {error}",
                        path.display()
                    ));
                }
            }
        }
    }

    /// 轮转失败后进入退避窗口：期间继续写当前文件，不做任何 rename.
    fn backoff_rotation(&mut self) {
        self.rollover_errors = self.rollover_errors.saturating_add(1);
        self.health
            .rollover_errors
            .store(self.rollover_errors, Ordering::Relaxed);
        self.rotation_retry_at = Some(Instant::now() + ROTATION_RETRY_INTERVAL);
    }

    /// 临时文件是否仍被压缩任务租约锁定.
    ///
    /// 参数：`path` 是候选临时文件.
    /// 返回：无法证明空闲时为 `true`，清理必须跳过.
    /// 原因：年龄只能证明文件旧，不能证明压缩线程已退出；租约try-lock 才是活跃判据.
    fn temp_is_leased(path: &Path) -> bool {
        #[cfg(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        ))]
        {
            let Ok(lock) = SharedFileLock::open_existing(path) else {
                return true;
            };
            match lock.try_acquire() {
                Ok(true) => {
                    lock.release();
                    false
                }
                Ok(false) => true,
                Err(_) => true,
            }
        }
        #[cfg(not(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        )))]
        {
            let _ = path;
            false
        }
    }

    /// 清理进程被 kill 后残留的压缩临时文件与待删归档.
    ///
    /// 只删除超过 1 小时且没有活跃租约的 `.tmp` / `.purging`，避免误删仍在写的
    /// 压缩线程；目录扫描本身按 `TEMP_CLEANUP_INTERVAL` 节流.
    fn cleanup_temps(&mut self) {
        if self
            .last_temp_cleanup
            .is_some_and(|last| last.elapsed() < TEMP_CLEANUP_INTERVAL)
        {
            return;
        }
        let directory = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let Some(base) = self.path.file_name().and_then(|name| name.to_str()) else {
            return;
        };
        self.last_temp_cleanup = Some(Instant::now());
        let prefix = format!("{base}.");
        let purge_prefix = format!(".{base}.");
        let now = SystemTime::now();
        let Ok(entries) = fs::read_dir(directory) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let is_temp = cfg!(any(
                feature = "compression-gzip",
                feature = "compression-zstd",
                feature = "compression-lz4"
            )) && name.starts_with(&prefix)
                && name.ends_with(".tmp");
            // 压缩完成后改名待删的源归档；只清理本活动文件命名空间下的残留，
            // 不能删除同目录另一个 logger 的 `.purging` 文件.
            let is_purge = name.starts_with(&purge_prefix) && name.ends_with(".purging");
            if !(is_temp || is_purge) || !path.is_file() {
                continue;
            }
            let stale = fs::metadata(&path)
                .ok()
                .and_then(|metadata| metadata.modified().ok())
                .and_then(|modified| now.duration_since(modified).ok())
                .map(|age| age.as_secs() >= 3600)
                .unwrap_or(false);
            if stale && !(is_temp && Self::temp_is_leased(&path)) {
                if let Err(error) = fs::remove_file(&path) {
                    self.warn(format!(
                        "failed to remove compression temp file (skipped): {} - {error}",
                        path.display()
                    ));
                }
            }
        }
    }

    /// 取走累积的压缩/轮转告警.
    ///
    /// 返回值：最多 `MAX_WARNINGS` 条；
    /// 超出部分合并成一条省略说明.
    pub fn take_warnings(&mut self) -> Vec<String> {
        let mut warnings = std::mem::take(&mut self.warnings);
        if self.warnings_dropped > 0 {
            warnings.push(format!(
                "{} more warnings omitted after the {MAX_WARNINGS} limit",
                self.warnings_dropped
            ));
            self.warnings_dropped = 0;
        }
        warnings
    }

    /// 返回活动文件已写字节数；
    /// 打开前为 0，打开后按实际文件大小初始化.
    pub fn current_size(&self) -> u64 {
        self.size.saturating_add(self.scratch.len() as u64)
    }

    /// 返回当前实际使用的写入后端标签.
    ///
    /// 未打开时返回 `"unopened"`；`Auto` 的降级结果也只有打开后才能知道，
    /// 健康快照因此报告真实后端而不是配置值.
    pub fn io_backend_label(&self) -> &'static str {
        match self.writer.as_ref() {
            None => "unopened",
            Some(WriterBackend::Buffered(_)) => "buffered",
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Some(WriterBackend::Uring(_)) => "io_uring",
            #[cfg(windows)]
            Some(WriterBackend::Iocp(_)) => "iocp",
        }
    }

    /// fork 子进程：把继承描述符重定向到 `/dev/null`，而不是 flush.
    /// 这样父进程未落盘的缓冲不会被重复写入.Windows 无 fork，不提供该实现.
    #[cfg(unix)]
    pub fn discard_after_fork(&mut self) {
        // 父进程尚未落盘的字节只属于父进程；子进程若保留，会在重新打开后
        // 把同一批数据再写一遍.
        self.scratch.clear();
        // fork 子进程里压缩线程不存在；
        // 直接丢弃 JoinHandle，不能 join 一个永远不会结束的线程.
        self.compression_jobs.clear();
        self.compression_sources.clear();
        // 协调锁句柄与父进程共享同一个 open file description：复用它在父子之间
        // 不会互斥，子进程 unlock 还会连带释放父进程的锁.
        // 丢弃引用，下一次写入按路径重新打开自己的锁文件（关闭子进程自己的 fd
        // 不会释放父进程仍持有的内核锁）.
        self.coordination = None;
        self.archive_namespace = None;
        use std::os::unix::io::AsRawFd;
        let Some(writer) = self.writer.take() else {
            return;
        };
        if writer.is_uring() {
            // 子进程触碰继承的 io_uring ring 会消费父进程的 CQE；
            // 泄漏整个后端，交给子进程退出时回收.
            std::mem::forget(writer);
            return;
        }
        let raw_fd = writer.raw_fd();
        match OpenOptions::new().write(true).open("/dev/null") {
            Ok(null) => {
                let null_fd = null.as_raw_fd();
                let redirected = if null_fd != raw_fd {
                    // SAFETY：两个 fd 都在调用期间有效；
                    // dup2 把 raw_fd 重定向到
                    // /dev/null，成功时返回新 fd，失败返回 -1，不涉及 Rust 内存.
                    unsafe { libc::dup2(null_fd, raw_fd) >= 0 }
                } else {
                    std::mem::forget(null);
                    true
                };
                if redirected {
                    // fd 已重定向到 /dev/null；
                    // drop 时会关闭重定向后的描述符.
                    drop(writer);
                } else {
                    // dup2 失败时 flush 会把父进程缓冲重复写入真实文件，因此改为泄漏句柄.
                    std::mem::forget(writer);
                }
            }
            Err(_) => {
                // 重定向失败时宁可泄漏句柄，也不能 flush 到父进程文件而重复写数据.
                std::mem::forget(writer);
            }
        }
    }

    /// Windows 无 fork，保持接口一致：只丢弃继承的压缩任务记录.
    #[cfg(not(unix))]
    pub fn discard_after_fork(&mut self) {
        // Windows 没有 fork，正常不会走到这里；
        // 仍保持字段状态一致.
        self.compression_jobs.clear();
        self.compression_sources.clear();
    }
}

/// 当前 Unix 秒（浮点），用于轮转时间判断.
///
/// 返回值：自 epoch 起的秒数；
/// 时钟早于 epoch 时返回 0.
/// 目标归档是否已经以压缩形式存在.
///
/// 参数：`target` 是时间轮转的明文归档目标.
/// 返回值：同名的 `.gz/.zst/.lz4` 任一存在时为 `true`.
/// 原因：另一个进程完成轮转并压缩后，明文目标会消失；
/// 只检查明文存在性会把“对方已完成”误判成“可以改名”.
fn compressed_archive_exists(target: &Path) -> bool {
    [".gz", ".zst", ".lz4"].iter().any(|suffix| {
        let mut candidate = target.as_os_str().to_os_string();
        candidate.push(suffix);
        Path::new(&candidate).is_file()
    })
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

impl Drop for FileSinkInner {
    /// 用户忘记显式 close 时仍要把 BufWriter 刷到内核并等待压缩线程.
    ///
    /// `close_checked` 本身幂等：runtime 正常关停后 writer/任务已为空，这里只做空操作.
    fn drop(&mut self) {
        let _ = self.close_checked();
    }
}

/// 校验用户可直接字面量构造的 `SizeRotation`（`TimeRotation` 有私有字段，
/// 只能经 `new` 构造并已校验）.
///
/// `max_bytes=0` 会让第一条之后的每条记录都触发轮转；
/// 配合 `keep` 会在几秒内删光历史，
/// 是很容易写出的生产事故配置，必须在构造 sink 时拒绝.
fn validate_rotation(rotation: Option<&Rotation>) -> Result<(), String> {
    fn size(value: &crate::rotation::SizeRotation) -> Result<(), String> {
        if value.max_bytes == 0 {
            return Err("max_bytes must be > 0".to_string());
        }
        if value.keep == 0 {
            return Err("keep must be > 0".to_string());
        }
        Ok(())
    }
    match rotation {
        None | Some(Rotation::Time(_)) => Ok(()),
        Some(Rotation::Size(value)) => size(value),
        Some(Rotation::Composite { size: value, .. }) => {
            if let Some(value) = value {
                size(value)?;
            }
            Ok(())
        }
    }
}

/// 获取内部互斥锁；
/// 锁中毒时继续使用内部值.
///
/// 原因：锁只保护 `FileSinkInner` 的状态；
/// 持锁线程 panic 后状态可能仍可安全使用，
/// 直接失败会让一次 panic 演变成整个 sink 永久不可用.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 文件 I/O 后端.
///
/// - `Auto`：Linux 且启用 `io-uring` feature 时尝试 io_uring，失败自动回退 buffered；
///   其他平台等同 buffered.
/// - `Buffered`：`BufWriter<File>`，跨平台默认路径.
/// - `Uring`：强制 io_uring；平台/内核不支持时配置或打开阶段报错.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoBackend {
    /// 自动选择.
    #[default]
    Auto,
    /// 标准 buffered 写入.
    Buffered,
    /// Linux io_uring.
    Uring,
}

impl IoBackend {
    /// 解析 Python/配置字符串：`auto` / `buffered` / `uring`.
    pub fn from_label(label: &str) -> Option<Self> {
        match label.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "buffered" | "buf" => Some(Self::Buffered),
            "uring" | "io_uring" | "io-uring" => Some(Self::Uring),
            _ => None,
        }
    }

    /// 当前构建是否支持 io_uring.
    pub const fn uring_supported() -> bool {
        cfg!(all(target_os = "linux", feature = "io-uring"))
    }
}

/// 保证 buffered 后端拿到的句柄带 `O_APPEND`.
///
/// 参数：`file` 是即将交给 `BufWriter` 的日志句柄.
/// 错误：读取或设置 open file description 标志失败.
/// 原因：io_uring 初始化会清除共享描述符的 `O_APPEND`，任何后续回退都必须
/// 恢复追加语义；设置失败时宁可报错，也不能让 `BufWriter` 从位置 0 覆盖记录.
#[cfg(unix)]
fn ensure_append(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY：fd 在调用期间有效；fcntl 只读取/设置标志，不涉及 Rust 内存.
    unsafe {
        let fd = file.as_raw_fd();
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if flags & libc::O_APPEND == 0 && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_APPEND) < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// 当前活动文件的写后端.
///
/// 轮转/关闭只需要 `write_all`/`flush`/`sync_data`/`raw_fd` 四个能力；
/// io_uring 与 buffered 在这里统一，避免在 `FileSinkInner` 里到处 cfg.
enum WriterBackend {
    /// `BufWriter<File>`.
    Buffered(BufWriter<File>),
    /// Linux io_uring.
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    Uring(Box<crate::uring::UringWriter>),
    /// Windows Overlapped I/O + IOCP.
    #[cfg(windows)]
    Iocp(Box<crate::iocp::IocpWriter>),
}

/// 把异步批次完成字节数限制在本次实际提交范围内.
///
/// 参数：`submitted` 是本次 `write_prefix` 提交的字节数；`persisted` 是排空后确认的字节数.
/// 返回：可安全从当前缓冲移除的字节数.
/// 原因：旧批次恢复失败后立即重试可能成功，但完成计数属于旧批次；
/// 本次未提交任何字节时不能拿旧计数删除新缓冲.
fn completed_after_write(submitted: usize, persisted: usize) -> usize {
    if submitted == 0 {
        0
    } else {
        persisted.min(submitted)
    }
}

impl WriterBackend {
    /// io_uring 的 ring 与 fd 由 fork 子进程共同继承；子进程 drop 会消费父进程 CQE，
    /// 因此 fork 后必须直接泄漏这个后端，不能走普通 Drop.
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    fn is_uring(&self) -> bool {
        matches!(self, Self::Uring(_))
    }

    #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
    #[allow(dead_code)]
    fn is_uring(&self) -> bool {
        false
    }

    /// 当前打开句柄的文件身份；用于检测路径是否已被别的进程轮转替换.
    fn identity(&self) -> Option<FileIdentity> {
        match self {
            Self::Buffered(writer) => handle_identity(writer.get_ref()),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => handle_identity(writer.file()),
            #[cfg(windows)]
            Self::Iocp(writer) => handle_identity(writer.file()),
        }
    }

    /// 把后端缓存的 offset/size 与磁盘长度对齐.
    ///
    /// 参数：`len` 是路径当前长度；`recorded` 是 sink 记账长度；
    /// `pending` 是尚未交给后端的可重放字节数.
    /// 原因：Buffered 后端用 `O_APPEND`，内核负责定位，但仍要更新轮转记账；
    /// 原生后端按显式 offset 写入，必须把 offset 拉到真实 EOF.
    fn sync_size(&mut self, len: u64, recorded: &mut u64, pending: u64) -> io::Result<()> {
        match self {
            Self::Buffered(_) => {
                *recorded = len.saturating_add(pending);
                Ok(())
            }
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => {
                *recorded = len.saturating_add(pending);
                writer.set_offset(len)
            }
            #[cfg(windows)]
            Self::Iocp(writer) => {
                *recorded = len.saturating_add(pending);
                writer.set_offset(len)
            }
        }
    }

    /// 异步后端在释放协调锁之前必须排空在途写.
    fn needs_drain(&self) -> bool {
        match self {
            Self::Buffered(_) => false,
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(_) => true,
            #[cfg(windows)]
            Self::Iocp(_) => true,
        }
    }

    /// 写入缓冲区，返回后端已确认写出或提交的字节数和首个错误.
    fn write_prefix(&mut self, buffer: &[u8]) -> (usize, Option<io::Error>) {
        match self {
            // 直接写 File，确保用户态待写数据只存在于可重放的 scratch 中.
            Self::Buffered(writer) => {
                let mut written = 0usize;
                while written < buffer.len() {
                    match writer.get_mut().write(&buffer[written..]) {
                        Ok(0) => {
                            return (
                                written,
                                Some(io::Error::new(
                                    io::ErrorKind::WriteZero,
                                    "log file write returned zero",
                                )),
                            );
                        }
                        Ok(count) => written += count,
                        Err(error) => return (written, Some(error)),
                    }
                }
                (written, None)
            }
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => writer.write_prefix(buffer),
            #[cfg(windows)]
            Self::Iocp(writer) => writer.write_prefix(buffer),
        }
    }

    /// 写入轮转临时缓冲，并返回实际完成的字节数.
    /// 异步后端必须在该边界排空，才能把短写字节数反馈给缓冲账本.
    fn write_buffer_prefix(&mut self, buffer: &[u8]) -> (usize, Option<io::Error>) {
        if !self.needs_drain() {
            return self.write_prefix(buffer);
        }
        let (submitted, write_error) = self.write_prefix(buffer);
        let (persisted, flush_error) = self.flush_prefix();
        (
            completed_after_write(submitted, persisted),
            write_error.or(flush_error),
        )
    }

    /// 排空异步后端并返回当前批次实际完成的字节数.
    fn flush_prefix(&mut self) -> (usize, Option<io::Error>) {
        match self {
            Self::Buffered(_) => (0, None),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => writer.flush_prefix(),
            #[cfg(windows)]
            Self::Iocp(writer) => writer.flush_prefix(),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Buffered(writer) => writer.flush(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => writer.flush(),
            #[cfg(windows)]
            Self::Iocp(writer) => writer.flush(),
        }
    }

    fn sync_data(&mut self) -> io::Result<()> {
        match self {
            Self::Buffered(writer) => writer.get_ref().sync_data(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => writer.sync_data(),
            #[cfg(windows)]
            Self::Iocp(writer) => writer.sync_data(),
        }
    }

    #[cfg(unix)]
    fn raw_fd(&self) -> std::os::fd::RawFd {
        match self {
            Self::Buffered(writer) => {
                use std::os::fd::AsRawFd;
                writer.get_ref().as_raw_fd()
            }
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(writer) => writer.raw_fd(),
        }
    }
}

/// 文件身份：同一底层文件的不同路径写法（junction、符号链接、大小写差异）
/// 解析后应得到相同值.拿不到时返回 `None`，调用方退化为只比较长度.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    volume: u64,
    index: u64,
}

/// 从已打开句柄提取文件身份.
///
/// Unix 使用 `dev + ino`；Windows 用 `GetFileInformationByHandle` 读取
/// 卷序列号与文件索引（Rust 的 Windows `MetadataExt` 对应方法仍不稳定）.
#[cfg(unix)]
fn handle_identity(file: &File) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata().ok()?;
    Some(FileIdentity {
        volume: metadata.dev(),
        index: metadata.ino(),
    })
}

/// 从已打开句柄提取文件身份（Windows）.
#[cfg(windows)]
fn handle_identity(file: &File) -> Option<FileIdentity> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{FALSE, HANDLE};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    };
    // SAFETY：BY_HANDLE_FILE_INFORMATION 是 POD，句柄来自仍存活的 File.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY：句柄有效；输出指针指向栈上结构.
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) };
    if ok == FALSE {
        return None;
    }
    Some(FileIdentity {
        volume: u64::from(info.dwVolumeSerialNumber),
        index: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    })
}

/// 从路径元数据提取文件身份（Unix 直接取 dev/ino，无需额外打开）.
#[cfg(unix)]
fn path_identity(metadata: &fs::Metadata, _path: &Path) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    Some(FileIdentity {
        volume: metadata.dev(),
        index: metadata.ino(),
    })
}

/// Windows：一次只读属性句柄同时取文件长度与身份.
///
/// 返回值：`(长度, 文件身份)`；身份查询失败时身份为 `None`，调用方退化为按长度同步.
/// 错误：打开失败（不存在、权限、共享冲突）.
/// 原因：`fs::metadata` 在 Windows 上内部也 `CreateFile`，但不能暴露 file index；
/// 若再用 `path_identity` 打开一次，每个写入批次会多一次句柄创建.
/// 这里把两次合并成一次 `CreateFileW(FILE_READ_ATTRIBUTES)`，同时避开
/// “只写 ACL 拒绝读句柄”导致的身份查询失败.
#[cfg(windows)]
fn path_snapshot(path: &Path) -> io::Result<(u64, Option<FileIdentity>)> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{CloseHandle, FALSE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_NORMAL,
        FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    };
    /// 只申请读取属性，不申请读写数据.
    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY：wide 以 NUL 结尾且在调用期间有效；不传安全描述符/模板句柄.
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY：BY_HANDLE_FILE_INFORMATION 是 POD，句柄来自仍存活的 CreateFileW.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY：句柄有效；输出指针指向栈上结构.
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    // SAFETY：句柄由本函数拥有且只关闭一次.
    unsafe {
        CloseHandle(handle);
    }
    if ok == FALSE {
        // 句柄有效但查询失败：长度同样不可信，按错误上报让调用方重开文件.
        return Err(io::Error::last_os_error());
    }
    let len = (u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow);
    Ok((
        len,
        Some(FileIdentity {
            volume: u64::from(info.dwVolumeSerialNumber),
            index: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
        }),
    ))
}

/// 其他平台没有通用文件身份 API.
#[cfg(not(any(unix, windows)))]
fn handle_identity(_file: &File) -> Option<FileIdentity> {
    None
}

/// 其他平台没有通用文件身份 API.
#[cfg(not(any(unix, windows)))]
fn path_identity(_metadata: &fs::Metadata, _path: &Path) -> Option<FileIdentity> {
    None
}

/// 由活动日志路径推导旁路锁文件路径；`suffix` 区分不同用途的锁.
///
/// 只解析父目录（目录别名/junction/符号链接目录会得到同一把锁），叶文件名
/// 保持配置原样. 不能 canonicalize 叶文件本身：Windows 的
/// `canonicalize` 走 `GetFinalPathNameByHandle`，返回的是句柄**此刻**的文件名；
/// 若另一进程恰在首次打开期间把 `app.log` 轮转成 `app.log.1`，本进程会推导出
/// `.app.log.1.wlock`，从此与所有其他进程使用不同的锁，写入/轮转不再互斥.
/// 锁文件名为 `.<name><suffix>`：
/// 点前缀让 Unix 工具默认不列出，Windows 侧另加隐藏属性；它与单实例锁
/// `<file>.lock` 区分：前者按批次短暂持有，后者按进程长期持有.
///
/// 注意：升级前后锁文件名不同，旧版本的 `<name>.wlock` 不会被复用；
/// 不要同时运行新旧版本写同一个文件.
fn lock_sidecar_path(path: &Path, suffix: &str) -> io::Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = fs::canonicalize(parent)?;
    let Some(name) = path.file_name() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "log path has no file name",
        ));
    };
    let mut lock_name = std::ffi::OsString::from(".");
    lock_name.push(name);
    lock_name.push(suffix);
    Ok(parent.join(lock_name))
}

/// 写入批次的跨进程协调锁路径（`.wlock`）.
fn coordination_path(path: &Path) -> io::Result<PathBuf> {
    lock_sidecar_path(path, ".wlock")
}

/// 归档命名空间锁路径（`.alock`）.
///
/// 它与 `.wlock` 是两把独立的锁：`.wlock` 串行化“写入批次 + 轮转”，
/// `.alock` 只串行化归档命名空间的变更（轮转的扫描/移位 与 压缩的提交）.
/// 分开的原因：轮转在持 `.wlock` 时可能需要等待（join）本进程的压缩任务，
/// 若压缩提交也要 `.wlock`，二者会互等.
fn archive_namespace_path(path: &Path) -> io::Result<PathBuf> {
    lock_sidecar_path(path, ".alock")
}

/// 把源归档改名为同目录下的唯一隐藏名，供放锁后安全删除.
///
/// 返回值：改好的临时路径.
/// 错误：rename 失败，或目标名冲突重试耗尽.
/// 原因：压缩线程持有源归档的跨进程锁，不能按原路径直接删除——Windows 的字节范围
/// 锁会拒绝 `DeleteFile`；放锁后原路径又可能已被另一个进程的新归档占用.
/// 先在锁内原子改名，源归档立即离开轮转命名空间，再放锁按唯一路径删除.
pub(crate) fn rename_to_purge(path: &Path) -> io::Result<PathBuf> {
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let base = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    for attempt in 0..8u32 {
        let candidate = directory.join(format!(
            ".{base}.{}.{stamp}.{attempt}.purging",
            std::process::id()
        ));
        match fs::rename(path, &candidate) {
            Ok(()) => return Ok(candidate),
            // 同名残留：换一个序号继续，不能覆盖别人正在用的路径.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a purge name for the archive",
    ))
}

/// 文件 sink 配置.
///
/// 默认值面向库使用者：不轮转、UTF-8、每批 flush、64 KiB 缓冲.
/// 高吞吐服务通常关掉
/// `flush_each`、增大 `buffer_size`，并用显式 `flush()`/`close()` 做业务屏障.
#[derive(Clone, Debug)]
pub struct FileSinkOptions {
    /// 轮转策略；
    /// `None` 表示单文件一直追加.
    pub rotation: Option<Rotation>,
    /// 直接调用 `write_at` 时的最小级别（包含）.
    pub min_level: Option<i32>,
    /// 直接调用 `write_at` 时的最大级别（不包含）.
    pub max_level: Option<i32>,
    /// 每个 writer 批次结束是否 flush，默认 true.
    pub flush_each: bool,
    /// `BufWriter` 容量，默认 64 KiB.
    pub buffer_size: usize,
    /// 显式 `flush()`/`close()` 时是否 fsync，默认 false.
    /// 写批次不 fsync；
    /// 开启后
    /// flush 返回即代表数据已到磁盘，代价是等待存储设备.
    pub sync_on_flush: bool,
    /// 是否允许活动日志路径跟随符号链接，默认 false.
    /// 关闭时 Unix 使用 `O_NOFOLLOW`，防止日志目录中的预置 symlink 重定向写入.
    pub follow_symlinks: bool,
    /// 每个 writer 批次 flush 后是否立即 fsync，默认 false.
    /// 开启后每批等待存储设备，适合审计而不是高吞吐.
    pub sync_each_batch: bool,
    /// 轮转归档的压缩算法；
    /// 压缩成功后删除明文归档.
    pub compression: Option<Compression>,
    /// 文件 I/O 后端；
    /// Linux + `io-uring` feature 下 `Auto` 优先 io_uring，失败回退 buffered.
    pub io_backend: IoBackend,
    /// 行尾；
    /// 默认 Windows `\r\n`，其他平台 `\n`.
    pub line_break: Option<String>,
}

impl Default for FileSinkOptions {
    fn default() -> Self {
        Self {
            rotation: None,
            min_level: None,
            max_level: None,
            flush_each: true,
            buffer_size: 64 * 1024,
            sync_on_flush: false,
            follow_symlinks: false,
            sync_each_batch: false,
            compression: None,
            io_backend: IoBackend::Auto,
            line_break: None,
        }
    }
}

/// 线程安全的文件落点句柄.
///
/// 多个线程可以直接调用；
/// 每次调用由内部 `Mutex` 串行.
/// 跨线程顺序不保证；
/// 需要确定性
/// 顺序时使用 runtime 的单 writer.`Clone` 共享同一文件句柄与轮转状态.
#[derive(Clone)]
pub struct FileSink {
    inner: Arc<Mutex<FileSinkInner>>,
    health: Arc<FileSinkHealthState>,
}

impl FileSink {
    /// 用选项创建线程安全的文件 sink.
    ///
    /// 参数：`path` 是活动日志路径；
    /// `options` 汇总轮转、级别、压缩和安全设置.
    /// 返回值：可跨线程克隆共享的 sink.
    /// 错误：路径参数非法，或压缩算法在当前构建中未启用.
    pub fn new(path: impl Into<PathBuf>, options: FileSinkOptions) -> Result<Self, String> {
        let line_break = options
            .line_break
            .unwrap_or_else(|| LINE_BREAK.to_string())
            .into_bytes();
        let mut inner = FileSinkInner::with_sync(
            path.into(),
            options.rotation,
            options.min_level,
            options.max_level,
            options.flush_each,
            options.buffer_size,
            options.compression,
            options.sync_on_flush,
            options.follow_symlinks,
            line_break,
        )?;
        inner.sync_each_batch = options.sync_each_batch;
        inner
            .set_io_backend(options.io_backend)
            .map_err(|error| format!("invalid io_backend: {error}"))?;
        let health = Arc::clone(&inner.health);
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            health,
        })
    }

    /// 返回构造时固定的绝对活动日志路径.
    pub fn path(&self) -> PathBuf {
        lock(&self.inner).path.clone()
    }

    /// 判断数值级别是否会被该 sink 接收.
    pub fn matches(&self, level: i32) -> bool {
        lock(&self.inner).matches(level)
    }

    /// 追加一条记录，不做级别过滤.
    pub fn write(&self, text: &str) -> io::Result<()> {
        lock(&self.inner).write(text)
    }

    /// 追加一条记录；
    /// 级别不在 `[min_level, max_level)` 时直接忽略.
    pub fn write_at(&self, level: i32, text: &str) -> io::Result<()> {
        let mut inner = lock(&self.inner);
        if !inner.matches(level) {
            return Ok(());
        }
        inner.write(text)
    }

    /// 批量追加，不做级别过滤.
    pub fn write_many(&self, texts: &[&str]) -> io::Result<()> {
        lock(&self.inner).write_many(texts)
    }

    /// 批量追加；
    /// 级别不在配置区间时直接忽略.
    pub fn write_many_at(&self, level: i32, texts: &[&str]) -> io::Result<()> {
        let mut inner = lock(&self.inner);
        if !inner.matches(level) {
            return Ok(());
        }
        inner.write_many(texts)
    }

    /// 刷新文件缓冲，并等待在途归档压缩结束.
    pub fn flush(&self) -> io::Result<()> {
        lock(&self.inner).flush()
    }

    /// 取走压缩/轮转告警；
    /// 由调用方决定如何展示或上报.
    pub fn take_warnings(&self) -> Vec<String> {
        lock(&self.inner).take_warnings()
    }

    /// flush、关闭文件句柄并 join 所有压缩线程；
    /// 返回最终 flush 的错误.
    pub fn close_checked(&self) -> io::Result<()> {
        lock(&self.inner).close_checked()
    }

    /// flush、关闭文件句柄并 join 所有压缩线程.
    pub fn close(&self) {
        lock(&self.inner).close()
    }

    /// 返回活动文件当前字节数，不获取 writer 锁.
    pub fn current_size(&self) -> u64 {
        self.health.size.load(Ordering::Relaxed)
    }

    /// 返回实际使用的写入后端标签，不获取 writer 锁.
    pub fn io_backend_label(&self) -> &'static str {
        let labels = ["unopened", "buffered", "io_uring", "iocp"];
        let index = self.health.io_backend.load(Ordering::Acquire) as usize;
        labels[index.min(labels.len() - 1)]
    }

    /// 返回成功轮转次数，供健康检查.
    pub fn rollover_count(&self) -> u64 {
        self.health.rollover_count.load(Ordering::Relaxed)
    }

    /// 轮转失败次数（改名/刷新失败）；
    /// 失败期间日志继续写入当前文件.
    pub fn rollover_errors(&self) -> u64 {
        self.health.rollover_errors.load(Ordering::Relaxed)
    }

    /// 返回一次无锁健康快照.
    pub fn health_snapshot(&self) -> FileSinkHealth {
        let labels = ["unopened", "buffered", "io_uring", "iocp"];
        let index = self.health.io_backend.load(Ordering::Acquire) as usize;
        FileSinkHealth {
            io_backend: labels[index.min(labels.len() - 1)],
            rollover_count: self.health.rollover_count.load(Ordering::Relaxed),
            rollover_errors: self.health.rollover_errors.load(Ordering::Relaxed),
            size: self.health.size.load(Ordering::Relaxed),
        }
    }

    /// fork 子进程专用：把继承的文件描述符重定向到 /dev/null，不 flush 父进程缓冲，
    /// 避免把父进程未落盘的数据重复写入.Unix 有效，Windows 为空操作.
    ///
    /// 使用 try_lock：fork 瞬间可能有其他线程正持有 sink 锁，子进程里这把锁永远不会释放；
    /// 此时跳过资源而不是死锁.
    pub fn discard_after_fork(&self) {
        if let Ok(mut inner) = self.inner.try_lock() {
            inner.discard_after_fork();
        }
    }
}

impl Sink for FileSink {
    /// 文件落点只写 `record.message`，不读取时间戳.
    fn needs_timestamp(&self) -> bool {
        false
    }

    /// 写单条记录；
    /// 转调 `write_batch`，保持同一套轮转/flush 语义.
    ///
    /// 错误：底层文件写入或轮转失败.
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        self.write_batch(&[record])
    }

    /// 批量写记录；
    /// 整批共享一次时钟采样与 flush.
    ///
    /// 参数：`records` 是已按级别过滤的记录切片.
    /// 返回：全部写入成功时为 `Ok(())`.
    /// 错误：文件打开/写入/轮转失败；
    /// 错误由 writer 计入写失败并继续后续批次.
    fn write_batch(&self, records: &[&Record]) -> Result<(), SinkError> {
        let mut inner = lock(&self.inner);
        // FileSinkOptions 的 min/max 是落点自己的过滤条件；
        // runtime 可能通过
        // SinkConfig 再配一份级别区间.
        // 这里必须同时遵守，否则纯 Rust 用户把
        // FileSink 直接包进 SinkConfig::new 时，低级别记录会绕过文件落点配置.
        // 绝大多数配置不设 sink 级区间：runtime 已按 SinkConfig 过滤过，
        // 这里直接写，避免每批分配一个 `Vec<&Record>`.
        if inner.min_level.is_none() && inner.max_level.is_none() {
            return inner.write_records(records).map_err(SinkError::from);
        }
        let selected: Vec<&Record> = records
            .iter()
            .copied()
            .filter(|record| inner.matches(record.level.as_i32()))
            .collect();
        if selected.is_empty() {
            return Ok(());
        }
        inner.write_records(&selected).map_err(SinkError::from)
    }

    /// 连续记录直接写入，避免 runtime 构造引用表.
    fn write_batch_records(&self, records: &[Record]) -> Result<(), SinkError> {
        let mut inner = lock(&self.inner);
        if inner.min_level.is_none() && inner.max_level.is_none() {
            return inner.write_record_slice(records).map_err(SinkError::from);
        }
        let selected: Vec<&Record> = records
            .iter()
            .filter(|record| inner.matches(record.level.as_i32()))
            .collect();
        if selected.is_empty() {
            return Ok(());
        }
        inner.write_records(&selected).map_err(SinkError::from)
    }

    /// 预格式化块直接逐行写入文件，避免默认实现为每一行构造 Record（Arc + 时钟）.
    fn write_preformatted_block(&self, level: Level, block: &str) -> Result<(), SinkError> {
        let mut inner = lock(&self.inner);
        if !inner.matches(level.as_i32()) {
            return Ok(());
        }
        inner.write_texts(block.lines()).map_err(SinkError::from)
    }

    /// 刷新文件缓冲并等待在途压缩；
    /// 错误计入 flush 失败.
    fn flush(&self) -> Result<(), SinkError> {
        FileSink::flush(self).map_err(SinkError::from)
    }

    /// 关停时的最终 flush + close；
    /// 失败必须上报.
    ///
    /// 原因：如果 close 吞掉 flush 错误，`Logger::close` 会在数据没落盘时返回成功，
    /// 监控就无法发现不完整关停.
    fn close(&self) -> Result<(), SinkError> {
        // 关停时的最终 flush 失败必须上报，否则 Logger::close 会在数据没落盘时返回成功.
        FileSink::close_checked(self).map_err(SinkError::from)
    }
}

// Miri 隔离模式不提供宿主文件系统，文件 sink 用例留在普通测试中.
#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;
    use crate::rotation::SizeRotation;

    #[test]
    fn rotation_write_error_does_not_abandon_iterator_tail() {
        let dir = std::env::temp_dir().join(format!(
            "tracing-write-tail-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        fs::create_dir_all(&dir).expect("test operation failed");
        let path = dir.join("app.log");
        let sink = FileSink::new(
            &path,
            FileSinkOptions {
                rotation: Some(Rotation::Size(SizeRotation {
                    max_bytes: 10 * 1024 * 1024,
                    keep: 2,
                })),
                flush_each: true,
                line_break: Some("\n".to_string()),
                ..Default::default()
            },
        )
        .expect("test operation failed");
        lock(&sink.inner).fail_next_write_buffer = true;
        let texts: Vec<String> = (0..4)
            .map(|index| format!("record-{index}-{}", "x".repeat(100 * 1024)))
            .collect();
        let refs: Vec<&str> = texts.iter().map(String::as_str).collect();

        // 第一次缓冲写失败后，旧实现立即返回并丢掉迭代器尾部；
        // 新实现保留错误但继续尝试剩余记录.
        assert!(sink.write_many(&refs).is_err());
        sink.flush().expect("test operation failed");
        let written = fs::read_to_string(&path).expect("test operation failed");
        assert_eq!(written.lines().count(), 4, "iterator tail was abandoned");
        for index in 0..4 {
            assert!(written.contains(&format!("record-{index}-")));
        }
        sink.close();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_retry_does_not_apply_old_completion_to_new_buffer() {
        assert_eq!(completed_after_write(0, 8), 0);
        assert_eq!(completed_after_write(5, 8), 5);
        assert_eq!(completed_after_write(8, 3), 3);
    }

    #[test]
    fn temp_cleanup_only_removes_own_purge_files() {
        let dir = std::env::temp_dir().join(format!("tracing-purge-clean-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let sink = FileSink::new(dir.join("app.log"), FileSinkOptions::default())
            .expect("test operation failed");
        let own = dir.join(".app.log.1.123.0.purging");
        let other = dir.join(".other.log.1.123.0.purging");
        fs::write(&own, b"own").expect("test operation failed");
        fs::write(&other, b"other").expect("test operation failed");
        let old = SystemTime::now() - Duration::from_secs(7200);
        for path in [&own, &other] {
            fs::File::options()
                .write(true)
                .open(path)
                .expect("test operation failed")
                .set_modified(old)
                .expect("test operation failed");
        }
        lock(&sink.inner).cleanup_temps();
        assert!(!own.exists());
        assert!(other.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// 锁文件名必须由**配置的**叶文件名推导，而不是解析后文件的当前名字.
    ///
    /// 回归背景：Windows 的 `fs::canonicalize(叶文件)` 走
    /// `GetFinalPathNameByHandle`，若另一进程恰好在首次打开期间把 `app.log`
    /// 轮转成 `app.log.1`，旧实现会把协调锁推导成 `.app.log.1.wlock`；
    /// 该进程此后与所有其他写者持不同的锁，轮转/追加失去互斥并静默丢归档.
    /// 这里锁定“叶文件名保持配置原样”的规则，防止再次引入叶级解析.
    #[test]
    fn lock_sidecar_names_keep_the_configured_leaf_name() {
        let dir = std::env::temp_dir().join(format!("tracing-lock-name-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let path = dir.join("app.log");
        fs::write(&path, b"line\n").expect("test operation failed");

        let before = coordination_path(&path).expect("test operation failed");
        assert_eq!(
            before.file_name().expect("test operation failed"),
            ".app.log.wlock"
        );
        assert_eq!(
            archive_namespace_path(&path)
                .expect("test operation failed")
                .file_name()
                .expect("test operation failed"),
            ".app.log.alock"
        );

        // 叶文件被“轮转”改名后，锁名仍然是配置里的 `app.log`.
        fs::rename(&path, dir.join("app.log.1")).expect("test operation failed");
        let after = coordination_path(&path).expect("test operation failed");
        assert_eq!(
            after.file_name().expect("test operation failed"),
            ".app.log.wlock"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
