//! 归档压缩.
//!
//! 所有编码器都从源文件流式读到临时文件，峰值内存与归档大小无关：
//! - gzip：每 1 MiB 一个 member，窗口内用 rayon 并行，多 member 仍是合法 gzip；
//! - zstd：单帧，写入 content size；
//! 1 MiB 以上才启用原生多线程
//! - lz4：单帧（Python `lz4.frame.decompress` 只读第一帧）.
//!
//! 写入顺序：临时文件 -> flush -> fsync -> rename -> 删除源文件.rename 前不覆盖已有
//! 目标（Windows 上先删除旧目标），保证失败时至少保留一份可读归档.
//!
//! 压缩由 [`crate::sink::FileSinkInner`] 的后台线程调用；
//! 本模块不启动线程，也不依赖
//! writer 线程以外的状态.
//!
//! codec 由 Cargo feature 控制：`compression-gzip` / `compression-zstd` /
//! `compression-lz4`，或 `compression` 一次启用全部. 默认构建不编译任何 codec；
//! 选择未启用的 codec 会在 FileSink 构造阶段被拒绝. Python wheel 默认启用全部.

// `compress_file` 与 `compress_file_from` 的签名/删除逻辑在任何 codec 组合下都编译，
// 因此 `fs`/`File` 不能跟随 codec feature 一起门控.
use std::fs::{self, File};
use std::io::{self, ErrorKind};
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
use std::io::{BufReader, BufWriter};
#[cfg(feature = "compression-gzip")]
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

/// fork 之后置位：rayon 的全局线程池不会被复制到子进程，
/// 在子进程里调用 `par_iter` 可能永久等待.置位后 gzip 改为顺序压缩.
static AFTER_FORK: AtomicBool = AtomicBool::new(false);

/// 标记当前进程是 fork 出来的子进程；由 Python 侧 atfork 钩子调用.
pub fn note_after_fork() {
    AFTER_FORK.store(true, Ordering::Release);
}

#[cfg(feature = "compression-gzip")]
use flate2::write::GzEncoder;
#[cfg(feature = "compression-gzip")]
use flate2::Compression as GzipLevel;
#[cfg(feature = "compression-gzip")]
use rayon::prelude::*;

/// 流式读写的单块大小；
/// 也是 gzip 并行压缩的最小并行粒度.
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
const CHUNK_BYTES: usize = 1 << 20;
/// 一次并行 gzip 处理的输入窗口；
/// 内存上限由窗口大小决定，不随归档大小增长.
#[cfg(feature = "compression-gzip")]
const WINDOW_BYTES: usize = 16 << 20;
/// zstd 压缩级别；
/// 3 是速度与压缩比的折中，适合日志归档而非冷数据.
#[cfg(feature = "compression-zstd")]
const ZSTD_LEVEL: i32 = 3;

/// 全进程并发压缩任务上限.
///
/// 每个 FileSink 各自限制 2 个任务，但 N 个 logger 同时轮转时仍会产生 2N 个 OS 线程，
/// 再叠加 rayon/zstd 的内部线程会把 CPU 打满.
/// 这里再做一层进程级上限；
/// 拿不到槽位时
/// 保留明文归档（数据不丢），交给后续轮转/keep 清理.
pub(crate) const MAX_GLOBAL_COMPRESSION_JOBS: usize = 8;

/// 全进程活跃压缩任务计数；
/// `OnceLock` 避免静态初始化顺序问题.
static ACTIVE_COMPRESSION_JOBS: OnceLock<Mutex<usize>> = OnceLock::new();

/// 一个全局压缩槽位；
/// drop 时归还.
/// 线程启动失败时闭包被 drop，槽位同样会释放.
pub(crate) struct CompressionSlot;

impl Drop for CompressionSlot {
    /// 归还槽位；
    /// 锁中毒时直接放弃更新，压缩任务本身已经结束，计数偏差只影响
    /// 后续任务是否被拒，不会造成更严重的不一致.
    fn drop(&mut self) {
        let slots = ACTIVE_COMPRESSION_JOBS.get_or_init(|| Mutex::new(0));
        if let Ok(mut active) = slots.lock() {
            *active = active.saturating_sub(1);
        }
    }
}

/// 非阻塞申请一个全局压缩槽位；
/// 满时返回 None，调用方保留明文归档.
pub(crate) fn try_acquire_compression_slot() -> Option<CompressionSlot> {
    let slots = ACTIVE_COMPRESSION_JOBS.get_or_init(|| Mutex::new(0));
    let mut active = slots.lock().ok()?;
    if *active >= MAX_GLOBAL_COMPRESSION_JOBS {
        return None;
    }
    *active += 1;
    Some(CompressionSlot)
}

/// 支持的归档压缩算法.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    /// gzip 流，分块可并行.
    Gzip,
    /// zstd 单帧.
    Zstd,
    /// lz4 frame 单帧.
    Lz4,
}

impl Compression {
    /// 解析配置字符串；
    /// 大小写和首尾空白不敏感.
    pub fn from_label(label: &str) -> Option<Self> {
        Some(match label.trim().to_ascii_lowercase().as_str() {
            "gzip" | "gz" => Self::Gzip,
            "zstd" | "zst" => Self::Zstd,
            "lz4" => Self::Lz4,
            _ => return None,
        })
    }

    /// 返回该算法对应的 Cargo feature.
    pub const fn feature_name(self) -> &'static str {
        match self {
            Self::Gzip => "compression-gzip",
            Self::Zstd => "compression-zstd",
            Self::Lz4 => "compression-lz4",
        }
    }

    /// 返回当前构建是否启用了该算法.
    pub const fn is_available(self) -> bool {
        match self {
            Self::Gzip => cfg!(feature = "compression-gzip"),
            Self::Zstd => cfg!(feature = "compression-zstd"),
            Self::Lz4 => cfg!(feature = "compression-lz4"),
        }
    }

    /// 返回归档文件后缀.
    ///
    /// 参数：`self` 是压缩算法.
    /// 返回值：`.gz`、`.zst` 或 `.lz4`.
    pub fn extension(self) -> &'static str {
        match self {
            Self::Gzip => ".gz",
            Self::Zstd => ".zst",
            Self::Lz4 => ".lz4",
        }
    }

    /// 把 `path` 压缩为 `<path><extension>`，成功后删除源文件.
    ///
    /// 失败保证：
    /// - 编码/fsync/rename 失败：删除临时文件，保留源文件；
    /// - rename 成功但删除源文件失败：保留压缩目标，返回错误，避免丢唯一归档.
    pub fn compress_file(self, path: &Path) -> io::Result<PathBuf> {
        let target = self.compress_file_keep_source(path)?;
        // 压缩目标已经完整写入并 rename 成功.
        // 此刻删除源文件失败时保留目标，
        // 宁可短暂出现“明文 + 压缩”两份，也不要把唯一可用的压缩归档删掉；
        // 下一次轮转的 stale 清理会按 keep 规则处理重复文件.
        fs::remove_file(path)?;
        Ok(target)
    }

    /// 把 `path` 压缩为 `<path><extension>`，但保留源文件.
    ///
    /// 返回值：压缩成功时返回最终归档路径.
    /// 错误：打开/编码/fsync/rename 失败；失败时保证源文件仍在.
    /// 原因：文件 sink 需要先持着源归档的跨进程锁完成压缩，再在锁内把源文件改名，
    /// 最后才删除；Windows 的字节范围锁会阻止其他进程 `DeleteFile`，
    /// 统一由调用方控制删除时机.
    pub(crate) fn compress_file_keep_source(self, path: &Path) -> io::Result<PathBuf> {
        #[cfg(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        ))]
        {
            let source = File::open(path)?;
            let (temporary, target) = self.compress_to_temp(path, &source)?;
            Self::finalize_temp(&temporary, &target)?;
            Ok(target)
        }
        #[cfg(not(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        )))]
        {
            let _ = path;
            Err(unsupported_codec(self.feature_name()))
        }
    }

    /// 通过调用方已打开的句柄压缩，写完目标后保留源文件.
    ///
    /// 参数：`path` 只用于推导归档名；`source` 是已打开（通常还持着跨进程锁）的句柄.
    /// 返回值：压缩成功时返回最终归档路径.
    /// 错误：编码/fsync/rename 失败.
    /// 原因：Windows 的字节范围锁对同一文件的其他句柄同样生效，
    /// 压缩线程必须通过持锁的那个句柄读取，不能再按路径打开一次.
    /// 只在 Python 扩展需要时编译；纯 Rust 构建没有调用方.
    #[cfg(feature = "python")]
    pub(crate) fn compress_file_from(self, path: &Path, source: &File) -> io::Result<PathBuf> {
        #[cfg(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        ))]
        {
            let (temporary, target) = self.compress_to_temp(path, source)?;
            Self::finalize_temp(&temporary, &target)?;
            Ok(target)
        }
        #[cfg(not(any(
            feature = "compression-gzip",
            feature = "compression-zstd",
            feature = "compression-lz4"
        )))]
        {
            let _ = (path, source);
            Err(unsupported_codec(self.feature_name()))
        }
    }

    #[cfg(any(
        feature = "compression-gzip",
        feature = "compression-zstd",
        feature = "compression-lz4"
    ))]
    /// 压缩实现主体.
    ///
    /// 参数：`path` 只用于推导目标名；`source` 是已打开的源归档句柄.
    /// 返回值：压缩成功时返回最终归档路径.
    /// 错误：编码/fsync/rename 失败；
    /// 失败时保证源文件仍在.
    /// 顺序：临时文件 -> flush -> fsync -> rename -> 删除源文件；
    /// 任何一步失败都
    /// 先清理临时文件，绝不先删除唯一可读的归档.
    /// 把源文件编码到目标旁的临时文件，不做最终改名.
    ///
    /// 返回值：`(临时文件, 最终归档路径)`.
    /// 错误：编码/fsync 失败；临时文件会被清理.
    /// 原因：生成 `.gz` 这个“命名空间提交”动作必须由调用方在跨进程协调锁内
    /// 完成（见 [`Self::finalize_temp`]），否则会与轮转的归档移位竞争.
    pub(crate) fn compress_to_temp(
        self,
        path: &Path,
        source: &File,
    ) -> io::Result<(PathBuf, PathBuf)> {
        let target = with_extension(path, self);
        let temporary = temporary_path(&target);
        let result = (|| -> io::Result<()> {
            #[cfg(feature = "compression-zstd")]
            let size = source.metadata()?.len();
            let mut input = BufReader::with_capacity(CHUNK_BYTES, source);
            let output = BufWriter::with_capacity(CHUNK_BYTES, create_private(&temporary)?);
            let output: BufWriter<File> = match self {
                Self::Gzip => {
                    #[cfg(feature = "compression-gzip")]
                    {
                        let mut output = output;
                        // `gzip_stream` 自己写出完整 member；
                        // 再包一层 GzEncoder 会二次压缩.
                        gzip_stream(&mut input, &mut output)?;
                        output
                    }
                    #[cfg(not(feature = "compression-gzip"))]
                    {
                        let _ = (&mut input, output);
                        return Err(unsupported_codec("compression-gzip"));
                    }
                }
                Self::Zstd => {
                    #[cfg(feature = "compression-zstd")]
                    {
                        let mut encoder = zstd::stream::Encoder::new(output, ZSTD_LEVEL)?;
                        // 小归档开多线程反而增加调度开销；
                        // 1 MiB 以上再启用原生多线程.
                        if size >= (1 << 20) {
                            let workers = std::thread::available_parallelism()
                                .map(|value| value.get().min(4) as u32)
                                .unwrap_or(2)
                                .max(2);
                            encoder.multithread(workers)?;
                        }
                        encoder.include_contentsize(true)?;
                        encoder.set_pledged_src_size(Some(size))?;
                        io::copy(&mut input, &mut encoder)?;
                        encoder.finish()?
                    }
                    #[cfg(not(feature = "compression-zstd"))]
                    {
                        let _ = (&mut input, output);
                        return Err(unsupported_codec("compression-zstd"));
                    }
                }
                Self::Lz4 => {
                    #[cfg(feature = "compression-lz4")]
                    {
                        let mut encoder = lz4_flex::frame::FrameEncoder::new(output);
                        io::copy(&mut input, &mut encoder)?;
                        encoder
                            .finish()
                            .map_err(|error| io::Error::other(error.to_string()))?
                    }
                    #[cfg(not(feature = "compression-lz4"))]
                    {
                        let _ = (&mut input, output);
                        return Err(unsupported_codec("compression-lz4"));
                    }
                }
            };
            // `into_inner` 会 flush BufWriter；
            // rename 前先 sync_all，避免崩溃后留下已改名
            // 但内容为空的归档.
            let file = output.into_inner().map_err(|error| error.into_error())?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        Ok((temporary, target))
    }

    /// 未编译任何 codec 时的占位实现；让文件 sink 在所有 feature 组合下都可编译.
    ///
    /// 参数：`path`/`source` 不使用.
    /// 返回值：总是返回 `Unsupported`.
    /// 原因：FileSink 构造阶段已经拒绝未启用的 codec，这里只是保持签名稳定，
    /// 避免压缩线程的调用点在无 codec 构建里缺失.
    #[cfg(not(any(
        feature = "compression-gzip",
        feature = "compression-zstd",
        feature = "compression-lz4"
    )))]
    pub(crate) fn compress_to_temp(
        self,
        path: &Path,
        source: &File,
    ) -> io::Result<(PathBuf, PathBuf)> {
        let _ = (path, source);
        Err(unsupported_codec(self.feature_name()))
    }

    /// 把已写完的临时文件提交为最终归档名.
    ///
    /// 参数：`temporary` 是已 flush + fsync 的临时文件；`target` 是最终归档名.
    /// 错误：改名失败；已有目标的处理见下文.
    /// 调用约束：调用方必须持有该日志路径的跨进程协调锁，并且仍持有源明文归档的
    /// 排他锁；这样“生成压缩目标 + 移除明文名”对轮转计划是一个原子提交，
    /// 不会出现“轮转按旧快照移位、压缩却新建了同编号归档”的覆盖.
    ///
    /// 已有目标时的语义：正常运行中它只可能是**同一源文件上次压缩成功、
    /// 但源文件删除失败**留下的重试——轮转在创建新的 `.N` 前必然先把 `.N.gz`
    /// 移位到 `.N+1.gz`. Windows 先备份再替换、失败恢复；Unix 拒绝替换，
    /// 保留明文源由调用方决定.
    pub(crate) fn finalize_temp(temporary: &Path, target: &Path) -> io::Result<()> {
        // rename 之前不要提前删除已有目标：写入/rename 失败时旧归档必须保留.Unix 的
        // fs::rename 原子替换目标；
        // Windows 在目标存在时 rename 会失败，所以先备份旧目标，
        // rename 失败时恢复——避免“旧归档已删、新归档没生成”的空窗.
        #[cfg(windows)]
        {
            let backup = if target.exists() {
                let backup = free_side_path(target, ".bak");
                // 备份失败则直接放弃本次压缩；
                // 源明文仍然完整，清理临时文件.
                if let Err(error) = fs::rename(target, &backup) {
                    let _ = fs::remove_file(temporary);
                    return Err(error);
                }
                Some(backup)
            } else {
                None
            };
            if let Err(error) = fs::rename(temporary, target) {
                if let Some(backup) = backup.as_ref() {
                    let _ = fs::rename(backup, target);
                }
                let _ = fs::remove_file(temporary);
                return Err(error);
            }
            if let Some(backup) = backup {
                let _ = fs::remove_file(backup);
            }
        }
        #[cfg(not(windows))]
        {
            // Unix 的 rename 会原子替换已存在的目标；
            // 先检查，避免同名归档被静默覆盖
            // （时钟回拨、手工放置文件、无实例锁的多进程都可能产生同名归档）.
            if target.exists() {
                let _ = fs::remove_file(temporary);
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    format!(
                        "compression target already exists; keeping the plaintext archive: {}",
                        target.display()
                    ),
                ));
            }
            if let Err(error) = fs::rename(temporary, target) {
                let _ = fs::remove_file(temporary);
                return Err(error);
            }
        }
        Ok(())
    }
}

/// 构造“codec 未编译”的结构化错误.
///
/// 参数：`feature` 是需要启用的 Cargo feature 名.
/// 返回值：`ErrorKind::Unsupported`；
/// 错误信息带 feature 名，便于构建方定位.
#[cfg(not(all(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
)))]
fn unsupported_codec(feature: &str) -> io::Error {
    io::Error::new(
        ErrorKind::Unsupported,
        format!("compression codec disabled; enable the {feature} feature"),
    )
}

/// 压缩临时文件路径：在最终归档名后追加 `.tmp`.
///
/// 参数：`target` 是最终归档路径.
/// 返回值：同目录下的临时路径.
/// 原因：与目标同目录才能保证 rename 不跨文件系统，且崩溃残留可被 stale 清理识别.
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
fn temporary_path(target: &Path) -> PathBuf {
    let mut name = target.as_os_str().to_os_string();
    name.push(".tmp");
    PathBuf::from(name)
}

/// 以 0600 创建压缩临时文件.
///
/// 参数：`path` 是临时文件路径.
/// 返回值：可写的临时文件句柄.
/// 错误：打开、设置权限失败.
/// 原因：日志正文可能含客户数据.
/// 日志文件本身以 0600 打开（`sink.rs::open`），
/// 压缩临时文件与最终归档不能退化为 `0666 & umask`；
/// Unix 上在创建时指定 mode，
/// 并对崩溃遗留的旧临时文件再 chmod 一次（open 的 mode 只对新建文件生效）.
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
fn create_private(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            // 临时文件名可预测，禁止跟随被预置的符号链接去截断任意目标.
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        // 旧 .tmp 可能由其他版本/进程创建；
        // 权限失败时宁可中止压缩，也不落一份可读归档.
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
    }
}

/// Windows 上为覆盖已有归档找一个不冲突的备份名.
///
/// 参数：`target` 是最终归档路径；
/// `tag` 是备份后缀标签.
/// 返回值：目录中尚不存在的 `<target><tag>[.<n>]` 路径.
/// 原因：Windows 的 `rename` 不能原子覆盖已存在文件，只能先把旧目标挪走；
/// 备份名必须唯一，否则并发压缩或多个进程会互相覆盖备份.
#[cfg(windows)]
fn free_side_path(target: &Path, tag: &str) -> PathBuf {
    let build = |suffix: &str| {
        let mut name = target.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    };
    for index in 0..1000 {
        let candidate = if index == 0 {
            build(tag)
        } else {
            build(&format!("{tag}.{index}"))
        };
        if !candidate.exists() {
            return candidate;
        }
    }
    build(tag)
}

/// 把输入编码为多个连续 gzip member.
///
/// 参数：`input` 是明文归档；
/// `output` 接收 gzip 字节流.
/// 返回值：全部 member 写完时为 `Ok(())`.
/// 错误：读取或写入失败.
/// 设计：每个窗口最多 `WINDOW_BYTES` 输入；
/// 窗口内按 1 MiB 分块并行压缩.
/// 多 member
/// 是 gzip 规范允许的拼接格式，`gzip.decompress` 和 `MultiGzDecoder` 都能完整解出.
#[cfg(feature = "compression-gzip")]
fn gzip_stream(input: &mut impl Read, output: &mut impl Write) -> io::Result<()> {
    let mut wrote_any = false;
    loop {
        let mut window: Vec<Vec<u8>> = Vec::new();
        let mut window_bytes = 0usize;
        let mut eof = false;
        while window_bytes < WINDOW_BYTES {
            let mut chunk = vec![0u8; CHUNK_BYTES];
            let read = read_filled(input, &mut chunk)?;
            if read == 0 {
                eof = true;
                break;
            }
            chunk.truncate(read);
            window_bytes += read;
            window.push(chunk);
            if read < CHUNK_BYTES {
                eof = true;
                break;
            }
        }
        if window.is_empty() {
            break;
        }
        // 只有一个 1 MiB 分块时，rayon 的调度开销大于并行收益，直接顺序压缩.
        // fork 子进程里 rayon 线程池不存在，必须顺序执行，否则可能永久挂起.
        let parts: Vec<io::Result<Vec<u8>>> =
            if window.len() == 1 || AFTER_FORK.load(Ordering::Relaxed) {
                window.iter().map(|chunk| gzip_chunk(chunk)).collect()
            } else {
                window.par_iter().map(|chunk| gzip_chunk(chunk)).collect()
            };
        for part in parts {
            output.write_all(&part?)?;
        }
        wrote_any = true;
        if eof {
            break;
        }
    }
    if !wrote_any {
        // 空归档也必须写一个合法的空 gzip member.
        output.write_all(&gzip_chunk(&[])?)?;
    }
    Ok(())
}

/// 把一个分块压缩成独立 gzip member.
///
/// 参数：`chunk` 是至多 `CHUNK_BYTES` 的输入.
/// 返回值：完整的 gzip member 字节.
/// 错误：压缩器写入内存缓冲失败（实际不会发生）.
#[cfg(feature = "compression-gzip")]
fn gzip_chunk(chunk: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), GzipLevel::default());
    encoder.write_all(chunk)?;
    encoder.finish()
}

/// 读满 `buf` 或遇到 EOF.
///
/// 单次 `read` 可能短读；
/// 不补满会让并行分块变小、压缩率下降，所以这里循环.
#[cfg(feature = "compression-gzip")]
fn read_filled(input: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match input.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(read) => total += read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(total)
}

/// 在完整文件名后追加压缩后缀：`app.log.1` -> `app.log.1.zst`.
pub fn with_extension(path: &Path, codec: Compression) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(codec.extension());
    path.with_file_name(name)
}

/// 拆分归档名：`app.log.1.zst` -> (`app.log.1`, Some(Zstd)).
pub fn strip_suffix(name: &str) -> (&str, Option<Compression>) {
    for codec in [Compression::Gzip, Compression::Zstd, Compression::Lz4] {
        if let Some(base) = name.strip_suffix(codec.extension()) {
            return (base, Some(codec));
        }
    }
    (name, None)
}

/// 文件名是否带受支持的压缩后缀.
pub fn has_suffix(name: &str) -> bool {
    strip_suffix(name).1.is_some()
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn existing_compressed_target_is_not_overwritten() {
        let dir = std::env::temp_dir().join(format!("tracing-compress-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let source = dir.join("app.log.1");
        fs::write(&source, b"new archive").unwrap();
        let target = with_extension(&source, Compression::Gzip);
        fs::write(&target, b"old archive").unwrap();

        let result = Compression::Gzip.compress_file(&source);
        assert!(result.is_err(), "must not overwrite an existing archive");
        assert_eq!(fs::read(&target).unwrap(), b"old archive");
        assert!(
            source.exists(),
            "the plaintext archive must be kept on failure"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
