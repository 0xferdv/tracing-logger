//! 归档压缩.
//!
//! 所有编码器都从源文件流式读到临时文件，峰值内存与归档大小无关：
//! - gzip：每 1 MiB 一个 member，窗口内用 rayon 并行，多 member 仍是合法 gzip；
//! - zstd：单帧，写入 content size；
//! 1 MiB 以上才启用原生多线程
//! - lz4：单帧（Python `lz4.frame.decompress` 只读第一帧）.
//!
//! 写入顺序：临时文件 -> flush -> fsync -> no-replace 发布 -> 删除源文件.
//! 发布不会覆盖已有目标，失败时至少保留一份可读归档.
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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// fork 之后置位：rayon 的全局线程池不会被复制到子进程，
/// 在子进程里调用 `par_iter` 可能永久等待.置位后 gzip 改为顺序压缩.
static AFTER_FORK: AtomicBool = AtomicBool::new(false);

/// 标记当前进程是 fork 出来的子进程；由 Python 侧 atfork 钩子调用.
pub fn note_after_fork() {
    // 先换代再清零：继承的旧槽 Drop 看到新代次时不会修改子进程的新计数.
    COMPRESSION_GENERATION.fetch_add(1, Ordering::AcqRel);
    ACTIVE_COMPRESSION_JOBS.store(0, Ordering::Release);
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

/// 全进程活跃压缩任务计数与槽位代次.
///
/// 只用原子操作：fork 可能发生在任意线程持有 Mutex 的瞬间，子进程不能阻塞在继承锁上.
static ACTIVE_COMPRESSION_JOBS: AtomicUsize = AtomicUsize::new(0);
static COMPRESSION_GENERATION: AtomicU64 = AtomicU64::new(0);
/// 同一源文件的公共压缩调用串行化；固定条带避免动态路径表无界增长.
/// 状态字同时发布锁定位和所有者 PID，避免 fork 落在两次原子写之间.
static COMPRESSION_STRIPES: [CompressionStripe; 64] = [const {
    CompressionStripe {
        state: AtomicU64::new(0),
    }
}; 64];
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// 一个全局压缩槽位；记录取得时的代次，避免 fork 后旧槽 Drop 误减新计数.
pub(crate) struct CompressionSlot {
    generation: u64,
}

impl Drop for CompressionSlot {
    /// 归还当前代的槽位；原子更新失败只影响限额，不会阻塞压缩完成路径.
    fn drop(&mut self) {
        let mut current = ACTIVE_COMPRESSION_JOBS.load(Ordering::Acquire);
        loop {
            if COMPRESSION_GENERATION.load(Ordering::Acquire) != self.generation {
                return;
            }
            let next = current.saturating_sub(1);
            match ACTIVE_COMPRESSION_JOBS.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

/// 非阻塞申请一个全局压缩槽位；
/// 满时返回 None，调用方保留明文归档.
pub(crate) fn try_acquire_compression_slot() -> Option<CompressionSlot> {
    let generation = COMPRESSION_GENERATION.load(Ordering::Acquire);
    let mut current = ACTIVE_COMPRESSION_JOBS.load(Ordering::Acquire);
    loop {
        if current >= MAX_GLOBAL_COMPRESSION_JOBS {
            return None;
        }
        match ACTIVE_COMPRESSION_JOBS.compare_exchange_weak(
            current,
            current + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return Some(CompressionSlot { generation }),
            Err(actual) => current = actual,
        }
    }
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
        // 同一源文件的压缩与删除必须整体串行化，避免第二个调用在第一个删除源文件后
        // 才打开路径而得到 NotFound；固定条带不随日志路径数量增长.
        let _serial = compression_stripe(path);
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
            let target = with_extension(path, self);
            let temporary = self.compress_to_temp(path, &source)?;
            temporary.commit()?;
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
            let temporary = self.compress_to_temp(path, source)?;
            temporary.commit()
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
    ) -> io::Result<TemporaryArchive> {
        let target = with_extension(path, self);
        let (temporary, lock, output_file) = create_temporary(&target)?;
        let result = (|| -> io::Result<()> {
            #[cfg(feature = "compression-zstd")]
            let size = source.metadata()?.len();
            let mut input = BufReader::with_capacity(CHUNK_BYTES, source);
            let output = BufWriter::with_capacity(CHUNK_BYTES, output_file);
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
            drop(lock);
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        Ok(TemporaryArchive {
            temporary,
            target,
            _lock: lock,
            committed: false,
        })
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
    ) -> io::Result<TemporaryArchive> {
        let _ = (path, source);
        Err(unsupported_codec(self.feature_name()))
    }

    /// 把已写完的临时文件提交为最终归档名.
    ///
    /// 参数：`temporary` 是已 flush + fsync 的临时文件；`target` 是最终归档名.
    /// 返回：目标已完整发布时为 `true`，目标已存在时为 `false`.
    /// 错误：文件系统拒绝发布.
    /// 调用约束：调用方必须持有该日志路径的跨进程协调锁，并且仍持有源明文归档的
    /// 排他锁；这样“生成压缩目标 + 移除明文名”对轮转计划是一个原子提交，
    /// 不会出现“轮转按旧快照移位、压缩却新建了同编号归档”的覆盖.
    ///
    /// 已有目标时始终拒绝；不备份、不覆盖，源明文由调用方保留.
    pub(crate) fn finalize_temp(temporary: &Path, target: &Path) -> io::Result<bool> {
        rename_noreplace(temporary, target)
    }
}

/// 原子发布文件且绝不覆盖目标.
///
/// 参数：`source` 是同目录临时文件；`target` 是最终路径.
/// 返回：目标已完整发布时为 `true`，目标已存在时为 `false`.
/// 错误：文件系统拒绝操作.
/// 原因：Unix 用 `link + unlink` 获得 no-replace 语义，避免 `renameat2` 在旧内核/
/// 网络文件系统上不可用；Windows 原生 `rename` 已拒绝覆盖.
#[cfg(unix)]
pub(crate) fn rename_noreplace(source: &Path, target: &Path) -> io::Result<bool> {
    match fs::hard_link(source, target) {
        Ok(()) => {
            // 目标已经完整可见，提交必须视为成功；否则 Drop 会删除临时名，
            // 调用方也可能因错误继续删除明文源，留下“报错但源已消失”的状态.
            // 清理失败只留下可由租约扫描回收的临时副本，不能回滚唯一新归档.
            let _ = fs::remove_file(source);
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error),
    }
}

/// Windows 用不带 `MOVEFILE_REPLACE_EXISTING` 的 `MoveFileExW` 获得 no-replace 语义.
/// `std::fs::rename` 在 Windows 会替换目标，不能用于归档提交.
#[cfg(windows)]
pub(crate) fn rename_noreplace(source: &Path, target: &Path) -> io::Result<bool> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS};
    use windows_sys::Win32::Storage::FileSystem::MoveFileExW;

    /// 把路径转换成以 NUL 结尾的 UTF-16；Windows API 不接受无终止符切片.
    fn wide(path: &Path) -> Vec<u16> {
        path.as_os_str().encode_wide().chain(Some(0)).collect()
    }

    let source = wide(source);
    let target = wide(target);
    // SAFETY: 两个缓冲区在调用期间保持存活且以 NUL 结尾；flags=0 不请求替换目标.
    let moved = unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), 0) };
    if moved != 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(code) if code == ERROR_ALREADY_EXISTS as i32 || code == ERROR_FILE_EXISTS as i32 => {
            Ok(false)
        }
        _ => Err(error),
    }
}

/// 已写完但尚未提交的归档；持有临时文件租约，Drop 清理未提交文件.
pub(crate) struct TemporaryArchive {
    temporary: PathBuf,
    target: PathBuf,
    _lock: crate::file_lock::SharedFileLock,
    committed: bool,
}

impl TemporaryArchive {
    /// 返回临时文件路径.
    pub fn path(&self) -> &Path {
        &self.temporary
    }

    /// 返回最终归档路径.
    pub fn target(&self) -> &Path {
        &self.target
    }

    /// 原子提交临时文件；已有目标时拒绝覆盖.
    ///
    /// 参数：无；提交后消费对象并释放租约.
    /// 返回：提交成功时为最终归档路径.
    /// 错误：目标已存在或改名失败；临时文件由 Drop 清理.
    pub fn commit(mut self) -> io::Result<PathBuf> {
        if Compression::finalize_temp(self.path(), self.target())? {
            self.committed = true;
            Ok(self.target.clone())
        } else {
            Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "compression target already exists",
            ))
        }
    }
}

impl Drop for TemporaryArchive {
    /// 未提交时删除临时文件；提交成功后不再触碰最终归档.
    fn drop(&mut self) {
        if !self.committed {
            self._lock.release();
            let _ = fs::remove_file(&self.temporary);
        }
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

/// 压缩临时文件路径：最终归档名后追加 PID、代次与序号，避免并发任务共享命名.
///
/// 参数：`target` 是最终归档路径.
/// 返回值：同目录下的唯一临时路径.
/// 原因：唯一名让清理只能删除自己的文件，不再依赖“年龄足够大”推断任务已死.
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
fn temporary_path(target: &Path) -> PathBuf {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut name = target.as_os_str().to_os_string();
    name.push(format!(".{}.{sequence}.tmp", std::process::id()));
    PathBuf::from(name)
}

/// 创建唯一临时文件并持有可探测的跨进程租约.
///
/// 参数：`target` 是最终归档路径.
/// 返回：临时文件路径与其排他锁.
/// 错误：创建或加锁失败；失败时删除刚创建的临时文件.
/// 原因：清理线程通过 `try_acquire` 判断任务是否仍存活，不再按 mtime 删除活跃文件.
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
fn create_temporary(
    target: &Path,
) -> io::Result<(PathBuf, crate::file_lock::SharedFileLock, File)> {
    for _ in 0..128 {
        let temporary = temporary_path(target);
        match create_private(&temporary) {
            Ok(file) => {
                let lock = match crate::file_lock::SharedFileLock::from_file(&file) {
                    Ok(lock) => lock,
                    Err(error) => {
                        drop(file);
                        let _ = fs::remove_file(&temporary);
                        return Err(error);
                    }
                };
                let acquired = match lock.try_acquire() {
                    Ok(acquired) => acquired,
                    Err(error) => {
                        drop(lock);
                        drop(file);
                        let _ = fs::remove_file(&temporary);
                        return Err(error);
                    }
                };
                if !acquired {
                    drop(lock);
                    drop(file);
                    let _ = fs::remove_file(&temporary);
                    continue;
                }
                return Ok((temporary, lock, file));
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        ErrorKind::AlreadyExists,
        "could not allocate a unique compression temporary file",
    ))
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
            .create_new(true)
            .mode(0o600)
            // 临时文件名可预测，禁止跟随被预置的符号链接去截断任意目标.
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        // 旧 .tmp 可能由其他版本/进程创建；
        // 权限失败时宁可中止压缩，也不落一份可读归档.
        if let Err(error) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
            drop(file);
            let _ = fs::remove_file(path);
            return Err(error);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
    }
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

const COMPRESSION_LOCKED: u64 = 1 << 63;

struct CompressionStripe {
    state: AtomicU64,
}

struct CompressionStripeGuard(&'static CompressionStripe);

impl Drop for CompressionStripeGuard {
    fn drop(&mut self) {
        self.0.state.store(0, Ordering::Release);
    }
}

/// 返回同一压缩目标的串行化守卫.
///
/// 参数：`path` 是源归档路径.
/// 返回：固定 64 条带之一的守卫.
/// 原因：公共 `compress_file` 会删除源文件，必须防止同源并发调用观察到半完成状态；
/// 条带不用阻塞 Mutex，子进程可回收 fork 时继承的所有权.
fn compression_stripe(path: &Path) -> CompressionStripeGuard {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    let stripe = &COMPRESSION_STRIPES[hasher.finish() as usize % COMPRESSION_STRIPES.len()];
    let pid = u64::from(std::process::id());
    let owned = COMPRESSION_LOCKED | pid;
    loop {
        match stripe
            .state
            .compare_exchange_weak(0, owned, Ordering::Acquire, Ordering::Relaxed)
        {
            Ok(_) => return CompressionStripeGuard(stripe),
            Err(current) => {
                let owner = current & !COMPRESSION_LOCKED;
                if current & COMPRESSION_LOCKED != 0 && owner != 0 && owner != pid {
                    // fork 后原所有者线程已不存在；旧锁不能继续阻塞子进程.
                    let _ = stripe.state.compare_exchange_weak(
                        current,
                        0,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
            }
        }
        std::thread::yield_now();
    }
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

// Miri 隔离模式不提供宿主文件系统，压缩文件用例留在普通测试中.
#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    #[test]
    fn rename_noreplace_rejects_existing_target_on_all_platforms() {
        let dir =
            std::env::temp_dir().join(format!("tracing-rename-noreplace-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let source = dir.join("source");
        let target = dir.join("target");
        fs::write(&source, b"new").expect("test operation failed");
        fs::write(&target, b"old").expect("test operation failed");
        assert!(!rename_noreplace(&source, &target).expect("test operation failed"));
        assert_eq!(fs::read(&target).expect("test operation failed"), b"old");
        assert_eq!(fs::read(&source).expect("test operation failed"), b"new");
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "compression-gzip")]
    #[test]
    fn existing_compressed_target_is_not_overwritten() {
        let dir = std::env::temp_dir().join(format!("tracing-compress-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let source = dir.join("app.log.1");
        fs::write(&source, b"new archive").expect("test operation failed");
        let target = with_extension(&source, Compression::Gzip);
        fs::write(&target, b"old archive").expect("test operation failed");

        let result = Compression::Gzip.compress_file(&source);
        assert!(result.is_err(), "must not overwrite an existing archive");
        assert_eq!(
            fs::read(&target).expect("test operation failed"),
            b"old archive"
        );
        assert!(
            source.exists(),
            "the plaintext archive must be kept on failure"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
