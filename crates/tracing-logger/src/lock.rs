//! 单实例文件锁.
//!
//! POSIX 用 `flock`，Windows 用 `LockFileEx`；
//! 两者都由内核在进程退出（含 SIGKILL）
//! 时释放，不需要清理陈旧的锁文件.
//!
//! Windows 的锁起始偏移为 4096，保留文件头给 PID 文本：如果锁从 0 开始，byte-range
//! 锁是强制的，另一个进程连 PID 都读不到，排障信息就没了.
//!
//! 可重入注册表放在 Python 层，fork 处理也交给 `os.register_at_fork`；
//! 这里只管理操作系统句柄.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyOSError;
use pyo3::prelude::*;

/// Windows 字节范围锁的起始偏移；
/// 0..4096 保留给 PID 文本.
#[cfg(windows)]
const LOCK_OFFSET: u64 = 4096;
/// 锁文件 PID 文本的最大读取字节数；
/// 锁文件只需容纳一个十进制 PID，超长内容按损坏处理.
const OWNER_MAX_BYTES: u64 = 128;
/// 读取持锁进程 PID 的最大尝试次数；
/// 对方可能只写了一半.
const OWNER_READ_ATTEMPTS: usize = 5;
/// 两次读取 PID 之间的退避；
/// 总等待不超过 100ms.
const OWNER_READ_DELAY: Duration = Duration::from_millis(20);

pyo3::create_exception!(
    _core,
    InstanceLockedError,
    pyo3::exceptions::PyOSError,
    "this log file is already in use by another process"
);

/// 锁文件句柄与独立关闭状态.
///
/// `ManuallyDrop` 让 atfork 可以在不接触继承 Mutex 的情况下关闭 fd；
/// 关闭状态保证后续 File 析构不会关闭已被复用的 fd 编号.
struct LockHandle {
    file: std::mem::ManuallyDrop<File>,
    closed: AtomicBool,
}

impl LockHandle {
    fn new(file: File) -> Arc<Self> {
        Arc::new(Self {
            file: std::mem::ManuallyDrop::new(file),
            closed: AtomicBool::new(false),
        })
    }

    fn file(&self) -> &File {
        &self.file
    }

    /// 只关闭本进程继承的句柄，不执行 flock/LockFileEx 解锁.
    fn close_inherited(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY：closed 的 CAS 保证只关闭一次；fd 来自仍存活的 ManuallyDrop<File>.
            unsafe { libc::close(self.file.as_raw_fd()) };
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
            // SAFETY：closed 的 CAS 保证只关闭一次；句柄来自仍存活的 ManuallyDrop<File>.
            unsafe { CloseHandle(self.file.as_raw_handle() as HANDLE) };
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = &self.file;
        }
    }
}

impl Drop for LockHandle {
    fn drop(&mut self) {
        if !self.closed.load(Ordering::Acquire) {
            // SAFETY：未关闭时才允许 File 正常关闭；ManuallyDrop 只转移这一职责.
            unsafe { std::mem::ManuallyDrop::drop(&mut self.file) };
        }
    }
}

/// 单实例文件锁的原生句柄.
///
/// Python 层负责“同进程可重入”的去重；
/// 活动句柄用 AtomicPtr 发布，atfork 不依赖任何继承互斥锁即可关闭它.
#[pyclass(module = "tracing_logger._core")]
pub struct RawInstanceLock {
    /// 锁文件路径；父目录不存在时 `acquire` 会创建.
    path: PathBuf,
    /// 当前持有的锁句柄；空指针表示未持有.
    file: AtomicPtr<LockHandle>,
    /// 可供 `held` 无锁查询的持有状态.
    held: AtomicBool,
    /// acquire/release 的状态迁移锁；PID 字让 fork 子进程可回收继承所有权.
    transition: AtomicU64,
}

struct InstanceTransitionGuard<'a>(&'a RawInstanceLock);

impl Drop for InstanceTransitionGuard<'_> {
    fn drop(&mut self) {
        self.0.transition.store(0, Ordering::Release);
    }
}

/// `acquire_without_gil` 的结果：Python 异常在重新拿到 GIL 之后再构造，
/// 这样磁盘 I/O 全程不占解释器.
enum AcquireOutcome {
    Locked(Arc<LockHandle>),
    Busy(String),
    Failed(String),
}

impl RawInstanceLock {
    /// 在释放 GIL 的状态下完成"建目录 → 开文件 → 抢锁 → 写 PID → fsync".
    ///
    /// 不碰 `self.file`：那把锁由调用方在持有 GIL 时短暂持有.
    /// 跨 `detach` 持锁会让
    /// "等锁的线程拿着 GIL" 和 "持锁线程要回来拿 GIL" 互等.
    fn acquire_without_gil(&self) -> AcquireOutcome {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Err(error) = fs::create_dir_all(parent) {
                    return AcquireOutcome::Failed(error.to_string());
                }
            }
        }
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(true)
            // 获取锁之前不能 truncate：否则会擦掉当前持锁进程写入的 PID.
            .truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // 打开链接本身而非目标，随后按句柄拒绝 reparse point.
            options.custom_flags(
                windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT,
            );
        }
        let mut file = match options.open(&self.path) {
            Ok(file) => file,
            Err(error) => return AcquireOutcome::Failed(error.to_string()),
        };
        if let Err(error) = validate_lock_file(&file) {
            return AcquireOutcome::Failed(error.to_string());
        }
        match try_lock(&file) {
            Ok(true) => {}
            Ok(false) => return AcquireOutcome::Busy(Self::read_owner(&file)),
            Err(error) => return AcquireOutcome::Failed(error.to_string()),
        }
        // 锁已持有；
        // 写 PID 是尽力而为，不能让获取锁失败.
        let _ = file.set_len(0);
        let _ = file.seek(SeekFrom::Start(0));
        let _ = file.write_all(std::process::id().to_string().as_bytes());
        let _ = file.flush();
        // 立刻让竞争进程看到 PID（等价于 os.fsync）.
        let _ = file.sync_all();
        AcquireOutcome::Locked(LockHandle::new(file))
    }

    fn busy_error(&self, owner: String) -> PyErr {
        let who = if owner.is_empty() {
            "(owner pid unavailable)".to_string()
        } else {
            format!("(owner pid={owner})")
        };
        InstanceLockedError::new_err(format!(
            "this log file is already in use by another process {who}: {}\n\
             Only one process may write a given log file. Without the lock, two processes rename \
             and delete each other's archives during rotation, and a large share of lines is lost.\n\
             Make sure no other instance is running. To run in parallel, enable \
             LoggerConfig(proc_split=2) so each process writes its own <pid> file \
             (different file name => different lock).",
            self.path.display()
        ))
    }

    /// 读取持锁进程写入的 PID 文本.
    ///
    /// 返回值：PID 文本；
    /// 文件暂时为空或读取失败时返回空串.
    /// 原因：持锁方写入 PID 与竞争方读取存在竞态，短暂重试能拿到更有用的报错；
    /// 但重试必须有上限，不能在排障路径上无限等待.
    fn read_owner(file: &File) -> String {
        for attempt in 0..OWNER_READ_ATTEMPTS {
            // 只从已打开并校验的句柄读取；不能再按路径打开，否则路径被替换后会跟随链接.
            if let Ok(mut reader) = file.try_clone() {
                if reader.seek(SeekFrom::Start(0)).is_ok() {
                    let mut text = String::new();
                    // 只读固定前缀；恶意大锁文件不能放大排障路径的内存.
                    if reader
                        .take(OWNER_MAX_BYTES)
                        .read_to_string(&mut text)
                        .is_ok()
                    {
                        let text = text.trim().to_string();
                        if !text.is_empty()
                            && text.len() <= 32
                            && text.bytes().all(|byte| byte.is_ascii_digit())
                        {
                            return text;
                        }
                    }
                }
            }
            if attempt + 1 < OWNER_READ_ATTEMPTS {
                std::thread::sleep(OWNER_READ_DELAY);
            }
        }
        String::new()
    }
    /// 序列化 acquire/release 的句柄状态迁移.
    ///
    /// 返回：当前线程持有的迁移守卫.
    /// 原因：普通 Mutex 在 fork 后可能永久锁住；PID 状态字允许子进程回收父进程遗留.
    fn lock_transition(&self) -> InstanceTransitionGuard<'_> {
        let pid = u64::from(std::process::id());
        loop {
            match self.transition.compare_exchange_weak(
                0,
                pid,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return InstanceTransitionGuard(self),
                Err(owner) if owner != 0 && owner != pid => {
                    let _ = self.transition.compare_exchange_weak(
                        owner,
                        0,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
                Err(_) => std::thread::yield_now(),
            }
        }
    }
}

#[pymethods]
impl RawInstanceLock {
    /// 创建锁对象；
    /// 只记录路径，不打开文件.
    #[new]
    fn new(path: String) -> Self {
        Self {
            path: PathBuf::from(path),
            file: AtomicPtr::new(std::ptr::null_mut()),
            held: AtomicBool::new(false),
            transition: AtomicU64::new(0),
        }
    }

    /// 锁文件路径（只读）.
    #[getter]
    fn path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }

    /// 当前进程是否持有该锁.
    #[getter]
    fn held(&self) -> bool {
        self.held.load(Ordering::Acquire)
    }

    /// 是否已发布句柄；只读取指针值，不解引用，可与释放并发.
    fn has_handle(&self) -> bool {
        !self.file.load(Ordering::Acquire).is_null()
    }

    /// 获取锁；
    /// 已被其他进程持有时抛 `InstanceLockedError`.
    ///
    /// 返回：`None` 表示成功；
    /// 重复调用且已持有时直接成功.
    /// 错误：锁被其他进程占用返回 `InstanceLockedError`；
    /// 建目录/开文件失败返回 `OSError`.
    /// 原因：磁盘 I/O 在释放 GIL 的状态下执行，慢盘不会冻住整个解释器.
    fn acquire(&self, py: Python<'_>) -> PyResult<()> {
        let _transition = self.lock_transition();
        if self.held() || self.has_handle() {
            return Ok(());
        }
        // 建目录 / 开文件 / 抢锁 / 写 PID / fsync 都是磁盘 I/O，可能慢到秒级
        // （网络盘、杀毒软件）.
        // 期间必须释放 GIL：否则一个服务在慢盘上装配，
        // 其它服务连 get_logger 都只能排队等解释器.
        let outcome = py.detach(|| self.acquire_without_gil());
        match outcome {
            AcquireOutcome::Locked(handle) => {
                let pointer = Arc::into_raw(handle).cast_mut();
                loop {
                    match self.file.compare_exchange(
                        std::ptr::null_mut(),
                        pointer,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.held.store(true, Ordering::Release);
                            return Ok(());
                        }
                        Err(current) if current.is_null() => continue,
                        Err(_) => {
                            // SAFETY：CAS 失败时 pointer 的所有权未转移，由本分支取回并释放.
                            let handle = unsafe { Arc::from_raw(pointer) };
                            if !handle.closed.load(Ordering::Acquire) {
                                unlock(handle.file());
                            }
                            // 已有句柄先于本次释放，本次 acquire 可在该释放前线性化成功.
                            return Ok(());
                        }
                    }
                }
            }
            AcquireOutcome::Busy(owner) => {
                // 同一进程内两个线程可能同时越过开头检查；
                // 先拿到锁的线程已经发布句柄，后到者应幂等成功.
                if self.held() || self.has_handle() {
                    Ok(())
                } else {
                    Err(self.busy_error(owner))
                }
            }
            AcquireOutcome::Failed(message) => Err(PyOSError::new_err(message)),
        }
    }

    /// 释放锁；
    /// 未持有时是空操作.
    ///
    /// 原因：Python 层可能重复调用 release，这里必须幂等；
    /// 解锁后 drop 句柄再次
    /// 释放内核锁也无害.
    fn release(&self) {
        let _transition = self.lock_transition();
        self.held.store(false, Ordering::Release);
        let pointer = self.file.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if pointer.is_null() {
            return;
        }
        // SAFETY：swap 取回发布时的 Arc 所有权，且没有其他线程再持有该指针.
        let handle = unsafe { Arc::from_raw(pointer) };
        if handle.closed.load(Ordering::Acquire) {
            // fork 子进程只关闭继承 fd；不能解锁仍由父进程持有的 open file description.
            return;
        }
        // 解锁前清掉 PID 文本：下一个进程拿到锁到写入自己 PID 之间有极短窗口，
        // 竞争者在此时探测到 Busy 会读到上一任持有者的过期 PID；
        // 清空后它只会看到 "owner pid unavailable"，不会误报.
        let _ = handle.file().set_len(0);
        unlock(handle.file());
        // drop 关闭本进程的句柄；unlock 后再 drop 是有意的，两者都会释放内核锁.
    }

    /// fork 子进程：关闭继承的描述符，不解锁.
    ///
    /// `flock` 绑定在父子进程共享的 open file description 上，子进程解锁会连带释放父进程的锁.
    /// 关闭不依赖 Mutex；后续 acquire 用 CAS 替换为子进程自己的新句柄.
    fn close_after_fork(&self) {
        let pointer = self.file.swap(std::ptr::null_mut(), Ordering::AcqRel);
        self.transition.store(0, Ordering::Release);
        if pointer.is_null() {
            return;
        }
        // SAFETY：swap 取回 Arc 所有权；fork 子进程只有一个线程，不存在并发释放.
        let handle = unsafe { Arc::from_raw(pointer) };
        handle.close_inherited();
        self.held.store(false, Ordering::Release);
    }

    /// 调试表示；
    /// 读取 `held` 时使用 try_lock，不会阻塞在 fork 继承的锁上.
    fn __repr__(&self) -> String {
        format!(
            "RawInstanceLock(path={:?}, held={})",
            self.path.to_string_lossy(),
            self.held()
        )
    }
}

impl Drop for RawInstanceLock {
    /// 未显式 release 时关闭本进程句柄并解锁；幂等.
    fn drop(&mut self) {
        self.release();
    }
}

/// 校验已打开的锁文件只能是未被重定向的普通单链接文件.
///
/// 参数：`file` 是以 no-follow 方式打开的锁文件句柄.
/// 返回：文件满足锁文件不变量时为 `Ok(())`.
/// 错误：目录、符号链接、reparse point 或多链接文件均被拒绝.
/// 原因：检查绑定已打开句柄，避免 open 后的路径替换绕过校验.
#[cfg(unix)]
fn validate_lock_file(file: &File) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata()?;
    if !metadata.file_type().is_file() || metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "instance lock must be a regular file with exactly one hard link",
        ));
    }
    Ok(())
}

/// Windows 锁文件校验；语义与 Unix 相同，reparse tag 必须为 0.
#[cfg(windows)]
fn validate_lock_file(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{FALSE, HANDLE};
    use windows_sys::Win32::Storage::FileSystem::{
        FileAttributeTagInfo, GetFileInformationByHandle, GetFileInformationByHandleEx,
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_ATTRIBUTE_TAG_INFO,
    };
    let handle = file.as_raw_handle() as HANDLE;
    // SAFETY：结构体是 POD，全零是合法初值.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY：句柄来自仍存活的 file，输出结构在调用期间有效.
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    if ok == FALSE {
        return Err(io::Error::last_os_error());
    }
    if info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0
        || info.nNumberOfLinks != 1
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "instance lock must be a regular non-reparse file with exactly one hard link",
        ));
    }
    let mut tag: FILE_ATTRIBUTE_TAG_INFO = unsafe { std::mem::zeroed() };
    // SAFETY：句柄有效，tag 在调用期间有效且独占.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut tag as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    };
    if ok == FALSE {
        return Err(io::Error::last_os_error());
    }
    if tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 || tag.ReparseTag != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "instance lock must not be a reparse point",
        ));
    }
    Ok(())
}

/// 其他平台只能验证普通文件属性.
#[cfg(not(any(unix, windows)))]
fn validate_lock_file(file: &File) -> io::Result<()> {
    if !file.metadata()?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "instance lock must be a regular file",
        ));
    }
    Ok(())
}

/// 尝试获取 POSIX 排他锁（非阻塞）.
///
/// 参数：`file` 是已打开的文件.
/// 返回值：拿到锁为 `true`；
/// 被占用为 `false`.
/// 错误：`flock` 返回非竞争类错误.
#[cfg(unix)]
fn try_lock(file: &File) -> io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    // SAFETY：`file` 在调用期间保持打开，fd 有效；
    // flock 只读取 fd 整数，
    // 不转移所有权.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(code) if code == libc::EAGAIN || code == libc::EWOULDBLOCK || code == libc::EACCES => {
            Ok(false)
        }
        _ => Err(error),
    }
}

/// 释放 POSIX 排他锁.
///
/// 参数：`file` 是仍打开的文件；
/// 重复解锁是安全的.
#[cfg(unix)]
fn unlock(file: &File) {
    use std::os::unix::io::AsRawFd;
    // SAFETY：同 `try_lock`，fd 有效且调用不转移所有权.
    unsafe {
        libc::flock(file.as_raw_fd(), libc::LOCK_UN);
    }
}

/// 尝试获取 Windows 字节范围排他锁（非阻塞）.
///
/// 参数：`file` 是已打开的文件.
/// 返回值：拿到锁为 `true`；
/// `ERROR_LOCK_VIOLATION` 返回 `false`.
/// 错误：其他 Win32 错误转换为 `io::Error`.
#[cfg(windows)]
fn try_lock(file: &File) -> io::Result<bool> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_LOCK_VIOLATION, HANDLE};
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    // SAFETY：OVERLAPPED 是 POD，全零是合法初始状态（偏移/事件/状态均为空）.
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.Anonymous.Anonymous.Offset = LOCK_OFFSET as u32;
    let handle = file.as_raw_handle() as HANDLE;
    // SAFETY：句柄来自仍打开的 `file`；
    // OVERLAPPED 在调用期间存活且独占.
    let ok = unsafe {
        LockFileEx(
            handle,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(true);
    }
    // SAFETY：GetLastError 无前置条件，读取当前线程的最后一个 Win32 错误码.
    let code = unsafe { GetLastError() };
    if code == ERROR_LOCK_VIOLATION {
        Ok(false)
    } else {
        Err(io::Error::from_raw_os_error(code as i32))
    }
}

/// 释放 Windows 字节范围锁.
///
/// 参数：`file` 是仍打开的文件；
/// 重复解锁由系统忽略.
#[cfg(windows)]
fn unlock(file: &File) {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
    use windows_sys::Win32::System::IO::OVERLAPPED;

    // SAFETY：OVERLAPPED 是 POD，全零合法.
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.Anonymous.Anonymous.Offset = LOCK_OFFSET as u32;
    // SAFETY：句柄有效，OVERLAPPED 存活；
    // 解锁不转移所有权.
    unsafe {
        UnlockFileEx(file.as_raw_handle() as HANDLE, 0, 1, 0, &mut overlapped);
    }
}
