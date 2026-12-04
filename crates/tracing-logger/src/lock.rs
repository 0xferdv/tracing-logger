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
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use pyo3::exceptions::PyOSError;
use pyo3::prelude::*;

/// Windows 字节范围锁的起始偏移；
/// 0..4096 保留给 PID 文本.
#[cfg(windows)]
const LOCK_OFFSET: u64 = 4096;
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

/// 获取 Rust 互斥锁；
/// 锁中毒时继续使用内部值.
///
/// 原因：锁只保护 `Option<File>`，即使持锁线程 panic，内部值仍是可用的文件句柄；
/// 让后续调用直接失败反而会把一次 panic 放大成整个进程无法释放锁.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 单实例文件锁的原生句柄.
///
/// Python 层负责“同进程可重入”的去重；
/// 本类型只保证一个 open file description
/// 上最多有一个进程持有排他锁.
#[pyclass(module = "tracing_logger._core")]
pub struct RawInstanceLock {
    /// 锁文件路径；
    /// 父目录不存在时 `acquire` 会创建.
    path: PathBuf,
    /// 持有的锁文件；
    /// `None` 表示当前进程未持有.
    file: Mutex<Option<File>>,
}

/// `acquire_without_gil` 的结果：Python 异常在重新拿到 GIL 之后再构造，
/// 这样磁盘 I/O 全程不占解释器.
enum AcquireOutcome {
    Locked(File),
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
        let mut file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            // 获取锁之前不能 truncate：否则会擦掉当前持锁进程写入的 PID.
            .truncate(false)
            .open(&self.path)
        {
            Ok(file) => file,
            Err(error) => return AcquireOutcome::Failed(error.to_string()),
        };
        match try_lock(&file) {
            Ok(true) => {}
            Ok(false) => return AcquireOutcome::Busy(self.read_owner()),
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
        AcquireOutcome::Locked(file)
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
    fn read_owner(&self) -> String {
        for attempt in 0..OWNER_READ_ATTEMPTS {
            if let Ok(mut file) = File::open(&self.path) {
                let mut text = String::new();
                if file.read_to_string(&mut text).is_ok() {
                    let text = text.trim().to_string();
                    if !text.is_empty() {
                        return text;
                    }
                }
            }
            if attempt + 1 < OWNER_READ_ATTEMPTS {
                std::thread::sleep(OWNER_READ_DELAY);
            }
        }
        String::new()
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
            file: Mutex::new(None),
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
        // fork 子进程可能继承一把永远锁住的 Mutex；
        // 健康/查询调用按“已持有”处理，
        // 不要死锁.
        match self.file.try_lock() {
            Ok(slot) => slot.is_some(),
            Err(_) => true,
        }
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
        {
            let slot = lock(&self.file);
            if slot.is_some() {
                return Ok(());
            }
        }
        // 建目录 / 开文件 / 抢锁 / 写 PID / fsync 都是磁盘 I/O，可能慢到秒级
        // （网络盘、杀毒软件）.
        // 期间必须释放 GIL：否则一个服务在慢盘上装配，
        // 其它服务连 get_logger 都只能排队等解释器.
        let outcome = py.detach(|| self.acquire_without_gil());
        match outcome {
            AcquireOutcome::Locked(file) => {
                let mut slot = lock(&self.file);
                if slot.is_some() {
                    // 并发的另一次 acquire 已经先放进去了：本次句柄多余，放掉即可.
                    drop(slot);
                    unlock(&file);
                    return Ok(());
                }
                *slot = Some(file);
                Ok(())
            }
            AcquireOutcome::Busy(owner) => {
                // 同一进程内两个线程可能同时越过开头的 try-lock：
                // 先拿到锁的线程已经填入 `self.file`，后到者应幂等成功，
                // 不能把“自己进程已持有”误报成外部进程占用.
                if lock(&self.file).is_some() {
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
        let mut slot = lock(&self.file);
        if let Some(file) = slot.take() {
            // 解锁前清掉 PID 文本：下一个进程拿到锁到写入自己 PID 之间有极短窗口，
            // 竞争者在此时探测到 Busy 会读到上一任持有者的过期 PID；
            // 清空后它只会看到 "owner pid unavailable"，不会误报.
            let _ = file.set_len(0);
            unlock(&file);
            // unlock 后再 drop 句柄是有意的；
            // 两者都会释放内核锁.
        }
    }

    /// fork 子进程：只关闭继承的描述符，不解锁.
    ///
    /// `flock` 绑定在父子进程共享的 open file description 上，子进程解锁会连带释放父进程的锁.
    fn close_after_fork(&self) {
        // 用 try_lock：fork 瞬间可能有其他线程持有这把锁；
        // 子进程不能阻塞在继承锁上.
        if let Ok(mut slot) = self.file.try_lock() {
            if let Some(file) = slot.take() {
                drop(file);
            }
        }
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
