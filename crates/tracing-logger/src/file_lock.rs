//! 跨进程日志文件协调锁.
//!
//! 原生 IOCP / io_uring 后端按打开时缓存的 offset 写入，轮转还会 rename 活动文件；
//! 多个进程写同一文件时，仅靠进程内互斥无法避免覆盖，也无法避免一个进程轮转后
//! 另一个进程继续写旧句柄.
//!
//! `SharedFileLock` 提供阻塞的跨进程排他锁：写线程在每个写入批次前后各拿一次，
//! 批次内完成“按磁盘实际长度重定位 + 轮转 + 写入 + flush”，从而让所有进程的追加
//! 与轮转被串行化.协调锁文件是日志文件旁的 `.<file>.wlock`：只解析父目录的真实
//! 路径（目录别名/junction/符号链接目录落到同一把锁），叶文件名保持配置原样；
//! 不解析叶文件本身，避免解析瞬间撞上另一进程的轮转改名而拿到归档名的锁.
//! 点前缀加 Windows 隐藏属性让它不混进日常日志列表.
//!
//! 同一套原语也用于“归档正在压缩”的跨进程保护：压缩线程在轮转锁内打开归档并持有
//! 排他锁，其他进程移位归档前用 `try_acquire` 探测；探测失败就退避到下一轮.
//!
//! 运行期间不要手工删除 `.<file>.wlock`：锁状态挂在文件 inode 上，
//! 删除后不同进程会各自创建新文件、失去互斥；清理请在全部写日志的进程退出后进行.
//!
//! 平台语义：
//! - Unix 使用 `flock(LOCK_EX)`；锁挂在打开文件描述上，fork 子进程重新打开
//!   自己的锁文件后与父进程互斥.
//! - Windows 使用 `LockFileEx`（不加 `LOCKFILE_FAIL_IMMEDIATELY` 时阻塞等待）；
//!   锁按字节范围由内核维护，进程退出自动释放.
//!
//! 锁只在单个写入批次期间持有，不跨批次，也不在用户 `flush()` 时持有；
//! 批次之间任何进程都可以取得锁.
//!
//! 保证边界：这套协议只覆盖同样使用本库写日志的进程。外部 logrotate/copytruncate、
//! NFS 锁语义差异、被挂起或异常终止前持锁的进程都不在保证范围内；协调锁本身不设超时
//! （丢日志比等待更糟），长时间等待会以告警暴露，而不是静默卡住.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

/// 阻塞的跨进程排他锁.
///
/// 只持有锁文件句柄；锁状态由内核维护，`acquire`/`release` 是系统调用，
/// 内部没有可变状态，因此 `&self` 即可调用.
pub struct SharedFileLock {
    file: File,
}

impl SharedFileLock {
    /// 打开（必要时创建）锁文件，不立即加锁.
    ///
    /// 参数：`path` 是锁文件路径；父目录不存在时创建.
    /// 返回值：可重复加锁/解锁的句柄.
    /// 错误：父目录创建或文件打开失败.
    /// 原因：锁文件必须在写日志文件之前就绪；目录不可写属于配置/权限问题，
    /// 应在首次写入时明确失败，而不是静默降级成无协调写入.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let mut options = OpenOptions::new();
        options.create(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&path)?;
        #[cfg(windows)]
        mark_hidden(&path);
        Ok(Self { file })
    }

    /// 打开一个已存在的文件作为锁，不创建、不写入.
    ///
    /// 参数：`path` 是已有的归档或日志文件.
    /// 返回值：可加锁的只读句柄.
    /// 错误：文件不存在或无权读取.
    /// 原因：归档压缩/移位协调锁挂在归档文件本身上，不能为了加锁创建出一个空归档.
    pub fn open_existing(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).open(path)?;
        Ok(Self { file })
    }

    /// 返回内部句柄，供压缩线程通过同一句柄读取.
    ///
    /// 原因：Windows 的字节范围锁对同一文件的其他句柄同样生效；
    /// 持锁压缩时必须复用这个句柄，不能按路径重新打开.
    pub fn file(&self) -> &File {
        &self.file
    }

    /// 阻塞获取排他锁；进程内重复获取同一句柄会立即成功，因此调用方不能嵌套.
    ///
    /// 错误：系统调用失败（磁盘错误、权限变化等）.
    pub fn acquire(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            loop {
                // SAFETY：fd 来自仍存活的 File；flock 只操作该打开文件描述.
                let rc = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_EX) };
                if rc == 0 {
                    return Ok(());
                }
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Foundation::{FALSE, HANDLE};
            use windows_sys::Win32::Storage::FileSystem::{LockFileEx, LOCKFILE_EXCLUSIVE_LOCK};
            use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};
            // SAFETY：OVERLAPPED 是 POD；回调只读取字段，不持有指针.
            let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
            overlapped.Anonymous = OVERLAPPED_0 {
                Anonymous: OVERLAPPED_0_0 {
                    Offset: 0,
                    OffsetHigh: 0,
                },
            };
            // SAFETY：句柄来自仍存活的 File；overlapped 在调用期间有效.
            let ok = unsafe {
                LockFileEx(
                    self.file.as_raw_handle() as HANDLE,
                    LOCKFILE_EXCLUSIVE_LOCK,
                    0,
                    1,
                    0,
                    &mut overlapped,
                )
            };
            if ok == FALSE {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        #[cfg(not(any(unix, windows)))]
        {
            // 其他平台没有跨进程文件锁；返回明确错误，由调用方按写入失败处理.
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "cross-process file locking is not supported on this platform",
            ))
        }
    }

    /// 非阻塞获取排他锁.
    ///
    /// 返回值：拿到锁为 `true`；锁已被其他进程/句柄持有为 `false`.
    /// 错误：系统调用失败（权限变化、锁文件被替换等）.
    /// 用途：轮转移位前探测“归档是否正在被别的进程压缩”，探测失败就退避，
    /// 不能为了等压缩结束而阻塞自己的写线程.
    pub fn try_acquire(&self) -> io::Result<bool> {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            loop {
                // SAFETY：fd 来自仍存活的 File；flock 只操作该打开文件描述.
                let rc =
                    unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if rc == 0 {
                    return Ok(true);
                }
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::WouldBlock => return Ok(false),
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(error),
                }
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Foundation::{FALSE, HANDLE};
            use windows_sys::Win32::Storage::FileSystem::{
                LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
            };
            use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};
            // SAFETY：OVERLAPPED 是 POD；回调只读取字段，不持有指针.
            let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
            overlapped.Anonymous = OVERLAPPED_0 {
                Anonymous: OVERLAPPED_0_0 {
                    Offset: 0,
                    OffsetHigh: 0,
                },
            };
            // SAFETY：句柄来自仍存活的 File；overlapped 在调用期间有效.
            let ok = unsafe {
                LockFileEx(
                    self.file.as_raw_handle() as HANDLE,
                    LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                    0,
                    1,
                    0,
                    &mut overlapped,
                )
            };
            if ok != FALSE {
                return Ok(true);
            }
            let error = io::Error::last_os_error();
            // ERROR_LOCK_VIOLATION：同一字节范围已被其他句柄锁定.
            if error.raw_os_error() == Some(33) {
                return Ok(false);
            }
            Err(error)
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "cross-process file locking is not supported on this platform",
            ))
        }
    }

    /// 释放锁；未持有时是空操作.
    ///
    /// 错误被忽略：进程退出/句柄关闭时内核也会释放；日志写入失败已经由调用方计数，
    /// 这里再抛错只会掩盖原始的写入结果.
    pub fn release(&self) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // SAFETY：fd 来自仍存活的 File；解锁失败没有可恢复动作.
            unsafe {
                libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Foundation::HANDLE;
            use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
            use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};
            // SAFETY：OVERLAPPED 是 POD；解锁区域与加锁区域一致.
            let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
            overlapped.Anonymous = OVERLAPPED_0 {
                Anonymous: OVERLAPPED_0_0 {
                    Offset: 0,
                    OffsetHigh: 0,
                },
            };
            // SAFETY：句柄来自仍存活的 File；overlapped 在调用期间有效.
            unsafe {
                UnlockFileEx(
                    self.file.as_raw_handle() as HANDLE,
                    0,
                    1,
                    0,
                    &mut overlapped,
                );
            }
        }
    }
}

/// 加锁守卫；Drop 时释放，保证写入路径提前返回或 panic 都不会把锁留到进程退出.
pub struct CoordinationGuard<'a> {
    lock: &'a SharedFileLock,
}

impl<'a> CoordinationGuard<'a> {
    /// 获取锁并返回守卫.
    pub fn acquire(lock: &'a SharedFileLock) -> io::Result<Self> {
        lock.acquire()?;
        Ok(Self { lock })
    }
}

impl Drop for CoordinationGuard<'_> {
    fn drop(&mut self) {
        self.lock.release();
    }
}

/// 给新建的协调锁文件加 Windows 隐藏属性.
///
/// 失败被忽略：隐藏只是显示层优化，不能因为卷不支持属性而拒绝写日志.
#[cfg(windows)]
fn mark_hidden(path: &Path) {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileAttributesW, SetFileAttributesW, FILE_ATTRIBUTE_HIDDEN, INVALID_FILE_ATTRIBUTES,
    };
    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY：wide 以 NUL 结尾且在调用期间有效.
    let attributes = unsafe { GetFileAttributesW(wide.as_ptr()) };
    if attributes == INVALID_FILE_ATTRIBUTES || attributes & FILE_ATTRIBUTE_HIDDEN != 0 {
        return;
    }
    // SAFETY：同上；只在原属性上追加隐藏位.
    unsafe {
        SetFileAttributesW(wide.as_ptr(), attributes | FILE_ATTRIBUTE_HIDDEN);
    }
}
