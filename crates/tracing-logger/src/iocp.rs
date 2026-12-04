//! Windows Overlapped I/O + IOCP 文件写入后端.
//!
//! 文件句柄用 `FILE_FLAG_OVERLAPPED` 打开并绑定 IOCP；固定槽位池（4 × 1 MiB）
//! 允许最多 4 个写请求在途。`write_all` 将批次切块写入空闲槽并提交，随后立即返回；
//! `flush`/`sync_data`/`close` 排空所有 CQE 并检查短写/错误。
//!
//! 安全边界：槽位缓冲和 OVERLAPPED 由写入器持有，pending 期间不释放/复用；
//! 超时或 Drop 时先 `CancelIoEx` 再等待取消完成，避免内核写已释放内存.

use std::fs::{File, OpenOptions};
use std::io;
use std::mem::zeroed;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::ptr;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, ERROR_IO_PENDING, FALSE, HANDLE, TRUE,
};
use windows_sys::Win32::Storage::FileSystem::{FlushFileBuffers, WriteFile, FILE_FLAG_OVERLAPPED};
use windows_sys::Win32::System::IO::{
    CancelIoEx, CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED, OVERLAPPED_0,
    OVERLAPPED_0_0,
};

/// 在途槽位数；与 io_uring 预注册缓冲槽对齐.
const SLOT_COUNT: usize = 4;
/// 单槽字节数；4 × 1 MiB 覆盖一整个 writer 批窗口.
const SLOT_BYTES: usize = 1024 * 1024;
/// 单次等待写的上限；每次超时只用于让出线程并重试.
const COMPLETION_TIMEOUT_MS: u32 = 30_000;
/// 等待一个完成包的总上限；机械盘/杀毒扫描可能让单次 1 MiB 写停顿数十秒，
/// 不能把第一次 `WAIT_TIMEOUT` 当成写入失败，否则 block 模式也会丢整批记录.
const COMPLETION_TOTAL_TIMEOUT: Duration = Duration::from_secs(300);
/// `GetQueuedCompletionStatus` 超时返回的 Win32 错误码.
const WAIT_TIMEOUT_RAW: i32 = 258;

struct Slot {
    buffer: Box<[u8]>,
    overlapped: Box<OVERLAPPED>,
    pending: bool,
    submitted_len: u32,
}

/// Overlapped + IOCP 文件写入器.
pub struct IocpWriter {
    file: File,
    /// 完成端口句柄；用 usize 保存，避免原始指针让 IocpWriter 失去 Send.
    port: usize,
    slots: Vec<Slot>,
    offset: u64,
    /// 完成包报告的错误；在下一次 write/flush 返回.
    pending_error: Option<io::Error>,
}

// SAFETY：IocpWriter 只在 FileSinkInner 的 Mutex 保护下通过 &mut 访问；
// port/槽位缓冲/OVERLAPPED 的生命周期与结构体一致，移动结构体不会移动 Box 的底层资源.
unsafe impl Send for IocpWriter {}

impl IocpWriter {
    /// 打开活动日志文件并绑定 IOCP.
    ///
    /// 参数：`path` 是日志文件路径.
    /// 返回值：可顺序写入的 IOCP 写入器.
    /// 错误：打开文件、创建完成端口或读取文件长度失败.
    /// 原因：offset 在打开时按文件长度固定，之后按完成量推进；
    /// 因此**一个文件只能有一个 IocpWriter**，多写入者会从同一 offset 覆盖.
    pub fn new(path: &std::path::Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(path)?;
        // 先读长度；失败时不创建 completion port，避免错误路径泄漏 HANDLE.
        let offset = file.metadata()?.len();
        let handle = file.as_raw_handle() as HANDLE;
        // SAFETY：handle 来自仍存活的 File；completion key 0、concurrency 0 使用系统默认.
        let port = unsafe { CreateIoCompletionPort(handle, ptr::null_mut(), 0, 0) };
        if port.is_null() {
            return Err(io::Error::last_os_error());
        }
        let slots = (0..SLOT_COUNT)
            .map(|_| Slot {
                buffer: vec![0u8; SLOT_BYTES].into_boxed_slice(),
                overlapped: Box::new(unsafe { zeroed() }),
                pending: false,
                submitted_len: 0,
            })
            .collect();
        Ok(Self {
            file,
            port: port as usize,
            slots,
            offset,
            pending_error: None,
        })
    }

    /// 顺序写入；提交后立即返回，flush/close 负责等待完成.
    ///
    /// 参数：`buf` 是完整日志批次.
    /// 返回值：所有块均已提交时返回 `Ok(())`；提交失败/上一次完成失败返回错误.
    pub fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        self.take_error()?;
        self.reap_available();
        self.take_error()?;
        let mut pos = 0usize;
        while pos < buf.len() {
            let end = (pos + SLOT_BYTES).min(buf.len());
            let index = match self.find_free_slot() {
                Some(index) => index,
                None => {
                    self.wait_one()?;
                    self.reap_available();
                    self.take_error()?;
                    self.find_free_slot()
                        .ok_or_else(|| io::Error::other("IOCP has no free slot after completion"))?
                }
            };
            self.submit_slot(index, &buf[pos..end])?;
            pos = end;
        }
        Ok(())
    }

    /// 找到空闲槽位.
    fn find_free_slot(&self) -> Option<usize> {
        self.slots.iter().position(|slot| !slot.pending)
    }

    /// 把一个块复制到槽位并提交.
    fn submit_slot(&mut self, index: usize, data: &[u8]) -> io::Result<()> {
        let len = u32::try_from(data.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "slot exceeds 4 GiB"))?;
        let offset = self.offset;
        let handle = self.file.as_raw_handle() as HANDLE;
        let slot = &mut self.slots[index];
        slot.buffer[..data.len()].copy_from_slice(data);
        // SAFETY：OVERLAPPED 是 POD；每次提交前重置，pending 期间不再修改.
        unsafe {
            *slot.overlapped = zeroed();
        }
        slot.overlapped.Anonymous = OVERLAPPED_0 {
            Anonymous: OVERLAPPED_0_0 {
                Offset: offset as u32,
                OffsetHigh: (offset >> 32) as u32,
            },
        };
        slot.submitted_len = len;
        let mut bytes = 0u32;
        let buffer_ptr = slot.buffer.as_ptr();
        let overlapped_ptr = slot.overlapped.as_mut() as *mut OVERLAPPED;
        // SAFETY：slot.buffer/overlapped 由 &mut self 持有，pending 期间不释放/复用.
        let ok = unsafe { WriteFile(handle, buffer_ptr, len, &mut bytes, overlapped_ptr) };
        if ok == FALSE {
            let error = unsafe { GetLastError() };
            if error != ERROR_IO_PENDING {
                return Err(io::Error::from_raw_os_error(error as i32));
            }
            slot.pending = true;
            self.offset = self.offset.saturating_add(u64::from(len));
            return Ok(());
        }
        if ok == TRUE {
            // 同步完成仍会向关联的完成端口投递一个 packet（未设置
            // FILE_SKIP_COMPLETION_PORT_ON_SUCCESS）。即使本次是短写，也不能把 slot
            // 当空闲复用：迟到的 packet 必须仍能匹配到这个槽位.
            // 短写按已写入字节推进 offset 并锁存错误，后续 write 返回失败；
            // 文件 sink 会按磁盘实际长度重算 size，不会继续按错误 offset 记账.
            let completed = u64::from(bytes);
            if bytes != len {
                slot.pending = true;
                self.offset = self.offset.saturating_add(completed);
                self.pending_error.get_or_insert_with(|| {
                    io::Error::new(io::ErrorKind::WriteZero, "overlapped write completed short")
                });
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "overlapped write completed short",
                ));
            }
            slot.pending = true;
            self.offset = self.offset.saturating_add(completed);
            return Ok(());
        }
        Err(io::Error::other("WriteFile returned an invalid BOOL"))
    }

    /// 非阻塞回收所有已完成 slot.
    fn reap_available(&mut self) {
        while let Some((index, bytes)) = self.try_reap_one() {
            self.finish_slot(index, bytes);
        }
    }

    /// 等待一个完成包.
    ///
    /// 单次等待超时不是 I/O 失败：机械盘、杀毒扫描或系统内存回收都可能让 1 MiB
    /// 异步写在数十秒内没有完成。这里在总上限内继续等，避免 block 模式丢整批记录；
    /// 只有总上限耗尽才返回 `TimedOut`.
    fn wait_one(&mut self) -> io::Result<()> {
        let started = Instant::now();
        loop {
            let mut bytes = 0u32;
            let mut key = 0usize;
            let mut overlapped: *mut OVERLAPPED = ptr::null_mut();
            // SAFETY：port 有效；输出指针均指向栈上变量.
            let ok = unsafe {
                GetQueuedCompletionStatus(
                    self.port as HANDLE,
                    &mut bytes,
                    &mut key,
                    &mut overlapped,
                    COMPLETION_TIMEOUT_MS,
                )
            };
            if ok == FALSE {
                let error = io::Error::last_os_error();
                if !overlapped.is_null() {
                    // 失败完成仍带非空 OVERLAPPED；必须回收该 slot 并锁存真实错误，
                    // 不能像超时一样直接返回，否则 slot 永远 pending.
                    if let Some(index) = self.slot_index(overlapped) {
                        self.fail_slot(index, error);
                    } else {
                        return Err(error);
                    }
                    return Ok(());
                }
                if error.raw_os_error() == Some(WAIT_TIMEOUT_RAW)
                    && started.elapsed() < COMPLETION_TOTAL_TIMEOUT
                {
                    continue;
                }
                return Err(error);
            }
            let index = self
                .slot_index(overlapped)
                .ok_or_else(|| io::Error::other("IOCP completion did not match a slot"))?;
            self.finish_slot(index, bytes);
            return Ok(());
        }
    }

    /// 非阻塞查询一个完成包.
    fn try_reap_one(&mut self) -> Option<(usize, u32)> {
        let mut bytes = 0u32;
        let mut key = 0usize;
        let mut overlapped: *mut OVERLAPPED = ptr::null_mut();
        // SAFETY：port 有效；0 超时只做一次非阻塞查询.
        let ok = unsafe {
            GetQueuedCompletionStatus(
                self.port as HANDLE,
                &mut bytes,
                &mut key,
                &mut overlapped,
                0,
            )
        };
        if ok != TRUE {
            if !overlapped.is_null() {
                // 失败的异步写也会投递完成包；必须把 slot 置回空闲并锁存错误,
                // 否则下一次 `write_all` 会一直等一个永远不会再来的 packet.
                if let Some(index) = self.slot_index(overlapped) {
                    self.fail_slot(index, io::Error::last_os_error());
                }
            }
            return None;
        }
        self.slot_index(overlapped).map(|index| (index, bytes))
    }

    /// 根据 OVERLAPPED 指针找到槽位.
    fn slot_index(&self, overlapped: *mut OVERLAPPED) -> Option<usize> {
        self.slots
            .iter()
            .position(|slot| std::ptr::eq(slot.overlapped.as_ref(), overlapped))
    }

    /// 处理一个失败的完成包：释放 slot 并锁存错误.
    fn fail_slot(&mut self, index: usize, error: io::Error) {
        let slot = &mut self.slots[index];
        if !slot.pending {
            return;
        }
        slot.pending = false;
        slot.submitted_len = 0;
        self.pending_error.get_or_insert(error);
    }

    /// 处理一个完成包.
    fn finish_slot(&mut self, index: usize, bytes: u32) {
        let slot = &mut self.slots[index];
        if !slot.pending {
            // 同步完成路径可能留下一个迟到包；忽略，避免把空闲槽误判为失败.
            return;
        }
        let expected = slot.submitted_len;
        slot.pending = false;
        slot.submitted_len = 0;
        if bytes == 0 || bytes != expected {
            self.pending_error.get_or_insert_with(|| {
                io::Error::new(
                    io::ErrorKind::WriteZero,
                    "overlapped write completed short or failed",
                )
            });
        }
    }

    /// 取走上一次完成错误.
    fn take_error(&mut self) -> io::Result<()> {
        match self.pending_error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// 等待所有在途 slot；flush 的唯一排空入口.
    fn drain(&mut self) -> io::Result<()> {
        let mut first_error = None;
        loop {
            self.reap_available();
            if let Err(error) = self.take_error() {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            if !self.slots.iter().any(|slot| slot.pending) {
                break;
            }
            if let Err(error) = self.wait_one() {
                if first_error.is_none() {
                    first_error = Some(error);
                }
                break;
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// flush：排空所有在途写.
    pub fn flush(&mut self) -> io::Result<()> {
        self.drain()
    }

    /// 强制刷到磁盘.
    pub fn sync_data(&mut self) -> io::Result<()> {
        self.drain()?;
        // SAFETY：handle 来自仍存活的 File.
        let ok = unsafe { FlushFileBuffers(self.file.as_raw_handle() as HANDLE) };
        if ok == FALSE {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// 当前活动文件句柄；用于比较文件身份，检测路径是否已被其他进程轮转替换.
    pub fn file(&self) -> &File {
        &self.file
    }

    /// 排空在途写，并把下一次写入定位到 `offset`.
    ///
    /// 参数：`offset` 是磁盘当前长度.
    /// 错误：在途写失败时返回该错误（offset 仍会被更新，避免继续按旧位置覆盖）.
    /// 原因：多个进程共享文件时，每个写入批次开始前都要按真实 EOF 重定位；
    /// 共享 offset 的显式写入后端必须等待上一批完成才能调整.
    pub fn set_offset(&mut self, offset: u64) -> io::Result<()> {
        let drained = self.drain();
        self.offset = offset;
        drained
    }
}

impl Drop for IocpWriter {
    fn drop(&mut self) {
        if self.port == 0 {
            return;
        }
        let handle = self.file.as_raw_handle() as HANDLE;
        for slot in &self.slots {
            if slot.pending {
                // SAFETY：overlapped 由 slot 持有；取消只影响在途请求.
                unsafe {
                    CancelIoEx(handle, slot.overlapped.as_ref());
                }
            }
        }
        let _ = self.drain();
        if self.slots.iter().any(|slot| slot.pending) {
            // 取消后仍未拿到完成包时，内核可能仍引用槽位；泄漏比释放后继续写更安全.
            let slots = std::mem::take(&mut self.slots);
            std::mem::forget(slots);
        }
        // SAFETY：port 由 CreateIoCompletionPort 返回，且只关闭一次.
        unsafe {
            CloseHandle(self.port as HANDLE);
        }
    }
}
