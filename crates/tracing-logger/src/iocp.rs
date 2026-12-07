//! Windows Overlapped I/O + IOCP 文件写入后端.
//!
//! 文件句柄用 `FILE_FLAG_OVERLAPPED` 打开并绑定 IOCP；固定槽位池（4 × 1 MiB）
//! 允许最多 4 个写请求在途。`write_all` 将批次切块写入空闲槽并提交，随后立即返回；
//! `flush`/`sync_data`/`close` 排空所有 CQE 并检查短写/错误。
//!
//! 安全边界：槽位缓冲和 OVERLAPPED 由写入器持有，pending 期间不释放/复用；
//! 超时或 Drop 时先 `CancelIoEx` 再等待取消完成，避免内核写已释放内存.

use std::fs::File;
use std::io;
use std::mem::zeroed;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::ptr;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, ERROR_IO_PENDING, FALSE, HANDLE, INVALID_HANDLE_VALUE, TRUE,
};
use windows_sys::Win32::Storage::FileSystem::{
    FlushFileBuffers, ReOpenFile, WriteFile, FILE_FLAG_OVERLAPPED, FILE_GENERIC_WRITE,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
};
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
    /// 当前批次内相对偏移；完成包可能乱序，按它恢复连续前缀.
    batch_offset: usize,
    /// 完成包报告的实际字节数；失败时为 0.
    completed_len: u32,
}

/// 单个异步批次的恢复状态.
///
/// 字段只在对应批次的完成包全部回收后 finalize；暂时性等待失败不能清空这些状态，
/// 否则下一次 write 会把新数据接到尚未截断的旧批次后面.
struct BatchState {
    /// 已由完成包确认的连续前缀字节数.
    completed_bytes: usize,
    /// 当前批次在文件中的起始 offset.
    base: u64,
    /// 当前批次已提交的槽位总字节数.
    submitted: usize,
    /// 是否已提交新批次；finalized 的旧批次不能被再次截断.
    finalized: bool,
    /// 文件截断失败后，offset 不再可信，写入器必须永久拒绝新批次.
    rollback_failed: bool,
}

impl BatchState {
    /// 创建空批次状态.
    fn new(offset: u64) -> Self {
        Self {
            completed_bytes: 0,
            base: offset,
            submitted: 0,
            finalized: false,
            rollback_failed: false,
        }
    }

    /// 在旧批次恢复完成后开始新批次.
    fn begin(&mut self, offset: u64) {
        *self = Self {
            completed_bytes: 0,
            base: offset,
            submitted: 0,
            finalized: false,
            rollback_failed: false,
        };
    }

    /// 排空旧批次，必要时截断失败孔洞，再推进写入 offset.
    ///
    /// 参数：
    /// - `pending` 表示是否仍有未回收完成包.
    /// - `drained` 是本次排空结果；完成错误也必须先 finalize 再返回.
    /// - `slots` 每项为 `(批次内偏移, 提交长度, 完成长度)`.
    /// - `offset` 是写入器当前 offset，仅在截断成功后更新.
    /// - `truncate` 执行文件截断，供测试注入失败.
    ///
    /// 返回：排空或截断的首个错误；截断错误优先，因为它使文件位置不再可信.
    /// 原因：暂时性等待失败时保留整个旧批次，重试成功后才能清空槽位元数据.
    fn recover(
        &mut self,
        pending: bool,
        drained: io::Result<()>,
        slots: [(usize, usize, usize); SLOT_COUNT],
        offset: &mut u64,
        truncate: impl FnOnce(u64) -> io::Result<()>,
    ) -> io::Result<()> {
        if pending {
            return match drained {
                Err(error) => Err(error),
                Ok(()) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "IOCP batch still has pending completions",
                )),
            };
        }
        let finalized = self.finalize(slots, offset, truncate);
        match (drained, finalized) {
            (Err(error), Ok(())) => Err(error),
            (_, Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    /// 计算连续完成前缀，并截断其后越界写出的数据.
    ///
    /// 参数：`slots` 是固定槽位的批次元数据；`offset` 仅在截断成功后更新；
    /// `truncate` 接收回滚后的目标长度.
    /// 返回：截断错误；已完成批次不执行截断.
    /// 原因：完成顺序不等于提交顺序，必须按 batch_offset 还原连续前缀.
    fn finalize(
        &mut self,
        slots: [(usize, usize, usize); SLOT_COUNT],
        offset: &mut u64,
        truncate: impl FnOnce(u64) -> io::Result<()>,
    ) -> io::Result<()> {
        if self.finalized {
            return Ok(());
        }
        self.completed_bytes = crate::completion::contiguous_completed_prefix(slots);
        if self.completed_bytes >= self.submitted {
            self.finalized = true;
            return Ok(());
        }
        let target = self.base.saturating_add(self.completed_bytes as u64);
        if let Err(error) = truncate(target) {
            self.completed_bytes = 0;
            self.rollback_failed = true;
            return Err(io::Error::new(
                error.kind(),
                format!("failed to roll back partial IOCP batch: {error}"),
            ));
        }
        *offset = target;
        self.finalized = true;
        Ok(())
    }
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
    /// 当前批次的完成与回滚状态.
    batch: BatchState,
    /// 回滚失败后不能继续按未知 offset 写入.
    poisoned: bool,
}

// SAFETY：IocpWriter 只在 FileSinkInner 的 Mutex 保护下通过 &mut 访问；
// port/槽位缓冲/OVERLAPPED 的生命周期与结构体一致，移动结构体不会移动 Box 的底层资源.
unsafe impl Send for IocpWriter {}

impl IocpWriter {
    /// 用已校验的活动日志句柄创建 IOCP 写入器.
    ///
    /// 参数：`file` 是首次校验并打开的活动日志句柄.
    /// 返回值：持有同一文件的 overlapped 句柄、4 个固定槽位的写入器.
    /// 错误：重开句柄、创建完成端口或读取文件长度失败.
    /// 原因：`ReOpenFile` 绑定同一文件对象，既保留 no-follow 校验结果，
    /// 又避免二次按路径打开引入 TOCTOU；失败时原句柄仍可回退 buffered.
    pub fn new(file: &File) -> io::Result<Self> {
        let original = file.as_raw_handle() as HANDLE;
        // SAFETY: original 在调用期间有效；返回句柄成功后立即交给 File 独占拥有.
        let reopened = unsafe {
            ReOpenFile(
                original,
                FILE_GENERIC_WRITE,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                FILE_FLAG_OVERLAPPED,
            )
        };
        if reopened == INVALID_HANDLE_VALUE || reopened.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: ReOpenFile 成功返回新拥有的句柄，此前没有其他代码释放它.
        let file = unsafe { File::from_raw_handle(reopened) };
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
                batch_offset: usize::MAX,
                completed_len: 0,
            })
            .collect();
        Ok(Self {
            file,
            port: port as usize,
            slots,
            offset,
            pending_error: None,
            batch: BatchState::new(offset),
            poisoned: false,
        })
    }

    /// 顺序写入；返回已提交的字节数和首个错误.
    ///
    /// 参数：`buf` 是完整日志批次.
    /// 返回值：已复制到槽位并提交的字节数，以及提交/完成错误.
    /// 原因：部分提交失败时调用方必须只移除已提交前缀，重试不能重复写出.
    pub fn write_prefix(&mut self, buf: &[u8]) -> (usize, Option<io::Error>) {
        let mut pos = 0usize;
        let result = (|| -> io::Result<()> {
            if buf.is_empty() {
                return Ok(());
            }
            self.recover_batch()?;
            self.batch.begin(self.offset);
            for slot in &mut self.slots {
                slot.batch_offset = usize::MAX;
                slot.submitted_len = 0;
                slot.completed_len = 0;
            }
            while pos < buf.len() {
                let end = (pos + SLOT_BYTES).min(buf.len());
                let index = match self.find_free_slot() {
                    Some(index) => index,
                    None => {
                        self.wait_one()?;
                        self.reap_available();
                        self.take_error()?;
                        self.find_free_slot().ok_or_else(|| {
                            io::Error::other("IOCP has no free slot after completion")
                        })?
                    }
                };
                self.submit_slot(index, &buf[pos..end])?;
                pos = end;
            }
            Ok(())
        })();
        (pos, result.err())
    }

    /// 排空当前批次并返回实际完成字节数.
    ///
    /// 返回：已由完成包确认的字节数和首个错误.
    /// 原因：提交成功不代表落盘成功；短写/失败时调用方只能移除真正完成的前缀.
    pub fn flush_prefix(&mut self) -> (usize, Option<io::Error>) {
        let error = self.recover_batch().err();
        (self.batch.completed_bytes, error)
    }

    /// 排空旧批次并 finalize；仍有 pending 时保留全部恢复状态.
    ///
    /// 返回：排空或回滚错误；回滚失败会锁存 poisoned，禁止继续写入.
    /// 原因：write 与 flush 共用同一入口，避免新批次绕过尚未完成的截断.
    fn recover_batch(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "IOCP writer is poisoned after a failed batch rollback",
            ));
        }
        let drained = self.drain();
        let pending = self.slots.iter().any(|slot| slot.pending);
        let slots: [(usize, usize, usize); SLOT_COUNT] = std::array::from_fn(|index| {
            let slot = &self.slots[index];
            (
                slot.batch_offset,
                slot.submitted_len as usize,
                slot.completed_len as usize,
            )
        });
        if let Err(error) =
            self.batch
                .recover(pending, drained, slots, &mut self.offset, |target| {
                    self.file.set_len(target)
                })
        {
            if self.batch.rollback_failed {
                self.poisoned = true;
            }
            return Err(error);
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
        slot.batch_offset = self.batch.submitted;
        slot.completed_len = 0;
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
            self.batch.submitted = self.batch.submitted.saturating_add(data.len());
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
                self.batch.submitted = self.batch.submitted.saturating_add(data.len());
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
            self.batch.submitted = self.batch.submitted.saturating_add(data.len());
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
        slot.completed_len = 0;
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
        slot.completed_len = bytes;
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

    /// flush：排空并 finalize 当前批次，失败孔洞后的越界数据会被截断.
    pub fn flush(&mut self) -> io::Result<()> {
        self.recover_batch()
    }

    /// 强制刷到磁盘；先恢复批次，避免同步失败孔洞后的越界尾部.
    pub fn sync_data(&mut self) -> io::Result<()> {
        self.recover_batch()?;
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
    /// 错误：排空或回滚失败；offset 保持可恢复位置，只有成功后才允许重定位.
    /// 原因：多个进程共享文件时，每个写入批次开始前都要按真实 EOF 重定位；
    /// 共享 offset 的显式写入后端必须等待上一批完成并截断后才能调整.
    pub fn set_offset(&mut self, offset: u64) -> io::Result<()> {
        self.recover_batch()?;
        self.offset = offset;
        Ok(())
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
        // 取消后仍走统一恢复入口，确保失败孔洞后的越界尾部在关闭前被截断.
        let _ = self.recover_batch();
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

#[cfg(test)]
mod batch_recovery_tests {
    use super::*;

    /// 构造 IOCP 等待暂时失败.
    fn wait_timeout() -> io::Error {
        io::Error::from_raw_os_error(WAIT_TIMEOUT_RAW)
    }

    #[test]
    fn transient_drain_keeps_batch_until_out_of_order_short_write_is_finalized() {
        // Arrange：第一块完整、第二块短写、第三块越界成功；先模拟等待超时.
        let mut batch = BatchState::new(100);
        batch.submitted = 12;
        let mut offset = 112;
        let old = [(0, 4, 4), (4, 4, 2), (8, 4, 4), (usize::MAX, 0, 0)];

        // Act：仍有 pending 时不得清空旧批次或推进 offset.
        let first = batch.recover(true, Err(wait_timeout()), old, &mut offset, |_| {
            panic!("pending batch must not be truncated")
        });

        // Assert：保留恢复状态，等待重试.
        assert_eq!(
            first.err().map(|error| error.kind()),
            Some(io::ErrorKind::TimedOut)
        );
        assert_eq!(
            (batch.base, batch.submitted, batch.completed_bytes),
            (100, 12, 0)
        );
        assert!(!batch.finalized);
        assert_eq!(offset, 112);

        // Act：重试回收全部完成包，完成错误仍需先截断到连续前缀.
        let mut truncated_to = None;
        let retry = batch.recover(
            false,
            Err(io::ErrorKind::WriteZero.into()),
            old,
            &mut offset,
            |target| {
                truncated_to = Some(target);
                Ok(())
            },
        );

        // Assert：失败孔洞后的 4 字节被截断，新批次从 106 开始.
        assert_eq!(
            retry.err().map(|error| error.kind()),
            Some(io::ErrorKind::WriteZero)
        );
        assert_eq!(truncated_to, Some(106));
        assert_eq!((batch.completed_bytes, offset), (6, 106));
        assert!(batch.finalized);

        // Act：下一次 write 先恢复旧批次，再开始新批次.
        assert!(batch
            .recover(false, Ok(()), old, &mut offset, |_| {
                panic!("finalized batch must not be truncated twice")
            })
            .is_ok());
        batch.begin(offset);
        batch.submitted = 3;
        let new = [
            (0, 3, 3),
            (usize::MAX, 0, 0),
            (usize::MAX, 0, 0),
            (usize::MAX, 0, 0),
        ];
        assert!(batch
            .recover(false, Ok(()), new, &mut offset, |_| Ok(()))
            .is_ok());
        assert_eq!((batch.base, batch.completed_bytes, offset), (106, 3, 106));
    }

    #[test]
    fn transient_drain_retry_finalizes_complete_batch_before_reusing_slots() {
        // Arrange：完成包乱序但全部完整，第一次等待超时.
        let mut batch = BatchState::new(40);
        batch.submitted = 12;
        let mut offset = 52;
        let slots = [(8, 4, 4), (0, 4, 4), (usize::MAX, 0, 0), (4, 4, 4)];

        // Act.
        assert!(batch
            .recover(true, Err(wait_timeout()), slots, &mut offset, |_| {
                panic!("complete batch must not be truncated")
            })
            .is_err());
        assert!(batch
            .recover(false, Ok(()), slots, &mut offset, |_| {
                panic!("complete batch must not be truncated")
            })
            .is_ok());

        // Assert：旧批次 finalize 后才允许 begin，新批次从完整旧批次末尾开始.
        batch.begin(offset);
        batch.submitted = 2;
        assert!(batch
            .recover(
                false,
                Ok(()),
                [
                    (0, 2, 2),
                    (usize::MAX, 0, 0),
                    (usize::MAX, 0, 0),
                    (usize::MAX, 0, 0)
                ],
                &mut offset,
                |_| Ok(())
            )
            .is_ok());
        assert_eq!((batch.base, batch.completed_bytes, offset), (52, 2, 52));
    }

    #[test]
    fn drop_recovery_truncates_tail_after_failed_hole() {
        // Arrange：Drop 前首块失败、第三块已越界写出，模拟最终持久写失败.
        let mut batch = BatchState::new(50);
        batch.submitted = 12;
        let mut offset = 62;
        let slots = [(0, 4, 0), (4, 4, 4), (8, 4, 4), (usize::MAX, 0, 0)];
        let mut truncated_to = None;

        // Act：CancelIoEx 后的 Drop 收尾复用 recover，完成错误不能阻止截断.
        let result = batch.recover(
            false,
            Err(io::ErrorKind::WriteZero.into()),
            slots,
            &mut offset,
            |target| {
                truncated_to = Some(target);
                Ok(())
            },
        );

        // Assert：越界尾部被截到失败洞之前，offset 与 finalized 状态一致.
        assert!(result.is_err());
        assert_eq!(truncated_to, Some(50));
        assert_eq!((batch.completed_bytes, offset), (0, 50));
        assert!(batch.finalized);
        assert!(!batch.rollback_failed);
    }

    #[test]
    fn failed_rollback_preserves_state_and_never_advances_offset() {
        // Arrange：首块失败，后续成功数据必须截断，但注入 set_len 失败.
        let mut batch = BatchState::new(20);
        batch.submitted = 8;
        let mut offset = 28;
        let slots = [(0, 4, 0), (4, 4, 4), (usize::MAX, 0, 0), (usize::MAX, 0, 0)];

        // Act.
        let result = batch.recover(false, Ok(()), slots, &mut offset, |_| {
            Err(io::Error::other("injected truncate failure"))
        });

        // Assert：错误路径保留 base/submitted，且 offset 不越过失败洞.
        assert!(result.is_err());
        assert!(batch.rollback_failed);
        assert!(!batch.finalized);
        assert_eq!(
            (batch.base, batch.submitted, batch.completed_bytes, offset),
            (20, 8, 0, 28)
        );
    }
}
