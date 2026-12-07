//! Linux `io_uring` 文件写入后端.
//!
//! 4 × 1 MiB 预注册固定缓冲 + `IORING_OP_WRITE_FIXED`；`write_all` 把批次切块写入
//! 空闲槽并提交后返回，`flush`/`close` 排空 CQE 并检查短写/错误。
//!
//! 安全边界：槽位缓冲由 `UringWriter` 持有，pending 期间不释放/复用；ring 先于缓冲
//! 销毁，保证 `register_buffers` 的地址在注册期间有效.

#[cfg(test)]
use std::cell::Cell;
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, RawFd};

use io_uring::{opcode, types, IoUring};

/// 提交队列深度.
const RING_ENTRIES: u32 = 16;
/// 在途固定缓冲槽位数.
const SLOT_COUNT: usize = 4;
/// 单槽字节数；4 × 1 MiB 覆盖一整批.
const SLOT_BYTES: usize = 1024 * 1024;

// 测试注入：模拟固定缓冲注册失败，验证失败路径不会改动 `O_APPEND`.
//
// 用线程本地标志，避免与同一测试进程里并行运行的 sink 用例互相干扰.
#[cfg(test)]
thread_local! {
    static FAIL_REGISTRATION: Cell<bool> = const { Cell::new(false) };
}

struct Slot {
    buffer: Box<[u8]>,
    pending: bool,
    submitted_len: u32,
    /// 当前批次内相对偏移；完成顺序无关，按它恢复连续前缀.
    batch_offset: usize,
    /// CQE 实际写入字节数；失败或短写时用于截断后续越界数据.
    completed_len: u32,
}

/// 单个异步批次的恢复状态.
///
/// 字段只在对应批次的 CQE 全部回收后 finalize；暂时性等待失败不能清空这些状态，
/// 否则下一次 write 会把新数据接到尚未截断的旧批次后面.
struct BatchState {
    /// 已由 CQE 确认的连续前缀字节数.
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
    /// - `pending` 表示是否仍有未回收 CQE.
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
                    io::ErrorKind::Interrupted,
                    "io_uring batch still has pending CQEs",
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
                format!("failed to roll back partial io_uring batch: {error}"),
            ));
        }
        *offset = target;
        self.finalized = true;
        Ok(())
    }
}

/// 基于 io_uring 的文件写入器.
pub struct UringWriter {
    ring: IoUring,
    slots: Vec<Slot>,
    file: File,
    offset: u64,
    /// CQE 报告的错误；在下一次 write/flush 返回.
    pending_error: Option<io::Error>,
    /// submit 失败后 SQE 可能仍在 ring 中，不能再复用槽位或推进 offset.
    poisoned: bool,
    /// 当前批次的完成与回滚状态.
    batch: BatchState,
}

impl UringWriter {
    /// 用已有文件句柄创建 io_uring 写入器.
    ///
    /// 参数：`file` 是已打开的活动日志文件.
    /// 返回值：持有独立 fd、4 个固定槽位的写入器.
    /// 错误：fd 克隆、ring 初始化或固定缓冲注册失败；失败时不会改动
    /// `file` 的 `O_APPEND`，调用方可安全退回 buffered.
    /// 原因：显式 offset 写入要求文件独占；第二个写入者会从同一长度开始覆盖.
    pub fn new(file: &File) -> io::Result<Self> {
        let file = file.try_clone()?;
        let offset = file.metadata()?.len();
        let ring = IoUring::new(RING_ENTRIES)?;
        let slots: Vec<Slot> = (0..SLOT_COUNT)
            .map(|_| Slot {
                buffer: vec![0u8; SLOT_BYTES].into_boxed_slice(),
                pending: false,
                submitted_len: 0,
                batch_offset: usize::MAX,
                completed_len: 0,
            })
            .collect();
        let iovecs: Vec<libc::iovec> = slots
            .iter()
            .map(|slot| libc::iovec {
                iov_base: slot.buffer.as_ptr() as *mut libc::c_void,
                iov_len: slot.buffer.len(),
            })
            .collect();
        // 测试注入点：在真实注册之前失败，锁住“注册失败不得清除 O_APPEND”的顺序.
        #[cfg(test)]
        if FAIL_REGISTRATION.with(|flag| flag.replace(false)) {
            return Err(io::Error::other(
                "injected io_uring buffer registration failure",
            ));
        }
        // SAFETY：槽位缓冲由 UringWriter 持有；ring 先于 slots 销毁，注册地址有效.
        unsafe {
            ring.submitter().register_buffers(&iovecs)?;
        }
        // 所有可能失败的初始化完成后再清除 O_APPEND；显式 offset 写入要求内核
        // 不忽略 offset.
        // 原因：fcntl 修改的是共享的 open file description.若在
        // register_buffers 之前清除，注册失败（例如 CI 上 memlock 紧张）后
        // Auto 后端会复用同一个描述符退回 BufWriter，而它已失去 O_APPEND，
        // 会从位置 0 写入并覆盖已有日志.
        // SAFETY：fd 有效；fcntl 只读取/设置 open file description 标志.
        unsafe {
            let fd = file.as_raw_fd();
            let flags = libc::fcntl(fd, libc::F_GETFL);
            if flags < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::fcntl(fd, libc::F_SETFL, flags & !libc::O_APPEND) < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(Self {
            ring,
            slots,
            file,
            offset,
            pending_error: None,
            poisoned: false,
            batch: BatchState::new(offset),
        })
    }

    /// 顺序写入；返回已提交的字节数和首个错误.
    ///
    /// 参数：`buf` 是完整日志批次.
    /// 返回值：已复制到固定槽并提交的字节数，以及提交/完成错误.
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
                            io::Error::other("io_uring has no free slot after completion")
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
    /// 返回：已由 CQE 确认的字节数和首个错误.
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
                "io_uring writer is poisoned after a failed submit or batch rollback",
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

    fn find_free_slot(&self) -> Option<usize> {
        self.slots.iter().position(|slot| !slot.pending)
    }

    /// 把一个块复制到固定槽位并提交.
    fn submit_slot(&mut self, index: usize, data: &[u8]) -> io::Result<()> {
        let len = u32::try_from(data.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "slot exceeds 4 GiB"))?;
        let offset = self.offset;
        let slot = &mut self.slots[index];
        slot.buffer[..data.len()].copy_from_slice(data);
        slot.submitted_len = len;
        slot.batch_offset = self.batch.submitted;
        slot.completed_len = 0;
        let entry = opcode::WriteFixed::new(
            types::Fd(self.file.as_raw_fd()),
            slot.buffer.as_ptr(),
            len,
            u16::try_from(index).map_err(|_| io::Error::other("slot index exceeds u16"))?,
        )
        .offset(offset)
        .build()
        .user_data(index as u64);
        // SAFETY：entry 的 fd/buffer/len 在提交时有效；ring 由 &mut self 独占.
        unsafe {
            self.ring
                .submission()
                .push(&entry)
                .map_err(|_| io::Error::other("io_uring submission queue is full"))?;
        }
        slot.pending = true;
        let submitted = match self.ring.submit() {
            Ok(submitted) => submitted,
            Err(error) => {
                self.poisoned = true;
                return Err(error);
            }
        };
        if submitted == 0 {
            self.poisoned = true;
            return Err(io::Error::other(
                "io_uring accepted the SQE but submitted nothing",
            ));
        }
        self.offset = self.offset.saturating_add(u64::from(len));
        self.batch.submitted = self.batch.submitted.saturating_add(data.len());
        Ok(())
    }

    fn next_completion(&mut self) -> Option<(usize, i32)> {
        let mut completion = self.ring.completion();
        completion
            .next()
            .map(|entry| (entry.user_data() as usize, entry.result()))
    }

    fn reap_available(&mut self) {
        while let Some((index, bytes)) = self.next_completion() {
            self.finish_slot(index, bytes);
        }
    }

    fn wait_one(&mut self) -> io::Result<()> {
        if let Some((index, bytes)) = self.next_completion() {
            self.finish_slot(index, bytes);
            return Ok(());
        }
        self.ring.submit_and_wait(1)?;
        let (index, bytes) = self
            .next_completion()
            .ok_or_else(|| io::Error::other("io_uring completed without a CQE"))?;
        self.finish_slot(index, bytes);
        Ok(())
    }

    fn finish_slot(&mut self, index: usize, result: i32) {
        let Some(slot) = self.slots.get_mut(index) else {
            self.pending_error
                .get_or_insert_with(|| io::Error::other("io_uring CQE has unknown slot"));
            return;
        };
        if !slot.pending {
            return;
        }
        let expected = slot.submitted_len;
        slot.pending = false;
        if result < 0 {
            slot.completed_len = 0;
            self.pending_error
                .get_or_insert_with(|| io::Error::from_raw_os_error(-result));
            return;
        }
        let completed = u32::try_from(result).unwrap_or(0);
        slot.completed_len = completed;
        if result == 0 || completed != expected {
            self.pending_error.get_or_insert_with(|| {
                io::Error::new(
                    io::ErrorKind::WriteZero,
                    "io_uring write completed short or failed",
                )
            });
        }
    }

    fn take_error(&mut self) -> io::Result<()> {
        match self.pending_error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn drain(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "io_uring writer is poisoned after a failed submit",
            ));
        }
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

    /// 对当前文件执行 `fdatasync`；先恢复批次，避免同步失败孔洞后的越界尾部.
    pub fn sync_data(&mut self) -> io::Result<()> {
        self.recover_batch()?;
        self.file.sync_data()
    }

    /// 当前活动文件的原始 fd，供 fork 子进程 `/dev/null` 重定向使用.
    pub fn raw_fd(&self) -> RawFd {
        self.file.as_raw_fd()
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

impl Drop for UringWriter {
    fn drop(&mut self) {
        // 关闭前也必须截断失败孔洞，不能把越界尾部留在磁盘上.
        let _ = self.recover_batch();
        // 固定缓冲按 RLIMIT_MEMLOCK 记账；ring 退出可能延迟回收，若下一次
        // open 紧接着申请 4 MiB，默认 8 MiB 限额下注册会失败并退化为 buffered.
        // 显式注销让页在本次关闭时就解锁，而不是等内核异步释放 ring 上下文.
        let _ = self.ring.submitter().unregister_buffers();
    }
}

#[cfg(test)]
mod batch_recovery_tests {
    use super::*;

    /// 构造暂时性 CQE 等待失败.
    fn interrupted() -> io::Error {
        io::Error::from_raw_os_error(libc::EINTR)
    }

    #[test]
    fn transient_drain_keeps_batch_until_out_of_order_short_write_is_finalized() {
        // Arrange：第一块完整、第二块短写、第三块越界成功；先模拟 EINTR.
        let mut batch = BatchState::new(100);
        batch.submitted = 12;
        let mut offset = 112;
        let old = [(0, 4, 4), (4, 4, 2), (8, 4, 4), (usize::MAX, 0, 0)];

        // Act：仍有 pending 时不得清空旧批次或推进 offset.
        let first = batch.recover(true, Err(interrupted()), old, &mut offset, |_| {
            panic!("pending batch must not be truncated")
        });

        // Assert：保留恢复状态，等待重试.
        assert_eq!(
            first.err().map(|error| error.kind()),
            Some(io::ErrorKind::Interrupted)
        );
        assert_eq!(
            (batch.base, batch.submitted, batch.completed_bytes),
            (100, 12, 0)
        );
        assert!(!batch.finalized);
        assert_eq!(offset, 112);

        // Act：重试回收全部 CQE，完成错误仍需先截断到连续前缀.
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
        // Arrange：CQE 乱序但全部完整，第一次等待被 EINTR 打断.
        let mut batch = BatchState::new(40);
        batch.submitted = 12;
        let mut offset = 52;
        let slots = [(8, 4, 4), (0, 4, 4), (usize::MAX, 0, 0), (4, 4, 4)];

        // Act.
        assert!(batch
            .recover(true, Err(interrupted()), slots, &mut offset, |_| {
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

        // Act：Drop 收尾复用 recover，完成错误不能阻止截断.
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

// Miri 隔离模式不提供宿主文件系统，io_uring 文件用例留在普通测试中.
#[cfg(all(test, not(miri)))]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    /// 生成单次用例独占的临时文件路径.
    fn temp_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "tracing-uring-append-{}-{nanos}.log",
            std::process::id()
        ))
    }

    /// 注册失败后必须保留 O_APPEND，供 buffered 回退继续追加.
    #[test]
    fn registration_failure_keeps_append_flag() {
        let path = temp_path();
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .expect("open append file");
        file.write_all(b"existing\n").expect("seed file");

        FAIL_REGISTRATION.with(|flag| flag.set(true));
        let result = UringWriter::new(&file);
        FAIL_REGISTRATION.with(|flag| flag.set(false));
        assert!(result.is_err(), "injected registration must fail");

        // SAFETY：fd 来自仍然存活的 file；fcntl 只读取标志.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0, "F_GETFL failed: {}", io::Error::last_os_error());
        assert_ne!(
            flags & libc::O_APPEND,
            0,
            "failed io_uring setup must leave O_APPEND set for the buffered fallback"
        );
        let _ = std::fs::remove_file(&path);
    }
}
