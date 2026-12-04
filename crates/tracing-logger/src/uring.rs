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
        })
    }

    /// 顺序写入；提交后立即返回，flush/close 负责等待完成.
    ///
    /// 参数：`buf` 是完整日志批次.
    /// 返回值：所有块均已提交时 `Ok(())`；提交/上一次完成失败返回错误.
    pub fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if self.poisoned {
            return Err(io::Error::other(
                "io_uring writer is poisoned after a failed submit",
            ));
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
                    self.find_free_slot().ok_or_else(|| {
                        io::Error::other("io_uring has no free slot after completion")
                    })?
                }
            };
            self.submit_slot(index, &buf[pos..end])?;
            pos = end;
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
        slot.submitted_len = 0;
        if result < 0 {
            self.pending_error
                .get_or_insert_with(|| io::Error::from_raw_os_error(-result));
            return;
        }
        if result == 0 || result as u32 != expected {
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

    /// flush：排空所有在途写.
    pub fn flush(&mut self) -> io::Result<()> {
        self.drain()
    }

    /// 对当前文件执行 `fdatasync`.
    pub fn sync_data(&mut self) -> io::Result<()> {
        self.drain()?;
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
    /// 错误：在途写失败时返回该错误（offset 仍会被更新，避免继续按旧位置覆盖）.
    /// 原因：多个进程共享文件时，每个写入批次开始前都要按真实 EOF 重定位；
    /// 共享 offset 的显式写入后端必须等待上一批完成才能调整.
    pub fn set_offset(&mut self, offset: u64) -> io::Result<()> {
        let drained = self.drain();
        self.offset = offset;
        drained
    }
}

impl Drop for UringWriter {
    fn drop(&mut self) {
        let _ = self.drain();
        // 固定缓冲按 RLIMIT_MEMLOCK 记账；ring 退出可能延迟回收，若下一次
        // open 紧接着申请 4 MiB，默认 8 MiB 限额下注册会失败并退化为 buffered.
        // 显式注销让页在本次关闭时就解锁，而不是等内核异步释放 ring 上下文.
        let _ = self.ring.submitter().unregister_buffers();
    }
}

#[cfg(test)]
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
