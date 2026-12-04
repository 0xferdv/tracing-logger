//! 发送门：生产者入队与 writer 最终排空之间的竞态边界.
//!
//! 状态机：
//! - 生产者先 `active_senders += 1`，再检查 `sends_closed` / `worker_done`；
//!   门已关则立刻回滚并返回 `None`，由调用方走 stderr 兜底.
//! - writer 置 `sends_closed = true`，再自旋等待 `active_senders == 0`；
//!   之后才开始最终排空，确保排空期间不会再有批次进入 channel.
//!
//! 内存序：登记、检查、关门、读计数全部用 `SeqCst`。
//! 这是 Dekker 式双向握手：“生产者先加计数再看门”与
//! “writer 先关门再看计数”必须落在同一全序里，才能保证至少一方看到
//! 对方的状态；任意一侧换成 Relaxed/Acquire-Release 都会留下双漏窗口.
//!
//! 对应模型测试：`tests/loom_gate.rs`。修改协议时必须先更新模型；
//! loom 把 `SeqCst` 按 `AcqRel` 建模，因此模型里用 `fence(SeqCst)`
//! 显式复刻全序，生产代码不需要额外 fence.

use std::sync::atomic::Ordering;

use super::RuntimeInner;

/// 在途发送登记；Drop 时把 `active_senders` 减回去.
pub(super) struct SendGuard<'a> {
    runtime: &'a RuntimeInner,
}

impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        self.runtime.active_senders.fetch_sub(1, Ordering::SeqCst);
    }
}

impl RuntimeInner {
    /// 登记一次 channel 发送.
    ///
    /// 返回值：`Some` 表示可以发送，guard Drop 时注销；`None` 表示 writer
    /// 已进入最终排空或已退出，调用方必须走 stderr 兜底.
    /// 原因：只靠 `worker_done` 检查会留下“检查通过、writer 排空后入队”的窗口；
    /// writer 先置 `sends_closed` 再等 `active_senders` 归零，才能封死这个窗口.
    pub(super) fn begin_send(&self) -> Option<SendGuard<'_>> {
        self.active_senders.fetch_add(1, Ordering::SeqCst);
        if self.sends_closed.load(Ordering::SeqCst) || self.worker_done.load(Ordering::Acquire) {
            self.active_senders.fetch_sub(1, Ordering::SeqCst);
            None
        } else {
            Some(SendGuard { runtime: self })
        }
    }

    /// writer 关闭发送门并等待在途发送者退出.
    ///
    /// 必须在任何最终排空之前调用；之后到达的发送会返回 `Err(records)`，
    /// 由调用方写 stderr，而不是落在无人消费的队列里.
    pub(super) fn close_sends_and_wait(&self) {
        self.sends_closed.store(true, Ordering::SeqCst);
        let mut spins = 0usize;
        while self.active_senders.load(Ordering::SeqCst) != 0 {
            if spins < 64 {
                std::hint::spin_loop();
                spins += 1;
            } else {
                std::thread::yield_now();
            }
        }
    }
}
