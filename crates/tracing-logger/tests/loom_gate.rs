//! 发送门协议的 loom 模型.
//!
//! 生产代码在 `src/py_runtime/gate.rs`：
//! 生产者 `active_senders += 1` → 检查 `sends_closed` / `worker_done` → 入队 →
//! guard Drop 时注销；writer 置 `sends_closed` → 等待 `active_senders == 0` →
//! 开始最终排空. 这是 Dekker 式双向握手，全部操作必须是 `SeqCst`.
//!
//! 模型用 `fence(SeqCst)` 显式复刻 SeqCst 全序：loom 当前把 `SeqCst`
//! 访问按 `AcqRel` 处理（见 loom README “Unsupported features”），
//! 纯 SeqCst 的 Dekker 握手会产生假报警；`fence(SeqCst)` 在 loom 中是
//! 完整支持的，用它把“加计数/关门 → 检查对方”的两组访问串进同一全序.
//!
//! 验证两条不变量：
//! 1. writer 关门完成后，新的发送尝试必然被拒绝；
//! 2. 不会出现“生产者已进入发送门、writer 却已结束关门等待”的双漏窗口，
//!    即 entered 为真时 sent 必须为真.
//!
//! 模型必须与 `gate.rs` 同步修改：改协议时先改这里，再改生产代码.

use loom::sync::atomic::{fence, AtomicBool, AtomicUsize, Ordering};
use loom::sync::Arc;

/// 与 `RuntimeInner.sends_closed` / `active_senders` 对应的最小状态.
struct Gate {
    sends_closed: AtomicBool,
    active_senders: AtomicUsize,
}

impl Gate {
    fn new() -> Self {
        Self {
            sends_closed: AtomicBool::new(false),
            active_senders: AtomicUsize::new(0),
        }
    }
}

/// 与 `SendGuard` 对应：Drop 时注销在途发送.
struct SendGuard<'a> {
    gate: &'a Gate,
}

impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        self.gate.active_senders.fetch_sub(1, Ordering::AcqRel);
        fence(Ordering::SeqCst);
    }
}

/// 与 `RuntimeInner::begin_send` 逐行对应.
///
/// 每个 SeqCst 访问后接一个 `fence(SeqCst)`；
/// 生产代码里访问本身就是 SeqCst，序列化效果等价.
fn begin_send(gate: &Gate) -> Option<SendGuard<'_>> {
    gate.active_senders.fetch_add(1, Ordering::AcqRel);
    fence(Ordering::SeqCst);
    let closed = gate.sends_closed.load(Ordering::Acquire);
    fence(Ordering::SeqCst);
    if closed {
        gate.active_senders.fetch_sub(1, Ordering::AcqRel);
        fence(Ordering::SeqCst);
        None
    } else {
        Some(SendGuard { gate })
    }
}

/// 与 `RuntimeInner::close_sends_and_wait` 对应；worker_done 在模型里恒为 false.
///
/// 生产代码是无界自旋；模型里只有一个生产者，登记计数最多 1，
/// 因此把等待迭代封顶到 4 次即可覆盖所有真实交错，避免 loom
/// 在无界循环上枚举无限执行序列.
fn close_sends_and_wait(gate: &Gate) {
    gate.sends_closed.store(true, Ordering::Release);
    fence(Ordering::SeqCst);
    for _ in 0..4 {
        let active = gate.active_senders.load(Ordering::Acquire);
        fence(Ordering::SeqCst);
        if active == 0 {
            return;
        }
        loom::thread::yield_now();
    }
    panic!("producer never left the send gate");
}

#[test]
fn close_waits_for_entered_senders_and_rejects_late_ones() {
    loom::model(|| {
        let gate = Arc::new(Gate::new());
        let entered = Arc::new(AtomicBool::new(false));
        let sent = Arc::new(AtomicBool::new(false));

        let producer = {
            let gate = Arc::clone(&gate);
            let entered = Arc::clone(&entered);
            let sent = Arc::clone(&sent);
            loom::thread::spawn(move || {
                if let Some(guard) = begin_send(&gate) {
                    entered.store(true, Ordering::Release);
                    fence(Ordering::SeqCst);
                    // 代表 channel 发送完成；之后 guard 才注销.
                    sent.store(true, Ordering::Release);
                    fence(Ordering::SeqCst);
                    drop(guard);
                }
            })
        };

        let writer = {
            let gate = Arc::clone(&gate);
            let entered = Arc::clone(&entered);
            let sent = Arc::clone(&sent);
            loom::thread::spawn(move || {
                close_sends_and_wait(&gate);
                // 关门完成后，不允许还有“已进入但未发送”的生产者.
                let was_entered = entered.load(Ordering::Acquire);
                fence(Ordering::SeqCst);
                let was_sent = sent.load(Ordering::Acquire);
                fence(Ordering::SeqCst);
                assert!(
                    !was_entered || was_sent,
                    "writer finished closing while a sender was still in flight \
                     (entered={was_entered}, sent={was_sent}, active={})",
                    gate.active_senders.load(Ordering::Acquire)
                );
                // 关门之后的新尝试必须被拒绝.
                assert!(begin_send(&gate).is_none());
            })
        };

        producer.join().unwrap();
        writer.join().unwrap();
    });
}
