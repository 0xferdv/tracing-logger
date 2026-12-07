//! 异步写批次的连续完成前缀计算.
//!
//! io_uring CQE 与 IOCP 完成包都不保证提交顺序；只有从偏移 0 开始连续完成的字节
//! 才能从调用方缓冲中安全移除。后面的成功块必须由后端截断后重试，不能按总数求和.

/// 计算固定槽位数组中从零开始的连续完成前缀.
///
/// 参数：`slots` 每项是 `(批次内偏移, 提交长度, 实际完成长度)`.
/// 返回：从偏移 0 开始连续完成的字节数；遇到失败或短写时停止.
/// 原因：完成顺序与偏移无关，必须按 `batch_offset` 还原原始写入顺序.
pub(crate) fn contiguous_completed_prefix<const N: usize>(
    slots: [(usize, usize, usize); N],
) -> usize {
    let mut prefix = 0usize;
    while let Some((_offset, submitted, completed)) =
        slots.into_iter().find(|(offset, submitted, completed)| {
            *offset == prefix && (*submitted != 0 || *completed != 0)
        })
    {
        prefix = prefix.saturating_add(completed);
        if completed != submitted {
            break;
        }
    }
    prefix
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_of_order_success_stops_at_first_hole() {
        let slots = [(0, 4, 0), (4, 4, 4), (8, 4, 4), (usize::MAX, 0, 0)];
        assert_eq!(contiguous_completed_prefix(slots), 0);
    }

    #[test]
    fn short_write_counts_only_actual_prefix() {
        let slots = [(0, 4, 4), (4, 4, 2), (8, 4, 4), (usize::MAX, 0, 0)];
        assert_eq!(contiguous_completed_prefix(slots), 6);
    }

    #[test]
    fn fully_completed_batch_returns_all_bytes() {
        let slots = [(0, 4, 4), (4, 4, 4), (8, 4, 4), (12, 4, 4)];
        assert_eq!(contiguous_completed_prefix(slots), 16);
    }

    #[test]
    fn zero_length_slots_do_not_stall_the_prefix() {
        let with_data_after_empty = [(0, 0, 0), (0, 4, 4), (4, 0, 0), (usize::MAX, 0, 0)];
        assert_eq!(contiguous_completed_prefix(with_data_after_empty), 4);
        let only_empty = [(0, 0, 0), (4, 0, 0), (8, 0, 0), (usize::MAX, 0, 0)];
        assert_eq!(contiguous_completed_prefix(only_empty), 0);
    }
}
