//! 序号策略（M0 定义，§7.1）：
//! 默认仅接受 `seq == seq_last + 1`（严格递增）；旧 seq 按已确认处理（Replay）；
//! 跳跃/乱序返回 Gap（服务端 400 要求重传）。

/// `check_seq` 的判定结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqVerdict {
    /// `seq == seq_last + 1`：可以接收。
    Accept,
    /// `seq <= seq_last`：已确认过，按幂等处理（收到即 ack）。
    Replay,
    /// `seq > seq_last + 1`：缺口，要求客户端重传。
    Gap,
}

/// 作用域为 `(host_id, key_id)`；新凭证从 1 开始（seq_last 初始 0）。
/// `seq == 0` 视为非法（Gap：要求从 1 重传），与 DB `CHECK(seq > 0)` 一致。
pub fn check_seq(seq: u64, seq_last: u64) -> SeqVerdict {
    if seq == 0 {
        return SeqVerdict::Gap;
    }
    match seq_last.checked_add(1) {
        Some(next) if seq == next => SeqVerdict::Accept,
        // seq_last 已到最大值：不存在合法的后继序号，一律按已确认处理
        None => SeqVerdict::Replay,
        _ => {
            if seq <= seq_last {
                SeqVerdict::Replay
            } else {
                SeqVerdict::Gap
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_sequence_policy() {
        assert_eq!(check_seq(1, 0), SeqVerdict::Accept);
        assert_eq!(check_seq(2, 1), SeqVerdict::Accept);
        assert_eq!(check_seq(2, 2), SeqVerdict::Replay);
        assert_eq!(check_seq(1, 5), SeqVerdict::Replay);
        assert_eq!(check_seq(3, 1), SeqVerdict::Gap); // 跳跃
        assert_eq!(check_seq(0, 0), SeqVerdict::Gap); // seq 必须 > 0
        assert_eq!(check_seq(u64::MAX, u64::MAX - 1), SeqVerdict::Accept);
        // 溢出安全：seq_last == u64::MAX 且 seq == u64::MAX 视为 Replay，不发生 panic
        assert_eq!(check_seq(u64::MAX, u64::MAX), SeqVerdict::Replay);
    }
}
