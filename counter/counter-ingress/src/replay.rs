//! 回报重放缓存（ReplayStore，counter-design.md §5.2 / M5）。
//!
//! 环形窗口存储**已编码的完整 FlexBin 帧**（按柜台回报 SeqNum 索引）：
//! * 服务 Logon 续传（`LastReportSeq > 0` 时从 N+1 重发）
//! * 服务会话中 `ReportSync`（SDK 检测缺口后按起点请求）
//! * 窗口滑动覆盖旧帧：请求起点早于窗口 → 返回实际可补发起点（协议 §9.6 状态码 5 语义）

/// 重放缓存。
pub struct ReplayStore {
    buf: Vec<Option<Vec<u8>>>,
    /// 下一个写入的 SeqNum（从 1 起）
    head: u64,
}

impl ReplayStore {
    /// 创建（容量须为 2 的幂，默认 65536）。
    pub fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two(), "capacity 必须为 2 的幂");
        ReplayStore {
            buf: (0..capacity).map(|_| None).collect(),
            head: 1,
        }
    }

    /// 容量。
    pub fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// 下一个写入序号。
    pub fn head(&self) -> u64 {
        self.head
    }

    /// 追加一帧（SeqNum 必须等于 head——柜台全局连续分配保证）；返回是否成功。
    pub fn push(&mut self, seq: u64, frame: &[u8]) -> bool {
        if seq != self.head {
            return false;
        }
        let idx = (seq as usize - 1) & (self.buf.len() - 1);
        self.buf[idx] = Some(frame.to_vec());
        self.head += 1;
        true
    }

    /// 从 `from` 起逐帧回放（调用方 sink 直接写 socket）。
    ///
    /// 返回实际回放的起点：窗口已滑过 `from` 时 > from（调用方以此回
    /// `ReportSyncRsp` 状态码 5 语义）。
    pub fn replay_from(&self, from: u64, mut sink: impl FnMut(&[u8])) -> u64 {
        let (start, _) = self.replay_bounds(from);
        let mut seq = start;
        while seq < self.head {
            let idx = (seq as usize - 1) & (self.buf.len() - 1);
            if let Some(frame) = &self.buf[idx] {
                sink(frame);
            }
            seq += 1;
        }
        start
    }

    /// 计算补发边界，返回 `(实际起点, 当前最大序号)`。
    ///
    /// 实际起点至少为 1；请求已早于留存窗口时推进到窗口最早序号。当前尚无回报时
    /// 最大序号为 0。
    pub fn replay_bounds(&self, from: u64) -> (u64, u64) {
        let window_start = self.head.saturating_sub(self.buf.len() as u64).max(1);
        (from.max(1).max(window_start), self.head.saturating_sub(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_and_replay() {
        let mut r = ReplayStore::new(8);
        assert!(r.push(1, b"f1"));
        assert!(r.push(2, b"f2"));
        assert!(r.push(3, b"f3"));
        assert!(!r.push(5, b"f5"), "跳号拒绝");

        let mut got = Vec::new();
        let start = r.replay_from(2, |f| got.push(f.to_vec()));
        assert_eq!(start, 2);
        assert_eq!(got, vec![b"f2".to_vec(), b"f3".to_vec()]);

        let mut got = Vec::new();
        assert_eq!(r.replay_from(1, |f| got.push(f.to_vec())), 1);
        assert_eq!(got.len(), 3);
    }

    #[test]
    fn window_slide_returns_actual_start() {
        let mut r = ReplayStore::new(4);
        for seq in 1..=10u64 {
            assert!(r.push(seq, format!("f{seq}").as_bytes()));
        }
        // 请求 seq 2，但窗口只覆盖 7-10
        let mut got = Vec::new();
        let start = r.replay_from(2, |f| got.push(f.to_vec()));
        assert_eq!(start, 7, "窗口滑过 → 返回实际起点");
        assert_eq!(got.len(), 4, "窗口覆盖 7-10 共 4 条");
    }

    #[test]
    fn empty_store() {
        let r = ReplayStore::new(8);
        let mut got = Vec::new();
        assert_eq!(r.replay_from(1, |f| got.push(f.to_vec())), 1);
        assert!(got.is_empty());
    }

    #[test]
    fn zero_start_is_normalized() {
        let mut r = ReplayStore::new(4);
        assert!(r.push(1, b"f1"));
        let mut got = Vec::new();
        assert_eq!(r.replay_from(0, |f| got.push(f.to_vec())), 1);
        assert_eq!(got, vec![b"f1".to_vec()]);
        assert_eq!(r.replay_bounds(0), (1, 1));
    }
}
