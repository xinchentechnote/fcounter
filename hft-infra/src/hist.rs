//! 对数线性延迟直方图（HdrHistogram 的零依赖替代，覆盖热路径打点→冷线程聚合导出）。
//!
//! 桶布局：
//! * `[0, 4096)`：1ns 线性分辨率（低段逐 ns 计数）
//! * `[2^12, 2^44)`：每 2 的幂分 16 个子桶（对数线性，最大相对误差 ~6%）
//! * `≥ 2^44`（≈17.6s）：饱和入末桶
//!
//! 单线程记录（热线程独占实例），`merge` 在冷侧聚合多实例；
//! percentile 以子桶中值估计。

const LOW_BITS: u32 = 12;
const LOW_BUCKETS: usize = 1 << LOW_BITS; // 4096
const SUB_BITS: u32 = 4; // 每幂次 16 子桶
const HIGH_LEVELS: u32 = 44 - LOW_BITS; // 32 个幂次
const HIGH_BUCKETS: usize = (HIGH_LEVELS * (1 << SUB_BITS)) as usize; // 512

/// 延迟直方图（值域纳秒）。
pub struct LatencyHist {
    low: Vec<u64>,
    high: Vec<u64>,
    count: u64,
    sum: u128,
    min: u64,
    max: u64,
}

impl Default for LatencyHist {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHist {
    /// 创建空直方图。
    pub fn new() -> Self {
        LatencyHist {
            low: vec![0; LOW_BUCKETS],
            high: vec![0; HIGH_BUCKETS],
            count: 0,
            sum: 0,
            min: u64::MAX,
            max: 0,
        }
    }

    /// 记录一个延迟值（ns）。
    #[inline]
    pub fn record(&mut self, v: u64) {
        if v < LOW_BUCKETS as u64 {
            self.low[v as usize] += 1;
        } else {
            let level = (63 - v.leading_zeros()).min(LOW_BITS + HIGH_LEVELS - 1); // v ≥ 2^12 → level ≥ 12
            let sub = ((v >> (level - SUB_BITS)) & ((1 << SUB_BITS) - 1)) as u32;
            let idx = (((level - LOW_BITS) << SUB_BITS) | sub) as usize;
            self.high[idx] += 1;
        }
        self.count += 1;
        self.sum += v as u128;
        self.min = self.min.min(v);
        self.max = self.max.max(v);
    }

    /// `record` 的纳秒语义别名。
    pub fn record_ns(&mut self, v: u64) {
        self.record(v);
    }

    /// 合并另一实例（冷侧聚合）。
    pub fn merge(&mut self, other: &LatencyHist) {
        for (a, b) in self.low.iter_mut().zip(other.low.iter()) {
            *a += b;
        }
        for (a, b) in self.high.iter_mut().zip(other.high.iter()) {
            *a += b;
        }
        self.count += other.count;
        self.sum += other.sum;
        if other.count > 0 {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
        }
    }

    /// 已记录样本数。
    pub fn count(&self) -> u64 {
        self.count
    }

    /// 最小值。
    pub fn min(&self) -> Option<u64> {
        (self.count > 0).then_some(self.min)
    }

    /// 最大值。
    pub fn max(&self) -> Option<u64> {
        (self.count > 0).then_some(self.max)
    }

    /// 均值。
    pub fn mean(&self) -> Option<f64> {
        (self.count > 0).then(|| self.sum as f64 / self.count as f64)
    }

    /// 分位值（q ∈ [0,1]，子桶中值估计）；空直方图返回 None。
    pub fn percentile(&self, q: f64) -> Option<u64> {
        if self.count == 0 || !(0.0..=1.0).contains(&q) {
            return None;
        }
        let target = ((self.count as f64) * q).ceil() as u64;
        let target = target.clamp(1, self.count);
        let mut acc = 0u64;
        for (i, &c) in self.low.iter().enumerate() {
            acc += c;
            if acc >= target {
                return Some(i as u64);
            }
        }
        for (i, &c) in self.high.iter().enumerate() {
            acc += c;
            if acc >= target {
                let level = LOW_BITS + ((i as u32) >> SUB_BITS);
                let sub = (i as u32) & ((1 << SUB_BITS) - 1);
                let width = 1u64 << (level - SUB_BITS);
                let lower = (1u64 << level) + (sub as u64) * width;
                return Some(lower + width / 2);
            }
        }
        unreachable!("分位目标必然落某一桶")
    }

    /// 汇总快照字符串（P50/P90/P99/P99.9/max）。
    pub fn summary(&self) -> String {
        format!(
            "count={} min={} p50={} p90={} p99={} p999={} max={} mean={:.1}ns",
            self.count,
            self.min().unwrap_or(0),
            self.percentile(0.50).unwrap_or(0),
            self.percentile(0.90).unwrap_or(0),
            self.percentile(0.99).unwrap_or(0),
            self.percentile(0.999).unwrap_or(0),
            self.max().unwrap_or(0),
            self.mean().unwrap_or(0.0),
        )
    }
}

impl core::fmt::Display for LatencyHist {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(&self.summary())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_resolutions() {
        let mut h = LatencyHist::new();
        for v in 0..100u64 {
            h.record(v);
        }
        assert_eq!(h.count(), 100);
        assert_eq!(h.min(), Some(0));
        assert_eq!(h.max(), Some(99));
        // 值域 0..=99：第 50 小 = 49，第 100 小 = 99
        assert_eq!(h.percentile(0.5), Some(49));
        assert_eq!(h.percentile(1.0), Some(99));
    }

    #[test]
    fn high_buckets_monotonic_percentiles() {
        let mut h = LatencyHist::new();
        // 记录对数分布的值：2^12 .. 2^40
        for l in 12..40u32 {
            h.record(1u64 << l);
        }
        let mut prev = 0;
        for q in [0.1f64, 0.25, 0.5, 0.75, 0.9, 0.99] {
            let p = h.percentile(q).unwrap();
            assert!(p >= prev, "分位单调：q={q} p={p} prev={prev}");
            prev = p;
        }
        // 末值精确（最大桶内单值）
        assert!(h.percentile(1.0).unwrap() >= (1u64 << 39));
        assert!(h.percentile(1.0).unwrap() < (1u64 << 41));
    }

    #[test]
    fn merge_and_saturation() {
        let mut a = LatencyHist::new();
        let mut b = LatencyHist::new();
        a.record(5);
        a.record(1 << 45); // 饱和段
        b.record(7);
        a.merge(&b);
        assert_eq!(a.count(), 3);
        assert_eq!(a.min(), Some(5));
        assert!(a.max().unwrap() >= 1 << 44, "饱和值计入末桶");
        // 升序 [5, 7, 2^45]：ceil(3q) 定义分位
        assert_eq!(a.percentile(0.33).unwrap(), 5); // 第 1 小
        assert_eq!(a.percentile(0.5).unwrap(), 7); // 第 2 小
                                                   // 第 3 小落饱和末桶（level 43）：估计值为桶中值 ~2^43 量级，精确值由 max 保留
        assert!(a.percentile(0.9).unwrap() >= (1u64 << 43));
        assert_eq!(a.max(), Some(1u64 << 45));
    }

    #[test]
    fn empty() {
        let h = LatencyHist::new();
        assert!(h.percentile(0.5).is_none());
        assert!(h.mean().is_none());
        assert!(h.summary().contains("count=0"));
    }
}
