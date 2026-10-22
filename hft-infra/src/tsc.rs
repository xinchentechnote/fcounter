//! 标定 TSC 单调时钟（counter-design.md §3.2：全链路延迟打点，每打点 ~10ns 级）。
//!
//! * x86_64：`rdtsc`（要求 invariant TSC，Nehalem 后服务器/桌面平台默认具备）
//! * aarch64：`CNTVCT_EL0`（用户态可读的虚拟计数器）
//! * 其他平台：回退 `Instant::now()`——功能等价、开销升高（~20-25ns），仅保证可移植
//!
//! 标定：多轮采样「tick 数 / 单调时间」取**最小斜率**（受调度干扰的轮次斜率偏大，取最小值稳健），
//! 并记录锚点对，将 tick 差换算为纳秒。频率漂移（无 invariant TSC 的旧平台）不在 v0 处理范围。

#![allow(unsafe_code)]

use std::sync::OnceLock;
use std::time::Instant;

/// 跨核读数容差（tick）。
///
/// 实测依据（Apple Silicon，CNTVCT ≈ 1GHz）：分布式计数器以 ~24MHz 簇间同步，
/// 不同核的读数最多相差一个同步量子 ≈ 42ns——跨线程打点可能出现「晚读变小」。
/// x86_64 invariant TSC 全核同步，不受此影响；统一容差无害。
/// 跨线程分段统计应使用钳位差值（负差归零），单调性断言应允许此容差。
pub const CROSS_CORE_SKEW_TICKS: u64 = 64;

/// 读取原始计数器 tick。
#[inline]
pub fn now_ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    {
        // lfence + rdtsc：序化读取位置，防止被流水线投机提前到栅栏前的
        // 释放/获取序之前（跨线程打点的 happens-before 依赖读数位置精确）
        // 安全性：lfence/rdtsc 无前置条件（用户态可读）
        let lo: u32;
        let hi: u32;
        unsafe {
            core::arch::asm!(
                "lfence",
                "rdtsc",
                out("eax") lo,
                out("edx") hi,
                options(nostack)
            );
        }
        ((hi as u64) << 32) | lo as u64
    }
    #[cfg(target_arch = "aarch64")]
    {
        let t: u64;
        // isb：指令序列化，防止 mrs 被投机提前（ARM 对 CNTVCT 精确读序的推荐做法）
        // 安全性：读 CNTVCT_EL0 在 EL0 允许（CTVIST 位默认开启）
        unsafe { core::arch::asm!("isb", "mrs {}, cntvct_el0", out(reg) t) }
        t
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        // 回退实现：以进程内固定锚点的 Instant 纳秒数充当 tick
        static EPOCH: OnceLock<Instant> = OnceLock::new();
        let epoch = EPOCH.get_or_init(Instant::now);
        Instant::now().duration_since(*epoch).as_nanos() as u64
    }
}

/// 标定后的 TSC 时钟。
pub struct TscClock {
    ticks_per_ns: f64,
    anchor_tick: u64,
}

impl TscClock {
    /// 多轮标定；`round_ms` 为每轮时长（建议 8-20ms，总耗时 ≈ 轮数 × 轮长）。
    pub fn calibrate(rounds: u32, round_ms: u64) -> Self {
        let mut best: Option<(f64, u64, Instant)> = None;
        for _ in 0..rounds.max(1) {
            let t0 = now_ticks();
            let i0 = Instant::now();
            std::thread::sleep(std::time::Duration::from_millis(round_ms.max(1)));
            let t1 = now_ticks();
            let i1 = Instant::now();
            let dt_ns = i1.duration_since(i0).as_nanos() as f64;
            let slope = (t1.wrapping_sub(t0)) as f64 / dt_ns.max(1.0);
            match best {
                Some((s, ..)) if s <= slope => {}
                _ => best = Some((slope, t1, i1)),
            }
        }
        let (ticks_per_ns, anchor_tick, _anchor) = best.expect("至少一轮标定");
        TscClock {
            ticks_per_ns,
            anchor_tick,
        }
    }

    /// 进程级默认实例（8 轮 × 10ms ≈ 80ms 标定，首次调用时完成）。
    pub fn global() -> &'static TscClock {
        static G: OnceLock<TscClock> = OnceLock::new();
        G.get_or_init(|| TscClock::calibrate(8, 10))
    }

    /// tick 差 → 纳秒。
    #[inline]
    pub fn delta_ns(&self, start_tick: u64, end_tick: u64) -> u64 {
        ((end_tick.wrapping_sub(start_tick)) as f64 / self.ticks_per_ns) as u64
    }

    /// 自标定锚点起的单调纳秒（用于绝对打点，差值才有物理意义）。
    #[inline]
    pub fn tick_to_ns(&self, tick: u64) -> u64 {
        self.delta_ns(self.anchor_tick, tick)
    }

    /// 当前时刻打点对：`(tick, ns)`。
    #[inline]
    pub fn now(&self) -> (u64, u64) {
        let t = now_ticks();
        (t, self.tick_to_ns(t))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monotonic_and_scale() {
        let c = TscClock::calibrate(2, 5);
        let (t0, n0) = c.now();
        std::thread::sleep(std::time::Duration::from_millis(20));
        let (t1, n1) = c.now();
        assert!(t1 > t0, "tick 单调");
        assert!(n1 > n0, "ns 单调");
        let ms = (n1 - n0) as f64 / 1e6;
        assert!(
            ms > 15.0 && ms < 100.0,
            "20ms 睡眠测得 {ms}ms，标定斜率异常"
        );
    }

    #[test]
    fn global_usable() {
        let g = TscClock::global();
        let a = now_ticks();
        std::hint::spin_loop();
        let b = now_ticks();
        assert!(b >= a);
        assert!(g.delta_ns(a, b) < 1_000_000, "两次相邻打点不应达 1ms");
    }
}
