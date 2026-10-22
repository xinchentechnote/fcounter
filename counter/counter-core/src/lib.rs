//! # counter-core
//!
//! 极速柜台订单核心（counter-design.md §3.3）。
//!
//! * [`order`]：M4d 订单管理器——状态机/ClOrdID 去重/ExecID 分配/订单成交缓存，
//!   组合风控（counter-risk）与记账（counter-ledger）
//! * 管道事件（`PipeEvent`，全定长 `Copy`）与 Core 线程循环骨架（M1）

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod order;
pub mod recovery;

pub use order::{CancelOutcome, OrderManager, OrderRecord, OrderState, SubmitOutcome, TradeRecord};
pub use recovery::{daily_summary, rebuild, state_digest, StateDigest};

use fcp_proto::business::cancel_reject::CancelReject;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use hft_infra::tsc::TscClock;
use hft_infra::{SeqLock, SpscRing};
use std::sync::atomic::{AtomicBool, Ordering};

/// 申报向事件。
pub const KIND_ORDER: u8 = 0;
/// 回报向事件。
pub const KIND_REPORT: u8 = 1;

/// 申报向载荷（全 `Copy`，随事件穿越 SPSC 环；M4 起为真实业务消息）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReqPayload {
    /// 空（M1 空管道/统计事件）
    #[default]
    Noop,
    /// 新申报
    Nos(NewOrderSingle),
    /// 撤单申报
    Cancel(OrderCancel),
}

/// 回报向载荷（GW 归一化后的 FCP `Copy` 消息，Core 处理后经 Egress 下发 SDK）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RepPayload {
    /// 空（M1 空管道/统计事件）
    #[default]
    Noop,
    /// 委托确认（受理/撤单确认/拒绝三合一）
    Confirm(OrderConfirm),
    /// 成交回报
    Trade(Trade),
    /// 撤单失败
    CancelReject(CancelReject),
}

/// 管道事件（M4：携带真实业务载荷）。
///
/// 全定长 `Copy`，随事件携带各跳 TSC 打点，终消费者据此分段统计。
/// 申报向事件用 `req` 载荷；回报向事件（GW 生成）用 `rep` 载荷，
/// 两方向各自独立携带打点。
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PipeEvent {
    /// 驱动侧序号
    pub seq: u64,
    /// 事件方向（KIND_ORDER / KIND_REPORT）
    pub kind: u8,
    /// ingress 发出
    pub t0: u64,
    /// Core 收到（申报向）
    pub t_core_in: u64,
    /// GW 收到
    pub t_gw_in: u64,
    /// Core 收到回报
    pub t_core_rep: u64,
    /// egress 完成
    pub t_done: u64,
    /// 申报向载荷
    pub req: ReqPayload,
    /// 回报向载荷
    pub rep: RepPayload,
}

/// Core 实时计数（热线程写、冷侧 SeqLock 读）。
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct LiveStats {
    /// 申报向进入 Core 的事件数
    pub orders_in: u64,
    /// 回报向进入 Core 的事件数
    pub reports_in: u64,
    /// 转发至 GW / egress 的事件数
    pub forwarded: u64,
}

/// 空管道四环集合（driver→core→gw→core→driver）。
pub struct PipelineRings {
    /// 申报向：ingress → core
    pub req: SpscRing<PipeEvent>,
    /// 申报向：core → gw
    pub to_gw: SpscRing<PipeEvent>,
    /// 回报向：gw → core
    pub rep: SpscRing<PipeEvent>,
    /// 回报向：core → egress
    pub eg: SpscRing<PipeEvent>,
}

/// 终结协议标志链：producer_done → to_gw_done → gw_rep_done（逐级排空承诺）。
pub struct Termination {
    /// 上游停止发送（driver 离开发送阶段后置位）
    pub producer_done: AtomicBool,
    /// core 承诺不再向 to_gw 推新事件（producer_done 且 req 排空后置位）
    pub to_gw_done: AtomicBool,
    /// gw 已排空 to_gw 并回完 rep（to_gw_done 且 to_gw 排空后置位）
    pub gw_rep_done: AtomicBool,
}

impl Default for Termination {
    fn default() -> Self {
        Self::new()
    }
}

impl Termination {
    /// 全未置位初始态。
    pub fn new() -> Self {
        Termination {
            producer_done: AtomicBool::new(false),
            to_gw_done: AtomicBool::new(false),
            gw_rep_done: AtomicBool::new(false),
        }
    }

    /// 静态初始态（进程级全局）。
    pub const fn new_static() -> Self {
        Termination {
            producer_done: AtomicBool::new(false),
            to_gw_done: AtomicBool::new(false),
            gw_rep_done: AtomicBool::new(false),
        }
    }
}

/// Core 线程主循环（M1 骨架：打点 + 双向转发 + 计数导出）。
///
/// **终结协议（停机零丢失的前提）**：
/// 1. `producer_done`（上游停止）且 `req` 排空 → 置 `to_gw_done`（对 gw 承诺不再有新事件）
/// 2. 等 `gw_rep_done`（gw 已排空 to_gw 并回完 rep）且 `rep` 排空 → 自行退出
///
/// 任何 push 自旋都不放弃在途事件。
pub fn core_loop(
    rings: &PipelineRings,
    live: &SeqLock<LiveStats>,
    term: &Termination,
    _clock: &TscClock,
) -> LiveStats {
    let (req, to_gw, rep, eg) = (&rings.req, &rings.to_gw, &rings.rep, &rings.eg);
    let (producer_done, to_gw_done, gw_rep_done) =
        (&term.producer_done, &term.to_gw_done, &term.gw_rep_done);
    let mut stats = LiveStats::default();
    let mut batch = [PipeEvent::default(); 32];
    let mut publish_mask = 0u32;
    loop {
        let mut did_work = false;

        // 申报向：req → to_gw。先查下游余量再上弹（check-then-pop）：
        // 弹出数 ≤ to_gw 剩余空间 ⇒ push 必然成功，全程非阻塞——
        // 这是打破「core 推满 to_gw 等 gw、gw 推满 rep 等 core」环互等的关键
        let want = to_gw.free_space().min(batch.len());
        if want > 0 {
            let n = req.pop_slice(&mut batch[..want]);
            for ev in &mut batch[..n] {
                ev.t_core_in = stamp();
                stats.orders_in += 1;
                let ok = to_gw.push(*ev);
                debug_assert!(ok, "余量保证下 push 必然成功");
                stats.forwarded += 1;
            }
            did_work |= n > 0;
        }

        // 回报向：rep → eg（同上，非阻塞）
        let want = eg.free_space().min(batch.len());
        if want > 0 {
            let n = rep.pop_slice(&mut batch[..want]);
            for ev in &mut batch[..n] {
                ev.t_core_rep = stamp();
                ev.kind = KIND_REPORT;
                stats.reports_in += 1;
                let ok = eg.push(*ev);
                debug_assert!(ok, "余量保证下 push 必然成功");
                stats.forwarded += 1;
            }
            did_work |= n > 0;
        }

        // 上游停止且申报输入排空 → 承诺 gw 不再有新事件
        if !to_gw_done.load(Ordering::Acquire)
            && producer_done.load(Ordering::Acquire)
            && req.is_empty()
        {
            to_gw_done.store(true, Ordering::Release);
        }

        // 终局：gw 已完成回报且回报输入排空
        if gw_rep_done.load(Ordering::Acquire) && rep.is_empty() {
            live.store(stats);
            return stats;
        }

        publish_mask = publish_mask.wrapping_add(1);
        if did_work && publish_mask.is_multiple_of(64) {
            live.store(stats);
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// 假回环 GW 循环（M1 占位，M2 起由真实交易所网关替换）。
///
/// 终结协议：`upstream_done`（core 承诺不再有新事件）且 `to_gw` 排空 → 置 `rep_done` 退出。
pub fn gw_loopback(
    rings: &PipelineRings,
    term: &Termination,
    delay_ns: u64,
    clock: &TscClock,
) -> u64 {
    let (to_gw, rep) = (&rings.to_gw, &rings.rep);
    let (upstream_done, rep_done) = (&term.to_gw_done, &term.gw_rep_done);
    let mut n = 0u64;
    let mut batch = [PipeEvent::default(); 32];
    loop {
        // check-then-pop：弹出数 ≤ rep 剩余空间，push 必然成功（非阻塞，
        // 与 core 的双向非阻塞配合，消除环互等）
        let want = rep.free_space().min(batch.len());
        let got = if want > 0 {
            to_gw.pop_slice(&mut batch[..want])
        } else {
            0
        };
        for ev in &mut batch[..got] {
            ev.t_gw_in = stamp();
            if delay_ns > 0 {
                let t0 = clock.now().0;
                while clock.delta_ns(t0, clock.now().0) < delay_ns {
                    std::hint::spin_loop();
                }
            }
            let ok = rep.push(*ev);
            debug_assert!(ok, "余量保证下 push 必然成功");
            n += 1;
        }
        if upstream_done.load(Ordering::Acquire) && to_gw.is_empty() {
            rep_done.store(true, Ordering::Release);
            return n;
        }
        if got == 0 {
            std::hint::spin_loop();
        }
    }
}

#[inline]
fn stamp() -> u64 {
    hft_infra::tsc::now_ticks()
}

/// 跨线程分段统计专用：钳位差值（负差/亚量子差归零）。
///
/// 依据 `CROSS_CORE_SKEW_TICKS`：跨核计数器读数存在同步量子级偏移，
/// 负差不代表乱序，真实值小于量子本身即统计噪声。
pub fn seg_ns(clock: &TscClock, t0: u64, t1: u64) -> u64 {
    if t1.saturating_sub(t0) <= hft_infra::tsc::CROSS_CORE_SKEW_TICKS {
        return 0;
    }
    clock.delta_ns(t0, t1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn pipe_event_copy_default() {
        let e = PipeEvent::default();
        assert_eq!(e.kind, KIND_ORDER);
        let e2 = e;
        assert_eq!(e2, e);
    }

    /// 进程内三线程空管道回环：driver → core → gw(假回环) → core → driver。
    /// 覆盖终结协议：停机零丢失（sent == recv）。
    #[test]
    fn skeleton_pipeline_roundtrip() {
        let clock = Arc::new(TscClock::calibrate(2, 2));
        let rings = Arc::new(PipelineRings {
            req: SpscRing::with_capacity_pow2(256),
            to_gw: SpscRing::with_capacity_pow2(256),
            rep: SpscRing::with_capacity_pow2(256),
            eg: SpscRing::with_capacity_pow2(256),
        });
        let live = Arc::new(SeqLock::new(LiveStats::default()));
        let term = Arc::new(Termination::new());

        let core = {
            let (rings, live, term, clock) = (
                Arc::clone(&rings),
                Arc::clone(&live),
                Arc::clone(&term),
                Arc::clone(&clock),
            );
            std::thread::spawn(move || core_loop(&rings, &live, &term, &clock))
        };
        let gw = {
            let (rings, term, clock) = (Arc::clone(&rings), Arc::clone(&term), Arc::clone(&clock));
            std::thread::spawn(move || gw_loopback(&rings, &term, 0, &clock))
        };

        // driver：发 N 条，收齐 N 条（FIFO + 打点单调「容差」）
        const N: u64 = 5_000_000;
        let (mut sent, mut recv) = (0u64, 0u64);
        while recv < N {
            if sent < N {
                let ev = PipeEvent {
                    seq: sent,
                    kind: KIND_ORDER,
                    t0: stamp(),
                    ..Default::default()
                };
                if rings.req.push(ev) {
                    sent += 1;
                }
            }
            while let Some(mut ev) = rings.eg.pop() {
                ev.t_done = stamp();
                assert_eq!(ev.seq, recv, "FIFO 保持");
                let sk = hft_infra::tsc::CROSS_CORE_SKEW_TICKS;
                assert!(
                    ev.t0 <= ev.t_core_in + sk
                        && ev.t_core_in <= ev.t_gw_in + sk
                        && ev.t_gw_in <= ev.t_core_rep + sk
                        && ev.t_core_rep <= ev.t_done + sk,
                    "打点单调「容差 {sk}」seq={} t0={} ci={} gi={} cr={} done={}",
                    ev.seq,
                    ev.t0,
                    ev.t_core_in,
                    ev.t_gw_in,
                    ev.t_core_rep,
                    ev.t_done
                );
                recv += 1;
            }
        }
        term.producer_done.store(true, Ordering::Release);
        let final_stats = core.join().unwrap();
        let _ = gw.join().unwrap();
        assert_eq!(final_stats.orders_in, N);
        assert_eq!(final_stats.reports_in, N);
        assert_eq!(final_stats.forwarded, 2 * N);
        let snap = live.load();
        assert!(snap.forwarded > 0, "SeqLock 快照应已发布");
    }
}
