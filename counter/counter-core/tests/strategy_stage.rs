//! 策略风控阶段（PreTradeRisk 插槽）与 OrderManager 的接线验收：
//! 检查顺序 / 拒绝码 / 生命周期钩子（占用→成交→释放）/ WAL 重放回灌。

use counter_core::order::{OrderManager, OrderState, SubmitOutcome};
use counter_core::recovery;
use counter_risk::stage::{
    OccupyEvent, PreTradeRisk, ReleaseEvent, RiskContext, RiskStageStats, TradeEvent,
};
use counter_risk::{OrderToCheck, RiskReject, SecurityStatic};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::types::*;
use fcp_proto::Decimal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

fn securities() -> Vec<Option<SecurityStatic>> {
    let mut v = vec![None; 700_000];
    v[600519] = Some(SecurityStatic {
        tick_size: 100,
        lot_size: 100,
        limit_up: 18_700_000,
        limit_down: 15_300_000,
        trading_status: 0,
    });
    // 停牌证券（内联六项第三项拒绝路径）
    v[1] = Some(SecurityStatic {
        trading_status: 1,
        ..SecurityStatic::default()
    });
    v
}

fn order(cl_ord_id: u64, qty: i64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: cl_ord_id,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: qty,
        price: Decimal::new(17_000_000, -4),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

/// 记录型桩引擎：可编程拒绝与 Kill-Switch，钩子调用全量记账。
/// 开关/事件日志走 Arc（trait 对象装箱后测试侧仍可编程与读取）。
struct FakeStrategy {
    reject: Arc<AtomicBool>,
    halt: Arc<AtomicBool>,
    events: Arc<Mutex<Vec<String>>>,
    stats: RiskStageStats,
}

impl FakeStrategy {
    fn new() -> Self {
        FakeStrategy {
            reject: Arc::new(AtomicBool::new(false)),
            halt: Arc::new(AtomicBool::new(false)),
            events: Arc::new(Mutex::new(Vec::new())),
            stats: RiskStageStats::default(),
        }
    }
    fn shared(&self) -> (Arc<AtomicBool>, Arc<AtomicBool>, Arc<Mutex<Vec<String>>>) {
        (
            Arc::clone(&self.reject),
            Arc::clone(&self.halt),
            Arc::clone(&self.events),
        )
    }
}

impl PreTradeRisk for FakeStrategy {
    fn check(&mut self, _ctx: &RiskContext<'_>, o: &OrderToCheck) -> Result<(), RiskReject> {
        let _ = o;
        self.stats.evaluated += 1;
        if self.halt.load(Ordering::SeqCst) {
            return Err(RiskReject::RiskHalted);
        }
        if self.reject.load(Ordering::SeqCst) {
            self.stats.block += 1;
            return Err(RiskReject::RiskBlocked { rule_id: 42 });
        }
        self.stats.pass += 1;
        Ok(())
    }
    fn on_order_accepted(&mut self, e: &OccupyEvent) {
        self.events
            .lock()
            .unwrap()
            .push(format!("occupy:{}:{}", e.security_id, e.qty));
    }
    fn on_order_released(&mut self, e: &ReleaseEvent) {
        self.events
            .lock()
            .unwrap()
            .push(format!("release:{}:{}", e.security_id, e.qty));
    }
    fn on_trade(&mut self, e: &TradeEvent) {
        self.events.lock().unwrap().push(format!(
            "trade:{}:{}@{}",
            e.security_id, e.qty, e.fill_price
        ));
    }
    fn on_cancel(&mut self) {
        self.events.lock().unwrap().push("cancel".into());
    }
    fn on_day_roll(&mut self) {
        self.events.lock().unwrap().push("dayroll".into());
    }
    fn halted(&self) -> bool {
        self.halt.load(Ordering::SeqCst)
    }
    fn stats(&self) -> RiskStageStats {
        self.stats
    }
}

const PX: i64 = 17_000_000;

#[test]
fn strategy_check_runs_after_inline_and_maps_reject_code() {
    let mut om = OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000);
    let fake = FakeStrategy::new();
    let (reject, halt, events) = fake.shared();
    om.with_strategy(Box::new(fake));

    // 内联六项先拒（停牌证券 1）：策略层不应被调用
    let halted = NewOrderSingle {
        security_id: SecurityID::new(1),
        ..order(1, 100)
    };
    match om.submit_order(&halted) {
        SubmitOutcome::LocalReject(c) => {
            assert_eq!(c.ord_rej_reason, Some(0x0012), "SecurityHalted");
        }
        _ => panic!("应本地拒绝"),
    }
    assert_eq!(om.strategy_stats().evaluated, 0, "内联拒绝单不应到达策略层");

    // 策略层拒绝：0x0006（RiskBlocked）
    reject.store(true, Ordering::SeqCst);
    match om.submit_order(&order(2, 100)) {
        SubmitOutcome::LocalReject(c) => {
            assert_eq!(c.ord_rej_reason, Some(0x0006), "RiskBlocked 拒绝码");
        }
        _ => panic!("应本地拒绝"),
    }
    // Kill-Switch：0x0008
    halt.store(true, Ordering::SeqCst);
    match om.submit_order(&order(3, 100)) {
        SubmitOutcome::LocalReject(c) => {
            assert_eq!(c.ord_rej_reason, Some(0x0008), "RiskHalted 拒绝码");
        }
        _ => panic!("应本地拒绝"),
    }
    // 拒绝单不占用（无 occupy 事件）
    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("occupy")),
        "被拒单不应产生占用事件"
    );
}

#[test]
fn lifecycle_hooks_occupy_trade_release() {
    let mut om = OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000);
    let fake = FakeStrategy::new();
    let (_, _, events) = fake.shared();
    om.with_strategy(Box::new(fake));

    assert!(matches!(
        om.submit_order(&order(1, 1000)),
        SubmitOutcome::Accept
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec![format!("occupy:600519:1000")],
        "受理后置占用"
    );

    // 部分成交 400：在途折减
    assert!(om.on_exchange_trade(1, 1, 400, PX, 1_000_000_000).is_some());
    // 撤单确认：释放剩余 600
    assert!(om.on_exchange_confirm(1, 1, 4, 0, 0, 2).is_some());
    let ev = events.lock().unwrap().clone();
    assert_eq!(ev.len(), 3, "{ev:?}");
    assert_eq!(ev[1], format!("trade:600519:400@{PX}"));
    assert_eq!(ev[2], "release:600519:600", "释放剩余量");

    // 撤单请求：撤单窗口计数
    let cancel = OrderCancel {
        seq_num: 0,
        cl_ord_id: ClOrdID::new(9),
        orig_cl_ord_id: ClOrdID::new(1),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
    };
    assert!(matches!(
        om.request_cancel(&cancel),
        counter_core::CancelOutcome::Reject(_)
    ));
    assert_eq!(events.lock().unwrap().last().unwrap(), "cancel");
}

#[test]
fn day_roll_resets_strategy() {
    let mut om = OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000);
    let fake = FakeStrategy::new();
    let (_, _, events) = fake.shared();
    om.with_strategy(Box::new(fake));
    om.day_roll();
    assert_eq!(*events.lock().unwrap(), vec!["dayroll"]);
}

#[test]
fn wal_replay_rehydrates_strategy_state() {
    // 崩溃前实时路径：申报 1000 → 成交 400 → 撤单终态（释放 600）
    let mut om = OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000);
    let fake = FakeStrategy::new();
    let (_, _, live_events) = fake.shared();
    om.with_strategy(Box::new(fake));
    om.submit_order(&order(1, 1000));
    om.on_exchange_trade(1, 1, 400, PX, 1);
    om.on_exchange_confirm(1, 1, 4, 0, 0, 2);
    let expected = live_events.lock().unwrap().clone();
    assert_eq!(expected.len(), 3);

    // WAL 重放（rebuild 携带策略阶段）应回灌等价事件序列
    // （rebuild 初始资金为 0，须先有 Deposit 记录冻结才能成功）
    let records = vec![
        counter_wal::WalRecord::Deposit {
            amount: 20_000_000_000,
        },
        counter_wal::WalRecord::OrderSubmitted {
            cl_ord_id: 1,
            market: 1,
            security_id: 600519,
            side: 1,
            price: PX,
            qty: 1000,
        },
        counter_wal::WalRecord::Trade {
            cl_ord_id: 1,
            market: 1,
            exec_id: 1,
            qty: 400,
            px: PX,
            ts: 1_000_000_000,
        },
        counter_wal::WalRecord::OrderFinal {
            cl_ord_id: 1,
            market: 1,
            kind: 4,
            leaves: 600,
        },
    ];
    let replay_fake = FakeStrategy::new();
    let (_, _, replay_events) = replay_fake.shared();
    let rebuilt = recovery::rebuild(
        securities(),
        1_000_000,
        1_000_000,
        &records,
        Some(Box::new(replay_fake)),
    );
    assert_eq!(
        *replay_events.lock().unwrap(),
        expected,
        "WAL 重放应回灌等价的策略事件序列"
    );
    assert_eq!(
        rebuilt.find_order(1, 1).unwrap().state,
        OrderState::Cancelled
    );
}
