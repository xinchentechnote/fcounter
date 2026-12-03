//! 崩溃恢复（M6）：从 WAL 记录重放重建 [`OrderManager`]。
//!
//! 重演原则：按时间序重演业务事实（入金/申报冻结/成交结算/终态释放/日切），
//! 全部状态（资金/持仓/订单表/成交缓存/ExecID 计数）在重放后与崩溃前一致。
//!
//! 崩溃窗口语义（弱持久化，counter-design §3.7）：
//! * `WalWriter::append` 后未落盘的记录随崩溃丢失——这部分订单**未获交易所受理确认前**
//!   本就可安全丢弃；已受理订单以交易所回报分区同步校正（§7.1 步骤②③，M6 后联调）

use crate::order::OrderManager;
use counter_risk::stage::PreTradeRisk;
use counter_risk::SecurityStatic;
use counter_wal::WalRecord;

/// 从 WAL 记录序列重建 OrderManager。
///
/// `securities`/`rate_per_sec`/`burst` 来自配置（非持久化状态）；
/// 初始资金为 0——由 WAL 中的 `Deposit` 记录恢复。
/// `strategy` 为策略风控阶段（内嵌引擎）：重放期间经钩子回灌成交窗口与在途簿，
/// 恢复完成后引擎状态与崩溃前一致。
pub fn rebuild(
    securities: Vec<Option<SecurityStatic>>,
    rate_per_sec: u32,
    burst: u32,
    records: &[WalRecord],
    strategy: Option<Box<dyn PreTradeRisk>>,
) -> OrderManager {
    let mut om = OrderManager::new(securities, 0, rate_per_sec, burst);
    if let Some(s) = strategy {
        om.with_strategy(s);
    }
    for r in records {
        apply(&mut om, r);
    }
    om
}

/// 应用单条 WAL 记录（重放语义）。
pub fn apply(om: &mut OrderManager, r: &WalRecord) {
    match r {
        WalRecord::Deposit { amount } => om.ledger_mut().deposit(*amount),
        WalRecord::DayRoll => om.day_roll(),
        WalRecord::OrderSubmitted {
            market,
            cl_ord_id,
            security_id,
            side,
            price,
            qty,
        } => om.replay_submitted(*market, *cl_ord_id, *security_id, *side, *price, *qty),
        WalRecord::Trade {
            market,
            cl_ord_id,
            exec_id,
            qty,
            px,
            ts,
        } => om.replay_trade(*market, *cl_ord_id, *exec_id, *qty, *px, *ts),
        WalRecord::OrderFinal {
            market,
            cl_ord_id,
            kind,
            leaves,
        } => om.replay_final(*market, *cl_ord_id, *kind, *leaves),
    }
}

/// 盘后对账汇总（M6）：文本格式，供与交易所对账单人工/自动核对。
///
/// 含：订单总数/终态数、成交笔数与总金额、当前资金/持仓概况。
pub fn daily_summary(om: &OrderManager) -> String {
    let orders: Vec<_> = om.orders().collect();
    let total = orders.len();
    let final_cnt = orders.iter().filter(|o| o.state.is_final()).count();
    let live_cnt = total - final_cnt;
    let trades = om.trades();
    let trade_amt: i64 = trades
        .iter()
        .map(|t| t.last_px.saturating_mul(t.last_qty))
        .sum();
    let cash = om.ledger().cash();

    let mut s = String::new();
    s.push_str("=== 日切对账汇总 ===\n");
    s.push_str(&format!(
        "订单：共 {}（终态 {}，在场 {}）\n",
        total, final_cnt, live_cnt
    ));
    s.push_str(&format!(
        "成交：{} 笔，总金额 {}（定点）\n",
        trades.len(),
        trade_amt
    ));
    s.push_str(&format!(
        "资金：可用 {}，冻结 {}，总计 {}\n",
        cash.available,
        cash.frozen,
        cash.total()
    ));
    for (sec, p) in om.ledger().positions() {
        s.push_str(&format!(
            "持仓 {}：总量 {} 可用 {} 冻结 {} 成本 {}\n",
            sec,
            p.total_qty,
            p.available_qty(),
            p.frozen_qty,
            p.cost_price
        ));
    }
    s
}

/// 状态快照（恢复校验用）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateDigest {
    /// 订单数
    pub orders: usize,
    /// 成交笔数
    pub trades: usize,
    /// 可用资金
    pub available: i64,
    /// 冻结资金
    pub frozen: i64,
    /// 总持仓
    pub total_qty: i64,
    /// 下一 ExecID
    pub next_exec: u64,
}

impl core::fmt::Display for StateDigest {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "orders={} trades={} avail={} frozen={} total_qty={} next_exec={}",
            self.orders, self.trades, self.available, self.frozen, self.total_qty, self.next_exec
        )
    }
}

/// 状态摘要（崩溃恢复测试比对用）。
pub fn state_digest(om: &OrderManager) -> StateDigest {
    StateDigest {
        orders: om.orders().count(),
        trades: om.trades().len(),
        available: om.ledger().cash().available,
        frozen: om.ledger().cash().frozen,
        total_qty: om.ledger().positions().map(|(_, p)| p.total_qty).sum(),
        next_exec: om.next_exec_id_peek(),
    }
}
