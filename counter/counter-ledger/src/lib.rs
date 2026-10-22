//! # counter-ledger
//!
//! 柜台资金/持仓记账（counter-design.md §3.5，M4c）。
//!
//! * **定点约定**：金额与价格统一 i64 定点（scale = -4，即 0.0001 元精度，与交易所
//!   N13(4) 一致）。全部运算为整数运算——热路径无浮点、无舍入歧义
//! * **预冻结模型**：买入申报先冻结 `委托价×数量`，成交按成交价轧差（差额回补可用），
//!   撤单/废单整笔释放；卖出申报冻结可用持仓，成交扣减
//! * **T+1**：当日买入量单独记账，不计入当日可卖；日切时晋升为可卖
//! * **成本价**：加权平均法——买入 `(成本×总仓 + 成交价×量) / (总仓+量)`；卖出不变
//! * **P&L**：`浮动盈亏 = (最新价 - 成本价) × 总持仓`（调用方传最新价）
//!
//! 单线程拥有（Core 线程）；快照读走 SeqLock（调用方组装）。

#![deny(unsafe_code)]
#![deny(missing_docs)]

/// 记账错误（拒绝原因）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerError {
    /// 资金不足（需要的金额，单位定点）
    InsufficientCash(i64),
    /// 可用持仓不足（需要的数量）
    InsufficientPosition(i64),
    /// 账户不存在
    NoAccount,
    /// 内部不变量破坏（冻结额不足释放等）——出现即程序 bug
    InvariantViolated(&'static str),
}

impl core::fmt::Display for LedgerError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            LedgerError::InsufficientCash(need) => write!(f, "资金不足：需 {need}（定点）"),
            LedgerError::InsufficientPosition(need) => write!(f, "可用持仓不足：需 {need}"),
            LedgerError::NoAccount => write!(f, "账户不存在"),
            LedgerError::InvariantViolated(m) => write!(f, "记账不变量破坏：{m}"),
        }
    }
}
impl std::error::Error for LedgerError {}

/// 资金账户（定点 i64）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CashAccount {
    /// 可用资金
    pub available: i64,
    /// 冻结资金（在途申报占用）
    pub frozen: i64,
}

impl CashAccount {
    /// 总资金 = 可用 + 冻结。
    #[inline]
    pub fn total(&self) -> i64 {
        self.available + self.frozen
    }
}

/// 单证券持仓。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Position {
    /// 总持仓
    pub total_qty: i64,
    /// 冻结数量（卖出申报占用）
    pub frozen_qty: i64,
    /// 加权平均成本价（定点；仅买入摊薄，卖出不变）
    pub cost_price: i64,
    /// 今日买入量（T+1：不计入当日可卖）
    pub today_bought: i64,
}

impl Position {
    /// 可用持仓 = 总持仓 - 冻结 - 今日买入。
    #[inline]
    pub fn available_qty(&self) -> i64 {
        self.total_qty - self.frozen_qty - self.today_bought
    }

    /// 浮动盈亏（定点）：`(最新价 - 成本价) × 总持仓`。
    #[inline]
    pub fn pnl(&self, market_px: i64) -> i64 {
        (market_px - self.cost_price).saturating_mul(self.total_qty)
    }
}

/// 记账引擎：账户 + 持仓两张表。
///
/// v1 单账户简化（账户 ID 保留在接口上，多账户用数组/开放寻址扩展）。
#[derive(Default)]
pub struct Ledger {
    cash: CashAccount,
    positions: std::collections::HashMap<u32, Position>,
}

impl Ledger {
    /// 以初始资金创建。
    pub fn new(initial_cash: i64) -> Self {
        Ledger {
            cash: CashAccount {
                available: initial_cash,
                frozen: 0,
            },
            positions: std::collections::HashMap::new(),
        }
    }

    /// 资金账户只读视图。
    #[inline]
    pub fn cash(&self) -> &CashAccount {
        &self.cash
    }

    /// 持仓只读视图（不存在返回全零）。
    pub fn position(&self, security_id: u32) -> Position {
        self.positions
            .get(&security_id)
            .copied()
            .unwrap_or_default()
    }

    /// 全部持仓迭代（查询引擎用）。
    pub fn positions(&self) -> impl Iterator<Item = (u32, Position)> + '_ {
        self.positions.iter().map(|(k, v)| (*k, *v))
    }

    // ---------------- 买入路径 ----------------

    /// 买入申报：冻结 `price × qty`；不足返回 `InsufficientCash`。
    pub fn freeze_for_buy(&mut self, price: i64, qty: i64) -> Result<(), LedgerError> {
        let need = price.saturating_mul(qty);
        if self.cash.available < need {
            return Err(LedgerError::InsufficientCash(need - self.cash.available));
        }
        self.cash.available -= need;
        self.cash.frozen += need;
        Ok(())
    }

    /// 买入撤单/废单：按原委托价释放冻结。
    pub fn release_buy(&mut self, price: i64, qty: i64) -> Result<(), LedgerError> {
        let amt = price.saturating_mul(qty);
        if self.cash.frozen < amt {
            return Err(LedgerError::InvariantViolated("买入释放超过冻结"));
        }
        self.cash.frozen -= amt;
        self.cash.available += amt;
        Ok(())
    }

    /// 买入成交：按委托价释放冻结，按成交价实扣，差额（多冻少扣）回补可用；
    /// 若成交额超冻结（极端市价场景），从可用补扣。持仓增加（计入今日买入）。
    pub fn settle_buy(
        &mut self,
        security_id: u32,
        order_price: i64,
        qty: i64,
        deal_price: i64,
    ) -> Result<(), LedgerError> {
        let frozen_amt = order_price.saturating_mul(qty);
        let deal_amt = deal_price.saturating_mul(qty);
        if self.cash.frozen < frozen_amt {
            return Err(LedgerError::InvariantViolated("买入成交无对应冻结"));
        }
        // 释放全部冻结
        self.cash.frozen -= frozen_amt;
        if deal_amt <= frozen_amt {
            // 少花：差额回可用
            self.cash.available += frozen_amt - deal_amt;
        } else {
            // 多花（市价/价格异常）：差额从可用补扣
            let extra = deal_amt - frozen_amt;
            if self.cash.available < extra {
                return Err(LedgerError::InsufficientCash(extra - self.cash.available));
            }
            self.cash.available -= extra;
        }
        // 持仓增加（加权平均成本）
        let p = self.positions.entry(security_id).or_default();
        let new_total = p.total_qty + qty;
        p.cost_price = if new_total > 0 {
            (p.cost_price.saturating_mul(p.total_qty) + deal_price.saturating_mul(qty)) / new_total
        } else {
            p.cost_price
        };
        p.total_qty = new_total;
        p.today_bought += qty;
        Ok(())
    }

    // ---------------- 卖出路径 ----------------

    /// 卖出申报：冻结可用持仓；不足返回 `InsufficientPosition`。
    pub fn freeze_for_sell(&mut self, security_id: u32, qty: i64) -> Result<(), LedgerError> {
        let avail = self.position(security_id).available_qty();
        if avail < qty {
            return Err(LedgerError::InsufficientPosition(qty - avail));
        }
        let p = self.positions.entry(security_id).or_default();
        p.frozen_qty += qty;
        Ok(())
    }

    /// 卖出撤单/废单：释放持仓冻结。
    pub fn release_sell(&mut self, security_id: u32, qty: i64) -> Result<(), LedgerError> {
        let p = self
            .positions
            .get_mut(&security_id)
            .ok_or(LedgerError::NoAccount)?;
        if p.frozen_qty < qty {
            return Err(LedgerError::InvariantViolated("卖出释放超过冻结"));
        }
        p.frozen_qty -= qty;
        Ok(())
    }

    /// 卖出成交：扣减持仓（冻结部分），资金增加（不考虑费用，M6 对账引入）。
    pub fn settle_sell(
        &mut self,
        security_id: u32,
        qty: i64,
        deal_price: i64,
    ) -> Result<(), LedgerError> {
        let p = self
            .positions
            .get_mut(&security_id)
            .ok_or(LedgerError::NoAccount)?;
        if p.frozen_qty < qty {
            return Err(LedgerError::InvariantViolated("卖出成交无对应冻结"));
        }
        p.frozen_qty -= qty;
        p.total_qty -= qty;
        self.cash.available += deal_price.saturating_mul(qty);
        Ok(())
    }

    // ---------------- 日切 ----------------

    /// 日切：今日买入晋升为可卖（T+1 归零）。
    pub fn on_day_roll(&mut self) {
        for p in self.positions.values_mut() {
            p.today_bought = 0;
        }
    }

    /// 入金（测试与盘前初始化）。
    pub fn deposit(&mut self, amount: i64) {
        self.cash.available += amount;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PX: i64 = 17_000_000; // 1700.0000（定点 -4）
    const PX2: i64 = 17_100_000; // 1710.0000
    const QTY: i64 = 1000;

    #[test]
    fn buy_freeze_release_cycle() {
        let mut l = Ledger::new(20_000_000_000); // 20 亿元（定点 -4）
        l.freeze_for_buy(PX, QTY).unwrap();
        assert_eq!(l.cash().available, 20_000_000_000 - PX * QTY);
        assert_eq!(l.cash().frozen, PX * QTY);

        // 撤单释放
        l.release_buy(PX, QTY).unwrap();
        assert_eq!(l.cash().available, 20_000_000_000);
        assert_eq!(l.cash().frozen, 0);
    }

    #[test]
    fn buy_insufficient_cash() {
        let mut l = Ledger::new(PX * QTY - 1);
        assert_eq!(
            l.freeze_for_buy(PX, QTY),
            Err(LedgerError::InsufficientCash(1))
        );
    }

    #[test]
    fn buy_settle_with_price_improvement() {
        let mut l = Ledger::new(20_000_000_000);
        l.freeze_for_buy(PX, QTY).unwrap();
        // 成交价 1690（优于委托价）：差额回补可用
        let deal = PX - 100_000;
        l.settle_buy(600519, PX, QTY, deal).unwrap();
        // 实扣 = deal×qty；可用 = 2000万 - deal×qty
        assert_eq!(l.cash().available, 20_000_000_000 - deal * QTY);
        assert_eq!(l.cash().frozen, 0);

        let p = l.position(600519);
        assert_eq!(p.total_qty, QTY);
        assert_eq!(p.today_bought, QTY);
        assert_eq!(p.cost_price, deal);
        assert_eq!(p.available_qty(), 0, "T+1：今日买入不可卖");
    }

    #[test]
    fn sell_cycle_with_t1() {
        let mut l = Ledger::new(20_000_000_000);
        // 昨日持仓：直接构造（deposit 持仓无 API，用 settle 模拟昨日买——改用今日买+日切）
        l.freeze_for_buy(PX, QTY).unwrap();
        l.settle_buy(600519, PX, QTY, PX).unwrap();

        // T+1：今日买入不可卖
        assert_eq!(
            l.freeze_for_sell(600519, 100),
            Err(LedgerError::InsufficientPosition(100))
        );

        // 日切晋升
        l.on_day_roll();
        let p = l.position(600519);
        assert_eq!(p.available_qty(), QTY);

        // 卖出申报冻结 500
        l.freeze_for_sell(600519, 500).unwrap();
        assert_eq!(l.position(600519).available_qty(), QTY - 500);
        // 超卖拒绝
        assert!(l.freeze_for_sell(600519, 600).is_err());

        // 撤单 200 释放
        l.release_sell(600519, 200).unwrap();
        assert_eq!(l.position(600519).frozen_qty, 300);

        // 成交 300
        l.settle_sell(600519, 300, PX2).unwrap();
        let p = l.position(600519);
        assert_eq!(p.total_qty, QTY - 300);
        assert_eq!(p.frozen_qty, 0);
        assert_eq!(p.cost_price, PX, "卖出不改变成本价");
        assert_eq!(l.cash().available, 20_000_000_000 - PX * QTY + PX2 * 300);
    }

    #[test]
    fn weighted_average_cost() {
        let mut l = Ledger::new(100_000_000_000);
        l.freeze_for_buy(PX, QTY).unwrap();
        l.settle_buy(600519, PX, QTY, PX).unwrap();

        // 二次买入 @1710：成本 = (1700×1000 + 1710×1000) / 2000 = 1705
        l.freeze_for_buy(PX2, QTY).unwrap();
        l.settle_buy(600519, PX2, QTY, PX2).unwrap();

        let p = l.position(600519);
        assert_eq!(p.total_qty, 2 * QTY);
        assert_eq!(p.cost_price, (PX + PX2) / 2);
    }

    #[test]
    fn pnl_calculation() {
        let mut l = Ledger::new(20_000_000_000);
        l.freeze_for_buy(PX, QTY).unwrap();
        l.settle_buy(600519, PX, QTY, PX).unwrap();

        let p = l.position(600519);
        assert_eq!(
            p.pnl(17_100_000),
            (PX2 - PX) * QTY,
            "浮盈 = (1710-1700)×1000"
        );
        assert_eq!(p.pnl(PX), 0);
        assert_eq!(p.pnl(16_000_000), (16_000_000 - PX) * QTY, "浮亏为负");
    }

    #[test]
    fn freeze_release_invariant() {
        let mut l = Ledger::new(1_000_000_000);
        // 未冻结就释放 → 不变量错误
        assert!(matches!(
            l.release_buy(PX, QTY),
            Err(LedgerError::InvariantViolated(_))
        ));
        assert!(matches!(
            l.release_sell(600519, 100),
            Err(LedgerError::NoAccount)
        ));
        // 不存在的账户卖出成交
        assert!(matches!(
            l.settle_sell(600519, 100, PX),
            Err(LedgerError::NoAccount)
        ));
    }
}
