//! # counter-risk
//!
//! 柜台内联前置校验（counter-design.md §3.4，M4b）——只保留**正确性必需**的
//! 同步检查；策略性风控（集中度/自成交/合规）经 [`stage::PreTradeRisk`] 插槽
//! 内嵌独立风控引擎（见 counter-risk-adapter，omni-rt-engine 适配层）。
//!
//! 六项检查（全部同步、内存表、无 IO）：
//!
//! | # | 检查 | 数据源 |
//! | - | ---- | ------ |
//! | 1 | 字段合法性（价格 > 0、数量 > 0 且整手、价格最小变位） | [`SecurityStatic`] |
//! | 2 | 涨跌停（`跌停 ≤ 价格 ≤ 涨停`） | 同上（日中刷新） |
//! | 3 | 证券交易状态（停牌/退市不可委托） | 同上（日前+日中） |
//! | 4 | 资金充足（买入冻结预演） | [`counter_ledger::Ledger`] |
//! | 5 | 持仓充足（卖出 T+1 可用预演） | 同上 |
//! | 6 | 频率（令牌桶，柜台自保护） | 每连接 [`TokenBucket`] |
//!
//! fail-closed：任一检查失败立即拒绝；引擎自身异常（证券表缺项）同样拒绝。

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod stage;

use counter_ledger::Ledger;

/// 证券静态/半静态信息（盘前加载，日中经管理指令刷新涨跌停与状态）。
#[derive(Clone, Copy, Debug)]
pub struct SecurityStatic {
    /// 最小变动价位（定点 -4，如 100 = 0.0100 元）
    pub tick_size: i64,
    /// 整手数量（A 股买入 100；卖出允许零股）
    pub lot_size: i64,
    /// 涨停价（定点）
    pub limit_up: i64,
    /// 跌停价（定点）
    pub limit_down: i64,
    /// 交易状态：0 = 正常，其余 = 停牌/退市等不可委托
    pub trading_status: u8,
}

impl Default for SecurityStatic {
    fn default() -> Self {
        SecurityStatic {
            tick_size: 100,
            lot_size: 100,
            limit_up: i64::MAX,
            limit_down: 1,
            trading_status: 0,
        }
    }
}

/// 风控拒绝原因（映射 FB-SDK 拒绝码分段 0x0001-0x0FFF 柜台本地段）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskReject {
    /// 价格非法（非正 / 不在涨跌停内 / 非最小变位整数倍）
    InvalidPrice,
    /// 数量非法（非正 / 买入非整手倍数）
    InvalidQty,
    /// 证券停牌或不可交易
    SecurityHalted,
    /// 资金不足
    InsufficientCash(i64),
    /// 可用持仓不足
    InsufficientPosition(i64),
    /// 触发频率限制
    RateLimited,
    /// 证券表缺项（fail-closed）
    UnknownSecurity,
    /// 策略风控引擎拒绝（`rule_id` 为引擎规则 id，日志/对账用）
    RiskBlocked {
        /// 引擎规则 id
        rule_id: u16,
    },
    /// 引擎评估预算超限且策略为 fail-closed
    RiskBudgetExceeded,
    /// Kill-Switch 生效（引擎指令停新单）
    RiskHalted,
    /// 市场未启用（进程未配置该市场的网关；订单无处可去，fail-closed）
    MarketNotConfigured,
}

impl RiskReject {
    /// 映射 FB-SDK 柜台本地拒绝码（协议 §4.3）。
    pub fn code(self) -> u16 {
        match self {
            RiskReject::InvalidPrice => 0x0010,
            RiskReject::InvalidQty => 0x0011,
            RiskReject::SecurityHalted => 0x0012,
            RiskReject::InsufficientCash(_) => 0x0002,
            RiskReject::InsufficientPosition(_) => 0x0003,
            RiskReject::RateLimited => 0x0005,
            RiskReject::UnknownSecurity => 0x0004,
            RiskReject::RiskBlocked { .. } => 0x0006,
            RiskReject::RiskBudgetExceeded => 0x0007,
            RiskReject::RiskHalted => 0x0008,
            RiskReject::MarketNotConfigured => 0x0013,
        }
    }
}

/// 令牌桶（每连接一个；柜台自保护，非策略风控）。
///
/// 容量 `burst`，稳定速率 `rate_per_sec`；`refill` 惰性补充（按流逝时间）。
pub struct TokenBucket {
    tokens: f64,
    rate_per_sec: f64,
    burst: f64,
    last: std::time::Instant,
}

impl TokenBucket {
    /// 创建：初始满桶。
    pub fn new(rate_per_sec: u32, burst: u32) -> Self {
        TokenBucket {
            tokens: burst as f64,
            rate_per_sec: rate_per_sec as f64,
            burst: burst as f64,
            last: std::time::Instant::now(),
        }
    }

    /// 尝试取 1 个令牌。
    #[inline]
    pub fn try_acquire(&mut self) -> bool {
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + elapsed * self.rate_per_sec).min(self.burst);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// 风控引擎：证券静态表引用 + ledger 引用。
///
/// 频率限速（[`TokenBucket`]）独立于引擎——它属于"每连接"语义，由调用方先行检查。
pub struct RiskEngine<'a> {
    securities: &'a [Option<SecurityStatic>],
    ledger: &'a Ledger,
}

/// 委托检查输入（与方向解耦的最小字段集）。
#[derive(Clone, Copy, Debug)]
pub struct OrderToCheck {
    /// 账户（v1 单账户恒为会话主账户；多账户预留）
    pub account_id: u32,
    /// 证券代码
    pub security_id: u32,
    /// 委托价（定点 -4）
    pub price: i64,
    /// 委托数量（股）
    pub qty: i64,
    /// true=买入（资金检查）；false=卖出（持仓检查）
    pub is_buy: bool,
    /// 市价单（策略风控请求因子 1004）
    pub is_market: bool,
}

impl<'a> RiskEngine<'a> {
    /// 创建引擎。`securities` 按 SecurityID 直接索引（缺项 = 未知证券 → 拒绝）。
    pub fn new(securities: &'a [Option<SecurityStatic>], ledger: &'a Ledger) -> Self {
        RiskEngine { securities, ledger }
    }

    /// 六项检查流水线。通过返回 `Ok(())`；失败返回具体拒绝原因。
    ///
    /// 顺序即预算：廉价检查前置（频率→状态→字段→涨跌停→资金/持仓）。
    pub fn check(&mut self, o: &OrderToCheck) -> Result<(), RiskReject> {
        // 3. 证券状态（表缺项 → fail-closed）
        let sec = self
            .securities
            .get(o.security_id as usize)
            .and_then(|s| s.as_ref())
            .ok_or(RiskReject::UnknownSecurity)?;
        if sec.trading_status != 0 {
            return Err(RiskReject::SecurityHalted);
        }

        // 1. 字段合法性
        if o.price <= 0 || o.qty <= 0 {
            return Err(RiskReject::InvalidPrice);
        }
        if o.is_buy && o.qty % sec.lot_size != 0 {
            return Err(RiskReject::InvalidQty);
        }
        if o.price % sec.tick_size != 0 {
            return Err(RiskReject::InvalidPrice);
        }

        // 2. 涨跌停
        if o.price > sec.limit_up || o.price < sec.limit_down {
            return Err(RiskReject::InvalidPrice);
        }

        // 4/5. 资金/持仓（预演冻结，不实际冻结——冻结由 Core 在通过后执行）
        if o.is_buy {
            let need = o.price.saturating_mul(o.qty);
            if self.ledger.cash().available < need {
                return Err(RiskReject::InsufficientCash(
                    need - self.ledger.cash().available,
                ));
            }
        } else if self.ledger.position(o.security_id).available_qty() < o.qty {
            return Err(RiskReject::InsufficientPosition(o.qty));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter_ledger::Ledger;

    fn securities() -> Vec<Option<SecurityStatic>> {
        let mut v = vec![None; 700000];
        v[600519] = Some(SecurityStatic {
            tick_size: 100,
            lot_size: 100,
            limit_up: 18_700_000,   // 1870.00
            limit_down: 15_300_000, // 1530.00
            trading_status: 0,
        });
        v[1] = Some(SecurityStatic {
            // 000001 平安银行
            trading_status: 1, // 停牌
            ..SecurityStatic::default()
        });
        v
    }

    fn ledger() -> Ledger {
        let mut l = Ledger::new(20_000_000_000); // 2000 万定点元
                                                 // 构造昨日持仓 1000 股 600519
        l.freeze_for_buy(17_000_000, 1000).unwrap();
        l.settle_buy(600519, 17_000_000, 1000, 17_000_000).unwrap();
        l.on_day_roll(); // T+1 晋升为可卖
        l
    }

    fn order(price: i64, qty: i64, is_buy: bool) -> OrderToCheck {
        OrderToCheck {
            account_id: 1,
            security_id: 600519,
            price,
            qty,
            is_buy,
            is_market: false,
        }
    }

    fn engine<'a>(sec: &'a [Option<SecurityStatic>], l: &'a Ledger) -> RiskEngine<'a> {
        RiskEngine::new(sec, l)
    }

    #[test]
    fn pass_normal_order() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        assert_eq!(e.check(&order(17_000_000, 100, true)), Ok(()));
        assert_eq!(e.check(&order(17_000_000, 500, false)), Ok(()));
    }

    #[test]
    fn reject_price_out_of_limit() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        assert_eq!(
            e.check(&order(18_700_100, 100, true)),
            Err(RiskReject::InvalidPrice),
            "超涨停"
        );
        assert_eq!(
            e.check(&order(15_299_900, 100, false)),
            Err(RiskReject::InvalidPrice),
            "跌破停"
        );
    }

    #[test]
    fn reject_bad_tick_and_lot() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        assert_eq!(
            e.check(&order(17_000_050, 100, true)),
            Err(RiskReject::InvalidPrice),
            "非最小变位"
        );
        assert_eq!(
            e.check(&order(17_000_000, 150, true)),
            Err(RiskReject::InvalidQty),
            "买入非整手"
        );
        assert_eq!(
            e.check(&order(17_000_000, 150, false)),
            Ok(()),
            "卖出允许零股"
        );
    }

    #[test]
    fn reject_halted_and_unknown() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        let halted = OrderToCheck {
            account_id: 1,
            security_id: 1,
            price: 1000,
            qty: 100,
            is_buy: true,
            is_market: false,
        };
        assert_eq!(e.check(&halted), Err(RiskReject::SecurityHalted), "停牌");
        let unknown = OrderToCheck {
            account_id: 1,
            security_id: 999999,
            price: 1000,
            qty: 100,
            is_buy: true,
            is_market: false,
        };
        assert_eq!(
            e.check(&unknown),
            Err(RiskReject::UnknownSecurity),
            "fail-closed"
        );
    }

    #[test]
    fn reject_insufficient_cash_and_position() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        // 资金：2000 万定点元 = 2×10^10；委托 1900×10 万股 → 超资金
        let huge = order(18_700_000, 1_000_000, true);
        assert!(matches!(
            e.check(&huge),
            Err(RiskReject::InsufficientCash(_))
        ));
        // 持仓：只有 1000 股可卖
        let oversell = order(17_000_000, 2000, false);
        assert_eq!(
            e.check(&oversell),
            Err(RiskReject::InsufficientPosition(2000))
        );
    }

    #[test]
    fn rate_limiter_trips() {
        let mut b = TokenBucket::new(10, 5); // 低限额
        let mut rate_limited = false;
        for _ in 0..100 {
            if !b.try_acquire() {
                rate_limited = true;
                break;
            }
        }
        assert!(rate_limited, "低限额下应触发限频");
    }

    #[test]
    fn engine_without_rate_check() {
        let sec = securities();
        let l = ledger();
        let mut e = engine(&sec, &l);
        // 引擎不再管频率：连续 200 单全过（资金/持仓边界内）
        for _ in 0..200 {
            assert_eq!(e.check(&order(17_000_000, 100, true)), Ok(()));
        }
    }
}
