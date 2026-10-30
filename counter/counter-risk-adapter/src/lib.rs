//! # counter-risk-adapter
//!
//! 内嵌风控引擎适配层：把 [omni-rt-engine] 的事前规则链内核
//! （`rt-engine-rules` + `rt-engine-state`）封装为柜台
//! [`PreTradeRisk`](counter_risk::stage::PreTradeRisk) 策略风控阶段。
//!
//! ## 接入形态（为何绕过 rt-engine-pre / rbp 帧）
//!
//! 柜台的下单检查点是 Core 线程上的同步内联流水（去重→限频→内联六项→**策略阶段**→
//! 冻结→登记），引擎的同步 push-in/pull-out 语义正好匹配；而 `rt-engine-pre` 入口
//! 锁死 rbp 帧且每单需帧编解码分配，与柜台热路径零分配纪律冲突。本适配层走协议
//! 无关接缝：自实现五个因子视图 + 调 `run_pre_chain_budgeted`（30μs 预算截断），
//! 决策以 `ChainOutcome` 结构体返回，检查路径零分配（规则命中时的指令字符串除外）。
//!
//! ## 因子口径（与引擎内置因子段位对齐）
//!
//! | 因子 | 来源 |
//! | ---- | ---- |
//! | R 1001-1005（价格/数量/方向/市价/撤单） | `OrderToCheck` 原位读取 |
//! | S 2001/2002/2008（资金） | `Ledger` 读穿透（柜台是真值，不双写） |
//! | S 2003-2007（持仓/在途） | 持仓读穿透 `Ledger`；在途簿为本层维护（Pass 后置占用） |
//! | S 2011/2012（可交易） | Kill-Switch 状态 + 证券静态表 + 引擎黑名单 |
//! | T 3001-3009（频率/日累计） | 引擎 `StatsWindows`（计数前置 E5；成交/撤单/拒单经钩子喂入） |
//! | M 4002/4003（涨跌停） | `SecurityStatic`（静态真值）；4001/4004/4005 无行情 → Missing |
//! | M 4006 md_ready | 恒 `false`（v1 无行情接入） |
//! | P 5001 tick_size | 按当前证券从 `SecurityStatic` 取；其余包 `[params]` → 静态表 |
//!
//! * **价格/金额量纲**：柜台与引擎同为 i64 定点 1e-4 元。`order_price` 直传柜台定点值，
//!   `tick_size` 参数配同量纲值，指标层 `order_price * order_qty` 即得 AMOUNT。
//! * **确定性**：T 类窗口时间由事件入口注入（成交用回报 ts，报单/撤单用墙钟 ms）。
//!
//! ## 语义收口（与引擎默认行为的差异）
//!
//! * 引擎预算超时默认 **fail-open**（截断剩余规则、决策退 Pass）；本层按
//!   `fail_closed_budget` 配置收口为拒绝（柜台合规缺省 fail-closed）。
//! * 引擎 Block / 预算 / Kill-Switch → 新拒绝码 0x0006/0x0007/0x0008
//!   （`RiskReject::RiskBlocked{rule_id}` 等）。
//! * 影子模式（`shadow`）：引擎决策只记 `shadow_block` 计数不拒单，用于上线前双跑比对。
//! * 指令（KillSwitch/BlockSecurity/FreezeInflow/Bypass 等）：enforce 模式下本层
//!   直接落地语义；全部指令经 `take_directives` 透传给 Core 冷路径消费/告警。

#![deny(unsafe_code)]
#![deny(missing_docs)]

use counter_ledger::Ledger;
use counter_risk::stage::{
    OccupyEvent, PreTradeRisk, ReleaseEvent, RiskContext, RiskInstruction, RiskStageStats,
    TradeEvent,
};
use counter_risk::{OrderToCheck, RiskReject, SecurityStatic};
use rt_engine_rules::ctx::EvalContext;
use rt_engine_rules::factor::FactorError;
use rt_engine_rules::package::{
    load_toml, run_pre_chain_budgeted, Decision, InstrDirective, LoadedPackage, PackageParams,
};
use rt_engine_rules::registry::Registry;
use rt_engine_rules::value::Value;
use rt_engine_rules::view::{MdView, ParamView, RequestView, StateView};
use rt_engine_state::params::ParamTable;
use rt_engine_state::stats::StatsWindows;
use std::sync::Arc;

/// 适配层配置（counter-app `[risk]` 节解析结果）。
#[derive(Clone, Debug)]
pub struct EngineRiskCfg {
    /// 规则包 TOML 全文（启动加载；热更经 [`EngineRisk::reload`] 重读路径）
    pub package_toml: String,
    /// 规则包默认路径（`reload("")` 的回退来源；空 = 不支持无参热更）
    pub package_path: String,
    /// 影子模式：引擎决策只记数不拒单
    pub shadow: bool,
    /// 单次评估预算（纳秒；引擎 L1 门限 30_000）
    pub budget_ns: u64,
    /// 预算超限收口：true = 拒绝（fail-closed，柜台缺省）；false = 引擎默认放行 + 计数
    pub fail_closed_budget: bool,
}

/// 引擎适配器：规则包 + 引擎统计窗口 + 在途簿 + 指令/黑名单状态。
///
/// 单线程拥有（Core 线程，随 `OrderManager`）。
pub struct EngineRisk {
    registry: Registry,
    pkg: Arc<LoadedPackage>,
    default_path: String,
    /// 静态参数表（包 `[params]` 之外的回退层；v1 留空由控制面注入）
    params: ParamTable,
    /// T 类因子滑动窗口/日累计（引擎状态层；账户下标 v1 恒 0）
    stats: StatsWindows,
    account: u32,
    // ---- 在途簿（Pass 后置占用；成交折减、离场释放；v1 单账户标量足够） ----
    inflight_buy_qty: i64,
    inflight_sell_qty: i64,
    inflight_buy_amt: i64,
    // ---- 指令落地状态 ----
    blocked_securities: Vec<u32>,
    halted: bool,
    buys_blocked: bool,
    bypass: bool,
    // ---- 配置 ----
    shadow: bool,
    budget_ns: u64,
    fail_closed_budget: bool,
    // ---- 冷路径产出 ----
    directives: Vec<RiskInstruction>,
    st: RiskStageStats,
}

impl EngineRisk {
    /// 加载规则包并构建适配器（加载失败返回 Err，调用方放弃启用——启动期 fail-fast）。
    pub fn new(cfg: &EngineRiskCfg) -> Result<Self, String> {
        let registry = Registry::with_builtins();
        let pkg = load_toml(&cfg.package_toml, &registry).map_err(|e| e.to_string())?;
        Ok(EngineRisk {
            registry,
            pkg: Arc::new(pkg),
            default_path: cfg.package_path.clone(),
            params: ParamTable::new(),
            stats: StatsWindows::default(),
            account: 0,
            inflight_buy_qty: 0,
            inflight_sell_qty: 0,
            inflight_buy_amt: 0,
            blocked_securities: Vec::new(),
            halted: false,
            buys_blocked: false,
            bypass: false,
            shadow: cfg.shadow,
            budget_ns: cfg.budget_ns.max(1),
            fail_closed_budget: cfg.fail_closed_budget,
            directives: Vec::new(),
            st: RiskStageStats::default(),
        })
    }

    /// 规则包版本（对账/观测）。
    pub fn package_version(&self) -> u64 {
        self.pkg.version
    }

    /// 引擎旁路开关（控制面；true = check 恒过）。
    pub fn set_bypass(&mut self, on: bool) {
        self.bypass = on;
    }

    /// 静态参数注入（控制面；包 `[params]` 优先级更高）。
    pub fn set_param(&mut self, factor_id: u32, value: i64) {
        self.params.set(factor_id, value);
    }

    /// 在途买入量（观测/测试）。
    pub fn in_flight_buy_qty(&self) -> i64 {
        self.inflight_buy_qty
    }

    /// 在途卖出量（观测/测试）。
    pub fn in_flight_sell_qty(&self) -> i64 {
        self.inflight_sell_qty
    }

    /// 在途买入金额（观测/测试；按委托价口径）。
    pub fn in_flight_buy_amt(&self) -> i64 {
        self.inflight_buy_amt
    }

    /// 单次评估。`dry` = 预热：不计数、不占用、不产指令。
    fn evaluate(
        &mut self,
        ctx: &RiskContext<'_>,
        o: &OrderToCheck,
        dry: bool,
    ) -> Result<(), RiskReject> {
        if self.bypass {
            return Ok(());
        }
        if self.halted {
            return Err(RiskReject::RiskHalted);
        }
        if o.is_buy && self.buys_blocked {
            return Err(RiskReject::RiskBlocked { rule_id: 0 });
        }
        if !dry && self.blocked_securities.contains(&o.security_id) {
            self.st.evaluated += 1;
            self.st.block += 1;
            return Err(RiskReject::RiskBlocked { rule_id: 0 });
        }

        let now_ms = unix_ms();
        let sec = ctx
            .securities
            .get(o.security_id as usize)
            .and_then(|s| s.as_ref());

        // 计数前置（E5：Block 也计频率）；入口推进过期桶（视图只读聚合前提）
        if !dry {
            self.stats.ensure(self.account).on_new_order(now_ms);
            self.stats.refresh(self.account, now_ms);
            self.st.evaluated += 1;
        }

        let req_view = CounterReqView { o };
        let state_view = CounterStateView {
            ledger: ctx.ledger,
            security_id: o.security_id,
            security: sec,
            security_blocked: self.blocked_securities.contains(&o.security_id),
            halted: self.halted,
            inflight_buy_qty: self.inflight_buy_qty,
            inflight_sell_qty: self.inflight_sell_qty,
            inflight_buy_amt: self.inflight_buy_amt,
        };
        let stats_view = self.stats.view(self.account);
        let md_view = CounterMdView { security: sec };
        let param_view = CounterParamView {
            pkg: &self.pkg,
            statics: &self.params,
            security: sec,
        };
        let pp = PackageParams {
            pkg: &self.pkg,
            fallback: &param_view,
        };
        let mut ec = EvalContext::new(&req_view, &state_view, &stats_view, &md_view, &pp);
        ec.ensure_memo(self.pkg.plan.factors.len());

        // L1 预算截断（引擎侧 deadline 检查用 rt-core TSC；首次调用含校准，须预热消化）
        let cal = rt_core::tsc::global();
        let deadline = rt_core::tsc::tick() + cal.budget_ticks(self.budget_ns);
        let outcome = run_pre_chain_budgeted(&self.pkg, &mut ec, Some(deadline));

        if outcome.budget_exceeded {
            if !dry {
                self.st.budget_exceeded += 1;
            }
            // 引擎默认 fail-open；柜台按配置收口（已得 Block 保留优先）
            if self.fail_closed_budget && !matches!(outcome.decision, Decision::Block { .. }) {
                return Err(RiskReject::RiskBudgetExceeded);
            }
        }

        if !dry && !outcome.instructions.is_empty() {
            self.apply_instructions(&outcome.instructions, o, !self.shadow);
        }

        match outcome.decision {
            Decision::Pass => {
                if !dry {
                    self.st.pass += 1;
                }
                Ok(())
            }
            Decision::Warn => {
                if !dry {
                    self.st.warn += 1;
                }
                Ok(())
            }
            Decision::Block { rule_id, .. } => {
                if dry {
                    return Ok(());
                }
                self.st.block += 1;
                if self.shadow {
                    // 影子模式：只记不拒（上线前双跑比对）
                    self.st.shadow_block += 1;
                    return Ok(());
                }
                Err(RiskReject::RiskBlocked { rule_id })
            }
        }
    }

    /// 指令落地（enforce）+ 全量透传冷路径。
    fn apply_instructions(&mut self, dirs: &[InstrDirective], o: &OrderToCheck, effect: bool) {
        for d in dirs {
            let target = match d.target.as_str() {
                "account" => o.account_id.to_string(),
                "security" => o.security_id.to_string(),
                other => other.to_string(),
            };
            if effect {
                match d.instr_type.as_str() {
                    "KillSwitch" | "BlockAccount" => self.halted = true,
                    "UnblockAccount" => self.halted = false,
                    "FreezeInflow" => self.buys_blocked = true,
                    "UnfreezeInflow" => self.buys_blocked = false,
                    "BlockSecurity" => {
                        if !self.blocked_securities.contains(&o.security_id) {
                            self.blocked_securities.push(o.security_id);
                        }
                    }
                    "UnblockSecurity" => self.blocked_securities.retain(|s| *s != o.security_id),
                    "BypassOn" => self.bypass = true,
                    "BypassOff" => self.bypass = false,
                    // CancelAllOrders 等需柜台编排的指令：透传 Core 冷路径处理
                    _ => {}
                }
            }
            self.directives.push(RiskInstruction {
                kind: d.instr_type.clone(),
                target,
                ttl_s: d.ttl_s,
                rule_id: 0,
            });
            self.st.instructions += 1;
        }
    }

    #[inline]
    fn release_inflight(&mut self, price: i64, qty: i64, is_buy: bool) {
        if is_buy {
            self.inflight_buy_qty = nz_sub(self.inflight_buy_qty, qty);
            self.inflight_buy_amt = nz_sub(self.inflight_buy_amt, price.saturating_mul(qty));
        } else {
            self.inflight_sell_qty = nz_sub(self.inflight_sell_qty, qty);
        }
    }
}

/// 非负扣减（在途簿幂等释放：`saturating_sub` 向 i64::MIN 饱和而非 0）。
#[inline]
fn nz_sub(a: i64, b: i64) -> i64 {
    a.saturating_sub(b).max(0)
}

impl PreTradeRisk for EngineRisk {
    fn check(&mut self, ctx: &RiskContext<'_>, o: &OrderToCheck) -> Result<(), RiskReject> {
        self.evaluate(ctx, o, false)
    }

    fn on_order_accepted(&mut self, e: &OccupyEvent) {
        if e.is_buy {
            self.inflight_buy_qty = self.inflight_buy_qty.saturating_add(e.qty);
            self.inflight_buy_amt = self
                .inflight_buy_amt
                .saturating_add(e.price.saturating_mul(e.qty));
        } else {
            self.inflight_sell_qty = self.inflight_sell_qty.saturating_add(e.qty);
        }
    }

    fn on_order_released(&mut self, e: &ReleaseEvent) {
        self.release_inflight(e.price, e.qty, e.is_buy);
    }

    fn on_trade(&mut self, e: &TradeEvent) {
        self.stats
            .ensure(self.account)
            .on_trade(e.fill_price.saturating_mul(e.qty));
        self.release_inflight(e.order_price, e.qty, e.is_buy);
    }

    fn on_cancel(&mut self) {
        self.stats.ensure(self.account).on_cancel(unix_ms());
    }

    fn on_day_roll(&mut self) {
        // 柜台日切时在场订单已清空 → 在途簿归零；日累计按交易日重置
        self.inflight_buy_qty = 0;
        self.inflight_sell_qty = 0;
        self.inflight_buy_amt = 0;
        let day = today_u32();
        self.stats.ensure(self.account).on_trading_day(day);
    }

    fn halted(&self) -> bool {
        self.halted
    }

    fn take_directives(&mut self) -> Vec<RiskInstruction> {
        std::mem::take(&mut self.directives)
    }

    fn stats(&self) -> RiskStageStats {
        let mut s = self.st;
        s.halted = self.halted;
        s
    }

    fn reload(&mut self, source: &str) -> Result<(), String> {
        let path = if source.is_empty() {
            self.default_path.as_str()
        } else {
            source
        };
        if path.is_empty() {
            return Err("未配置规则包路径".into());
        }
        let src = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        let pkg = load_toml(&src, &self.registry).map_err(|e| e.to_string())?;
        self.pkg = Arc::new(pkg); // 加载失败走 Err，旧包原样保留（fail-safe）
        Ok(())
    }

    fn warmup(&mut self, ctx: &RiskContext<'_>) {
        let _ = rt_core::tsc::global(); // TSC 全局校准（一次性 ~8ms）
        let o = OrderToCheck {
            account_id: 1,
            security_id: 0,
            price: 100,
            qty: 100,
            is_buy: true,
            is_market: false,
        };
        let _ = self.evaluate(ctx, &o, true);
    }
}

// ---------------------------------------------------------------- 因子视图

/// R 类：`OrderToCheck` → 请求因子（1001-1005）零拷贝适配。
struct CounterReqView<'a> {
    o: &'a OrderToCheck,
}

impl RequestView for CounterReqView<'_> {
    fn fetch(&self, factor_id: u32) -> Result<Value, FactorError> {
        let v = match factor_id {
            1001 => Value::Num(self.o.price),
            1002 => Value::Num(self.o.qty),
            1003 => Value::Bool(self.o.is_buy),
            1004 => Value::Bool(self.o.is_market),
            1005 => Value::Bool(false), // 委托上下文恒非撤单
            _ => return Err(FactorError::Missing),
        };
        Ok(v)
    }
}

/// S 类：资金/持仓读穿透 Ledger + 在途簿 + 指令状态。
struct CounterStateView<'a> {
    ledger: &'a Ledger,
    security_id: u32,
    security: Option<&'a SecurityStatic>,
    security_blocked: bool,
    halted: bool,
    inflight_buy_qty: i64,
    inflight_sell_qty: i64,
    inflight_buy_amt: i64,
}

impl StateView for CounterStateView<'_> {
    fn fetch(&self, factor_id: u32) -> Result<Value, FactorError> {
        let v = match factor_id {
            2001 => self.ledger.cash().available,
            // v1 无行情估值：总资产 = 资金合计
            2002 => self.ledger.cash().total(),
            // v1 仅多头：净持仓 = 多头 = 总持仓
            2003 | 2004 => self.ledger.position(self.security_id).total_qty,
            2005 => 0,
            2006 => self.inflight_buy_qty,
            2007 => self.inflight_sell_qty,
            2008 => self.ledger.cash().frozen,
            // 账户组维度 v1 无
            2009 | 2010 => return Err(FactorError::Missing),
            2011 => return Ok(Value::Bool(!self.halted)),
            2012 => {
                return Ok(Value::Bool(
                    self.security.is_some()
                        && self.security.unwrap().trading_status == 0
                        && !self.security_blocked,
                ))
            }
            2013 => self.inflight_buy_amt,
            _ => return Err(FactorError::Missing),
        };
        Ok(Value::Num(v))
    }
}

/// M 类：涨跌停来自证券静态表；无行情接入的因子 → Missing / md_ready=false。
struct CounterMdView<'a> {
    security: Option<&'a SecurityStatic>,
}

impl MdView for CounterMdView<'_> {
    fn fetch(&self, factor_id: u32) -> Result<Value, FactorError> {
        match (factor_id, self.security) {
            (4002, Some(s)) => Ok(Value::Num(s.limit_up)),
            (4003, Some(s)) => Ok(Value::Num(s.limit_down)),
            (4006, _) => Ok(Value::Bool(false)), // v1 无行情：可用性恒否
            _ => Err(FactorError::Missing),
        }
    }
}

/// P 类：包 `[params]` 绑定优先 → 按证券 tick_size → 静态参数表。
struct CounterParamView<'a> {
    pkg: &'a LoadedPackage,
    statics: &'a ParamTable,
    security: Option<&'a SecurityStatic>,
}

impl ParamView for CounterParamView<'_> {
    fn fetch(&self, factor_id: u32) -> Result<Value, FactorError> {
        if let Some(v) = self.pkg.params.get(&factor_id) {
            return Ok(Value::Num(*v));
        }
        if factor_id == 5001 {
            return self
                .security
                .map(|s| Value::Num(s.tick_size))
                .ok_or(FactorError::Missing);
        }
        self.statics
            .get(factor_id)
            .map(Value::Num)
            .ok_or(FactorError::Missing)
    }
}

// ---------------------------------------------------------------- 工具

#[inline]
fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 本地 UTC 日历日（YYYYMMDD；与 counter-app today_trade_date 同口径）。
fn today_u32() -> u32 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let z = (secs / 86400) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    ((y as u64) * 10_000 + (m as u64) * 100 + d as u64) as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter_ledger::Ledger;
    use counter_risk::stage::RiskContext;

    /// 黄金规则包：单笔金额上限（enforce-Block）+ 频率（enforce-Block）+
    /// 大额买入指令（FreezeInflow）+ 影子规则。
    const PKG: &str = r#"
[package]
id = "rp-counter"
version = 1
stage = "enforce"

[params.max_order_amount_limit]
value = 50_000_000
unit = "AMOUNT"
[params.freq_limit_1s]
value = 3
unit = "COUNT"

[[indicators]]
id = 1001
code = "order_amount"
expr = "order_price * order_qty"

[[rules]]
id = 2001
name = "单笔委托金额上限"
mode = "pre"
priority = 30
cond = "order_amount > max_order_amount_limit"
actions = [{ kind = "block", code = 1009 }]

[[rules]]
id = 2002
name = "报单频率"
mode = "pre"
priority = 35
cond = "order_cnt_1s > freq_limit_1s"
actions = [{ kind = "block", code = 1003 }]

[[rules]]
id = 2003
name = "大额冻结买入（指令）"
mode = "pre"
priority = 40
cond = "order_qty > 500"
actions = [{ kind = "instr", type = "KillSwitch", target = "account", ttl_s = 30 }]
"#;

    fn securities() -> Vec<Option<SecurityStatic>> {
        let mut v = vec![None; 600_600];
        v[600_000] = Some(SecurityStatic {
            tick_size: 100,
            lot_size: 100,
            limit_up: 11_000_000,
            limit_down: 9_000_000,
            trading_status: 0,
        });
        v
    }

    fn ledger() -> Ledger {
        Ledger::new(20_000_000_000)
    }

    fn ctx<'a>(sec: &'a [Option<SecurityStatic>], l: &'a Ledger) -> RiskContext<'a> {
        RiskContext {
            securities: sec,
            ledger: l,
        }
    }

    fn order(price: i64, qty: i64) -> OrderToCheck {
        OrderToCheck {
            account_id: 1,
            security_id: 600_000,
            price,
            qty,
            is_buy: true,
            is_market: false,
        }
    }

    fn engine(shadow: bool) -> EngineRisk {
        let cfg = EngineRiskCfg {
            package_toml: PKG.into(),
            package_path: String::new(),
            shadow,
            budget_ns: 30_000,
            fail_closed_budget: true,
        };
        let mut e = EngineRisk::new(&cfg).unwrap();
        let sec = securities();
        let l = ledger();
        e.warmup(&ctx(&sec, &l));
        e
    }

    #[test]
    fn enforce_block_on_amount_limit() {
        let mut e = engine(false);
        let sec = securities();
        let l = ledger();
        // 100 元 × 10 万股 = 1e10 ≫ 5e7 上限
        assert_eq!(
            e.check(&ctx(&sec, &l), &order(10_000_000, 100_000)),
            Err(RiskReject::RiskBlocked { rule_id: 2001 })
        );
        let s = e.stats();
        assert_eq!(s.block, 1);
        assert_eq!(s.pass, 0);
    }

    // 50 元 × 10 股 = 500 元（5e6 定点）——金额/频率规则下均通过
    fn small_order() -> OrderToCheck {
        order(500_000, 10)
    }

    #[test]
    fn enforce_pass_within_limits_then_freq_block() {
        let mut e = engine(false);
        let sec = securities();
        let l = ledger();
        // 快速连发 4 笔（同 100ms 桶）：freq_limit_1s=3，第 4 笔计数前置后 4 > 3 → Block
        for _ in 0..3 {
            assert_eq!(e.check(&ctx(&sec, &l), &small_order()), Ok(()));
        }
        assert_eq!(
            e.check(&ctx(&sec, &l), &small_order()),
            Err(RiskReject::RiskBlocked { rule_id: 2002 })
        );
    }

    #[test]
    fn shadow_never_rejects() {
        let mut e = engine(true);
        let sec = securities();
        let l = ledger();
        for _ in 0..6 {
            assert_eq!(e.check(&ctx(&sec, &l), &small_order()), Ok(()));
        }
        let s = e.stats();
        assert!(s.shadow_block > 0, "超限单应计入 shadow_block");
        assert_eq!(s.block, s.shadow_block, "shadow 模式下 Block 全部被抑制");
    }

    #[test]
    fn inflight_book_occupy_trade_release() {
        let mut e = engine(false);
        let sec = securities();
        let l = ledger();
        let o = small_order();
        assert_eq!(e.check(&ctx(&sec, &l), &o), Ok(()));
        e.on_order_accepted(&OccupyEvent {
            account_id: 1,
            security_id: 600_000,
            price: o.price,
            qty: o.qty,
            is_buy: true,
        });
        assert_eq!(e.in_flight_buy_qty(), 10);
        assert_eq!(e.in_flight_buy_amt(), o.price * 10);
        // 全量成交：在途清零 + 成交窗口累计
        e.on_trade(&TradeEvent {
            account_id: 1,
            security_id: 600_000,
            order_price: o.price,
            fill_price: o.price,
            qty: 10,
            is_buy: true,
            ts_ms: 1000,
        });
        assert_eq!(e.in_flight_buy_qty(), 0);
        assert_eq!(e.in_flight_buy_amt(), 0);
        // 离场释放幂等（不产生负数）
        e.on_order_released(&ReleaseEvent {
            account_id: 1,
            security_id: 600_000,
            price: o.price,
            qty: 10,
            is_buy: true,
        });
        assert_eq!(e.in_flight_buy_qty(), 0);
    }

    #[test]
    fn kill_switch_instruction_halts() {
        let mut e = engine(false);
        let sec = securities();
        let l = ledger();
        // 1 元 × 600 股：qty > 500 命中指令规则且不触发金额上限（enforce-Block 命中即停链，
        // 指令规则必须排在金额规则之后仍可达）
        let big = order(10_000, 600);
        assert_eq!(e.check(&ctx(&sec, &l), &big), Ok(()));
        assert!(e.halted());
        assert_eq!(
            e.check(&ctx(&sec, &l), &small_order()),
            Err(RiskReject::RiskHalted)
        );
        let dirs = e.take_directives();
        assert_eq!(dirs.len(), 1);
        assert_eq!(dirs[0].kind, "KillSwitch");
        assert!(e.take_directives().is_empty(), "排空后应清空");
    }

    #[test]
    fn budget_fail_closed_rejects() {
        let cfg = EngineRiskCfg {
            package_toml: PKG.into(),
            package_path: String::new(),
            shadow: false,
            budget_ns: 1, // 必然超限
            fail_closed_budget: true,
        };
        let mut e = EngineRisk::new(&cfg).unwrap();
        let sec = securities();
        let l = ledger();
        let _ = rt_core::tsc::global();
        assert_eq!(
            e.check(&ctx(&sec, &l), &small_order()),
            Err(RiskReject::RiskBudgetExceeded)
        );
        assert!(e.stats().budget_exceeded >= 1);
    }

    #[test]
    fn reload_bad_package_keeps_old() {
        let mut e = engine(false);
        let v0 = e.package_version();
        let res = e.reload("/nonexistent/risk.toml");
        assert!(res.is_err());
        assert_eq!(e.package_version(), v0, "坏包必须保旧包");
        let sec = securities();
        let l = ledger();
        assert_eq!(e.check(&ctx(&sec, &l), &small_order()), Ok(()));
    }

    #[test]
    fn unknown_security_passes_strategy_layer() {
        // 内联六项已拒未知证券；策略层不重复兜底（证券缺项 → 视图 Missing → 规则 skip）
        let mut e = engine(false);
        let sec = securities();
        let l = ledger();
        let o = OrderToCheck {
            account_id: 1,
            security_id: 999_999,
            price: 100,
            qty: 100,
            is_buy: true,
            is_market: false,
        };
        assert_eq!(e.check(&ctx(&sec, &l), &o), Ok(()));
    }

    /// 示例规则包（configs/risk-package.example.toml）加载与决策守卫：
    /// 防止示例与引擎 schema / 柜台口径漂移。
    #[test]
    fn example_package_loads_and_decides() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../configs/risk-package.example.toml"
        );
        let src = std::fs::read_to_string(path).unwrap();
        let cfg = EngineRiskCfg {
            package_toml: src,
            package_path: String::new(),
            shadow: false,
            budget_ns: 30_000,
            fail_closed_budget: true,
        };
        let mut e = EngineRisk::new(&cfg).unwrap();
        let sec = securities();
        let l = ledger();
        e.warmup(&ctx(&sec, &l));
        // 50 元 × 10 股 = 500 元 < 200 万上限 → Pass
        assert_eq!(e.check(&ctx(&sec, &l), &order(500_000, 10)), Ok(()));
        // 50 元 × 100 万股 = 5000 万 > 200 万上限 → Block 2001
        assert_eq!(
            e.check(&ctx(&sec, &l), &order(500_000, 1_000_000)),
            Err(RiskReject::RiskBlocked { rule_id: 2001 })
        );
    }
}
