//! 策略风控阶段契约（内嵌风控引擎的插槽）。
//!
//! [`RiskEngine`](crate::RiskEngine) 六项是「正确性必需」的内联检查，硬编码在
//! [`OrderManager`](../counter_core/struct.OrderManager.html) 流水线中；本模块定义
//! 其后的**可插拔策略阶段**（集中度/自成交/合规等），由 `OrderManager` 以
//! `Option<Box<dyn PreTradeRisk>>` 持有——None 即行为与历史版本完全一致。
//!
//! 约定：
//! * 全部同步、单线程（Core 线程独占）；实现必须 `Send`（随 OrderManager 跨线程移动）。
//! * fail-closed 由调用方保证：`check` 返回 `Err` 即拒绝；预算/引擎异常语义由实现自洽。
//! * 生命周期钩子（占用/释放/成交）让实现方维护在途簿与统计窗口；WAL 重放路径同样
//!   经过这些钩子（历史事实重演），因此崩溃恢复后引擎状态可回灌。

use crate::{OrderToCheck, RiskReject, SecurityStatic};
use counter_ledger::Ledger;

/// 风控阶段上下文：柜台真值只读视图（每笔检查现场构造，零分配）。
pub struct RiskContext<'a> {
    /// 证券静态表（按 SecurityID 稀疏索引）
    pub securities: &'a [Option<SecurityStatic>],
    /// 资金/持仓账本（真值；策略阶段只读，冻结仍由 Core 执行）
    pub ledger: &'a Ledger,
}

/// 申报通过（Core 冻结并登记成功）→ 实现方记入途占用。
#[derive(Clone, Copy, Debug)]
pub struct OccupyEvent {
    /// 账户
    pub account_id: u32,
    /// 证券
    pub security_id: u32,
    /// 委托价（定点 -4）
    pub price: i64,
    /// 委托量
    pub qty: i64,
    /// 买入方向
    pub is_buy: bool,
}

/// 订单离场（撤单确认/交易所拒绝/冻结失败）→ 实现方释放在途占用。
#[derive(Clone, Copy, Debug)]
pub struct ReleaseEvent {
    /// 账户
    pub account_id: u32,
    /// 证券
    pub security_id: u32,
    /// 委托价（定点 -4）
    pub price: i64,
    /// 释放量（剩余量，非全量）
    pub qty: i64,
    /// 买入方向
    pub is_buy: bool,
}

/// 成交回报 → 实现方推进统计窗口并在途占用折减。
#[derive(Clone, Copy, Debug)]
pub struct TradeEvent {
    /// 账户
    pub account_id: u32,
    /// 证券
    pub security_id: u32,
    /// 委托价（定点 -4；在途簿折减口径）
    pub order_price: i64,
    /// 成交价（定点 -4；统计口径）
    pub fill_price: i64,
    /// 成交量
    pub qty: i64,
    /// 买入方向
    pub is_buy: bool,
    /// 成交时刻（毫秒；窗口统计用）
    pub ts_ms: u64,
}

/// 风控引擎下发的管理指令（规则命中 `instr` 动作产出；Core 冷路径消费）。
#[derive(Clone, Debug)]
pub struct RiskInstruction {
    /// 指令类型（如 KillSwitch / CancelAllOrders / BlockSecurity）
    pub kind: String,
    /// 目标（"account"/"security"/"global" 占位或显式主体）
    pub target: String,
    /// 有效期（秒；0 = 直至解除）
    pub ttl_s: u64,
    /// 产生指令的规则 id
    pub rule_id: u16,
}

/// 风控阶段统计快照（热线程写、冷侧 SeqLock 读；全 `Copy`）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RiskStageStats {
    /// 引擎评估笔数
    pub evaluated: u64,
    /// 通过
    pub pass: u64,
    /// warn 命中（放行 + 告警）
    pub warn: u64,
    /// Block 拒绝
    pub block: u64,
    /// shadow 模式下被抑制的 Block（只记不拒）
    pub shadow_block: u64,
    /// 预算超限次数
    pub budget_exceeded: u64,
    /// 下发指令数
    pub instructions: u64,
    /// Kill-Switch 生效中
    pub halted: bool,
}

/// 策略风控阶段 SPI。全部方法有默认实现，观察型实现只覆写需要的钩子。
pub trait PreTradeRisk: Send {
    /// 事前检查（在 inline 六项之后调用）。`Err` = 拒绝（fail-closed）。
    fn check(&mut self, _ctx: &RiskContext<'_>, _o: &OrderToCheck) -> Result<(), RiskReject> {
        Ok(())
    }

    /// 申报通过并登记成功（Pass 后置占用，E5）。
    fn on_order_accepted(&mut self, _e: &OccupyEvent) {}

    /// 订单离场释放（撤单确认/拒绝/冻结失败）。
    fn on_order_released(&mut self, _e: &ReleaseEvent) {}

    /// 成交回报（统计窗口 + 在途折减）。
    fn on_trade(&mut self, _e: &TradeEvent) {}

    /// 收到撤单请求（撤单频率窗口）。
    fn on_cancel(&mut self) {}

    /// 日切（窗口/日累计/在途簿重置）。
    fn on_day_roll(&mut self) {}

    /// Kill-Switch 生效中（Core 在去重后直接拒绝新申报）。
    fn halted(&self) -> bool {
        false
    }

    /// 取走待处理指令（Core 每轮循环排空；热路径产出、冷路径消费）。
    fn take_directives(&mut self) -> Vec<RiskInstruction> {
        Vec::new()
    }

    /// 统计快照（Core 周期性发布到 SeqLock，冷侧打印）。
    fn stats(&self) -> RiskStageStats {
        RiskStageStats::default()
    }

    /// 热更（冷路径）。`source` 为空时用实现方默认来源；任何错误必须保旧配置。
    fn reload(&mut self, _source: &str) -> Result<(), String> {
        Err("reload 不支持".into())
    }

    /// 预热（消化 TSC 校准/缓存冷启等一次性开销；不得污染统计与状态）。
    fn warmup(&mut self, _ctx: &RiskContext<'_>) {}
}
