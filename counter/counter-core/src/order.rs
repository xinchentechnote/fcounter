//! 订单管理器（M4d）：订单状态机 + ClOrdID 去重 + ExecID 分配 + 订单/成交缓存。
//!
//! 组合 [`counter_risk::RiskEngine`]（前置校验）、[`TokenBucket`]（限频）、
//! [`counter_ledger::Ledger`]（资金/持仓），对外提供申报/回报驱动的同步业务流程：
//!
//! ```text
//! submit_order      申报：限频 → 风控 → 冻结 → 登记 → 路由
//! on_exchange_confirm  交易所受理/撤单确认/拒绝 → 状态推进 + 冻结调整 + SDK 回报
//! on_exchange_trade    成交 → ledger 结算 + ExecID + 状态推进 + SDK 回报
//! request_cancel       撤单请求 → CancelPending / 本地拒绝
//! day_roll             日切：缓存清空 + T+1 晋升 + 序号重置
//! ```
//!
//! 状态机（内部，比 FB-SDK OrdStatus 多 CancelPending）：
//! `New → Accepted → PartiallyFilled → Filled(终)`
//!                `└→ CancelPending → Cancelled(终)`
//! `New → Rejected(终)`
//!
//! 回报序号由调用方（Ingress）分配；本模块产出回报内容。

use counter_ledger::Ledger;
use counter_risk::{OrderToCheck, RiskEngine, RiskReject, SecurityStatic, TokenBucket};
use fcp_proto::business::cancel_reject::CancelReject;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::types::*;
use fcp_proto::{Decimal, Timestamp};
use std::collections::HashMap;

/// 订单内部状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderState {
    /// 已登记，未收到交易所受理
    New,
    /// 交易所已受理
    Accepted,
    /// 部分成交
    PartiallyFilled,
    /// 全部成交（终态）
    Filled,
    /// 撤单在途
    CancelPending,
    /// 已撤销（终态）
    Cancelled,
    /// 已拒绝（终态；本地风控或交易所）
    Rejected,
}

impl OrderState {
    /// 是否终态。
    #[inline]
    pub fn is_final(self) -> bool {
        matches!(
            self,
            OrderState::Filled | OrderState::Cancelled | OrderState::Rejected
        )
    }

    /// FB-SDK OrdStatus 原始值。
    pub fn fb_status(self) -> u8 {
        match self {
            OrderState::New => 0,
            OrderState::Accepted => 0,
            OrderState::PartiallyFilled => 1,
            OrderState::Filled => 2,
            OrderState::CancelPending => 0, // 仍在场
            OrderState::Cancelled => 4,
            OrderState::Rejected => 8,
        }
    }
}

/// 订单记录（当日缓存；查询引擎数据源）。
#[derive(Clone, Copy, Debug)]
pub struct OrderRecord {
    /// SDK 订单号
    pub cl_ord_id: u64,
    /// 证券代码
    pub security_id: u32,
    /// 市场
    pub market: u8,
    /// 方向（1=买 2=卖）
    pub side: u8,
    /// 委托价（定点 -4）
    pub price: i64,
    /// 委托数量
    pub qty: i64,
    /// 累计成交
    pub cum_qty: i64,
    /// 当前状态
    pub state: OrderState,
    /// 是否本地拒绝（未出柜台）
    pub local_reject: bool,
}

impl OrderRecord {
    /// 剩余数量。
    #[inline]
    pub fn leaves_qty(&self) -> i64 {
        self.qty - self.cum_qty
    }
}

/// 成交记录（当日缓存）。
#[derive(Clone, Copy, Debug)]
pub struct TradeRecord {
    /// 订单号
    pub cl_ord_id: u64,
    /// 柜台成交编号
    pub exec_id: u64,
    /// 成交量
    pub last_qty: i64,
    /// 成交价（定点）
    pub last_px: i64,
    /// 交易所回报时间
    pub ts: i64,
}

/// 申报结果。
#[derive(Debug)]
pub enum SubmitOutcome {
    /// 登记成功——调用方将委托转发交易所网关
    Accept,
    /// 重复 ClOrdID 且非终态——静默丢弃（协议 §9.7：不重复申报）
    DuplicateInFlight,
    /// 重复 ClOrdID 且终态——回放缓存终态回报（幂等）
    DuplicateFinal(Box<OrderConfirm>),
    /// 本地拒绝（风控/资金/持仓）——下发拒绝回报，订单登记为 Rejected
    LocalReject(Box<OrderConfirm>),
}

/// 撤单请求结果。
#[derive(Debug)]
pub enum CancelOutcome {
    /// 订单在场——转 CancelPending，调用方转发撤单到交易所
    Forward,
    /// 本地拒绝——下发撤单失败回报
    Reject(Box<CancelReject>),
}

/// 订单管理器（单线程拥有；Core 线程）。
pub struct OrderManager {
    securities: Vec<Option<SecurityStatic>>,
    ledger: Ledger,
    bucket: TokenBucket,
    orders: HashMap<u64, OrderRecord>,
    trades: Vec<TradeRecord>,
    next_exec: u64,
}

impl OrderManager {
    /// 创建：证券静态表（按 SecurityID 索引）、初始资金、限频参数。
    pub fn new(
        securities: Vec<Option<SecurityStatic>>,
        initial_cash: i64,
        rate_per_sec: u32,
        burst: u32,
    ) -> Self {
        OrderManager {
            securities,
            ledger: Ledger::new(initial_cash),
            bucket: TokenBucket::new(rate_per_sec, burst),
            orders: HashMap::new(),
            trades: Vec::new(),
            next_exec: 1,
        }
    }

    /// 资金只读视图。
    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// 资金可变视图（仅恢复重放路径使用；热路径禁止）。
    pub fn ledger_mut(&mut self) -> &mut Ledger {
        &mut self.ledger
    }

    /// 下一 ExecID 预览（恢复校验）。
    pub fn next_exec_id_peek(&self) -> u64 {
        self.next_exec
    }

    // ---------------- WAL 重放（M6 恢复路径；仅 recovery::apply 调用） ----------------

    /// 重放申报：登记订单 + 冻结（不经过风控/限频——历史事实重演）。
    pub fn replay_submitted(
        &mut self,
        cl_ord_id: u64,
        security_id: u32,
        side: u8,
        price: i64,
        qty: i64,
    ) {
        let is_buy = side == 1;
        let fr = if is_buy {
            self.ledger.freeze_for_buy(price, qty)
        } else {
            self.ledger.freeze_for_sell(security_id, qty)
        };
        if fr.is_err() {
            return; // 重放不应失败；失败说明 WAL 不完整（崩溃窗口），跳过
        }
        self.orders.entry(cl_ord_id).or_insert(OrderRecord {
            cl_ord_id,
            security_id,
            market: 0,
            side,
            price,
            qty,
            cum_qty: 0,
            state: OrderState::New,
            local_reject: false,
        });
    }

    /// 重放成交：结算 + 缓存 + ExecID 推进。
    pub fn replay_trade(&mut self, cl_ord_id: u64, exec_id: u64, qty: i64, px: i64, ts: i64) {
        let Some(rec) = self.orders.get(&cl_ord_id) else {
            return;
        };
        let (security_id, price, is_buy) = (rec.security_id, rec.price, rec.side == 1);
        let r = if is_buy {
            self.ledger.settle_buy(security_id, price, qty, px)
        } else {
            self.ledger.settle_sell(security_id, qty, px)
        };
        if r.is_err() {
            return;
        }
        let rec = self.orders.get_mut(&cl_ord_id).unwrap();
        rec.cum_qty += qty;
        rec.state = if rec.cum_qty >= rec.qty {
            OrderState::Filled
        } else {
            OrderState::PartiallyFilled
        };
        self.trades.push(TradeRecord {
            cl_ord_id,
            exec_id,
            last_qty: qty,
            last_px: px,
            ts,
        });
        self.next_exec = self.next_exec.max(exec_id + 1);
    }

    /// 重放终态：释放剩余冻结 + 状态收敛。
    pub fn replay_final(&mut self, cl_ord_id: u64, kind: u8, leaves: i64) {
        let Some(rec) = self.orders.get(&cl_ord_id) else {
            return;
        };
        let (security_id, price, is_buy) = (rec.security_id, rec.price, rec.side == 1);
        if leaves > 0 {
            let r = if is_buy {
                self.ledger.release_buy(price, leaves)
            } else {
                self.ledger.release_sell(security_id, leaves)
            };
            if r.is_err() {
                return;
            }
        }
        let rec = self.orders.get_mut(&cl_ord_id).unwrap();
        rec.state = if kind == 4 {
            OrderState::Cancelled
        } else {
            OrderState::Rejected
        };
    }

    /// 订单查找。
    pub fn find_order(&self, cl_ord_id: u64) -> Option<&OrderRecord> {
        self.orders.get(&cl_ord_id)
    }

    /// 全部订单迭代（查询引擎）。
    pub fn orders(&self) -> impl Iterator<Item = &OrderRecord> {
        self.orders.values()
    }

    /// 全部成交迭代（查询引擎）。
    pub fn trades(&self) -> &[TradeRecord] {
        &self.trades
    }

    /// 指定订单的成交迭代。
    pub fn trades_of(&self, cl_ord_id: u64) -> impl Iterator<Item = &TradeRecord> {
        self.trades.iter().filter(move |t| t.cl_ord_id == cl_ord_id)
    }

    /// 下一柜台 ExecID。
    fn next_exec_id(&mut self) -> u64 {
        let id = self.next_exec;
        self.next_exec += 1;
        id
    }

    /// 申报主流程。
    pub fn submit_order(&mut self, m: &NewOrderSingle) -> SubmitOutcome {
        // ① ClOrdID 去重（幂等：重发同单不二次申报）
        if let Some(rec) = self.orders.get(&m.cl_ord_id.get()) {
            if rec.state.is_final() {
                // 回放缓存终态回报
                let c = self.make_confirm(rec, None, 0);
                return SubmitOutcome::DuplicateFinal(Box::new(c));
            }
            return SubmitOutcome::DuplicateInFlight;
        }

        // ② 频率（每连接语义；M4d 单连接全局）
        if !self.bucket.try_acquire() {
            return self.local_reject(m, RiskReject::RateLimited.code());
        }

        // ③-⑤ 风控五项
        let is_buy = m.side == Side::Buy;
        let mut risk = RiskEngine::new(&self.securities, &self.ledger);
        let check = risk.check(&OrderToCheck {
            security_id: m.security_id.get(),
            price: self.dec_to_fixed(&m.price),
            qty: m.order_qty,
            is_buy,
        });
        if let Err(r) = check {
            return self.local_reject(m, r.code());
        }

        // ⑥ ledger 实际冻结
        let price = self.dec_to_fixed(&m.price);
        let fr = if is_buy {
            self.ledger.freeze_for_buy(price, m.order_qty)
        } else {
            self.ledger
                .freeze_for_sell(m.security_id.get(), m.order_qty)
        };
        if let Err(e) = fr {
            let code = match e {
                counter_ledger::LedgerError::InsufficientCash(_) => 0x0002u16,
                counter_ledger::LedgerError::InsufficientPosition(_) => 0x0003u16,
                _ => 0x0004u16,
            };
            return self.local_reject(m, code);
        }

        // ⑦ 登记 + 路由
        self.orders.insert(
            m.cl_ord_id.get(),
            OrderRecord {
                cl_ord_id: m.cl_ord_id.get(),
                security_id: m.security_id.get(),
                market: m.market.raw(),
                side: m.side.raw(),
                price,
                qty: m.order_qty,
                cum_qty: 0,
                state: OrderState::New,
                local_reject: false,
            },
        );
        SubmitOutcome::Accept
    }

    /// 交易所确认回报（ExecType 0=受理 4=撤单确认 8=拒绝）。
    /// 返回需要下发 SDK 的确认（None = 未知订单/状态机不允许）。
    pub fn on_exchange_confirm(
        &mut self,
        cl_ord_id: u64,
        exec_type_raw: u8,
        _leaves_qty: i64,
        rej_reason: u32,
        ts: i64,
    ) -> Option<OrderConfirm> {
        let snapshot = *self.orders.get(&cl_ord_id)?;
        let is_buy = snapshot.side == 1;
        if snapshot.state.is_final() {
            return None;
        }
        let rec = self.orders.get_mut(&cl_ord_id).unwrap();
        match exec_type_raw {
            0 => {
                // 受理：New → Accepted（终态忽略重复受理）
                if rec.state != OrderState::Accepted {
                    rec.state = OrderState::Accepted;
                }
            }
            4 => {
                // 撤单确认：在场态 → Cancelled；释放剩余冻结
                let leaves = rec.leaves_qty();
                if leaves > 0 {
                    if is_buy {
                        self.ledger.release_buy(rec.price, leaves).ok()?;
                    } else {
                        self.ledger.release_sell(rec.security_id, leaves).ok()?;
                    }
                }
                rec.state = OrderState::Cancelled;
            }
            8 => {
                // 交易所拒绝：→ Rejected；释放全部冻结
                if is_buy {
                    self.ledger.release_buy(rec.price, rec.qty).ok()?;
                } else {
                    self.ledger.release_sell(rec.security_id, rec.qty).ok()?;
                }
                rec.state = OrderState::Rejected;
            }
            _ => return None,
        }
        let rec = self.orders.get(&cl_ord_id).unwrap();
        let mut c = self.make_confirm(
            rec,
            if exec_type_raw == 4 {
                Some(cl_ord_id)
            } else {
                None
            },
            ts,
        );
        if exec_type_raw == 8 {
            c.ord_rej_reason = Some(rej_reason as u16);
        }
        Some(c)
    }

    /// 交易所成交回报。返回下发给 SDK 的 Trade。
    pub fn on_exchange_trade(
        &mut self,
        cl_ord_id: u64,
        last_qty: i64,
        last_px: i64,
        ts: i64,
    ) -> Option<Trade> {
        let snapshot = *self.orders.get(&cl_ord_id)?;
        if snapshot.state.is_final() {
            return None;
        }
        let is_buy = snapshot.side == 1;

        // ledger 结算
        let r = if is_buy {
            self.ledger
                .settle_buy(snapshot.security_id, snapshot.price, last_qty, last_px)
        } else {
            self.ledger
                .settle_sell(snapshot.security_id, last_qty, last_px)
        };
        if r.is_err() {
            return None; // 结算失败 = 不变量破坏，M6 升级为告警停机
        }

        // 状态推进
        let rec = self.orders.get_mut(&cl_ord_id).unwrap();
        rec.cum_qty += last_qty;
        rec.state = if rec.cum_qty >= rec.qty {
            OrderState::Filled
        } else {
            OrderState::PartiallyFilled
        };
        let snapshot_state_after = rec.state.fb_status();

        // ExecID + 成交缓存
        let exec_id = self.next_exec_id();
        self.trades.push(TradeRecord {
            cl_ord_id,
            exec_id,
            last_qty,
            last_px,
            ts,
        });
        let (security_id, market_raw, side_raw, cum_qty, leaves) = {
            let rec = self.orders.get(&cl_ord_id).unwrap();
            (
                rec.security_id,
                rec.market,
                rec.side,
                rec.cum_qty,
                rec.leaves_qty(),
            )
        };

        Some(Trade {
            seq_num: 0, // Ingress 分配
            transact_time: Timestamp(ts),
            cl_ord_id: ClOrdID::new(cl_ord_id),
            exec_id: ExecID::new(exec_id),
            last_qty,
            cum_qty,
            leaves_qty: leaves,
            last_px: Decimal::new(last_px, -4),
            security_id: SecurityID::new(security_id),
            market: Market::from_raw(market_raw),
            side: Side::from_raw(side_raw),
            ord_status: OrdStatus::from_raw(snapshot_state_after),
        })
    }

    /// 撤单请求。
    pub fn request_cancel(&mut self, m: &OrderCancel) -> CancelOutcome {
        let rec = match self.orders.get(&m.orig_cl_ord_id.get()) {
            Some(r) => r,
            None => {
                let c = CancelReject {
                    seq_num: 0,
                    transact_time: Timestamp(0),
                    cl_ord_id: m.cl_ord_id,
                    orig_cl_ord_id: m.orig_cl_ord_id,
                    security_id: m.security_id,
                    cxl_rej_reason: 0x0020, // 未知订单
                    ord_status: OrdStatus::New,
                    market: m.market,
                };
                return CancelOutcome::Reject(Box::new(c));
            }
        };
        if rec.state.is_final() {
            let c = CancelReject {
                seq_num: 0,
                transact_time: Timestamp(0),
                cl_ord_id: m.cl_ord_id,
                orig_cl_ord_id: m.orig_cl_ord_id,
                security_id: m.security_id,
                cxl_rej_reason: 0x0021, // 订单已终态
                ord_status: OrdStatus::from_raw(rec.state.fb_status()),
                market: m.market,
            };
            return CancelOutcome::Reject(Box::new(c));
        }
        // 在场 → CancelPending（记录 prev 态供撤单拒绝回退）
        let prev = match rec.state {
            OrderState::PartiallyFilled => OrderState::PartiallyFilled,
            _ => OrderState::Accepted,
        };
        let rec = self.orders.get_mut(&m.orig_cl_ord_id.get()).unwrap();
        rec.state = OrderState::CancelPending;
        let _ = prev; // 撤单拒绝回退逻辑在 on_cancel_reject 中按 leaves 推导
        CancelOutcome::Forward
    }

    /// 撤单被交易所拒绝：CancelPending 回退为 Accepted（按成交量推导）。
    pub fn on_cancel_rejected(&mut self, orig_cl_ord_id: u64, reason: u16) -> Option<CancelReject> {
        {
            let rec = self.orders.get_mut(&orig_cl_ord_id)?;
            if rec.state != OrderState::CancelPending {
                return None;
            }
            rec.state = if rec.cum_qty > 0 {
                OrderState::PartiallyFilled
            } else {
                OrderState::Accepted
            };
        }
        let rec = self.orders.get(&orig_cl_ord_id)?;
        Some(CancelReject {
            seq_num: 0,
            transact_time: Timestamp(0),
            cl_ord_id: ClOrdID::new(0), // 调用方填撤单请求号
            orig_cl_ord_id: ClOrdID::new(orig_cl_ord_id),
            security_id: SecurityID::new(rec.security_id),
            cxl_rej_reason: reason,
            ord_status: OrdStatus::from_raw(rec.state.fb_status()),
            market: Market::from_raw(rec.market),
        })
    }

    /// 日切：缓存清空 + T+1 晋升 + ExecID 归 1。
    pub fn day_roll(&mut self) {
        self.ledger.on_day_roll();
        self.orders.clear();
        self.trades.clear();
        self.next_exec = 1;
    }

    // ---------------- 内部 ----------------

    fn dec_to_fixed(&self, d: &Decimal) -> i64 {
        // DECIMAL → 定点 -4（N13(4)）
        let shift = d.scale as i32 - (-4);
        if shift >= 0 {
            d.mantissa.saturating_mul(10i64.pow(shift as u32))
        } else {
            d.mantissa / 10i64.pow((-shift) as u32)
        }
    }

    fn make_confirm(&self, rec: &OrderRecord, orig: Option<u64>, ts: i64) -> OrderConfirm {
        OrderConfirm {
            seq_num: 0,
            transact_time: Timestamp(ts),
            cl_ord_id: ClOrdID::new(rec.cl_ord_id),
            orig_cl_ord_id: orig.map(ClOrdID::new),
            order_qty: rec.qty,
            leaves_qty: rec.leaves_qty(),
            ord_rej_reason: None,
            exec_type: ExecType::from_raw(match rec.state {
                OrderState::Rejected => 8,
                OrderState::Cancelled => 4,
                _ => 0,
            }),
            ord_status: OrdStatus::from_raw(rec.state.fb_status()),
            security_id: SecurityID::new(rec.security_id),
            market: Market::from_raw(rec.market),
            side: Side::from_raw(rec.side),
        }
    }

    fn local_reject(&mut self, m: &NewOrderSingle, code: u16) -> SubmitOutcome {
        let rec = OrderRecord {
            cl_ord_id: m.cl_ord_id.get(),
            security_id: m.security_id.get(),
            market: m.market.raw(),
            side: m.side.raw(),
            price: self.dec_to_fixed(&m.price),
            qty: m.order_qty,
            cum_qty: 0,
            state: OrderState::Rejected,
            local_reject: true,
        };
        let c = OrderConfirm {
            seq_num: 0,
            transact_time: Timestamp(0),
            cl_ord_id: m.cl_ord_id,
            orig_cl_ord_id: None,
            order_qty: m.order_qty,
            leaves_qty: m.order_qty,
            ord_rej_reason: Some(code),
            exec_type: ExecType::OrderReject,
            ord_status: OrdStatus::Rejected,
            security_id: m.security_id,
            market: m.market,
            side: m.side,
        };
        self.orders.insert(m.cl_ord_id.get(), rec);
        SubmitOutcome::LocalReject(Box::new(c))
    }
}
