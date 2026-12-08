//! M4d 验收：OrderManager 全流程测试——申报/风控拒绝/去重/状态机/资金持仓闭环/日切。

use counter_core::order::{CancelOutcome, OrderManager, OrderState, SubmitOutcome};
use counter_risk::SecurityStatic;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::types::*;
use fcp_proto::Decimal;

fn securities() -> Vec<Option<SecurityStatic>> {
    let mut v = vec![None; 700000];
    v[600519] = Some(SecurityStatic {
        tick_size: 100,
        lot_size: 100,
        limit_up: 18_700_000,
        limit_down: 15_300_000,
        trading_status: 0,
    });
    v
}

fn manager() -> OrderManager {
    OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000)
}

fn order(cl_ord_id: u64, qty: i64) -> NewOrderSingle {
    order_market(cl_ord_id, qty, Market::Sse)
}

/// 指定市场构造申报（双市场路由/键隔离测试用）。
fn order_market(cl_ord_id: u64, qty: i64, market: Market) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: cl_ord_id,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: qty,
        price: Decimal::new(17000000, -4), // 1700.0000
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

fn cancel(market: Market, orig_cl_ord_id: u64) -> OrderCancel {
    OrderCancel {
        seq_num: orig_cl_ord_id,
        cl_ord_id: ClOrdID::new(orig_cl_ord_id),
        orig_cl_ord_id: ClOrdID::new(orig_cl_ord_id),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        side: Side::Buy,
        market,
    }
}

const PX: i64 = 17_000_000;

#[test]
fn accept_and_full_fill() {
    let mut om = manager();
    // 申报
    assert!(matches!(
        om.submit_order(&order(1, 1000)),
        SubmitOutcome::Accept
    ));
    assert_eq!(om.find_order(1, 1).unwrap().state, OrderState::New);
    // 冻结检查
    assert_eq!(om.ledger().cash().frozen, PX * 1000);

    // 交易所受理
    let c = om.on_exchange_confirm(1, 1, 0, 1000, 0, 100).unwrap();
    assert_eq!(c.exec_type, ExecType::OrderConfirm);
    assert_eq!(c.cl_ord_id, ClOrdID::new(1));
    assert_eq!(om.find_order(1, 1).unwrap().state, OrderState::Accepted);

    // 全量成交
    let t = om.on_exchange_trade(1, 1, 1000, PX, 200).unwrap();
    assert_eq!(t.cl_ord_id, ClOrdID::new(1));
    assert_eq!(t.exec_id.get(), 1, "ExecID 从 1 起");
    assert_eq!(t.ord_status, OrdStatus::Filled);
    assert_eq!(om.find_order(1, 1).unwrap().state, OrderState::Filled);

    // 资金/持仓闭环：实扣成交额，冻结归零，T+1 占用
    assert_eq!(om.ledger().cash().frozen, 0);
    assert_eq!(om.ledger().cash().available, 20_000_000_000 - PX * 1000);
    let p = om.ledger().position(600519);
    assert_eq!(p.total_qty, 1000);
    assert_eq!(p.today_bought, 1000);

    // 成交缓存
    assert_eq!(om.trades().len(), 1);
    assert_eq!(om.trades_of(1).count(), 1);
}

#[test]
fn partial_fill_then_cancel() {
    let mut om = manager();
    assert!(matches!(
        om.submit_order(&order(2, 1000)),
        SubmitOutcome::Accept
    ));
    om.on_exchange_confirm(1, 2, 0, 1000, 0, 1).unwrap();

    // 部分成交 400
    let t = om.on_exchange_trade(1, 2, 400, PX, 2).unwrap();
    assert_eq!(t.ord_status, OrdStatus::PartiallyFilled);
    assert_eq!(t.leaves_qty, 600);
    assert_eq!(
        om.find_order(1, 2).unwrap().state,
        OrderState::PartiallyFilled
    );

    // 撤单请求 → Forward
    let cxl = OrderCancel {
        seq_num: 10,
        cl_ord_id: ClOrdID::new(20),
        orig_cl_ord_id: ClOrdID::new(2),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
    };
    assert!(matches!(om.request_cancel(&cxl), CancelOutcome::Forward));
    assert_eq!(
        om.find_order(1, 2).unwrap().state,
        OrderState::CancelPending
    );

    // 撤单确认 → Cancelled，剩余 600 股的冻结释放
    let c = om.on_exchange_confirm(1, 2, 4, 600, 0, 3).unwrap();
    assert_eq!(c.exec_type, ExecType::CancelConfirm);
    assert_eq!(c.orig_cl_ord_id, Some(ClOrdID::new(2)));
    assert_eq!(om.find_order(1, 2).unwrap().state, OrderState::Cancelled);
    assert_eq!(om.ledger().cash().frozen, 0, "剩余冻结全释放");
    assert_eq!(om.ledger().cash().available, 20_000_000_000 - PX * 400);
    let p = om.ledger().position(600519);
    assert_eq!(p.total_qty, 400);
    assert_eq!(p.available_qty(), 0, "T+1");
}

#[test]
fn cancel_reject_restores_state() {
    let mut om = manager();
    assert!(matches!(
        om.submit_order(&order(3, 1000)),
        SubmitOutcome::Accept
    ));
    om.on_exchange_confirm(1, 3, 0, 1000, 0, 1).unwrap();
    assert_eq!(om.find_order(1, 3).unwrap().state, OrderState::Accepted);

    // 撤单在途
    let cxl = OrderCancel {
        seq_num: 11,
        cl_ord_id: ClOrdID::new(30),
        orig_cl_ord_id: ClOrdID::new(3),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
    };
    assert!(matches!(om.request_cancel(&cxl), CancelOutcome::Forward));

    // 交易所拒绝撤单 → 回退 Accepted
    let r = om.on_cancel_rejected(1, 3, 2001).unwrap();
    assert_eq!(r.cxl_rej_reason, 2001);
    assert_eq!(om.find_order(1, 3).unwrap().state, OrderState::Accepted);
}

#[test]
fn exchange_reject_releases_funds() {
    let mut om = manager();
    assert!(matches!(
        om.submit_order(&order(4, 1000)),
        SubmitOutcome::Accept
    ));
    assert_eq!(om.ledger().cash().frozen, PX * 1000);

    // 交易所拒绝（如价格超限）
    let c = om.on_exchange_confirm(1, 4, 8, 1000, 3001, 5).unwrap();
    assert_eq!(c.exec_type, ExecType::OrderReject);
    assert_eq!(c.ord_rej_reason, Some(3001));
    assert_eq!(om.find_order(1, 4).unwrap().state, OrderState::Rejected);
    assert_eq!(om.ledger().cash().frozen, 0, "全部冻结释放");
    assert_eq!(om.ledger().cash().available, 20_000_000_000);
}

#[test]
fn local_risk_reject() {
    let mut om = manager();
    // 超涨停价
    let bad = NewOrderSingle {
        price: Decimal::new(19000000, -4), // 1900 超涨停 1870
        ..order(5, 100)
    };
    match om.submit_order(&bad) {
        SubmitOutcome::LocalReject(c) => {
            assert_eq!(c.exec_type, ExecType::OrderReject);
            assert_eq!(c.ord_rej_reason, Some(0x0010), "InvalidPrice");
        }
        other => panic!("{other:?}"),
    }
    // 被拒订单入缓存（查询可见）且状态 Rejected
    assert_eq!(om.find_order(1, 5).unwrap().state, OrderState::Rejected);
    assert!(om.find_order(1, 5).unwrap().local_reject);
    // 无资金变动
    assert_eq!(om.ledger().cash().frozen, 0);
}

#[test]
fn duplicate_clordid_idempotent() {
    let mut om = manager();
    assert!(matches!(
        om.submit_order(&order(6, 1000)),
        SubmitOutcome::Accept
    ));

    // 非终态重复 → 静默丢弃（不二次申报）
    assert!(matches!(
        om.submit_order(&order(6, 1000)),
        SubmitOutcome::DuplicateInFlight
    ));
    assert_eq!(om.ledger().cash().frozen, PX * 1000, "只冻结一次");

    // 终态后重复 → 回放缓存终态回报
    om.on_exchange_confirm(1, 6, 0, 1000, 0, 1).unwrap();
    om.on_exchange_trade(1, 6, 1000, PX, 2).unwrap();
    match om.submit_order(&order(6, 1000)) {
        SubmitOutcome::DuplicateFinal(c) => {
            assert_eq!(c.cl_ord_id, ClOrdID::new(6));
            assert_eq!(c.ord_status, OrdStatus::Filled);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn sell_flow_with_t1() {
    let mut om = manager();
    // 先买入建仓
    assert!(matches!(
        om.submit_order(&order(7, 1000)),
        SubmitOutcome::Accept
    ));
    om.on_exchange_confirm(1, 7, 0, 1000, 0, 1).unwrap();
    om.on_exchange_trade(1, 7, 1000, PX, 2).unwrap();

    // T+1：当日买入不可卖 → 本地拒绝
    let sell = NewOrderSingle {
        side: Side::Sell,
        ..order(8, 1000)
    };
    match om.submit_order(&sell) {
        SubmitOutcome::LocalReject(c) => {
            assert_eq!(c.ord_rej_reason, Some(0x0003), "InsufficientPosition");
        }
        other => panic!("{other:?}"),
    }

    // 日切 → 可卖
    om.day_roll();
    assert!(matches!(om.submit_order(&sell), SubmitOutcome::Accept));
    om.on_exchange_confirm(1, 8, 0, 1000, 0, 10).unwrap();
    om.on_exchange_trade(1, 8, 1000, PX, 11).unwrap();

    // 卖出成交：持仓归零、资金增加
    let p = om.ledger().position(600519);
    assert_eq!(p.total_qty, 0);
    assert_eq!(
        om.ledger().cash().available,
        20_000_000_000,
        "1700 买 1700 卖，资金还原"
    );

    // 日切后缓存清空
    om.day_roll();
    assert!(om.find_order(1, 7).is_none());
    assert_eq!(om.trades().len(), 0);
}

/// 双市场：同 ClOrdID 在两个市场各自独立；账本统一（同一资金冻结两次）。
#[test]
fn dual_market_same_cl_ord_id_coexist_and_shared_cash() {
    let mut om = manager();
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Sse)),
        SubmitOutcome::Accept
    ));
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Szse)),
        SubmitOutcome::Accept
    ));
    assert_eq!(om.find_order(1, 42).unwrap().market, Market::Sse.raw());
    assert_eq!(om.find_order(2, 42).unwrap().market, Market::Szse.raw());

    // 账本统一：两笔 100×1700 冻结来自同一资金池
    let cash = om.ledger().cash();
    assert_eq!(cash.frozen, 2 * 100 * PX);
    assert_eq!(cash.available, 20_000_000_000 - 2 * 100 * PX);

    // 沪市全成不影响深市订单；撤单只命中深市
    assert!(om.on_exchange_trade(1, 42, 100, PX, 1).is_some());
    assert_eq!(om.find_order(1, 42).unwrap().state, OrderState::Filled);
    assert_eq!(om.find_order(2, 42).unwrap().state, OrderState::New);
    assert!(matches!(
        om.request_cancel(&cancel(Market::Szse, 42)),
        CancelOutcome::Forward
    ));
    assert_eq!(om.find_order(1, 42).unwrap().state, OrderState::Filled);
    assert_eq!(
        om.find_order(2, 42).unwrap().state,
        OrderState::CancelPending
    );
    assert!(matches!(
        om.request_cancel(&cancel(Market::Sse, 42)),
        CancelOutcome::Reject(_)
    ));

    // 同 ClOrdID 再申报：两市各自幂等且互不干扰（终态回放 vs 在途去重）
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Sse)),
        SubmitOutcome::DuplicateFinal(_)
    ));
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Szse)),
        SubmitOutcome::DuplicateInFlight
    ));

    assert_eq!(
        om.on_exchange_confirm(2, 42, 4, 0, 0, 2).unwrap().exec_type,
        ExecType::from_raw(4)
    );
    assert_eq!(om.find_order(2, 42).unwrap().state, OrderState::Cancelled);
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Szse)),
        SubmitOutcome::DuplicateFinal(_)
    ));

    // 深市撤单释放冻结归零；沪市成交已结算（买入花费转为持仓）
    let cash = om.ledger().cash();
    assert_eq!(cash.available, 20_000_000_000 - 100 * PX);
    assert_eq!(cash.frozen, 0);
}

/// 市场门控：未启用网关的市场，申报 fail-closed 本地拒绝（0x0013），账本零改动；
/// 两个市场用同一个 ClOrdID 互不干扰，已启用市场不受影响。
#[test]
fn market_gate_rejects_order_for_disabled_market() {
    let mut om = manager();
    om.with_markets([true, false]);
    let cash_before = *om.ledger().cash();

    let out = om.submit_order(&order_market(42, 100, Market::Szse));
    assert!(
        matches!(out, SubmitOutcome::LocalReject(ref c) if c.ord_rej_reason == Some(0x0013)),
        "未启用市场的申报应以 0x0013 本地拒绝"
    );
    assert_eq!(*om.ledger().cash(), cash_before, "拒绝路径账本零改动");
    let rec = om.find_order(2, 42).unwrap();
    assert_eq!(rec.state, OrderState::Rejected);
    assert!(rec.local_reject);

    // 重发同一笔：门控先于去重，仍然拒绝；同一键只保留一条记录
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Szse)),
        SubmitOutcome::LocalReject(ref c) if c.ord_rej_reason == Some(0x0013)
    ));
    assert_eq!(om.orders().count(), 1, "同一键只保留一条记录");

    // 同一 ClOrdID 的沪市申报照常受理——门控只看市场
    assert!(matches!(
        om.submit_order(&order_market(42, 100, Market::Sse)),
        SubmitOutcome::Accept
    ));
    assert_eq!(om.find_order(1, 42).unwrap().state, OrderState::New);
}
