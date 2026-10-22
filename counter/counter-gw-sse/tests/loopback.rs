//! M2 闭环集成：GW 会话客户端 ↔ 交易所 mock（真实 TCP 回环）。
//!
//! 验收路径（counter-design §9 M2）：登录 → 委托（受理/成交/拒绝）→ 撤单拒绝，
//! 全链经 fin-proto 编解码 + 帧层 + 会话层 + FB-SDK 映射层。

use counter_gw_mock::sse::{spawn, CancelAction, EchoCfg, NosAction, Script};
use counter_gw_sse::mapping;
use counter_gw_sse::session::{GwState, Normalized, SseGwSession};
use counter_gw_sse::SessionCfg;
use fcp_proto::business::cancel_reject::CancelReject;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::types::*;
use flexbin::Decimal;
use std::time::Duration;

fn nos(seq: u64, cl_ord_id: u64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: seq,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: 10000,
        price: Decimal::new(170055, -2), // 1700.55
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

#[test]
fn sse_closed_loop_logon_order_trade_cancel() {
    let script = Script {
        nos: vec![
            NosAction::Fill {
                px: 17005500,
                trade_date: 20260929,
            }, // 全量成交
            NosAction::Accept, // 仅受理
            NosAction::Reject {
                reason: 3001,
                trade_date: 20260929,
            }, // 直接拒绝
        ],
        cancel: vec![CancelAction::Reject { reason: 2001 }],
        cfg: EchoCfg::default(),
        index_gap_count: 0,
    };
    let mock = spawn(script).expect("mock 启动");
    let cfg = SessionCfg::default();
    let mut gw = SseGwSession::connect(mock.addr(), cfg.clone(), 20260929).expect("连接+登录");
    assert_eq!(gw.state(), GwState::Ready);
    assert_eq!(gw.last_report_index, 0);

    // ---- 1. 委托 A：受理 + 全量成交 ----
    gw.send_nos(&nos(1, 100000001)).unwrap();
    let mut fb_seq = 0u64;
    let mut got_confirm = None;
    let mut got_trade = None;
    while got_confirm.is_none() || got_trade.is_none() {
        fb_seq += 1;
        let n = gw
            .recv_normalized(Duration::from_secs(2), fb_seq)
            .unwrap()
            .expect("应有回报");
        match n {
            Normalized::Confirm(c) => {
                got_confirm = Some(mapping::confirm_from_sse(&c, fb_seq, &cfg))
            }
            Normalized::Report(r) => got_trade = Some(mapping::report_from_sse(&r, fb_seq, &cfg)),
            other => panic!("意外帧：{other:?}"),
        }
    }
    let c = got_confirm.unwrap();
    assert_eq!(c.seq_num, 1);
    assert_eq!(c.cl_ord_id.get(), 100000001);
    assert_eq!(c.security_id.get(), 600519);
    assert_eq!(c.exec_type, ExecType::OrderConfirm);
    assert_eq!(c.ord_status, OrdStatus::New);
    assert_eq!(c.order_qty, 10000);
    assert_eq!(c.leaves_qty, 10000);
    assert_eq!(c.ord_rej_reason, None);

    let t = got_trade.unwrap();
    assert_eq!(t.seq_num, 2);
    assert_eq!(t.cl_ord_id.get(), 100000001);
    assert_eq!(t.last_qty, 10000);
    assert_eq!(t.cum_qty, 10000);
    assert_eq!(t.leaves_qty, 0);
    assert_eq!(t.last_px.to_string(), "1700.55");
    assert_eq!(t.ord_status, OrdStatus::Filled);
    assert_eq!(gw.last_report_index, 2, "回报游标连续推进");

    // ---- 2. 委托 B：仅受理（无后续回报） ----
    gw.send_nos(&nos(2, 100000002)).unwrap();
    fb_seq += 1;
    let n = gw
        .recv_normalized(Duration::from_secs(2), fb_seq)
        .unwrap()
        .expect("受理确认");
    match n {
        Normalized::Confirm(c) => {
            let c = mapping::confirm_from_sse(&c, fb_seq, &cfg);
            assert_eq!(c.cl_ord_id.get(), 100000002);
            assert_eq!(c.exec_type, ExecType::OrderConfirm);
        }
        other => panic!("意外帧：{other:?}"),
    }
    assert!(
        gw.recv_normalized(Duration::from_millis(300), fb_seq)
            .unwrap()
            .is_none(),
        "无成交"
    );

    // ---- 3. 委托 C：直接拒绝（OrderReject → ExecType=8） ----
    gw.send_nos(&nos(3, 100000003)).unwrap();
    fb_seq += 1;
    let n = gw
        .recv_normalized(Duration::from_secs(2), fb_seq)
        .unwrap()
        .expect("拒绝");
    match n {
        Normalized::OrderReject(r) => {
            let c = mapping::order_reject_from_sse(&r, fb_seq, &cfg);
            assert_eq!(c.cl_ord_id.get(), 100000003);
            assert_eq!(c.exec_type, ExecType::OrderReject);
            assert_eq!(c.ord_rej_reason, Some(3001));
            assert_eq!(c.ord_status, OrdStatus::Rejected);
        }
        other => panic!("意外帧：{other:?}"),
    }

    // ---- 4. 撤单被拒 ----
    let oc = OrderCancel {
        seq_num: 10,
        cl_ord_id: ClOrdID::new(100000009),
        orig_cl_ord_id: ClOrdID::new(100000002),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
    };
    gw.send_cancel(&oc).unwrap();
    fb_seq += 1;
    let n = gw
        .recv_normalized(Duration::from_secs(2), fb_seq)
        .unwrap()
        .expect("撤单拒绝");
    match n {
        Normalized::CancelReject(c) => {
            let fc: CancelReject = mapping::cancel_reject_from_sse(&c, fb_seq);
            assert_eq!(fc.cl_ord_id.get(), 100000009);
            assert_eq!(fc.orig_cl_ord_id.get(), 100000002);
            assert_eq!(fc.cxl_rej_reason, 2001);
            assert_eq!(fc.market, Market::Sse);
        }
        other => panic!("意外帧：{other:?}"),
    }
    assert_eq!(
        gw.last_report_index, 4,
        "回报游标：受理×2+成交+撤单拒（OrderReject 不占号）"
    );

    // ---- 5. 心跳 ----
    gw.send_heartbeat().unwrap();
    assert!(
        gw.recv_normalized(Duration::from_millis(300), fb_seq)
            .unwrap()
            .is_none(),
        "心跳无应答"
    );

    mock.stop();
}
