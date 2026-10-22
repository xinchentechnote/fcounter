//! M2 闭环集成：SZSE GW 会话客户端 ↔ 交易所 mock（真实 TCP 回环）。
//!
//! 验收路径：登录 → 委托（受理/成交/拒绝）→ 撤单拒绝，全链经 fin-proto
//! szse-binary 编解码 + 帧层 + 会话层 + FB-SDK 映射层。

use counter_gw_mock::szse::{spawn, CancelAction, NosAction, Script};
use counter_gw_szse::mapping;
use counter_gw_szse::session::{GwState, Normalized, SzseGwSession};
use counter_gw_szse::SessionCfg;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use flexbin::Decimal;
use std::time::Duration;

fn nos(seq: u64, cl_ord_id: u64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: seq,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: 100,
        price: Decimal::new(12345, -3),  // 12.345
        security_id: SecurityID::new(1), // 000001
        account_id: AccountID::new(0),
        market: Market::Szse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

#[test]
fn szse_closed_loop_logon_order_trade_cancel() {
    let script = Script {
        nos: vec![
            NosAction::Fill {
                px: 123_500,
                ts: 20_260_930_093_000_100,
            },
            NosAction::Reject {
                reason: 3001,
                ts: 20_260_930_093_000_200,
            },
        ],
        cancel: vec![CancelAction::Reject { reason: 2001 }],
    };
    let mock = spawn(script).expect("mock 启动");
    let cfg = SessionCfg::default();
    let mut gw = SzseGwSession::connect(mock.addr(), cfg.clone()).expect("连接+登录");
    assert_eq!(gw.state(), GwState::Ready);

    // ---- 1. 委托 A：受理 + 全量成交 ----
    gw.send_nos(&nos(1, 101)).unwrap();
    let mut fb_seq = 0u64;
    let mut got_confirm = None;
    let mut got_trade = None;
    while got_confirm.is_none() || got_trade.is_none() {
        fb_seq += 1;
        let n = gw
            .recv_normalized(Duration::from_secs(2))
            .unwrap()
            .expect("应有回报");
        match n {
            Normalized::Confirm(c) => got_confirm = Some(mapping::confirm_from_szse(&c, fb_seq)),
            Normalized::Report(r) => got_trade = Some(mapping::report_from_szse(&r, fb_seq, &cfg)),
            other => panic!("意外帧：{other:?}"),
        }
    }
    let c = got_confirm.unwrap();
    assert_eq!(c.seq_num, 1);
    assert_eq!(c.cl_ord_id.get(), 101);
    assert_eq!(c.security_id.get(), 1);
    assert_eq!(c.exec_type, ExecType::OrderConfirm);
    assert_eq!(c.ord_status, OrdStatus::New);
    assert_eq!(c.order_qty, 100);
    assert_eq!(c.leaves_qty, 100);

    let t = got_trade.unwrap();
    assert_eq!(t.seq_num, 2);
    assert_eq!(t.cl_ord_id.get(), 101);
    assert_eq!(t.last_qty, 100);
    assert_eq!(t.cum_qty, 100);
    assert_eq!(t.leaves_qty, 0);
    assert_eq!(t.last_px.to_string(), "12.35");
    assert_eq!(t.ord_status, OrdStatus::Filled);
    assert_eq!(gw.last_report_index, 2, "回报游标连续推进");

    // ---- 2. 委托 B：直接拒绝（ExecType=8） ----
    gw.send_nos(&nos(2, 102)).unwrap();
    fb_seq += 1;
    let n = gw
        .recv_normalized(Duration::from_secs(2))
        .unwrap()
        .expect("拒绝");
    match n {
        Normalized::Confirm(c) => {
            let c = mapping::confirm_from_szse(&c, fb_seq);
            assert_eq!(c.cl_ord_id.get(), 102);
            assert_eq!(c.exec_type, ExecType::OrderReject);
            assert_eq!(c.ord_rej_reason, Some(3001));
            assert_eq!(c.ord_status, OrdStatus::Rejected);
        }
        other => panic!("意外帧：{other:?}"),
    }

    // ---- 3. 撤单被拒 ----
    let oc = fcp_proto::business::order_cancel::OrderCancel {
        seq_num: 10,
        cl_ord_id: ClOrdID::new(109),
        orig_cl_ord_id: ClOrdID::new(101),
        security_id: SecurityID::new(1),
        account_id: AccountID::new(0),
        market: Market::Szse,
        side: Side::Buy,
    };
    gw.send_cancel(&oc).unwrap();
    fb_seq += 1;
    let n = gw
        .recv_normalized(Duration::from_secs(2))
        .unwrap()
        .expect("撤单拒绝");
    match n {
        Normalized::CancelReject(c) => {
            let fc = mapping::cancel_reject_from_szse(&c, fb_seq);
            assert_eq!(fc.cl_ord_id.get(), 109);
            assert_eq!(fc.orig_cl_ord_id.get(), 101);
            assert_eq!(fc.cxl_rej_reason, 2001);
            assert_eq!(fc.market, Market::Szse);
        }
        other => panic!("意外帧：{other:?}"),
    }
    assert!(
        gw.last_report_index >= 3,
        "游标累计：{}",
        gw.last_report_index
    );

    // ---- 4. 心跳无应答 ----
    gw.send_heartbeat().unwrap();
    assert!(gw
        .recv_normalized(Duration::from_millis(300))
        .unwrap()
        .is_none());

    mock.stop();
}
