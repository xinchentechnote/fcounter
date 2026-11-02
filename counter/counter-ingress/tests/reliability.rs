//! M5 验收：可靠性——断线重连续传（ReplayStore）+ 会话中 ReportSync 补发 +
//! mock 交易所回报跳跃注入 → GW 检测。

use counter_ingress::Report;
use counter_ingress::{AccountEntry, IngressCfg, IngressHandler, IngressServer};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::types::*;
use fcp_proto::{decode, Incoming, SessionMsg};
use flexbin::frame::Frame;
use flexbin::limit::Limits;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

fn confirm(seq_placeholder: u64, cl_ord_id: u64) -> OrderConfirm {
    OrderConfirm {
        seq_num: seq_placeholder,
        transact_time: flexbin::Timestamp(0),
        cl_ord_id: ClOrdID::new(cl_ord_id),
        orig_cl_ord_id: None,
        order_qty: 100,
        leaves_qty: 100,
        ord_rej_reason: None,
        exec_type: ExecType::OrderConfirm,
        ord_status: OrdStatus::New,
        security_id: SecurityID::new(600519),
        market: Market::Sse,
        side: Side::Buy,
    }
}

fn server() -> (IngressServer, String) {
    let ingress = IngressServer::bind_with_replay(
        IngressCfg {
            bind_addr: "127.0.0.1:0".into(),
            accounts: vec![AccountEntry {
                account_id: 1,
                market: Market::Sse,
                account_code: "A".into(),
            }],
            ..Default::default()
        },
        64,
    )
    .unwrap();
    let addr = ingress.local_addr().unwrap();
    (ingress, addr)
}

fn recv_frames(stream: &mut TcpStream, timeout_ms: u64, expect: usize) -> Vec<u64> {
    // 收帧并返回各帧的柜台回报 SeqNum（从 FastPath body 无法直接读 seq——
    // 这里用帧长度区分：不同 cl_ord_id 的帧长度相同；改为解析 body 的 seq_num offset 0..8）
    let dl = std::time::Instant::now() + Duration::from_millis(timeout_ms);
    let mut rbuf = Vec::new();
    let mut seqs = Vec::new();
    let lim = Limits::default();
    while std::time::Instant::now() < dl {
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .ok();
        let mut tmp = [0u8; 4096];
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            Err(_) => {}
        }
        while let Ok(Some(total)) = flexbin::frame::frame_len(&rbuf) {
            if rbuf.len() < total {
                break;
            }
            let raw: Vec<u8> = rbuf.drain(..total).collect();
            // 只解析业务帧（FastPath）：body offset 8 的 u64 = seq_num
            if let Ok(frame) = Frame::decode(&raw, &lim) {
                if frame.header.flags.fastpath() && frame.body.len() >= 16 {
                    let seq = u64::from_le_bytes(frame.body[8..16].try_into().unwrap());
                    seqs.push(seq);
                }
            }
        }
        if seqs.len() >= expect {
            break; // 收满期望数量
        }
    }
    seqs
}

#[derive(Debug, PartialEq, Eq)]
struct SessionEvidence {
    kind: &'static str,
    status: u16,
    is_last: Option<bool>,
    from: Option<u64>,
    to: Option<u64>,
}

fn recv_session_evidence(
    stream: &mut TcpStream,
    timeout_ms: u64,
    expect: usize,
) -> Vec<SessionEvidence> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
    let mut rbuf = Vec::new();
    let mut got = Vec::new();
    let lim = Limits::default();
    while std::time::Instant::now() < deadline && got.len() < expect {
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .ok();
        let mut tmp = [0u8; 4096];
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            Err(_) => {}
        }
        while let Ok(Some(total)) = flexbin::frame::frame_len(&rbuf) {
            if rbuf.len() < total {
                break;
            }
            let raw: Vec<u8> = rbuf.drain(..total).collect();
            let Ok(frame) = Frame::decode(&raw, &lim) else {
                continue;
            };
            let Ok(Incoming::Session(msg)) = decode(&frame, &lim) else {
                continue;
            };
            let evidence = match msg {
                SessionMsg::ReportSyncRsp(r) => Some(SessionEvidence {
                    kind: "sync",
                    status: r.session_status.0,
                    is_last: None,
                    from: r.from_seq_num,
                    to: r.to_seq_num,
                }),
                SessionMsg::QueryAccountRsp(r) => Some(SessionEvidence {
                    kind: "account",
                    status: r.session_status,
                    is_last: Some(r.is_last),
                    from: None,
                    to: None,
                }),
                SessionMsg::QueryPositionRsp(r) => Some(SessionEvidence {
                    kind: "position",
                    status: r.session_status,
                    is_last: Some(r.is_last),
                    from: None,
                    to: None,
                }),
                SessionMsg::QueryOrderRsp(r) => Some(SessionEvidence {
                    kind: "order",
                    status: r.session_status,
                    is_last: Some(r.is_last),
                    from: None,
                    to: None,
                }),
                SessionMsg::QueryTradeRsp(r) => Some(SessionEvidence {
                    kind: "trade",
                    status: r.session_status,
                    is_last: Some(r.is_last),
                    from: None,
                    to: None,
                }),
                _ => None,
            };
            if let Some(evidence) = evidence {
                got.push(evidence);
            }
        }
    }
    got
}

/// T2：断线重连续传——连接 1 收 seq1 后断开；连接 2 Logon LastReportSeq=1 → 补发 seq2/3。
#[test]
fn reconnect_resume_from_last_report_seq() {
    let ingress = Arc::new(server().0);
    let addr = ingress.local_addr().unwrap();
    let h = std::thread::spawn({
        let i = Arc::clone(&ingress);
        move || i.run(NoopHandler)
    });

    // 连接 1：Logon(LastReportSeq=0)
    let mut s1 = TcpStream::connect(&addr).unwrap();
    send_logon(&mut s1, 0);
    std::thread::sleep(Duration::from_millis(100));

    // 广播 3 条（seq 1/2/3）——无连接注册时也入缓存；此时连接 1 已注册
    ingress.broadcast(Report::Confirm(confirm(0, 1)));
    ingress.broadcast(Report::Confirm(confirm(0, 2)));
    ingress.broadcast(Report::Confirm(confirm(0, 3)));

    let got = recv_frames(&mut s1, 500, 3);
    assert_eq!(got, vec![1, 2, 3], "连接 1 全量收到");

    // 模拟连接 1 只处理到 seq1 就断开
    drop(s1);
    std::thread::sleep(Duration::from_millis(100));

    // 连接 2：Logon(LastReportSeq=1) → 续传 seq2/3
    let mut s2 = TcpStream::connect(&addr).unwrap();
    send_logon(&mut s2, 1);
    let got = recv_frames(&mut s2, 800, 2);
    assert_eq!(got, vec![2, 3], "重连续传 seq2/3");

    drop(s2); // 同步 accept 模型：连接断开使 serve_connection 退出
    ingress.stop();
    let _ = h.join();
}

/// T3：会话中 ReportSync——SDK 检测缺口后从指定序号补发。
#[test]
fn report_sync_gap_fill() {
    let ingress = Arc::new(server().0);
    let addr = ingress.local_addr().unwrap();
    let h = std::thread::spawn({
        let i = Arc::clone(&ingress);
        move || i.run(NoopHandler)
    });

    let mut s = TcpStream::connect(&addr).unwrap();
    send_logon(&mut s, 0);
    std::thread::sleep(Duration::from_millis(100));

    ingress.broadcast(Report::Confirm(confirm(0, 1)));
    ingress.broadcast(Report::Confirm(confirm(0, 2)));
    ingress.broadcast(Report::Confirm(confirm(0, 3)));

    let got = recv_frames(&mut s, 500, 3);
    assert_eq!(got, vec![1, 2, 3]);

    // 模拟 SDK 本地只应用到 seq1（丢了 2/3）→ 发 ReportSync(from=2)
    let sync = fcp_proto::session::report_sync::ReportSync { from_seq_num: 2 };
    let mut out = Vec::new();
    fcp_proto::encode_tlv_frame(0x004A, &sync, &mut out, false);
    s.write_all(&out).unwrap();

    let got = recv_frames(&mut s, 800, 2);
    assert_eq!(got, vec![2, 3], "ReportSync 补发 seq2/3");

    // 断开连接使 serve_connection 退出（同步 accept 模型：stop 后需连接断开）
    drop(s);
    ingress.stop();
    let _ = h.join();
}

#[test]
fn report_sync_retention_insufficient_returns_status_5() {
    let ingress = Arc::new(
        IngressServer::bind_with_replay(
            IngressCfg {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
            4,
        )
        .unwrap(),
    );
    let addr = ingress.local_addr().unwrap();
    let h = std::thread::spawn({
        let i = Arc::clone(&ingress);
        move || i.run(NoopHandler)
    });

    for cl_ord_id in 1..=6 {
        ingress.broadcast(Report::Confirm(confirm(0, cl_ord_id)));
    }
    let mut stream = TcpStream::connect(&addr).unwrap();
    send_logon(&mut stream, 0);
    std::thread::sleep(Duration::from_millis(50));

    let sync = fcp_proto::session::report_sync::ReportSync { from_seq_num: 1 };
    let mut out = Vec::new();
    fcp_proto::encode_tlv_frame(0x004A, &sync, &mut out, false);
    stream.write_all(&out).unwrap();

    let got = recv_session_evidence(&mut stream, 800, 1);
    assert_eq!(
        got,
        vec![SessionEvidence {
            kind: "sync",
            status: 5,
            is_last: None,
            from: Some(3),
            to: Some(6),
        }]
    );

    drop(stream);
    ingress.stop();
    let _ = h.join();
}

#[test]
fn connection_receives_live_reports_only_after_logon() {
    let ingress = Arc::new(server().0);
    let addr = ingress.local_addr().unwrap();
    let h = std::thread::spawn({
        let i = Arc::clone(&ingress);
        move || i.run(NoopHandler)
    });

    let mut stream = TcpStream::connect(&addr).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    ingress.broadcast(Report::Confirm(confirm(0, 1)));
    assert!(
        recv_frames(&mut stream, 150, 1).is_empty(),
        "未登录连接不得收到实时业务回报"
    );

    send_logon(&mut stream, 0);
    std::thread::sleep(Duration::from_millis(50));
    ingress.broadcast(Report::Confirm(confirm(0, 2)));
    assert_eq!(recv_frames(&mut stream, 500, 1), vec![2]);

    drop(stream);
    ingress.stop();
    let _ = h.join();
}

#[test]
fn empty_queries_return_terminal_response() {
    let ingress = Arc::new(server().0);
    let addr = ingress.local_addr().unwrap();
    let h = std::thread::spawn({
        let i = Arc::clone(&ingress);
        move || i.run(NoopHandler)
    });
    let mut stream = TcpStream::connect(&addr).unwrap();
    send_logon(&mut stream, 0);

    let mut out = Vec::new();
    fcp_proto::encode_tlv_frame(
        0x0050,
        &fcp_proto::session::query_account::QueryAccount { account_id: 1 },
        &mut out,
        false,
    );
    fcp_proto::encode_tlv_frame(
        0x0052,
        &fcp_proto::session::query_position::QueryPosition {
            account_id: 1,
            security_id: 999999,
        },
        &mut out,
        false,
    );
    fcp_proto::encode_tlv_frame(
        0x0054,
        &fcp_proto::session::query_order::QueryOrder { cl_ord_id: 999 },
        &mut out,
        false,
    );
    fcp_proto::encode_tlv_frame(
        0x0056,
        &fcp_proto::session::query_trade::QueryTrade {
            cl_ord_id: 999,
            exec_id: 999,
        },
        &mut out,
        false,
    );
    stream.write_all(&out).unwrap();

    let got = recv_session_evidence(&mut stream, 800, 4);
    assert_eq!(got.len(), 4);
    assert_eq!(
        got.iter().map(|e| e.kind).collect::<Vec<_>>(),
        vec!["account", "position", "order", "trade"]
    );
    assert!(got.iter().all(|e| e.status == 1 && e.is_last == Some(true)));

    drop(stream);
    ingress.stop();
    let _ = h.join();
}

/// T4：mock 交易所回报跳跃 → GW 检测。
#[test]
fn mock_index_gap_detected_by_gw() {
    use counter_gw_mock::sse::{spawn, NosAction, Script};
    let script = Script {
        nos: vec![NosAction::Accept, NosAction::Accept],
        index_gap_count: 1, // 第 2 条回报制造 index 跳跃
        ..Default::default()
    };
    let mock = spawn(script).unwrap();
    let mut gw = counter_gw_sse::session::SseGwSession::connect(
        mock.addr(),
        counter_gw_sse::SessionCfg::default(),
        20261006,
    )
    .unwrap();
    assert_eq!(gw.gaps_detected, 0);

    let order = NewOrderSingle {
        seq_num: 1,
        cl_ord_id: ClOrdID::new(1),
        order_qty: 100,
        price: flexbin::Decimal::new(17000000, -4),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    };
    gw.send_nos(&order).unwrap();
    assert!(gw.recv_frame(Duration::from_secs(2)).unwrap().is_some());
    assert_eq!(gw.last_report_index, 1);

    gw.send_nos(&order).unwrap(); // 第二单 → index 跳跃（2 → 4）
    assert!(gw.recv_frame(Duration::from_secs(2)).unwrap().is_some());
    assert_eq!(gw.gaps_detected, 1, "GW 应检测到交易所回报缺号");
    assert!(gw.last_report_index >= 3);

    mock.stop();
}

// ---------------------------------------------------------------- 辅助

#[derive(Clone)]
struct NoopHandler;

impl IngressHandler for NoopHandler {
    fn on_order(&mut self, _o: NewOrderSingle) {}
    fn on_cancel(&mut self, _c: fcp_proto::business::order_cancel::OrderCancel) {}
}

fn send_logon(stream: &mut TcpStream, last_report_seq: u64) {
    let logon = fcp_proto::session::logon::Logon {
        client_id: "test",
        token: None,
        heart_bt_int: Some(1),
        client_version: None,
        last_report_seq,
    };
    let mut out = Vec::new();
    fcp_proto::encode_tlv_frame(0x0046, &logon, &mut out, false);
    stream.write_all(&out).unwrap();
}
