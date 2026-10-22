//! M3 验收集成测试：SDK ↔ 柜台桥 ↔ GW(SSE) ↔ Mock 全链路。
//!
//! 路径：SDK connect → Logon/LogonRsp → send order → bridge 转发到 GW → mock fill
//!       → GW read Confirm/Report → bridge 下发 → SDK on_order_confirm + on_trade。

use counter_gw_mock::sse::{spawn as spawn_sse_mock, NosAction, Script as SseScript};
use counter_gw_sse::mapping;
use counter_gw_sse::session::{GwState, Normalized, SseGwSession};
use counter_gw_sse::SessionCfg as SseCfg;
use counter_ingress::{AccountEntry, IngressCfg, IngressHandler, IngressServer, Report};
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use flexbin::Decimal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ---------------------------------------------------------------- SDK 回调

struct TestSpi {
    connected: Arc<AtomicBool>,
    confirmed: Arc<AtomicBool>,
    traded: Arc<AtomicBool>,
}

impl Default for TestSpi {
    fn default() -> Self {
        TestSpi {
            connected: Arc::new(AtomicBool::new(false)),
            confirmed: Arc::new(AtomicBool::new(false)),
            traded: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl TraderSpi for TestSpi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, _r: &str) {}
    fn on_order_confirm(&mut self, _c: &fcp_proto::business::order_confirm::OrderConfirm) {
        self.confirmed.store(true, Ordering::SeqCst);
    }
    fn on_trade(&mut self, _t: &fcp_proto::business::trade::Trade) {
        self.traded.store(true, Ordering::SeqCst);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
}

// ---------------------------------------------------------------- 柜台桥

#[derive(Clone)]
struct Bridge {
    gw: Arc<Mutex<SseGwSession>>,
    sse_cfg: SseCfg,
    ingress: Arc<IngressServer>,
}

impl IngressHandler for Bridge {
    fn on_order(&mut self, order: NewOrderSingle) {
        let gw = Arc::clone(&self.gw);
        let cfg = self.sse_cfg.clone();
        let ingress = Arc::clone(&self.ingress);
        // 在调用线程同步处理（M3 简化；M4 起 Core 线程异步）
        let mut g = gw.lock().unwrap();
        let _ = g.send_nos(&order);
        // 读回报（Confirm + Report）
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut fb_seq = 0u64;
        while std::time::Instant::now() < deadline {
            fb_seq += 1;
            if let Ok(Some(n)) = g.recv_normalized(Duration::from_millis(500), fb_seq) {
                match n {
                    Normalized::Confirm(c) => {
                        let fc = mapping::confirm_from_sse(&c, fb_seq, &cfg);
                        let _ = ingress.broadcast(Report::Confirm(fc));
                    }
                    Normalized::Report(r) => {
                        let ft = mapping::report_from_sse(&r, fb_seq, &cfg);
                        let _ = ingress.broadcast(Report::Trade(ft));
                        break; // 成交到达，本单完成
                    }
                    _ => {}
                }
            }
        }
    }

    fn on_cancel(&mut self, _c: fcp_proto::business::order_cancel::OrderCancel) {
        // M3 简化
    }
}

// ---------------------------------------------------------------- 测试

#[test]
fn full_loop_sdk_counter_gw_mock() {
    // 1. 启动 SSE mock
    let script = SseScript {
        nos: vec![NosAction::Fill {
            px: 17005500,
            trade_date: 20260930,
        }],
        ..Default::default()
    };
    let mock = spawn_sse_mock(script).expect("mock 启动");

    // 2. 启动 GW 连接 mock
    let sse_cfg = SseCfg::default();
    let gw = SseGwSession::connect(mock.addr(), sse_cfg.clone(), 20260930).expect("GW→mock");
    assert_eq!(gw.state(), GwState::Ready);
    let gw = Arc::new(Mutex::new(gw));

    // 3. 启动 Ingress
    let ingress_server = IngressServer::bind(IngressCfg {
        bind_addr: "127.0.0.1:0".to_string(),
        accounts: vec![AccountEntry {
            account_id: 1,
            market: Market::Sse,
            account_code: "A123456789".to_string(),
        }],
        ..Default::default()
    })
    .expect("ingress bind");
    let ingress = std::sync::Arc::new(ingress_server);
    let addr = ingress.local_addr().unwrap();

    let bridge = Bridge {
        gw: Arc::clone(&gw),
        sse_cfg,
        ingress: Arc::clone(&ingress),
    };

    let _ingress_hdl = std::thread::Builder::new()
        .name("ingress".to_string())
        .spawn(move || {
            let _ = ingress.run(bridge);
        })
        .unwrap();

    // 4. 启动 SDK
    let spi = TestSpi::default();
    let connected = Arc::clone(&spi.connected);
    let confirmed = Arc::clone(&spi.confirmed);
    let traded = Arc::clone(&spi.traded);

    let mut api = FbTraderApi::create();
    api.register_spi(spi);
    api.init(&addr).expect("SDK init");

    // 等 SDK 连接
    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !connected.load(Ordering::SeqCst) {
        if std::time::Instant::now() > dl {
            panic!("SDK 连接超时");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 5. 发单
    let order = NewOrderSingle {
        seq_num: 1,
        cl_ord_id: ClOrdID::new(42),
        order_qty: 10000,
        price: Decimal::new(170055, -2), // 1700.55
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    };
    api.req_order_insert(order).expect("下单");

    // 6. 等回报（确认 + 成交）
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    while !(confirmed.load(Ordering::SeqCst) && traded.load(Ordering::SeqCst)) {
        if std::time::Instant::now() > dl {
            panic!(
                "回报超时：confirmed={} traded={}",
                confirmed.load(Ordering::SeqCst),
                traded.load(Ordering::SeqCst)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 7. 通过——SDK 收到了确认与成交回调

    api.join();
    mock.stop();
}
