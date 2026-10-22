//! M3b 验收：C ABI 全链路——从 extern "C" 入口走完整 SDK→柜台→GW→Mock 路径。
//!
//! 本测试在 Rust 侧模拟 C 调用者（直接调用 #[no_mangle] extern "C" 函数），
//! 验证：句柄创建 → init → POD 委托 → FFI 回调表接收回报 → join。

use fbsdk_ffi::pod::*;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

// ---- C 回调（模拟 C++ 策略代码）----
static CONNECTED: AtomicBool = AtomicBool::new(false);
static CONFIRM_COUNT: AtomicU32 = AtomicU32::new(0);
static TRADE_COUNT: AtomicU32 = AtomicU32::new(0);
static LAST_TRADE_QTY: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static LAST_EXEC_TYPE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

extern "C" fn on_connected(_ud: *mut std::ffi::c_void) {
    CONNECTED.store(true, Ordering::SeqCst);
}

extern "C" fn on_disconnected(_ud: *mut std::ffi::c_void, _reason: *const std::os::raw::c_char) {}

extern "C" fn on_confirm(_ud: *mut std::ffi::c_void, confirm: *const fb_confirm_t) {
    let c = unsafe { &*confirm };
    LAST_EXEC_TYPE.store(c.exec_type, Ordering::SeqCst);
    CONFIRM_COUNT.fetch_add(1, Ordering::SeqCst);
}

extern "C" fn on_trade(_ud: *mut std::ffi::c_void, trade: *const fb_trade_t) {
    let t = unsafe { &*trade };
    LAST_TRADE_QTY.store(t.last_qty, Ordering::SeqCst);
    TRADE_COUNT.fetch_add(1, Ordering::SeqCst);
}

extern "C" fn on_cancel_reject(_ud: *mut std::ffi::c_void, _reject: *const fb_cancel_reject_t) {}

#[test]
fn ffi_full_loop() {
    // 1. mock 交易所
    let script = counter_gw_mock::sse::Script {
        nos: vec![counter_gw_mock::sse::NosAction::Fill {
            px: 17005500,
            trade_date: 20261005,
        }],
        ..Default::default()
    };
    let mock = counter_gw_mock::sse::spawn(script).unwrap();

    // 2. GW + Ingress（与 full_loop.rs 同构的桥接）
    let gw = counter_gw_sse::session::SseGwSession::connect(
        mock.addr(),
        counter_gw_sse::SessionCfg::default(),
        20261005,
    )
    .unwrap();
    let gw = Arc::new(std::sync::Mutex::new(gw));

    let ingress_server = counter_ingress::IngressServer::bind(counter_ingress::IngressCfg {
        bind_addr: "127.0.0.1:0".into(),
        accounts: vec![counter_ingress::AccountEntry {
            account_id: 1,
            market: fcp_proto::types::Market::Sse,
            account_code: "A123456789".into(),
        }],
        ..Default::default()
    })
    .unwrap();
    let ingress = Arc::new(ingress_server);
    let addr = ingress.local_addr().unwrap();

    #[derive(Clone)]
    struct Bridge {
        gw: Arc<std::sync::Mutex<counter_gw_sse::session::SseGwSession>>,
        cfg: counter_gw_sse::SessionCfg,
        ingress: Arc<counter_ingress::IngressServer>,
    }
    impl counter_ingress::IngressHandler for Bridge {
        fn on_order(&mut self, order: fcp_proto::business::new_order_single::NewOrderSingle) {
            let mut g = self.gw.lock().unwrap();
            let _ = g.send_nos(&order);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let mut seq = 0u64;
            while std::time::Instant::now() < deadline {
                seq += 1;
                if let Ok(Some(n)) = g.recv_normalized(std::time::Duration::from_millis(500), seq) {
                    use counter_gw_sse::session::Normalized;
                    match n {
                        Normalized::Confirm(c) => {
                            let fc = counter_gw_sse::mapping::confirm_from_sse(&c, seq, &self.cfg);
                            let _ = self.ingress.broadcast(counter_ingress::Report::Confirm(fc));
                        }
                        Normalized::Report(r) => {
                            let ft = counter_gw_sse::mapping::report_from_sse(&r, seq, &self.cfg);
                            let _ = self.ingress.broadcast(counter_ingress::Report::Trade(ft));
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
        fn on_cancel(&mut self, _c: fcp_proto::business::order_cancel::OrderCancel) {}
    }

    let bridge = Bridge {
        gw: Arc::clone(&gw),
        cfg: Default::default(),
        ingress: Arc::clone(&ingress),
    };
    std::thread::Builder::new()
        .name("ingress".into())
        .spawn(move || {
            let _ = ingress.run(bridge);
        })
        .unwrap();

    // 3. 通过 C ABI 创建 SDK（模拟 C/C++/Java 调用者）
    let handle = fbsdk_ffi::fb_sdk_create();
    assert!(!handle.is_null(), "fb_sdk_create 应返回非空句柄");

    let spi_table = fbsdk_ffi::fb_sdk_spi_t {
        user_data: std::ptr::null_mut(),
        on_front_connected: Some(on_connected),
        on_disconnected: Some(on_disconnected),
        on_order_confirm: Some(on_confirm),
        on_trade: Some(on_trade),
        on_cancel_reject: Some(on_cancel_reject),
        on_query_account_rsp: None,
        on_query_position_rsp: None,
        on_query_order_rsp: None,
        on_query_trade_rsp: None,
    };

    let addr_c = std::ffi::CString::new(&*addr).unwrap();
    let rc = fbsdk_ffi::fb_sdk_init(handle, addr_c.as_ptr(), &spi_table);
    assert_eq!(rc, fbsdk_ffi::FB_OK, "fb_sdk_init 应成功");

    // 等 SDK 连接
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while !CONNECTED.load(Ordering::SeqCst) {
        if std::time::Instant::now() > dl {
            panic!("C ABI SDK 连接超时");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    // 4. 通过 C ABI 下单（POD 结构直传）
    let order = fb_new_order_t {
        seq_num: 1,
        cl_ord_id: 42,
        order_qty: 10000,
        price: fb_decimal_t {
            mantissa: 170055,
            scale: -2,
            _pad: [0; 7],
        },
        security_id: 600519,
        account_id: 0,
        market: 1,   // SSE
        side: 1,     // Buy
        ord_type: 1, // Limit
        has_tif: 0,
        time_in_force: 0,
        _reserved: [0; 6],
    };
    let rc = fbsdk_ffi::fb_sdk_req_order_insert(handle, &order);
    assert_eq!(rc, fbsdk_ffi::FB_OK, "fb_sdk_req_order_insert 应成功");

    // 5. 等回报（通过 C 回调表收到）
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while CONFIRM_COUNT.load(Ordering::SeqCst) == 0 || TRADE_COUNT.load(Ordering::SeqCst) == 0 {
        if std::time::Instant::now() > dl {
            panic!(
                "FFI 回报超时：confirm={} trade={}",
                CONFIRM_COUNT.load(Ordering::SeqCst),
                TRADE_COUNT.load(Ordering::SeqCst)
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    // 6. 断言回调内容
    assert_eq!(LAST_EXEC_TYPE.load(Ordering::SeqCst), 0, "ExecType=0 受理");
    assert_eq!(
        LAST_TRADE_QTY.load(Ordering::SeqCst),
        10000,
        "全量成交 10000"
    );

    // 7. 清理
    fbsdk_ffi::fb_sdk_join(handle);
    fbsdk_ffi::fb_sdk_destroy(handle);
    mock.stop();
}
