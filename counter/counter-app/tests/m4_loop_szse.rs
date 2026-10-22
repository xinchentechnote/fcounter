//! M4 深市链路验收：真实 counter-app 进程 ↔ SDK ↔ SZSE mock 全闭环。
//!
//! 与 m4_loop.rs（沪市）同构，`gw.exchange = szse`：SDK 下单（600000→000001，
//! Market::Szse）→ ingress→core（风控/冻结/WAL）→ gw-szse（NewOrder 100101）→
//! mock 撮合 → ExecutionConfirm/ExecutionReport → 回报扇出 → SDK 回调。

use counter_gw_mock::szse::{spawn as spawn_szse_mock, NosAction, Script as SzseScript};
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use std::io::BufRead;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Spi {
    connected: Arc<AtomicBool>,
    confirms: Arc<AtomicU32>,
    trades: Arc<AtomicU32>,
    last_confirm: Arc<Mutex<Option<String>>>,
    accounts: Arc<Mutex<Vec<fbsdk_rt::QueryAccountRspOwned>>>,
    positions: Arc<Mutex<Vec<fbsdk_rt::QueryPositionRspOwned>>>,
}

impl TraderSpi for Spi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, _r: &str) {}
    fn on_order_confirm(&mut self, c: &fcp_proto::business::order_confirm::OrderConfirm) {
        *self.last_confirm.lock().unwrap() =
            Some(format!("mkt={:?} exec={:?}", c.market, c.exec_type));
        self.confirms.fetch_add(1, Ordering::SeqCst);
    }
    fn on_trade(&mut self, t: &fcp_proto::business::trade::Trade) {
        assert_eq!(t.market, Market::Szse, "成交回报市场应为深市");
        self.trades.fetch_add(1, Ordering::SeqCst);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
    fn on_query_account_rsp(&mut self, rsp: &fbsdk_rt::QueryAccountRspOwned) {
        assert_eq!(rsp.market, Market::Szse, "资金快照市场应为深市");
        self.accounts.lock().unwrap().push(rsp.clone());
    }
    fn on_query_position_rsp(&mut self, rsp: &fbsdk_rt::QueryPositionRspOwned) {
        assert_eq!(rsp.market, Market::Szse, "持仓快照市场应为深市");
        self.positions.lock().unwrap().push(rsp.clone());
    }
}

fn order(seq: u64, cl: u64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: seq,
        cl_ord_id: ClOrdID::new(cl),
        order_qty: 100,
        price: flexbin::Decimal::new(1235, -2), // 12.35（定点 -4 = 123500）
        security_id: SecurityID::new(1),        // 000001
        account_id: AccountID::new(1),
        market: Market::Szse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

#[test]
fn m4_app_szse_pipeline_loop() {
    // 1. 进程内 SZSE mock（全量成交脚本；耗尽后退化为 Accept，11 单配足）
    let mock = spawn_szse_mock(SzseScript {
        nos: (0..11)
            .map(|_| NosAction::Fill {
                px: 123_500, // 12.35（N13(4) 定点）
                ts: 20_261_008_093_000_100,
            })
            .collect(),
        ..Default::default()
    })
    .expect("szse mock 启动");

    // 2. 临时配置 + WAL（gw.exchange = szse）
    let dir = std::env::temp_dir().join(format!("m4szse-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf_path = dir.join("m4szse.conf");
    std::fs::write(
        &conf_path,
        format!(
            "[app]\nduration_ms = 20000\nprint_interval_ms = 1000\n\n\
             [ingress]\nbind = 127.0.0.1:0\nbindings = 1:2:B987654321\n\n\
             [gw]\nexchange = szse\naddr = {}\naccount = 20002\n\n\
             [core]\ninitial_cash = 1000000000000\nsecurities = 1:100:100:9999999999:1:0\n\n\
             [wal]\npath = {}/m4szse.wal\n",
            mock.addr(),
            dir.display()
        ),
    )
    .unwrap();

    // 3. 拉起 counter-app，抓取 ingress 地址
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_counter-app"))
        .args(["--config", conf_path.to_str().unwrap()])
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(dir.join("app-stderr.log")).unwrap())
        .spawn()
        .expect("counter-app 启动");
    let stdout = child.stdout.take().unwrap();
    let mut ingress_addr = String::new();
    for line in std::io::BufReader::new(stdout).lines() {
        let line = line.unwrap();
        if let Some(rest) = line.strip_prefix("counter-app M4 启动：ingress ") {
            ingress_addr = rest.split('，').next().unwrap_or("").to_string();
            break;
        }
    }
    assert!(!ingress_addr.is_empty(), "未读到 ingress 地址");

    // 4. SDK 接入
    let spi = Arc::new(Spi {
        connected: Arc::new(AtomicBool::new(false)),
        confirms: Arc::new(AtomicU32::new(0)),
        trades: Arc::new(AtomicU32::new(0)),
        last_confirm: Arc::new(Mutex::new(None)),
        accounts: Arc::new(Mutex::new(Vec::new())),
        positions: Arc::new(Mutex::new(Vec::new())),
    });
    let mut api = FbTraderApi::create();
    api.register_spi(Spi {
        connected: Arc::clone(&spi.connected),
        confirms: Arc::clone(&spi.confirms),
        trades: Arc::clone(&spi.trades),
        last_confirm: Arc::clone(&spi.last_confirm),
        accounts: Arc::clone(&spi.accounts),
        positions: Arc::clone(&spi.positions),
    });
    api.init(&ingress_addr).expect("SDK init");

    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !spi.connected.load(Ordering::SeqCst) {
        assert!(std::time::Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    // 5. 首单 + 连续 10 单（深市买入，mock 全成）
    api.req_order_insert(order(1, 600_000_001)).expect("下单");
    for i in 1..=10u64 {
        api.req_order_insert(order(i + 1, 600_000_100 + i))
            .expect("下单");
    }

    // 6. 验证：受理确认（Market=Szse）+ 11 笔成交回报
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while !(spi.confirms.load(Ordering::SeqCst) >= 11 && spi.trades.load(Ordering::SeqCst) >= 11) {
        if std::time::Instant::now() > dl {
            let c = spi.last_confirm.lock().unwrap().clone().unwrap_or_default();
            panic!(
                "回报超时：confirms={} trades={} last={c}",
                spi.confirms.load(Ordering::SeqCst),
                spi.trades.load(Ordering::SeqCst)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // 6.5 查询全链路（M4e 深市）：资金 / 持仓（Market=Szse 断言在回调内）
    api.req_query_account(1).unwrap();
    api.req_query_position(1, 1).unwrap();
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (na, np) = (
            spi.accounts.lock().unwrap().len(),
            spi.positions.lock().unwrap().len(),
        );
        if na >= 1 && np >= 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < dl,
            "查询应答超时：account={na} position={np}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let acc = spi.accounts.lock().unwrap()[0].clone();
    assert_eq!(acc.total_equity.mantissa, 999_864_150_000, "资金轧差错误"); // 1e12 − 11×123500×100
    let pos = spi.positions.lock().unwrap()[0].clone();
    assert_eq!(
        (pos.security_id, pos.total_qty, pos.leaves_qty),
        (1, 1100, 0)
    );

    // 7. WAL 落盘校验（Deposit + 11 申报 + 11 成交）
    let wal = dir.join("m4szse.wal");
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let ok = std::path::Path::new(&wal).exists()
            && counter_wal::read_all(&wal)
                .map(|r| r.len() >= 23)
                .unwrap_or(false);
        if ok {
            break;
        }
        assert!(std::time::Instant::now() < dl, "WAL 未产出记录");
        std::thread::sleep(Duration::from_millis(50));
    }

    api.join();
    let _ = child.kill();
    let _ = child.wait();
    mock.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
