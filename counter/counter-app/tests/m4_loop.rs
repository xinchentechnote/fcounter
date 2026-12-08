//! M4 验收集成测试：真实 counter-app 进程 ↔ SDK ↔ mock 交易所全闭环。
//!
//! 拉起 counter-app 二进制（CARGO_BIN_EXE），GW 连接进程内 counter-gw-mock，
//! SDK 经 ingress 下单，验证：受理确认先回（Core 生成）→ mock 撮合成交 →
//! Trade 回报下发。覆盖 M4 组装的线程编排 / 风控静态表 / WAL 初始化。

use counter_gw_mock::sse::{spawn as spawn_sse_mock, NosAction, Script as SseScript};
use counter_gw_mock::szse::{
    spawn as spawn_szse_mock, NosAction as SzseNosAction, Script as SzseScript,
};
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use std::io::BufRead;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// 拒绝确认记录：(ClOrdID, OrdRejReason)
type RejectLog = Vec<(u64, Option<u16>)>;

#[derive(Clone)]
struct Spi {
    connected: Arc<AtomicBool>,
    confirms: Arc<AtomicU32>,
    trades: Arc<AtomicU32>,
    last_confirm: Arc<Mutex<Option<String>>>,
    accounts: Arc<Mutex<Vec<fbsdk_rt::QueryAccountRspOwned>>>,
    positions: Arc<Mutex<Vec<fbsdk_rt::QueryPositionRspOwned>>>,
    orders: Arc<Mutex<Vec<fbsdk_rt::QueryOrderRspOwned>>>,
    trade_rsps: Arc<Mutex<Vec<fbsdk_rt::QueryTradeRspOwned>>>,
    /// 成交回报的市场序列（双市场测试：断言沪深回报均达）
    trade_markets: Arc<Mutex<Vec<Market>>>,
    /// 本地 / 交易所拒绝确认
    rejects: Arc<Mutex<RejectLog>>,
}

type SharedSpi = (
    Arc<AtomicBool>,
    Arc<AtomicU32>,
    Arc<AtomicU32>,
    Arc<Mutex<Option<String>>>,
    Arc<Mutex<Vec<fbsdk_rt::QueryAccountRspOwned>>>,
    Arc<Mutex<Vec<fbsdk_rt::QueryPositionRspOwned>>>,
    Arc<Mutex<Vec<fbsdk_rt::QueryOrderRspOwned>>>,
    Arc<Mutex<Vec<fbsdk_rt::QueryTradeRspOwned>>>,
    Arc<Mutex<Vec<Market>>>,
    Arc<Mutex<RejectLog>>,
);

impl Spi {
    fn shared(&self) -> SharedSpi {
        (
            Arc::clone(&self.connected),
            Arc::clone(&self.confirms),
            Arc::clone(&self.trades),
            Arc::clone(&self.last_confirm),
            Arc::clone(&self.accounts),
            Arc::clone(&self.positions),
            Arc::clone(&self.orders),
            Arc::clone(&self.trade_rsps),
            Arc::clone(&self.trade_markets),
            Arc::clone(&self.rejects),
        )
    }
}

impl TraderSpi for Spi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, _r: &str) {}
    fn on_order_confirm(&mut self, c: &fcp_proto::business::order_confirm::OrderConfirm) {
        *self.last_confirm.lock().unwrap() =
            Some(format!("{:?} status={:?}", c.exec_type, c.ord_status));
        if c.exec_type.raw() == 8 {
            self.rejects
                .lock()
                .unwrap()
                .push((c.cl_ord_id.get(), c.ord_rej_reason));
        }
        self.confirms.fetch_add(1, Ordering::SeqCst);
    }
    fn on_trade(&mut self, t: &fcp_proto::business::trade::Trade) {
        self.trade_markets.lock().unwrap().push(t.market);
        self.trades.fetch_add(1, Ordering::SeqCst);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
    fn on_query_account_rsp(&mut self, rsp: &fbsdk_rt::QueryAccountRspOwned) {
        self.accounts.lock().unwrap().push(rsp.clone());
    }
    fn on_query_position_rsp(&mut self, rsp: &fbsdk_rt::QueryPositionRspOwned) {
        self.positions.lock().unwrap().push(rsp.clone());
    }
    fn on_query_order_rsp(&mut self, rsp: &fbsdk_rt::QueryOrderRspOwned) {
        self.orders.lock().unwrap().push(rsp.clone());
    }
    fn on_query_trade_rsp(&mut self, rsp: &fbsdk_rt::QueryTradeRspOwned) {
        self.trade_rsps.lock().unwrap().push(rsp.clone());
    }
}

#[test]
fn m4_app_real_pipeline_loop() {
    // 1. 进程内 mock 交易所（全量成交脚本）
    let mock = spawn_sse_mock(SseScript {
        nos: (0..11)
            .map(|_| NosAction::Fill {
                px: 17_005_500, // 1700.55（定点 -4）
                trade_date: 20_261_008,
            })
            .collect(),
        ..Default::default()
    })
    .expect("mock 启动");

    // 2. 临时配置 + WAL
    let dir = std::env::temp_dir().join(format!("m4test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf_path = dir.join("m4.conf");
    std::fs::write(
        &conf_path,
        format!(
            "[app]\nduration_ms = 20000\nprint_interval_ms = 1000\n\n\
             [ingress]\nbind = 127.0.0.1:0\nbindings = 1:1:A123456789\n\n\
             [gw.sse]\naddr = {}\naccount = 10002\n\n\
             [core]\ninitial_cash = 1000000000000\nsecurities = 600519:100:100:9999999999:1:0\n\n\
             [wal]\npath = {}/m4.wal\n",
            mock.addr(),
            dir.display()
        ),
    )
    .unwrap();

    // 3. 拉起 counter-app 进程，从 stdout 抓取 ingress 地址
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
        orders: Arc::new(Mutex::new(Vec::new())),
        trade_rsps: Arc::new(Mutex::new(Vec::new())),
        trade_markets: Arc::new(Mutex::new(Vec::new())),
        rejects: Arc::new(Mutex::new(Vec::new())),
    });
    let (c, cf, tr, lc, ac, ps, od, trs, tms, rj) = spi.shared();
    let mut api = FbTraderApi::create();
    api.register_spi(Spi {
        connected: c,
        confirms: cf,
        trades: tr,
        last_confirm: lc,
        accounts: ac,
        positions: ps,
        orders: od,
        trade_rsps: trs,
        trade_markets: tms,
        rejects: rj,
    });
    api.init(&ingress_addr).expect("SDK init");

    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !spi.connected.load(Ordering::SeqCst) {
        assert!(std::time::Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    // 5. 下单（600519 @1700.55 ×100 买入，mock 即时全成；买入走资金冻结）
    api.req_order_insert(NewOrderSingle {
        seq_num: 1,
        cl_ord_id: ClOrdID::new(500_000_001),
        order_qty: 100,
        price: flexbin::Decimal::new(170_055, -2),
        security_id: SecurityID::new(600_519),
        account_id: AccountID::new(1),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    })
    .expect("下单");

    // 6. 验证：受理确认（Core 先回，不等交易所）+ 成交回报（mock 撮合经 GW→core→egress）
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while !(spi.confirms.load(Ordering::SeqCst) >= 1 && spi.trades.load(Ordering::SeqCst) >= 1) {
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

    // 7. 连续 10 单（验证管道连续处理 + ClOrdID 去重基线）
    for i in 1..=10u64 {
        api.req_order_insert(NewOrderSingle {
            seq_num: i + 1,
            cl_ord_id: ClOrdID::new(500_000_100 + i),
            order_qty: 100,
            price: flexbin::Decimal::new(170_055, -2),
            security_id: SecurityID::new(600_519),
            account_id: AccountID::new(1),
            market: Market::Sse,
            side: Side::Buy,
            ord_type: OrdType::Limit,
            time_in_force: None,
        })
        .expect("下单");
    }
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while spi.trades.load(Ordering::SeqCst) < 11 {
        assert!(
            std::time::Instant::now() < dl,
            "连续成交超时：trades={}",
            spi.trades.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 7.5 查询全链路（M4e 验收）：资金 / 持仓 / 当日委托 / 当日成交
    api.req_query_account(1).unwrap();
    api.req_query_position(1, 600_519).unwrap();
    api.req_query_order(0).unwrap();
    api.req_query_trade(0, 0).unwrap();

    let dl = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (na, np, no, nt) = (
            spi.accounts.lock().unwrap().len(),
            spi.positions.lock().unwrap().len(),
            spi.orders.lock().unwrap().len(),
            spi.trade_rsps.lock().unwrap().len(),
        );
        if na >= 1 && np >= 1 && no >= 11 && nt >= 11 {
            break;
        }
        assert!(
            std::time::Instant::now() < dl,
            "查询应答超时：account={na} position={np} order={no} trade={nt}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 资金：初始 1e12 − 11 单 × 17,005,500（定点）× 100 股 = 981_293_950_000
    let acc = spi.accounts.lock().unwrap()[0].clone();
    assert_eq!(acc.total_equity.mantissa, 981_293_950_000, "资金轧差错误");
    assert_eq!(acc.available.mantissa, 981_293_950_000, "成交后应无冻结");

    // 持仓：T+1 —— 总持仓 1100，今日买入不可卖（leaves=0）
    let pos = spi.positions.lock().unwrap()[0].clone();
    assert_eq!(pos.security_id, 600_519);
    assert_eq!(pos.total_qty, 1100, "持仓总量错误");
    assert_eq!(pos.leaves_qty, 0, "T+1 今日买入应不可卖");
    assert_eq!(pos.frozen_qty, 0);

    // 当日委托：11 笔全成
    let orders = spi.orders.lock().unwrap();
    assert_eq!(orders.len(), 11);
    assert!(orders
        .iter()
        .all(|o| o.ord_status == OrdStatus::Filled.raw()));

    // 当日成交：11 笔，ExecID 连续、买向、数量 100
    let trades = spi.trade_rsps.lock().unwrap();
    assert_eq!(trades.len(), 11);
    let mut exec_ids: Vec<u64> = trades.iter().map(|t| t.exec_id).collect();
    exec_ids.sort_unstable();
    assert_eq!(exec_ids, (1..=11).collect::<Vec<_>>(), "ExecID 应连续分配");
    assert!(trades
        .iter()
        .all(|t| t.last_qty == 100 && t.side == Side::Buy.raw()));

    // 8. WAL 落盘检查（OrderSubmitted/Trade 已入档）
    let wal = dir.join("m4.wal");
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let ok = std::path::Path::new(&wal).exists()
            && std::fs::metadata(&wal)
                .map(|m| m.len() > 0)
                .unwrap_or(false)
            && counter_wal_read_ok(&wal);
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

/// WAL 可解析（组提交窗口后记录完整可读）。
fn counter_wal_read_ok(path: &std::path::Path) -> bool {
    match counter_wal::read_all(path) {
        Ok(records) => records.len() >= 1 + 11 + 11, // Deposit + 11 单申报 + 11 成交
        Err(_) => false,
    }
}

/// 双市场验收：单 counter-app 进程 + 双 mock 交易所（SSE/SZSE）+ 单 SDK 连接，
/// 沪深申报交错下发——验证按市场路由、账本统一（同一资金池）、ExecID 全局连续、
/// 持仓快照按市场归属。
#[test]
fn m4_app_dual_market_loop() {
    let sse_mock = spawn_sse_mock(SseScript {
        nos: (0..5)
            .map(|_| NosAction::Fill {
                px: 17_005_500,
                trade_date: 20_261_008,
            })
            .collect(),
        ..Default::default()
    })
    .expect("sse mock 启动");
    let szse_mock = spawn_szse_mock(SzseScript {
        nos: (0..5)
            .map(|_| SzseNosAction::Fill {
                px: 110_000, // 11.0000 元（定点 -4）
                ts: 20_261_008_090_000_000,
            })
            .collect(),
        ..Default::default()
    })
    .expect("szse mock 启动");

    let dir = std::env::temp_dir().join(format!("m4dual-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf_path = dir.join("m4dual.conf");
    std::fs::write(
        &conf_path,
        format!(
            "[app]\nduration_ms = 20000\nprint_interval_ms = 1000\n\n\
             [ingress]\nbind = 127.0.0.1:0\nbindings = 1:1:A123456789\n\n\
             [gw.sse]\naddr = {}\naccount = 10002\n\n\
             [gw.szse]\naddr = {}\naccount = 10002\n\n\
             [core]\ninitial_cash = 1000000000000\nsecurities = 600519:100:100:9999999999:1:0,1:100:100:9999999999:1:0\n\n\
             [wal]\npath = {}/m4dual.wal\n",
            sse_mock.addr(),
            szse_mock.addr(),
            dir.display()
        ),
    )
    .unwrap();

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

    let spi = Arc::new(Spi {
        connected: Arc::new(AtomicBool::new(false)),
        confirms: Arc::new(AtomicU32::new(0)),
        trades: Arc::new(AtomicU32::new(0)),
        last_confirm: Arc::new(Mutex::new(None)),
        accounts: Arc::new(Mutex::new(Vec::new())),
        positions: Arc::new(Mutex::new(Vec::new())),
        orders: Arc::new(Mutex::new(Vec::new())),
        trade_rsps: Arc::new(Mutex::new(Vec::new())),
        trade_markets: Arc::new(Mutex::new(Vec::new())),
        rejects: Arc::new(Mutex::new(Vec::new())),
    });
    let (c, cf, tr, lc, ac, ps, od, trs, tms, rj) = spi.shared();
    let mut api = FbTraderApi::create();
    api.register_spi(Spi {
        connected: c,
        confirms: cf,
        trades: tr,
        last_confirm: lc,
        accounts: ac,
        positions: ps,
        orders: od,
        trade_rsps: trs,
        trade_markets: tms,
        rejects: rj,
    });
    api.init(&ingress_addr).expect("SDK init");
    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !spi.connected.load(Ordering::SeqCst) {
        assert!(std::time::Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    // 沪深交错下单：1沪 2深 3沪 4深（各全量成交）
    let orders: [(u64, u32, Market, i64); 4] = [
        (500_000_001, 600_519, Market::Sse, 170_055), // 1700.55
        (500_000_002, 1, Market::Szse, 110_000),      // 11.0000
        (500_000_003, 600_519, Market::Sse, 170_055),
        (500_000_004, 1, Market::Szse, 110_000),
    ];
    for (i, (cl, sec, mkt, px)) in orders.iter().enumerate() {
        api.req_order_insert(NewOrderSingle {
            seq_num: i as u64 + 1,
            cl_ord_id: ClOrdID::new(*cl),
            order_qty: 100,
            price: flexbin::Decimal::new(*px, -2),
            security_id: SecurityID::new(*sec),
            account_id: AccountID::new(1),
            market: *mkt,
            side: Side::Buy,
            ord_type: OrdType::Limit,
            time_in_force: None,
        })
        .expect("下单");
    }

    // 沪深成交回报均达。两市场走独立并行管线，跨市场到达顺序不保证——
    // 只约束归属正确（沪 2 + 深 2），这正是单 core 双环设计的并发语义
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while spi.trades.load(Ordering::SeqCst) < 4 {
        assert!(
            std::time::Instant::now() < dl,
            "成交回报超时：trades={}",
            spi.trades.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let dl = std::time::Instant::now() + Duration::from_secs(2);
    while spi.trade_markets.lock().unwrap().len() < 4 {
        assert!(std::time::Instant::now() < dl);
        std::thread::sleep(Duration::from_millis(10));
    }
    let markets = spi.trade_markets.lock().unwrap().clone();
    assert_eq!(
        markets.iter().filter(|m| **m == Market::Sse).count(),
        2,
        "沪市成交 2 笔"
    );
    assert_eq!(
        markets.iter().filter(|m| **m == Market::Szse).count(),
        2,
        "深市成交 2 笔"
    );

    // 查询全链路：资金 / 持仓 / 当日委托 / 当日成交
    api.req_query_account(1).unwrap();
    api.req_query_position(1, 0).unwrap();
    api.req_query_order(0).unwrap();
    api.req_query_trade(0, 0).unwrap();
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (na, np, no, nt) = (
            spi.accounts.lock().unwrap().len(),
            spi.positions.lock().unwrap().len(),
            spi.orders.lock().unwrap().len(),
            spi.trade_rsps.lock().unwrap().len(),
        );
        if na >= 2 && np >= 2 && no >= 4 && nt >= 4 {
            break;
        }
        assert!(
            std::time::Instant::now() < dl,
            "查询应答超时：account={na} position={np} order={no} trade={nt}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 资金：单账本跨市场——沪深两行数字一致
    // 初始 1e12 − (2 × 17_005_500×100 + 2 × 110_000×100) = 996_576_900_000
    let accounts = spi.accounts.lock().unwrap().clone();
    assert_eq!(accounts.len(), 2, "资金快照应按市场各出一行");
    for acc in &accounts {
        assert_eq!(acc.total_equity.mantissa, 996_576_900_000, "资金轧差错误");
        assert_eq!(acc.available.mantissa, 996_576_900_000, "成交后应无冻结");
    }
    assert!(
        accounts.iter().any(|a| a.market == Market::Sse)
            && accounts.iter().any(|a| a.market == Market::Szse),
        "资金快照应覆盖沪深两市场"
    );

    // 持仓：两市场各一条，市场归属正确，T+1 今日买入不可卖
    let mut positions = spi.positions.lock().unwrap().clone();
    positions.sort_by_key(|p| p.security_id);
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].security_id, 1);
    assert_eq!(positions[0].market, Market::Szse);
    assert_eq!(positions[0].total_qty, 200, "深市 2 单 ×100");
    assert_eq!(positions[1].security_id, 600_519);
    assert_eq!(positions[1].market, Market::Sse);
    assert_eq!(positions[1].total_qty, 200, "沪市 2 单 ×100");
    assert!(positions
        .iter()
        .all(|p| p.leaves_qty == 0 && p.frozen_qty == 0));

    // 当日委托：4 笔全成，双市场各 2 笔
    let os = spi.orders.lock().unwrap();
    assert_eq!(os.len(), 4);
    assert_eq!(os.iter().filter(|o| o.market == Market::Sse).count(), 2);
    assert_eq!(os.iter().filter(|o| o.market == Market::Szse).count(), 2);
    assert!(os.iter().all(|o| o.ord_status == OrdStatus::Filled.raw()));

    // 成交：ExecID 全局连续（跨市场），沪深各 2 笔
    let ts = spi.trade_rsps.lock().unwrap();
    assert_eq!(ts.len(), 4);
    let mut exec_ids: Vec<u64> = ts.iter().map(|t| t.exec_id).collect();
    exec_ids.sort_unstable();
    assert_eq!(exec_ids, (1..=4).collect::<Vec<_>>(), "ExecID 应全局连续");

    api.join();
    let _ = child.kill();
    let _ = child.wait();
    sse_mock.stop();
    szse_mock.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// 断言失败时也不遗留子进程：停机挂死的 counter-app 会满核自旋，而服务模式
/// （duration_ms = 0）没有自终止，测试 panic 后它会一直跑到有人来杀。
struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// 回归：SIGTERM 必须让进程优雅停机——单市场与双市场配置都要。
///
/// 双市场改造后 core 的终局条件曾等待两个下标的排空旗；单市场配置下另一个下标没有
/// 网关线程，旗永远不会置位，进程收到 SIGTERM 后挂死。e2e 编排的「TERM → 超时 KILL」
/// 把这个问题掩盖了，所以这里直接断言"走到了运行总结"。
#[cfg(unix)]
#[test]
fn sigterm_graceful_shutdown_single_and_dual_market() {
    let cases: [(&str, &str); 2] = [
        ("single", "[gw.sse]\naddr = 127.0.0.1:1\naccount = 10002\n"),
        (
            "dual",
            "[gw.sse]\naddr = 127.0.0.1:1\naccount = 10002\n\n\
             [gw.szse]\naddr = 127.0.0.1:1\naccount = 10002\n",
        ),
    ];
    for (tag, gw_conf) in cases {
        let dir = std::env::temp_dir().join(format!("m4term-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let conf_path = dir.join("m4.conf");
        std::fs::write(
            &conf_path,
            format!(
                "[app]\nduration_ms = 0\n\n[ingress]\nbind = 127.0.0.1:0\nbindings = 1:1:A123456789\n\n\
                 {gw_conf}\n[wal]\npath = {}/m4.wal\n",
                dir.display()
            ),
        )
        .unwrap();

        let mut child = KillOnDrop(
            std::process::Command::new(env!("CARGO_BIN_EXE_counter-app"))
                .args(["--config", conf_path.to_str().unwrap()])
                .stdout(std::process::Stdio::piped())
                .stderr(std::fs::File::create(dir.join("app-stderr.log")).unwrap())
                .spawn()
                .expect("counter-app 启动"),
        );
        let stdout = child.0.stdout.take().unwrap();
        let mut ready = false;
        for line in std::io::BufReader::new(stdout).lines() {
            if line.unwrap().starts_with("counter-app M4 启动") {
                ready = true;
                break;
            }
        }
        assert!(ready, "[{tag}] 未读到就绪行");

        // 安全性：只向本测试拉起、仍由 child 持有的子进程发送 SIGTERM
        let rc = unsafe { libc::kill(child.0.id() as i32, libc::SIGTERM) };
        assert_eq!(rc, 0, "[{tag}] SIGTERM 发送失败");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.0.try_wait().expect("wait") {
                break st;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "[{tag}] SIGTERM 后 10s 仍未退出：停机挂死"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(status.success(), "[{tag}] 退出码非零：{status}");
        let stderr = std::fs::read_to_string(dir.join("app-stderr.log")).unwrap();
        assert!(
            stderr.contains("M4 运行总结"),
            "[{tag}] 未走到运行总结，不是优雅停机：\n{stderr}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// 市场门控（进程级）：只配置沪市网关的柜台收到深市申报，必须本地拒绝（0x0013）且
/// 不得转发——否则申报会被压入没有消费者的环：SDK 已收到受理、资金已冻结，订单却
/// 永不到达交易所；堆满后 check-then-pop 余量归零，申报入口整体卡死。
#[test]
fn m4_single_market_rejects_order_for_unconfigured_market() {
    let mock = spawn_sse_mock(SseScript {
        nos: (0..5)
            .map(|_| NosAction::Fill {
                px: 17_005_500,
                trade_date: 20_261_008,
            })
            .collect(),
        ..Default::default()
    })
    .expect("mock 启动");

    let dir = std::env::temp_dir().join(format!("m4gate-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf_path = dir.join("m4.conf");
    std::fs::write(
        &conf_path,
        format!(
            "[app]\nduration_ms = 20000\nprint_interval_ms = 1000\n\n\
             [ingress]\nbind = 127.0.0.1:0\nbindings = 1:1:A123456789\n\n\
             [gw.sse]\naddr = {}\naccount = 10002\n\n\
             [core]\ninitial_cash = 1000000000000\nsecurities = 600519:100:100:9999999999:1:0\n\n\
             [wal]\npath = {}/m4gate.wal\n",
            mock.addr(),
            dir.display()
        ),
    )
    .unwrap();

    let mut child = KillOnDrop(
        std::process::Command::new(env!("CARGO_BIN_EXE_counter-app"))
            .args(["--config", conf_path.to_str().unwrap()])
            .stdout(std::process::Stdio::piped())
            .stderr(std::fs::File::create(dir.join("app-stderr.log")).unwrap())
            .spawn()
            .expect("counter-app 启动"),
    );
    let stdout = child.0.stdout.take().unwrap();
    let mut ingress_addr = String::new();
    for line in std::io::BufReader::new(stdout).lines() {
        let line = line.unwrap();
        if let Some(rest) = line.strip_prefix("counter-app M4 启动：ingress ") {
            ingress_addr = rest.split('，').next().unwrap_or("").to_string();
            break;
        }
    }
    assert!(!ingress_addr.is_empty(), "未读到 ingress 地址");

    let spi = Arc::new(Spi {
        connected: Arc::new(AtomicBool::new(false)),
        confirms: Arc::new(AtomicU32::new(0)),
        trades: Arc::new(AtomicU32::new(0)),
        last_confirm: Arc::new(Mutex::new(None)),
        accounts: Arc::new(Mutex::new(Vec::new())),
        positions: Arc::new(Mutex::new(Vec::new())),
        orders: Arc::new(Mutex::new(Vec::new())),
        trade_rsps: Arc::new(Mutex::new(Vec::new())),
        trade_markets: Arc::new(Mutex::new(Vec::new())),
        rejects: Arc::new(Mutex::new(Vec::new())),
    });
    let mut api = FbTraderApi::create();
    api.register_spi(Spi::clone(&*spi));
    api.init(&ingress_addr).expect("SDK init");
    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !spi.connected.load(Ordering::SeqCst) {
        assert!(std::time::Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    let order = |cl_ord_id: u64, market: Market| NewOrderSingle {
        seq_num: cl_ord_id,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: 100,
        price: flexbin::Decimal::new(170_055, -2),
        security_id: SecurityID::new(600_519),
        account_id: AccountID::new(1),
        market,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    };

    // 深市申报 → 必须收到本地拒绝 0x0013
    api.req_order_insert(order(500_000_901, Market::Szse))
        .expect("下单");
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    while spi.rejects.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < dl,
            "未收到深市申报的本地拒绝：confirms={} trades={}",
            spi.confirms.load(Ordering::SeqCst),
            spi.trades.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        *spi.rejects.lock().unwrap(),
        vec![(500_000_901, Some(0x0013))],
        "深市申报应以 0x0013（市场未启用）本地拒绝"
    );

    // 申报入口未被卡死：沪市申报照常受理成交
    api.req_order_insert(order(500_000_902, Market::Sse))
        .expect("下单");
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while spi.trades.load(Ordering::SeqCst) < 1 {
        assert!(
            std::time::Instant::now() < dl,
            "沪市成交超时：trades={}",
            spi.trades.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // 留出窗口：若深市申报被误转发，mock 会撮合它并产生一笔深市成交
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        *spi.trade_markets.lock().unwrap(),
        vec![Market::Sse],
        "深市申报不得被转发到任何交易所"
    );

    api.join();
    drop(child);
    mock.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
