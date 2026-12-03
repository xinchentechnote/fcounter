//! 策略风控（内嵌引擎）端到端验收：真实 counter-app 进程（risk.mode=enforce）
//! ↔ SDK ↔ mock 交易所全闭环。
//!
//! 验证：规则包加载 → 内联六项之后经引擎评估 → 超限单本地拒绝（0x0006，
//! 不转发交易所）→ 合规单正常受理成交 → 引擎统计发布。
//! WAL 侧：拒绝单只有 OrderFinal(8)，无 OrderSubmitted。

use counter_gw_mock::sse::{spawn as spawn_sse_mock, NosAction, Script as SseScript};
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use std::io::BufRead;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// 规则包：单笔委托金额上限 20 万元（定点 2e9），enforce-Block。
const RISK_PKG: &str = r#"
[package]
id = "rp-risk-e2e"
version = 1
stage = "enforce"

[params.max_order_amount_limit]
value = 2_000_000_000
unit = "AMOUNT"

[[indicators]]
id = 1001
code = "order_amount"
expr = "order_price * order_qty"

[[rules]]
id = 2001
name = "单笔委托金额上限"
mode = "pre"
priority = 30
cond = "order_amount > max_order_amount_limit"
on_error = "block"
actions = [{ kind = "block", code = 1009 }]
"#;

struct Spi {
    connected: Arc<AtomicBool>,
    confirms: Arc<AtomicU32>,
    trades: Arc<AtomicU32>,
    /// (exec_type raw, ord_rej_reason) 依序记录
    confirm_log: Arc<Mutex<Vec<(u8, u16)>>>,
}

impl TraderSpi for Spi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, _r: &str) {}
    fn on_order_confirm(&mut self, c: &fcp_proto::business::order_confirm::OrderConfirm) {
        self.confirm_log
            .lock()
            .unwrap()
            .push((c.exec_type.raw(), c.ord_rej_reason.unwrap_or(0)));
        self.confirms.fetch_add(1, Ordering::SeqCst);
    }
    fn on_trade(&mut self, _t: &fcp_proto::business::trade::Trade) {
        self.trades.fetch_add(1, Ordering::SeqCst);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
    fn on_query_account_rsp(&mut self, _: &fbsdk_rt::QueryAccountRspOwned) {}
    fn on_query_position_rsp(&mut self, _: &fbsdk_rt::QueryPositionRspOwned) {}
    fn on_query_order_rsp(&mut self, _: &fbsdk_rt::QueryOrderRspOwned) {}
    fn on_query_trade_rsp(&mut self, _: &fbsdk_rt::QueryTradeRspOwned) {}
}

fn order(cl_ord_id: u64, qty: i64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: cl_ord_id,
        cl_ord_id: ClOrdID::new(cl_ord_id),
        order_qty: qty,
        price: flexbin::Decimal::new(170_055, -2), // 1700.55 元
        security_id: SecurityID::new(600_519),
        account_id: AccountID::new(1),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

#[test]
fn risk_enforce_blocks_over_limit_order() {
    // 1. mock 交易所：只允许 1 笔成交（超限单不应到达交易所）
    let mock = spawn_sse_mock(SseScript {
        nos: vec![NosAction::Fill {
            px: 17_005_500,
            trade_date: 20_261_008,
        }],
        ..Default::default()
    })
    .expect("mock 启动");

    // 2. 临时配置 + 规则包 + WAL
    let dir = std::env::temp_dir().join(format!("risktest-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pkg_path = dir.join("risk.toml");
    std::fs::write(&pkg_path, RISK_PKG).unwrap();
    let conf_path = dir.join("risk.conf");
    std::fs::write(
        &conf_path,
        format!(
            "[app]\nduration_ms = 20000\nprint_interval_ms = 1000\n\n\
             [ingress]\nbind = 127.0.0.1:0\nbindings = 1:1:A123456789\n\n\
             [gw.sse]\naddr = {}\naccount = 10002\n\n\
             [core]\ninitial_cash = 1000000000000\nsecurities = 600519:100:100:9999999999:1:0\n\n\
             [wal]\npath = {}/risk.wal\n\n\
             [risk]\nmode = enforce\npackage = {}\nbudget_us = 500\nfail_closed = true\n",
            mock.addr(),
            dir.display(),
            pkg_path.display()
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
        confirm_log: Arc::new(Mutex::new(Vec::new())),
    });
    let mut api = FbTraderApi::create();
    api.register_spi(Spi {
        connected: Arc::clone(&spi.connected),
        confirms: Arc::clone(&spi.confirms),
        trades: Arc::clone(&spi.trades),
        confirm_log: Arc::clone(&spi.confirm_log),
    });
    api.init(&ingress_addr).expect("SDK init");
    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !spi.connected.load(Ordering::SeqCst) {
        assert!(std::time::Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    // 5. 合规单（17 万 < 20 万上限）：正常受理 + 成交
    api.req_order_insert(order(700_000_001, 100)).expect("下单");
    // 6. 超限单（34 万 > 20 万上限）：引擎拒绝（0x0006），不转发交易所
    api.req_order_insert(order(700_000_002, 200)).expect("下单");

    // 7. 验证：1 笔受理确认 + 1 笔拒绝回报 + 1 笔成交
    let dl = std::time::Instant::now() + Duration::from_secs(8);
    while !(spi.confirms.load(Ordering::SeqCst) >= 2 && spi.trades.load(Ordering::SeqCst) >= 1) {
        if std::time::Instant::now() > dl {
            panic!(
                "回报超时：confirms={} trades={} log={:?}",
                spi.confirms.load(Ordering::SeqCst),
                spi.trades.load(Ordering::SeqCst),
                spi.confirm_log.lock().unwrap()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let log = spi.confirm_log.lock().unwrap().clone();
    let rejects: Vec<_> = log.iter().filter(|(e, _)| *e == 8).collect();
    assert_eq!(rejects.len(), 1, "应恰有 1 笔拒绝：{log:?}");
    assert_eq!(
        rejects[0].1, 0x0006,
        "拒绝码应为风控拒绝段 0x0006（RiskBlocked）"
    );
    assert_eq!(spi.trades.load(Ordering::SeqCst), 1, "超限单不应成交");

    // 8. WAL：合规单 Submit+Trade，拒绝单仅 OrderFinal(8)（无 OrderSubmitted）
    let wal = dir.join("risk.wal");
    let dl = std::time::Instant::now() + Duration::from_secs(5);
    let records = loop {
        match counter_wal::read_all(&wal) {
            Ok(rs)
                if rs
                    .iter()
                    .any(|r| matches!(r, counter_wal::WalRecord::OrderSubmitted { .. })) =>
            {
                break rs;
            }
            _ => {}
        }
        assert!(std::time::Instant::now() < dl, "WAL 未产出记录");
        std::thread::sleep(Duration::from_millis(50));
    };
    let submits = records
        .iter()
        .filter(|r| matches!(r, counter_wal::WalRecord::OrderSubmitted { .. }))
        .count();
    let finals_reject = records
        .iter()
        .filter(|r| matches!(r, counter_wal::WalRecord::OrderFinal { kind: 8, .. }))
        .count();
    assert_eq!(submits, 1, "只有合规单入档申报");
    assert_eq!(finals_reject, 1, "拒绝单应有 OrderFinal(8)");

    api.join();
    let _ = child.kill();
    let _ = child.wait();
    mock.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
