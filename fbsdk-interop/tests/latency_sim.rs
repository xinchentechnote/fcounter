//! 全链路时延基准：SDK ↔ 柜台桥 ↔ GW(SSE) ↔ exchange-simulator-rs。
//!
//! 拓扑与 full_loop 一致，把下游从 counter-gw-mock 换成真实撮合模拟器
//! （默认 127.0.0.1:9010，HTTP 预置对手盘 127.0.0.1:8080），逐单测量：
//!
//! ```text
//! submit ─▶ ingress 解码 ─▶ bridge 组包/GW 发出 ─▶ 交易所受理 ─▶ 撮合成交回报 ─▶ 回报下发 SDK 回调
//! ```
//!
//! 运行前提：exchange-simulator-rs 已启动（`scripts/latency_e2e.sh` 负责编排，
//! 且已清除 WAL 保证订单号不冲突）。默认 `#[ignore]`，不依赖外部服务。
//!
//! ```sh
//! cargo test --release -p fbsdk-rt --test latency_sim -- --ignored --nocapture
//! ```
//!
//! 环境变量：
//! * `SIM_HTTP_ADDR`（默认 127.0.0.1:8080）模拟器 HTTP，预置对手盘用
//! * `SIM_SSE_ADDR`（默认 127.0.0.1:9010）模拟器 SSE 二进制网关
//! * `LAT_WARMUP`（默认 50）预热单数（不计入统计）
//! * `LAT_N`（默认 500）ping-pong 正式样本数
//! * `LAT_BURST`（默认 0）burst 模式总单数（32 单/批，批内全速、批间等成交）
//! * `LAT_ID_BASE`（默认 100000000）ClOrdID 基址（模拟器订单号全局去重）
//! * `LAT_CSV`（默认空）逐单明细 CSV 输出路径

use counter_gw_sse::mapping;
use counter_gw_sse::session::{GwState, Normalized, SseGwSession};
use counter_gw_sse::SessionCfg;
use counter_ingress::{AccountEntry, IngressCfg, IngressHandler, IngressServer, Report};
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::types::*;
use hft_infra::LatencyHist;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------- 场景常量

/// 测试标的（symbol_data.csv 首行，baseScaleK=100）
const SYMBOL: u32 = 600000;
/// 委托价（SSE 定点 i64 刻度；与 HTTP /place 同刻度）
const PX_FIXED: i64 = 1000;
/// 每单股数（≤100 股为最小申报单位的大量级余量，重点在时延而非合规）
const QTY: i64 = 10;
/// 柜台下游会话使用的模拟器资金账户（account_data.csv：现金 500,000）
const COUNTER_UID: &str = "10002";
/// 对手盘资金账户（现金 10,000,000，挂限价买单提供流动性）
const MAKER_UID: u64 = 10003;
/// 对手盘挂单号（脚本保证 WAL 已清，模拟器订单号全局去重）
const MAKER_ORDER_ID: u64 = 900_001;
/// 对手盘挂单总量（冻结 9,500,000 < 现金 10,000,000）
const MAKER_SIZE: i64 = 9500;

// ---------------------------------------------------------------- 记录

/// 逐单各跳打点。
#[derive(Clone, Copy)]
struct Rec {
    t_submit: Instant,
    t_after_req: Option<Instant>,
    t_ingress_in: Option<Instant>,
    t_gw_sent: Option<Instant>,
    t_confirm_gw: Option<Instant>,
    t_trade_gw: Option<Instant>,
    t_confirm_cb: Option<Instant>,
    t_trade_cb: Option<Instant>,
}

impl Rec {
    fn new(t: Instant) -> Self {
        Rec {
            t_submit: t,
            t_after_req: None,
            t_ingress_in: None,
            t_gw_sent: None,
            t_confirm_gw: None,
            t_trade_gw: None,
            t_confirm_cb: None,
            t_trade_cb: None,
        }
    }
}

type Shared = Arc<Mutex<HashMap<u64, Rec>>>;

fn stamp(rec: &Shared, cl: u64, f: impl FnOnce(&mut Rec, Instant)) {
    let t = Instant::now(); // 先打点再拿锁：锁等待不计入段时延
    if let Some(r) = rec.lock().unwrap().get_mut(&cl) {
        f(r, t);
    }
}

// ---------------------------------------------------------------- SDK 回调

struct LatSpi {
    rec: Shared,
    connected: Arc<AtomicBool>,
    got_reject: Arc<AtomicBool>,
    confirms: Arc<AtomicU32>,
    trades: Arc<AtomicU32>,
}

impl TraderSpi for LatSpi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, r: &str) {
        eprintln!("[sdk] 断开: {r}");
    }
    fn on_order_confirm(&mut self, c: &OrderConfirm) {
        if c.exec_type == ExecType::OrderReject {
            self.got_reject.store(true, Ordering::SeqCst);
        }
        stamp(&self.rec, c.cl_ord_id.get(), |r, t| {
            r.t_confirm_cb = Some(t)
        });
        self.confirms.fetch_add(1, Ordering::Relaxed);
    }
    fn on_trade(&mut self, t: &Trade) {
        stamp(&self.rec, t.cl_ord_id.get(), |r, t| r.t_trade_cb = Some(t));
        self.trades.fetch_add(1, Ordering::Relaxed);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
}

// ---------------------------------------------------------------- 柜台桥

#[derive(Clone)]
struct SimBridge {
    gw: Arc<Mutex<SseGwSession>>,
    cfg: SessionCfg,
    ingress: Arc<IngressServer>,
    rec: Shared,
    got_xchg_reject: Arc<AtomicBool>,
}

impl IngressHandler for SimBridge {
    fn on_order(&mut self, order: NewOrderSingle) {
        let cl = order.cl_ord_id.get();
        stamp(&self.rec, cl, |r, t| r.t_ingress_in = Some(t));

        let mut g = self.gw.lock().unwrap();
        if let Err(e) = g.send_nos(&order) {
            eprintln!("[bridge] GW 发送失败 cl={cl}: {e}");
            return;
        }
        stamp(&self.rec, cl, |r, t| r.t_gw_sent = Some(t));

        // 收交易所回报：受理 Confirm → 成交 Report（本场景全成，各一条）
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut fb_seq = 0u64;
        while Instant::now() < deadline {
            fb_seq += 1;
            match g.recv_normalized(Duration::from_millis(1000), fb_seq) {
                Ok(Some(Normalized::Confirm(c))) => {
                    stamp(&self.rec, cl, |r, t| r.t_confirm_gw = Some(t));
                    let fc = mapping::confirm_from_sse(&c, fb_seq, &self.cfg);
                    let _ = self.ingress.broadcast(Report::Confirm(fc));
                }
                Ok(Some(Normalized::Report(r))) => {
                    stamp(&self.rec, cl, |r, t| r.t_trade_gw = Some(t));
                    let ft = mapping::report_from_sse(&r, fb_seq, &self.cfg);
                    let _ = self.ingress.broadcast(Report::Trade(ft));
                    return;
                }
                Ok(Some(Normalized::OrderReject(r))) => {
                    stamp(&self.rec, cl, |r, t| r.t_confirm_gw = Some(t));
                    eprintln!("[bridge] 交易所拒单 cl={cl} reason={}", r.ord_rej_reason);
                    let fc = mapping::order_reject_from_sse(&r, fb_seq, &self.cfg);
                    let _ = self.ingress.broadcast(Report::Confirm(fc));
                    self.got_xchg_reject.store(true, Ordering::SeqCst);
                    return;
                }
                Ok(Some(_)) => {}
                Ok(None) => {}
                Err(e) => {
                    eprintln!("[bridge] GW 接收失败 cl={cl}: {e}");
                    return;
                }
            }
        }
        eprintln!("[bridge] 等交易所回报超时 cl={cl}");
    }

    fn on_cancel(&mut self, _c: fcp_proto::business::order_cancel::OrderCancel) {}
}

// ---------------------------------------------------------------- HTTP 助手（模拟器预置对手盘）

fn http_call(addr: &str, method: &str, path: &str, body: Option<&str>) -> String {
    let mut s = TcpStream::connect(addr).expect("连接模拟器 HTTP");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    resp
}

fn wait_health(addr: &str) {
    let dl = Instant::now() + Duration::from_secs(15);
    while Instant::now() < dl {
        let resp = http_call(addr, "GET", "/health", None);
        if resp.contains("ok") {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    panic!("模拟器 {addr} 健康检查超时");
}

/// 预置对手盘：MAKER_UID 挂 GTC 限价买 QTY 基数大单（流动性池）。
fn preplace_maker(addr: &str) {
    let body = format!(
        r#"{{"order_id":{MAKER_ORDER_ID},"user_id":{MAKER_UID},"action":"1","order_type":"GTC","price":{PX_FIXED},"size":{MAKER_SIZE},"symbol":{SYMBOL}}}"#
    );
    let resp = http_call(addr, "POST", "/place", Some(&body));
    assert!(
        resp.contains(r#""accepted":true"#),
        "对手盘挂单失败: {resp}"
    );
}

// ---------------------------------------------------------------- 测量辅助

struct Seg {
    name: &'static str,
    hist: LatencyHist,
}

impl Seg {
    fn new(name: &'static str) -> Self {
        Seg {
            name,
            hist: LatencyHist::new(),
        }
    }
}

fn ns(a: Instant, b: Instant) -> u64 {
    b.duration_since(a).as_nanos() as u64
}

/// 由逐单记录累计各段直方图（cl ∈ [base+skip, base+skip+n)）。
fn build_hists(rec: &Shared, base: u64, skip: u64, n: u64) -> Vec<Seg> {
    let mut segs = vec![
        Seg::new("E2E 委托确认 submit→confirm_cb"),
        Seg::new("E2E 成交(全链路) submit→trade_cb"),
        Seg::new("① SDK→柜台解码 submit→ingress_in"),
        Seg::new("② 柜台桥处理+GW发出 ingress_in→gw_sent"),
        Seg::new("③ 交易所受理RTT gw_sent→confirm_gw"),
        Seg::new("④ 受理→成交回报 confirm_gw→trade_gw"),
        Seg::new("⑤ 回报下发至SDK回调 trade_gw→trade_cb"),
    ];
    let m = rec.lock().unwrap();
    for i in 0..n {
        if let Some(r) = m.get(&(base + skip + i)) {
            if let Some(b) = r.t_confirm_cb {
                segs[0].hist.record_ns(ns(r.t_submit, b));
            }
            if let Some(b) = r.t_trade_cb {
                segs[1].hist.record_ns(ns(r.t_submit, b));
            }
            if let Some(b) = r.t_ingress_in {
                segs[2].hist.record_ns(ns(r.t_submit, b));
            }
            if let (Some(a), Some(b)) = (r.t_ingress_in, r.t_gw_sent) {
                segs[3].hist.record_ns(ns(a, b));
            }
            if let (Some(a), Some(b)) = (r.t_gw_sent, r.t_confirm_gw) {
                segs[4].hist.record_ns(ns(a, b));
            }
            if let (Some(a), Some(b)) = (r.t_confirm_gw, r.t_trade_gw) {
                segs[5].hist.record_ns(ns(a, b));
            }
            if let (Some(a), Some(b)) = (r.t_trade_gw, r.t_trade_cb) {
                segs[6].hist.record_ns(ns(a, b));
            }
        }
    }
    segs
}

fn print_hists(title: &str, segs: &[Seg], wall_ms: f64, n: u64) {
    println!("\n== {title} ==");
    println!(
        "{:<38} {:>6} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>10}",
        "段(μs)", "count", "min", "p50", "p90", "p99", "p999", "max", "mean"
    );
    for s in segs {
        let f = |v: Option<u64>| v.unwrap_or(0) as f64 / 1000.0;
        println!(
            "{:<38} {:>6} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>10.2}",
            s.name,
            s.hist.count(),
            f(s.hist.min()),
            f(s.hist.percentile(0.50)),
            f(s.hist.percentile(0.90)),
            f(s.hist.percentile(0.99)),
            f(s.hist.percentile(0.999)),
            f(s.hist.max()),
            f(s.hist.mean().map(|m| m as u64)),
        );
    }
    if wall_ms > 0.0 {
        println!(
            "吞吐: {:.0} 单/秒（{} 单 / {wall_ms:.1} ms 墙钟）",
            n as f64 * 1000.0 / wall_ms,
            n
        );
    }
}

fn dump_csv(rec: &Shared, base: u64, skip: u64, n: u64, path: &str) {
    let Ok(mut out) = std::fs::File::create(path) else {
        eprintln!("CSV 打开失败: {path}");
        return;
    };
    let _ = writeln!(
        out,
        "cl_ord_id,e2e_confirm_ns,e2e_trade_ns,mpsc_ns,ingress_ns,bridge_ns,xchg_confirm_ns,xchg_trade_ns,report_ns"
    );
    let m = rec.lock().unwrap();
    for i in 0..n {
        if let Some(r) = m.get(&(base + skip + i)) {
            let d = |a: Option<Instant>, b: Option<Instant>| match (a, b) {
                (Some(a), Some(b)) => ns(a, b).to_string(),
                _ => String::new(),
            };
            let _ = writeln!(
                out,
                "{},{},{},{},{},{},{},{},{}",
                base + skip + i,
                d(Some(r.t_submit), r.t_confirm_cb),
                d(Some(r.t_submit), r.t_trade_cb),
                d(Some(r.t_submit), r.t_after_req),
                d(r.t_after_req, r.t_ingress_in),
                d(r.t_ingress_in, r.t_gw_sent),
                d(r.t_gw_sent, r.t_confirm_gw),
                d(r.t_confirm_gw, r.t_trade_gw),
                d(r.t_trade_gw, r.t_trade_cb),
            );
        }
    }
    println!("逐单明细已写入 {path}");
}

// ---------------------------------------------------------------- 主测试

fn env_u64(key: &str, dflt: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(dflt)
}

fn new_order(seq: u64, cl: u64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: seq,
        cl_ord_id: ClOrdID::new(cl),
        order_qty: QTY,
        price: flexbin::Decimal::new(PX_FIXED, -4),
        security_id: SecurityID::new(SYMBOL),
        account_id: AccountID::new(1),
        market: Market::Sse,
        side: Side::Sell,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

/// 发单并等待该单成交回调到达（ping-pong）。
fn submit_and_wait(
    api: &FbTraderApi,
    rec: &Shared,
    cl: u64,
    reject: &AtomicBool,
    xchg_reject: &AtomicBool,
) {
    let seq = api.next_seq();
    let t0 = Instant::now();
    rec.lock().unwrap().insert(cl, Rec::new(t0));
    api.req_order_insert(new_order(seq, cl)).expect("下单");
    stamp(rec, cl, |r, t| r.t_after_req = Some(t));

    let dl = Instant::now() + Duration::from_secs(5);
    loop {
        if reject.load(Ordering::SeqCst) {
            panic!("cl={cl} 被拒单（检查模拟器账户/订单号状态）");
        }
        if xchg_reject.load(Ordering::SeqCst) {
            panic!("cl={cl} 被交易所拒绝（对手盘流动性耗尽？）");
        }
        let done = rec
            .lock()
            .unwrap()
            .get(&cl)
            .and_then(|r| r.t_trade_cb)
            .is_some();
        if done {
            return;
        }
        if Instant::now() > dl {
            panic!("cl={cl} 成交回报超时");
        }
        std::thread::sleep(Duration::from_micros(50));
    }
}

#[test]
#[ignore]
fn latency_e2e_with_exchange_simulator() {
    let http_addr = std::env::var("SIM_HTTP_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let sse_addr = std::env::var("SIM_SSE_ADDR").unwrap_or_else(|_| "127.0.0.1:9010".into());
    let warmup = env_u64("LAT_WARMUP", 50);
    let n = env_u64("LAT_N", 500);
    let burst = env_u64("LAT_BURST", 0);
    let base = env_u64("LAT_ID_BASE", 100_000_000);
    let csv = std::env::var("LAT_CSV").ok().filter(|s| !s.is_empty());

    // 1. 模拟器就绪 + 预置对手盘流动性
    wait_health(&http_addr);
    preplace_maker(&http_addr);
    println!(
        "模拟器就绪：HTTP {http_addr}，SSE {sse_addr}；对手盘已挂 {MAKER_SIZE}@{PX_FIXED} {SYMBOL}"
    );

    // 2. GW → 模拟器（柜台下游会话）
    let cfg = SessionCfg {
        account: COUNTER_UID.to_string(),
        heart_bt_int: 30,
        ..SessionCfg::default()
    };
    let gw = SseGwSession::connect(&sse_addr, cfg.clone(), 20261008).expect("GW→模拟器");
    assert_eq!(gw.state(), GwState::Ready);
    let gw = Arc::new(Mutex::new(gw));

    // 3. Ingress（柜台接入）
    let ingress = Arc::new(
        IngressServer::bind(IngressCfg {
            bind_addr: "127.0.0.1:0".to_string(),
            accounts: vec![AccountEntry {
                account_id: 1,
                market: Market::Sse,
                account_code: "A123456789".to_string(),
            }],
            ..Default::default()
        })
        .expect("ingress bind"),
    );
    let addr = ingress.local_addr().unwrap();

    // 4. SDK → Ingress
    let rec: Shared = Arc::new(Mutex::new(HashMap::new()));
    let connected = Arc::new(AtomicBool::new(false));
    let got_reject = Arc::new(AtomicBool::new(false));
    let got_xchg_reject = Arc::new(AtomicBool::new(false));
    let confirms = Arc::new(AtomicU32::new(0));
    let trades = Arc::new(AtomicU32::new(0));

    let spi = LatSpi {
        rec: Arc::clone(&rec),
        connected: Arc::clone(&connected),
        got_reject: Arc::clone(&got_reject),
        confirms: Arc::clone(&confirms),
        trades: Arc::clone(&trades),
    };
    let mut api = FbTraderApi::create();
    api.register_spi(spi);
    api.init(&addr).expect("SDK init");

    let dl = Instant::now() + Duration::from_secs(3);
    while !connected.load(Ordering::SeqCst) {
        assert!(Instant::now() < dl, "SDK 连接超时");
        std::thread::sleep(Duration::from_millis(5));
    }

    // 5. 柜台桥线程
    let bridge = SimBridge {
        gw: Arc::clone(&gw),
        cfg: cfg.clone(),
        ingress: Arc::clone(&ingress),
        rec: Arc::clone(&rec),
        got_xchg_reject: Arc::clone(&got_xchg_reject),
    };
    let _hdl = std::thread::Builder::new()
        .name("ingress".into())
        .spawn(move || {
            let _ = ingress.run(bridge);
        })
        .unwrap();

    // 6. 预热（建立各级缓存/连接热身，不计入统计）
    for i in 0..warmup {
        submit_and_wait(&api, &rec, base + i, &got_reject, &got_xchg_reject);
    }
    println!("预热 {warmup} 单完成");

    // 7. ping-pong：单笔在途，逐单测量
    let t0 = Instant::now();
    for i in 0..n {
        submit_and_wait(&api, &rec, base + warmup + i, &got_reject, &got_xchg_reject);
    }
    let wall_pingpong_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let segs = build_hists(&rec, base, warmup, n);
    print_hists(
        "全链路时延（ping-pong，单笔在途）",
        &segs,
        wall_pingpong_ms,
        n,
    );
    if let Some(p) = &csv {
        dump_csv(&rec, base, warmup, n, p);
    }

    // 8. burst：批量在途（32/批，受对手盘资金冻结约束）
    if burst > 0 {
        const BATCH: u64 = 32;
        let t0 = Instant::now();
        let mut done = 0u64;
        while done < burst {
            let cnt = BATCH.min(burst - done);
            let mut cls = Vec::with_capacity(cnt as usize);
            for j in 0..cnt {
                let cl = base + warmup + n + done + j;
                let seq = api.next_seq();
                rec.lock().unwrap().insert(cl, Rec::new(Instant::now()));
                api.req_order_insert(new_order(seq, cl)).expect("下单");
                stamp(&rec, cl, |r, t| r.t_after_req = Some(t));
                cls.push(cl);
            }
            let dl = Instant::now() + Duration::from_secs(10);
            loop {
                let all = {
                    let m = rec.lock().unwrap();
                    cls.iter()
                        .all(|cl| m.get(cl).and_then(|r| r.t_trade_cb).is_some())
                };
                if all {
                    break;
                }
                assert!(Instant::now() < dl, "burst 批成交超时");
                assert!(!got_reject.load(Ordering::SeqCst), "burst 拒单");
                std::thread::sleep(Duration::from_micros(100));
            }
            done += cnt;
        }
        let wall_burst_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let segs = build_hists(&rec, base, warmup + n, burst);
        print_hists(
            "全链路时延（burst，32 单/批在途）",
            &segs,
            wall_burst_ms,
            burst,
        );
    }

    println!(
        "\n回报统计: confirms={} trades={}（预期 {}）",
        confirms.load(Ordering::Relaxed),
        trades.load(Ordering::Relaxed),
        warmup + n + burst
    );

    api.join();
}
