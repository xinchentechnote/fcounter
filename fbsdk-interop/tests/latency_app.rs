//! M4 全链路时延基准（SDK 视角）：对**运行中的 counter-app 进程**压测。
//!
//! 与 latency_sim.rs（M3 进程内桥）同构，但不再自建柜台——由 `latency_m4.sh`
//! 预先拉起真实 counter-app（ingress→core(风控/记账/WAL)→gw-sse→模拟器），
//! 本 harness 仅作为 SDK 客户端测量端到端时延。
//!
//! ```sh
//! scripts/latency_m4.sh   # 编排：启动模拟器+柜台，预置对手盘，运行本基准
//! ```
//!
//! 环境变量：APP_ADDR（默认 127.0.0.1:9100）、LAT_WARMUP（50）、LAT_N（800）、
//! LAT_BURST（0）、LAT_ID_BASE（200000000）、LAT_CSV。

use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::types::*;
use hft_infra::LatencyHist;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 委托参数默认值：600000 @100（定点 -4）×5 股，买入吃对手盘卖出
/// （规模配平：914 单净耗模拟器资金 ~41 万 < 对手账户的 50 万）。
/// 可经 LAT_MARKET / LAT_SYMBOL / LAT_PX / LAT_QTY 覆盖（深市联测用）。
fn market() -> Market {
    match std::env::var("LAT_MARKET").as_deref() {
        Ok("szse") => Market::Szse,
        _ => Market::Sse,
    }
}
fn symbol() -> u32 {
    std::env::var("LAT_SYMBOL")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600_000)
}
fn px_fixed() -> i64 {
    std::env::var("LAT_PX")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
}
fn qty() -> i64 {
    std::env::var("LAT_QTY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5)
}

struct Rec {
    t_submit: Instant,
    t_after_req: Option<Instant>,
    t_confirm_cb: Option<Instant>,
    t_trade_cb: Option<Instant>,
}

impl Rec {
    fn new(t: Instant) -> Self {
        Rec {
            t_submit: t,
            t_after_req: None,
            t_confirm_cb: None,
            t_trade_cb: None,
        }
    }
}

type Shared = Arc<Mutex<HashMap<u64, Rec>>>;

fn stamp(rec: &Shared, cl: u64, f: impl FnOnce(&mut Rec, Instant)) {
    let t = Instant::now();
    if let Some(r) = rec.lock().unwrap().get_mut(&cl) {
        f(r, t);
    }
}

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
        stamp(&self.rec, t.cl_ord_id.get(), |r, tt| {
            r.t_trade_cb = Some(tt)
        });
        self.trades.fetch_add(1, Ordering::Relaxed);
    }
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}
}

struct Seg {
    name: &'static str,
    hist: LatencyHist,
}

fn ns(a: Instant, b: Instant) -> u64 {
    b.duration_since(a).as_nanos() as u64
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
        order_qty: qty(),
        price: flexbin::Decimal::new(px_fixed(), -4),
        security_id: SecurityID::new(symbol()),
        account_id: AccountID::new(1),
        market: market(),
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

fn build_hists(rec: &Shared, base: u64, skip: u64, n: u64) -> Vec<Seg> {
    let mut segs = vec![
        Seg {
            name: "E2E 委托确认 submit→confirm_cb",
            hist: LatencyHist::new(),
        },
        Seg {
            name: "E2E 成交(全链路) submit→trade_cb",
            hist: LatencyHist::new(),
        },
        Seg {
            name: "SDK 出向 mpsc submit→after_req",
            hist: LatencyHist::new(),
        },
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
            if let Some(b) = r.t_after_req {
                segs[2].hist.record_ns(ns(r.t_submit, b));
            }
        }
    }
    segs
}

fn dump_csv(rec: &Shared, base: u64, skip: u64, n: u64, path: &str) {
    let Ok(mut out) = std::fs::File::create(path) else {
        eprintln!("CSV 打开失败: {path}");
        return;
    };
    let _ = writeln!(out, "cl_ord_id,e2e_confirm_ns,e2e_trade_ns,mpsc_ns");
    let m = rec.lock().unwrap();
    for i in 0..n {
        if let Some(r) = m.get(&(base + skip + i)) {
            let d = |b: Option<Instant>| match b {
                Some(b) => ns(r.t_submit, b).to_string(),
                None => String::new(),
            };
            let _ = writeln!(
                out,
                "{},{},{},{}",
                base + skip + i,
                d(r.t_confirm_cb),
                d(r.t_trade_cb),
                d(r.t_after_req),
            );
        }
    }
    println!("逐单明细已写入 {path}");
}

use std::io::Write as _;

#[test]
#[ignore]
fn latency_m4_app_end_to_end() {
    let app_addr = std::env::var("APP_ADDR").unwrap_or_else(|_| "127.0.0.1:9100".into());
    let warmup = env_u64("LAT_WARMUP", 50);
    let n = env_u64("LAT_N", 800);
    let burst = env_u64("LAT_BURST", 0);
    let base = env_u64("LAT_ID_BASE", 200_000_000);
    let csv = std::env::var("LAT_CSV").ok().filter(|s| !s.is_empty());

    let rec: Shared = Arc::new(Mutex::new(HashMap::new()));
    let connected = Arc::new(AtomicBool::new(false));
    let got_reject = Arc::new(AtomicBool::new(false));
    let confirms = Arc::new(AtomicU32::new(0));
    let trades = Arc::new(AtomicU32::new(0));

    let mut api = FbTraderApi::create();
    api.register_spi(LatSpi {
        rec: Arc::clone(&rec),
        connected: Arc::clone(&connected),
        got_reject: Arc::clone(&got_reject),
        confirms: Arc::clone(&confirms),
        trades: Arc::clone(&trades),
    });
    api.init(&app_addr).expect("SDK init");
    let dl = Instant::now() + Duration::from_secs(5);
    while !connected.load(Ordering::SeqCst) {
        assert!(Instant::now() < dl, "连接 counter-app {app_addr} 超时");
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("已连接 counter-app {app_addr}");

    // ping-pong
    for i in 0..warmup {
        submit_and_wait(&api, &rec, base + i, &got_reject);
    }
    println!("预热 {warmup} 单完成");
    let t0 = Instant::now();
    for i in 0..n {
        submit_and_wait(&api, &rec, base + warmup + i, &got_reject);
    }
    let wall = t0.elapsed().as_secs_f64() * 1000.0;
    print_hists(
        "M4 全链路时延（ping-pong，单笔在途）",
        &build_hists(&rec, base, warmup, n),
        wall,
        n,
    );
    if let Some(p) = &csv {
        dump_csv(&rec, base, warmup, n, p);
    }

    // burst（32/批在途）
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
        let wall = t0.elapsed().as_secs_f64() * 1000.0;
        print_hists(
            "M4 全链路时延（burst，32 单/批在途）",
            &build_hists(&rec, base, warmup + n, burst),
            wall,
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

fn submit_and_wait(api: &FbTraderApi, rec: &Shared, cl: u64, reject: &AtomicBool) {
    let seq = api.next_seq();
    let t0 = Instant::now();
    rec.lock().unwrap().insert(cl, Rec::new(t0));
    api.req_order_insert(new_order(seq, cl)).expect("下单");
    stamp(rec, cl, |r, t| r.t_after_req = Some(t));

    let dl = Instant::now() + Duration::from_secs(5);
    loop {
        if reject.load(Ordering::SeqCst) {
            panic!("cl={cl} 被拒单（检查柜台资金/证券静态表/对手盘流动性）");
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
