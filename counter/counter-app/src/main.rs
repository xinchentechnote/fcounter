//! # counter-app（M4：真实进程组装）
//!
//! 极速柜台进程：配置 → WAL 恢复 → 线程编排（ingress / ingest / core / gw / egress）→ 信号。
//!
//! ```text
//! SDK ──TCP──▶ ingress ──MPSC──▶ ingest ──req──▶ core（去重/风控/冻结/WAL）──to_gw──▶ gw-sse ──▶ 交易所
//!   ◀────────── egress（扇出）◀──eg── 状态机/记账 ◀──rep── 交易所回报 ◀────────────┘
//! ```
//!
//! ingest 是 req 环的唯一生产者（多连接经有界 MPSC 汇聚——SpscRing 单生产者契约）。
//!
//! 服务模式（`duration_ms = 0`，默认）运行至收到信号；限期模式用于测试。
//! WAL 重启恢复（counter-core::recovery）：订单表/资金/持仓/ExecID 全量重演；
//! 启用策略风控时重放同时回灌引擎统计窗口与在途簿。SIGUSR1 触发规则热更。

#![deny(unsafe_code)]
#![deny(missing_docs)]

mod config;
mod pipeline;
mod shutdown;

/// 日志宏：写 stderr，忽略写失败（管道断裂不致命——交易线程绝不因日志崩溃）。
macro_rules! logln {
    ($($arg:tt)*) => {{
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

use config::{BindingConf, Config, FlatConf, GwConf, RiskConf};
use counter_core::recovery;
use counter_core::{LiveStats, OrderManager, PipeEvent, PipelineRings, Termination};
use counter_ingress::{AccountEntry, IngressCfg, IngressServer};
use counter_risk::stage::PreTradeRisk;
use counter_risk::SecurityStatic;
#[cfg(feature = "risk-engine")]
use counter_risk_adapter::{EngineRisk, EngineRiskCfg};
use counter_wal::{WalRecord, WalWriter};
use hft_infra::tsc::TscClock;
use hft_infra::{SeqLock, SpscRing};
use pipeline::{core_loop_real, egress_loop, gw_loop_sse, gw_loop_szse, CoreDeps, IngressPipe};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 终结协议标志链（producer_done 由 ingest 线程在通道排空后置位）。
static TERMINATION: Termination = Termination::new_static();

fn main() {
    let cfg = load_config();
    let _clock = TscClock::global();

    if let Err(e) = shutdown::install() {
        logln!("警告：信号注册失败（Ctrl-C 将不可用）：{e}");
    }

    // ---- 静态表：证券风控表（按 SecurityID 稀疏索引，缺项 fail-closed）----
    let securities = build_securities(&cfg.securities);

    // ---- 策略风控（内嵌引擎；启动期加载失败 fail-fast，不带病运行）----
    let strategy = build_strategy(&cfg.risk);

    // ---- WAL 恢复（§7.1：重演业务事实，全量重建订单/资金/持仓/ExecID）----
    if cfg.wal_path.is_empty() {
        panic!("配置错误：wal.path 不能为空；柜台不允许无持久化运行");
    }
    let records = match counter_wal::read_all_and_repair(&cfg.wal_path) {
        Ok((records, truncated)) => {
            if truncated > 0 {
                logln!("WAL 恢复：已截断损坏尾部 {truncated} 字节");
            }
            records
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("WAL 读取失败 {}：{e}", cfg.wal_path),
    };
    let (mut om, fresh) = if records.is_empty() {
        // 首启：初始资金写入 WAL（重启后由 Deposit 恢复）
        let mut init_wal = WalWriter::open(&cfg.wal_path, cfg.wal_flush_interval_ms)
            .unwrap_or_else(|e| panic!("WAL 打开失败 {}：{e}", cfg.wal_path));
        init_wal.append(&WalRecord::Deposit {
            amount: cfg.initial_cash,
        });
        init_wal
            .stop()
            .unwrap_or_else(|e| panic!("初始资金 WAL 持久化失败：{e}"));
        let mut om = OrderManager::new(
            securities,
            cfg.initial_cash,
            cfg.rate_per_sec,
            cfg.rate_burst,
        );
        if let Some(s) = strategy {
            om.with_strategy(s);
        }
        (om, true)
    } else {
        logln!("WAL 恢复：{} 条记录重演（{}）", records.len(), cfg.wal_path);
        let om = recovery::rebuild(
            securities,
            cfg.rate_per_sec,
            cfg.rate_burst,
            &records,
            strategy,
        );
        logln!("{}", recovery::daily_summary(&om));
        (om, false)
    };
    om.warmup_strategy();

    // ---- 组件 ----
    let wal = Arc::new(
        WalWriter::open(&cfg.wal_path, cfg.wal_flush_interval_ms)
            .unwrap_or_else(|e| panic!("WAL 打开失败 {}：{e}", cfg.wal_path)),
    );
    let ingress = Arc::new(
        IngressServer::bind(IngressCfg {
            bind_addr: cfg.ingress_bind.clone(),
            accounts: cfg
                .bindings
                .iter()
                .map(|b: &BindingConf| AccountEntry {
                    account_id: b.account_id,
                    market: fcp_proto::types::Market::from_raw(b.market_raw),
                    account_code: b.account_code.clone(),
                })
                .collect(),
            auth_token: cfg.ingress_auth_token.clone(),
            trade_date: today_trade_date(),
        })
        .expect("ingress 绑定失败"),
    );
    let addr = ingress.local_addr().unwrap();
    // 就绪行写 stdout（供编排方/测试抓取端口）；忽略写失败
    let _ = writeln!(std::io::stdout(), "counter-app M4 启动：ingress {addr}");
    let _ = std::io::stdout().flush();
    let mk_list = cfg
        .gws
        .iter()
        .map(|g| format!("{}:{}", g.exchange, g.addr))
        .collect::<Vec<_>>()
        .join(" + ");
    logln!(
        "counter-app M4：gw {mk_list}，WAL {}（{}），资金 {}，证券 {} 只",
        cfg.wal_path,
        if fresh { "新建" } else { "已恢复" },
        cfg.initial_cash as f64 / 1e4,
        cfg.securities.len(),
    );

    let cap = 1usize << cfg.ring_pow2.clamp(4, 16);
    let rings = Arc::new(PipelineRings {
        req: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        to_gw: [
            SpscRing::<PipeEvent>::with_capacity_pow2(cap),
            SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        ],
        rep: [
            SpscRing::<PipeEvent>::with_capacity_pow2(cap),
            SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        ],
        eg: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
    });
    let live = Arc::new(SeqLock::new(LiveStats::default()));

    // ---- 线程编排 ----
    let (qtx, qrx) = std::sync::mpsc::channel::<pipeline::QueryReq>();
    let (atx, arx) = std::sync::mpsc::channel::<pipeline::AdminReq>();
    let (req_tx, req_rx) = std::sync::mpsc::sync_channel::<PipeEvent>(cap);
    let risk_live = Arc::new(SeqLock::new(counter_risk::stage::RiskStageStats::default()));

    // ingest：req 环唯一生产者（多连接经 MPSC 汇聚，修 SpscRing 单生产者契约）
    let ingest_hdl = spawn_named("ingest", None, {
        let rings = Arc::clone(&rings);
        move || pipeline::ingest_loop(req_rx, &rings, &TERMINATION)
    });

    let ingress_hdl = spawn_named("ingress", None, {
        let (ingress, seq) = (
            Arc::clone(&ingress),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        );
        move || {
            let pipe = IngressPipe { req_tx, seq, qtx };
            let _ = ingress.run(pipe);
        }
    });

    // 每个配置的网关节一根 gw 线程（idx = market_index：sse→0，szse→1）
    let mut gw_hdls = Vec::new();
    let mut enabled = [false; 2];
    for gwc in &cfg.gws {
        let pin = match gwc.exchange.as_str() {
            "szse" => cfg.pin_gw_szse.or(cfg.pin_gw),
            _ => cfg.pin_gw_sse.or(cfg.pin_gw),
        };
        match gwc.exchange.as_str() {
            "szse" => {
                let session_cfg = counter_gw_szse::SessionCfg {
                    account_id: gwc.account.clone(),
                    submitting_pbuid: gwc.biz_pbu.clone(),
                    heart_btint: gwc.heart_bt_int as i32,
                    ..counter_gw_szse::SessionCfg::default()
                };
                let addr = gwc.addr.clone();
                let rings = Arc::clone(&rings);
                enabled[1] = true;
                gw_hdls.push(spawn_named("gw-szse", pin, move || {
                    gw_loop_szse(&addr, session_cfg, &rings, 1, &TERMINATION)
                }));
            }
            _ => {
                let session_cfg = counter_gw_sse::SessionCfg {
                    account: gwc.account.clone(),
                    biz_pbu: gwc.biz_pbu.clone(),
                    heart_bt_int: gwc.heart_bt_int,
                    ..counter_gw_sse::SessionCfg::default()
                };
                let td = if gwc.trade_date != 0 {
                    gwc.trade_date
                } else {
                    today_trade_date()
                };
                let addr = gwc.addr.clone();
                let rings = Arc::clone(&rings);
                enabled[0] = true;
                gw_hdls.push(spawn_named("gw-sse", pin, move || {
                    gw_loop_sse(&addr, session_cfg, td, &rings, 0, &TERMINATION)
                }));
            }
        }
    }

    // 市场门控：未配置网关的市场，申报 fail-closed 本地拒绝——
    // 否则会被压入一根没有消费者的环：SDK 已收到受理、资金已冻结，订单却永不到达交易所，
    // 堆满后 check-then-pop 的余量归零，整个申报入口卡死
    om.with_markets(enabled);

    let core_hdl = spawn_named("core", cfg.pin_core, {
        let (rings, live, risk_live) = (
            Arc::clone(&rings),
            Arc::clone(&live),
            Arc::clone(&risk_live),
        );
        let markets = cfg
            .gws
            .iter()
            .map(|g: &GwConf| {
                if g.exchange == "szse" {
                    fcp_proto::types::Market::Szse
                } else {
                    fcp_proto::types::Market::Sse
                }
            })
            .collect();
        let mut deps = CoreDeps {
            om,
            wal,
            qrx,
            arx,
            risk_live,
            markets,
        };
        move || {
            let stats = core_loop_real(&mut deps, &rings, &live, &TERMINATION);
            // Core 退出：stop = 停刷盘线程排空 + 刷净（文件内顺序 = 入队顺序；
            // 勿在 stop 前调 flush_now——与存活的刷盘线程并发写会乱序）
            if let Ok(mut w) = Arc::try_unwrap(deps.wal) {
                if let Err(e) = w.stop() {
                    logln!("WAL 停机持久化失败：{e}");
                }
            }
            stats
        }
    });

    let egress_done = Arc::new(AtomicBool::new(false));
    let eg_hdl = spawn_named("egress", None, {
        let (rings, ingress, done) = (
            Arc::clone(&rings),
            Arc::clone(&ingress),
            Arc::clone(&egress_done),
        );
        move || egress_loop(&rings, &ingress, &done)
    });

    // ---- 主循环：统计打印 / 规则热更 / 信号或限期退出 ----
    let start = Instant::now();
    let deadline = (cfg.duration_ms > 0).then(|| start + Duration::from_millis(cfg.duration_ms));
    let print_every = Duration::from_millis(cfg.print_interval_ms.max(100));
    let mut last_print = Instant::now();
    loop {
        // SIGTERM/SIGINT 落在 shutdown::SHUTDOWN（信号处理器写入），
        // pipeline::SHUTDOWN 是排空链路的旗——服务模式此前只看后者，信号停不掉
        if pipeline::SHUTDOWN.load(Ordering::Relaxed) || shutdown::requested() {
            break;
        }
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            break;
        }
        // SIGUSR1 → 风控规则热更（core 事件边界执行；加载失败保旧包）
        if shutdown::take_reload_request() {
            reload_risk_package(&atx, &cfg.risk.package);
        }
        if last_print.elapsed() >= print_every {
            let snap = live.load();
            let rs = risk_live.load();
            logln!(
                "[{:6.1}s] orders_in={} reports_in={} forwarded={} | risk: eval={} pass={} warn={} block={} shadow_block={} budget={} halted={}",
                start.elapsed().as_secs_f64(),
                snap.orders_in,
                snap.reports_in,
                snap.forwarded,
                rs.evaluated,
                rs.pass,
                rs.warn,
                rs.block,
                rs.shadow_block,
                rs.budget_exceeded,
                rs.halted,
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // ---- 停机：逐级排空（SHUTDOWN → ingest 置 producer_done → to_gw_done → gw_rep_done）----
    logln!("停机中……");
    pipeline::SHUTDOWN.store(true, Ordering::Release);
    let stats = core_hdl.join().expect("core 线程崩溃");
    let mut gw_n = 0u64;
    for h in gw_hdls {
        gw_n += h.join().expect("gw 线程崩溃");
    }
    egress_done.store(true, Ordering::Release);
    let eg_n = eg_hdl.join().expect("egress 线程崩溃");
    let ing_n = ingest_hdl.join().unwrap_or(0);

    logln!("==== M4 运行总结 ====");
    logln!(
        "耗时 {:.1}s；core {stats:?}；gw 转发 {gw_n}；egress 扇出 {eg_n}；ingest 转发 {ing_n}",
        start.elapsed().as_secs_f64()
    );
    let _ = ingress_hdl; // ingress 随连接生命周期管理（stop 后 accept 循环退出）
    ingress.stop();
}

/// 构建策略风控阶段（内嵌引擎形态；配置缺失/包加载失败 = 进程退出，不带病运行）。
#[cfg(feature = "risk-engine")]
fn build_strategy(risk: &RiskConf) -> Option<Box<dyn PreTradeRisk>> {
    match risk.mode.as_str() {
        "shadow" | "enforce" => {}
        other => {
            if other != "off" {
                logln!("配置错误：risk.mode={other}（应为 off|shadow|enforce），策略风控不启用");
            }
            return None;
        }
    }
    if risk.package.is_empty() {
        logln!(
            "配置错误：risk.mode={} 但未配置 risk.package，进程退出（fail-fast）",
            risk.mode
        );
        std::process::exit(1);
    }
    let package_toml = match std::fs::read_to_string(&risk.package) {
        Ok(s) => s,
        Err(e) => {
            logln!(
                "规则包读取失败 {}：{e}，进程退出（fail-fast）",
                risk.package
            );
            std::process::exit(1);
        }
    };
    let ec = EngineRiskCfg {
        package_toml,
        package_path: risk.package.clone(),
        shadow: risk.mode == "shadow",
        budget_ns: risk.budget_us.saturating_mul(1_000),
        fail_closed_budget: risk.fail_closed,
    };
    match EngineRisk::new(&ec) {
        Ok(e) => {
            logln!(
                "策略风控已启用：mode={} package={} version={} budget={}μs fail_closed_budget={}",
                risk.mode,
                risk.package,
                e.package_version(),
                risk.budget_us,
                risk.fail_closed
            );
            Some(Box::new(e))
        }
        Err(e) => {
            logln!(
                "规则包加载失败 {}：{e}，进程退出（fail-fast）",
                risk.package
            );
            std::process::exit(1);
        }
    }
}

/// 无引擎形态：`mode != off` 的配置与二进制能力不匹配 = fail-fast（配置错误，
/// 不允许静默降级为无风控运行）。
#[cfg(not(feature = "risk-engine"))]
fn build_strategy(risk: &RiskConf) -> Option<Box<dyn PreTradeRisk>> {
    if risk.mode != "off" {
        logln!(
            "配置错误：risk.mode={} 需要内嵌风控引擎构建（cargo build --features risk-engine），进程退出（fail-fast）",
            risk.mode
        );
        std::process::exit(1);
    }
    None
}

/// 触发规则热更并等待 core 应答（主线程冷路径；结果由 core 打日志）。
fn reload_risk_package(atx: &std::sync::mpsc::Sender<pipeline::AdminReq>, package: &str) {
    let (tx, rx) = std::sync::mpsc::channel();
    let req = pipeline::AdminReq::ReloadRisk {
        path: package.to_string(),
        resp: tx,
    };
    if atx.send(req).is_err() {
        logln!("[risk] 规则热更失败：core 通道已断开");
        return;
    }
    match rx.recv_timeout(Duration::from_secs(5)) {
        Ok(Ok(())) => {}
        Ok(Err(e)) => logln!("[risk] 规则热更失败（保留旧包）：{e}"),
        Err(_) => logln!("[risk] 规则热更超时（core 未应答）"),
    }
}

/// 当天交易日（YYYYMMDD，本地 UTC 日历日；撮合模拟器无时区语义）。
fn today_trade_date() -> u32 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let z = (secs / 86400) as i64 + 719_468; // civil_from_days（Hinnant）
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    ((y as u64) * 10_000 + (m as u64) * 100 + d as u64) as u32
}

/// 构建证券静态表（按 SecurityID 稀疏索引）。
fn build_securities(list: &[config::SecurityConf]) -> Vec<Option<SecurityStatic>> {
    let max = list.iter().map(|s| s.security_id).max().unwrap_or(0) as usize;
    let mut v = vec![None; max + 1];
    for s in list {
        v[s.security_id as usize] = Some(SecurityStatic {
            tick_size: s.tick_size,
            lot_size: s.lot_size,
            limit_up: s.limit_up,
            limit_down: s.limit_down,
            trading_status: s.trading_status,
        });
    }
    v
}

fn spawn_named<F, T>(name: &str, pin: Option<u64>, f: F) -> std::thread::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let name = name.to_string();
    std::thread::Builder::new()
        .name(name.clone())
        .spawn(move || {
            if let Some(core) = pin {
                if let Err(e) = hft_infra::pin::pin_current_thread(core as usize) {
                    logln!(
                        "提示：线程 {name} 绑核 {core} 失败（{e}；macOS/ARM 不支持，Linux 生产环境应成功）"
                    );
                }
            }
            f()
        })
        .expect("线程创建失败")
}

/// 命令行与配置文件合并，优先级：默认值 < 配置文件 < 命令行。
/// 任何配置层面的异常（文件不可读 / 解析失败 / 参数缺值或非法）一律 fail-fast：
/// 静默回退默认值等于在交易链路上带病运行。
fn load_config() -> Config {
    let args: Vec<String> = std::env::args().collect();
    let take_value = |i: &mut usize| -> Option<String> {
        *i += 1;
        args.get(*i).cloned()
    };
    let mut cfg = Config::default();
    // 第零遍：多市场配置校验（旧键不做兼容，直接 fail-fast）
    let check_conf = |c: &config::FlatConf| {
        if c.get("gw.exchange").is_some() {
            logln!("配置错误：旧版 [gw] 单市场配置已移除，请改用 [gw.sse] / [gw.szse] 嵌套节，进程退出");
            std::process::exit(1);
        }
        for m in ["sse", "szse"] {
            if c.has_prefix(&format!("gw.{m}")) && c.get(&format!("gw.{m}.addr")).is_none() {
                logln!("配置错误：[gw.{m}] 节缺少 addr，进程退出");
                std::process::exit(1);
            }
        }
    };
    // 第一遍：--config（可多个，后者生效）
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--config" {
            let path = take_value(&mut i).unwrap_or_else(|| {
                logln!("--config 缺少文件路径，进程退出（fail-fast）");
                std::process::exit(1);
            });
            match std::fs::read_to_string(&path) {
                Ok(text) => match FlatConf::parse(&text) {
                    Ok(c) => {
                        check_conf(&c);
                        cfg = Config::from_conf(&c);
                    }
                    Err(e) => {
                        logln!(
                            "配置解析错误 {path}（第 {} 行）：{}，进程退出（fail-fast）",
                            e.line,
                            e.msg
                        );
                        std::process::exit(1);
                    }
                },
                Err(e) => {
                    logln!("配置读取失败 {path}：{e}，进程退出（fail-fast）");
                    std::process::exit(1);
                }
            }
        }
        i += 1;
    }
    // 第二遍：命令行覆盖
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                let _ = take_value(&mut i);
            }
            "--duration-ms" => match take_value(&mut i).and_then(|v| v.parse::<u64>().ok()) {
                Some(v) => cfg.duration_ms = v,
                None => {
                    logln!("--duration-ms 需要一个非负整数参数，进程退出（fail-fast）");
                    std::process::exit(1);
                }
            },
            "--help" | "-h" => {
                logln!(
                    "用法：counter-app [--config <file>] [--duration-ms N]\n\
                     服务模式：duration_ms=0（默认），Ctrl-C 优雅停机"
                );
                std::process::exit(0);
            }
            other => {
                logln!("未知参数 {other}（--help 查看用法），进程退出（fail-fast）");
                std::process::exit(1);
            }
        }
        i += 1;
    }
    if cfg.gws.is_empty() {
        logln!("配置错误：未配置任何市场网关（[gw.sse] / [gw.szse] 至少一个），进程退出");
        std::process::exit(1);
    }
    cfg
}
