//! # counter-app（M4：真实进程组装）
//!
//! 极速柜台进程：配置 → WAL 恢复 → 线程编排（ingress / core / gw / egress）→ 信号。
//!
//! ```text
//! SDK ──TCP──▶ ingress ──req──▶ core（去重/风控/冻结/WAL）──to_gw──▶ gw-sse ──▶ 交易所
//!   ◀───────── egress（扇出）◀──eg── 状态机/记账 ◀──rep── 交易所回报 ◀──────────┘
//! ```
//!
//! 服务模式（`duration_ms = 0`，默认）运行至收到信号；限期模式用于测试。
//! WAL 重启恢复（counter-core::recovery）：订单表/资金/持仓/ExecID 全量重演。

#![deny(unsafe_code)]
#![deny(missing_docs)]

mod config;
mod pipeline;
mod shutdown;

/// 日志宏：写 stderr，忽略写失败（交易线程绝不因日志崩溃）。
macro_rules! logln {
    ($($arg:tt)*) => {{
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

use config::{BindingConf, Config, FlatConf};
use counter_core::recovery;
use counter_core::{LiveStats, OrderManager, PipeEvent, PipelineRings, Termination};
use counter_ingress::{AccountEntry, IngressCfg, IngressServer};
use counter_risk::SecurityStatic;
use counter_wal::{WalRecord, WalWriter};
use hft_infra::tsc::TscClock;
use hft_infra::{SeqLock, SpscRing};
use pipeline::{core_loop_real, egress_loop, gw_loop_sse, gw_loop_szse, CoreDeps, IngressPipe};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 终结协议标志链（逐级排空承诺；信号触发后由主线程置 producer_done）。
static TERMINATION: Termination = Termination::new_static();

fn main() {
    let cfg = load_config();
    let _clock = TscClock::global();

    if let Err(e) = shutdown::install() {
        logln!("警告：信号注册失败（Ctrl-C 将不可用）：{e}");
    }

    // ---- 静态表：证券风控表（按 SecurityID 稀疏索引，缺项 fail-closed）----
    let securities = build_securities(&cfg.securities);

    // ---- WAL 恢复（§7.1：重演业务事实，全量重建订单/资金/持仓/ExecID）----
    let records = counter_wal::read_all(&cfg.wal_path).unwrap_or_default();
    let (om, fresh) = if records.is_empty() {
        // 首启：初始资金写入 WAL（重启后由 Deposit 恢复）
        if !cfg.wal_path.is_empty() {
            if let Ok(mut w) = WalWriter::open(&cfg.wal_path, cfg.wal_flush_interval_ms) {
                w.append(&WalRecord::Deposit {
                    amount: cfg.initial_cash,
                });
                let _ = w.flush_now();
                let _ = w.stop();
            }
        }
        (
            OrderManager::new(
                securities,
                cfg.initial_cash,
                cfg.rate_per_sec,
                cfg.rate_burst,
            ),
            true,
        )
    } else {
        logln!("WAL 恢复：{} 条记录重演（{}）", records.len(), cfg.wal_path);
        let om = recovery::rebuild(securities, cfg.rate_per_sec, cfg.rate_burst, &records);
        logln!("{}", recovery::daily_summary(&om));
        (om, false)
    };

    // ---- 组件 ----
    let wal = match WalWriter::open(&cfg.wal_path, cfg.wal_flush_interval_ms) {
        Ok(w) => Arc::new(w),
        Err(e) => {
            logln!(
                "WAL 打开失败 {path}：{e}（持久化关闭，继续运行）",
                path = cfg.wal_path
            );
            Arc::new(WalWriter::open("/dev/null", cfg.wal_flush_interval_ms).expect("/dev/null"))
        }
    };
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
            auth_token: String::new(), // 令牌认证接入在 SDK 侧补齐（SdkConfig.token 已预留）
            trade_date: today_trade_date(),
        })
        .expect("ingress 绑定失败"),
    );
    let addr = ingress.local_addr().unwrap();
    // 就绪行写 stdout（供编排方/测试抓取端口）；忽略写失败
    let _ = writeln!(std::io::stdout(), "counter-app M4 启动：ingress {addr}");
    let _ = std::io::stdout().flush();
    logln!(
        "counter-app M4：gw {}:{}（交易日 {}），WAL {}（{}），资金 {}，证券 {} 只",
        cfg.gw_exchange,
        cfg.gw_addr,
        cfg.gw_trade_date,
        cfg.wal_path,
        if fresh { "新建" } else { "已恢复" },
        cfg.initial_cash as f64 / 1e4,
        cfg.securities.len(),
    );

    let cap = 1usize << cfg.ring_pow2.clamp(4, 16);
    let rings = Arc::new(PipelineRings {
        req: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        to_gw: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        rep: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
        eg: SpscRing::<PipeEvent>::with_capacity_pow2(cap),
    });
    let live = Arc::new(SeqLock::new(LiveStats::default()));

    // ---- 线程编排 ----
    let (qtx, qrx) = std::sync::mpsc::channel::<pipeline::QueryReq>();
    let ingress_hdl = spawn_named("ingress", None, {
        let (rings, ingress) = (Arc::clone(&rings), Arc::clone(&ingress));
        move || {
            let pipe = IngressPipe {
                rings,
                seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                qtx,
            };
            let _ = ingress.run(pipe);
        }
    });

    let gw_hdl = match cfg.gw_exchange.as_str() {
        "szse" => spawn_named("gw-szse", cfg.pin_gw, {
            let rings = Arc::clone(&rings);
            let session_cfg = counter_gw_szse::SessionCfg {
                account_id: cfg.gw_account.clone(),
                submitting_pbuid: cfg.gw_biz_pbu.clone(),
                heart_btint: cfg.gw_heart_bt_int as i32,
                ..counter_gw_szse::SessionCfg::default()
            };
            let addr = cfg.gw_addr.clone();
            move || gw_loop_szse(&addr, session_cfg, &rings, &TERMINATION)
        }),
        _ => spawn_named("gw-sse", cfg.pin_gw, {
            let rings = Arc::clone(&rings);
            let session_cfg = counter_gw_sse::SessionCfg {
                account: cfg.gw_account.clone(),
                biz_pbu: cfg.gw_biz_pbu.clone(),
                heart_bt_int: cfg.gw_heart_bt_int,
                ..counter_gw_sse::SessionCfg::default()
            };
            let td = if cfg.gw_trade_date != 0 {
                cfg.gw_trade_date
            } else {
                today_trade_date()
            };
            let addr = cfg.gw_addr.clone();
            move || gw_loop_sse(&addr, session_cfg, td, &rings, &TERMINATION)
        }),
    };

    let core_hdl = spawn_named("core", cfg.pin_core, {
        let (rings, live) = (Arc::clone(&rings), Arc::clone(&live));
        let mut deps = CoreDeps {
            om,
            wal,
            qrx,
            market: if cfg.gw_exchange == "szse" {
                fcp_proto::types::Market::Szse
            } else {
                fcp_proto::types::Market::Sse
            },
        };
        move || {
            let stats = core_loop_real(&mut deps, &rings, &live, &TERMINATION);
            // Core 退出：WAL 排空落盘并停止后台刷盘线程
            if let Ok(mut w) = Arc::try_unwrap(deps.wal) {
                let _ = w.flush_now();
                let _ = w.stop();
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

    // ---- 主循环：统计打印 / 信号或限期退出 ----
    let start = Instant::now();
    let deadline = (cfg.duration_ms > 0).then(|| start + Duration::from_millis(cfg.duration_ms));
    let print_every = Duration::from_millis(cfg.print_interval_ms.max(100));
    let mut last_print = Instant::now();
    loop {
        if pipeline::SHUTDOWN.load(Ordering::Relaxed) {
            break;
        }
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            break;
        }
        if last_print.elapsed() >= print_every {
            let snap = live.load();
            logln!(
                "[{:6.1}s] orders_in={} reports_in={} forwarded={}",
                start.elapsed().as_secs_f64(),
                snap.orders_in,
                snap.reports_in,
                snap.forwarded
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // ---- 停机：逐级排空（producer_done → to_gw_done → gw_rep_done）----
    logln!("停机中……");
    TERMINATION.producer_done.store(true, Ordering::Release);
    pipeline::SHUTDOWN.store(true, Ordering::Release);
    let stats = core_hdl.join().expect("core 线程崩溃");
    let gw_n = gw_hdl.join().expect("gw 线程崩溃");
    egress_done.store(true, Ordering::Release);
    let eg_n = eg_hdl.join().expect("egress 线程崩溃");

    logln!("==== M4 运行总结 ====");
    logln!(
        "耗时 {:.1}s；core {stats:?}；gw 转发 {gw_n}；egress 扇出 {eg_n}",
        start.elapsed().as_secs_f64()
    );
    let _ = ingress_hdl; // ingress 随连接生命周期管理（stop 后 accept 循环退出）
    ingress.stop();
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
fn load_config() -> Config {
    let args: Vec<String> = std::env::args().collect();
    let take_value = |i: &mut usize| -> Option<String> {
        *i += 1;
        args.get(*i).cloned()
    };
    let mut cfg = Config::default();
    // 第一遍：--config（可多个，后者生效）
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--config" {
            if let Some(path) = take_value(&mut i) {
                match std::fs::read_to_string(&path) {
                    Ok(text) => match FlatConf::parse(&text) {
                        Ok(c) => cfg = Config::from_conf(&c),
                        Err(e) => {
                            logln!("配置解析错误（第 {} 行）：{}，使用默认值", e.line, e.msg)
                        }
                    },
                    Err(e) => logln!("配置读取失败 {path}：{e}，使用默认值"),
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
            "--duration-ms" => {
                if let Some(v) = take_value(&mut i).and_then(|v| v.parse().ok()) {
                    cfg.duration_ms = v;
                }
            }
            "--help" | "-h" => {
                logln!(
                    "用法：counter-app [--config <file>] [--duration-ms N]\n\
                     服务模式：duration_ms=0（默认），Ctrl-C 优雅停机"
                );
                std::process::exit(0);
            }
            other => logln!("未知参数 {other}（--help 查看用法）"),
        }
        i += 1;
    }
    cfg
}
