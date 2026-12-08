//! M4 真实管道：ingress 适配 / GW 线程 / Core 真循环 / Egress。
//!
//! 拓扑（counter-design.md §2.1，数据面全同步 + SPSC 无锁）：
//!
//! ```text
//! SDK ──TCP──▶ ingress 线程 ──req──▶ core 线程 ──to_gw──▶ gw 线程 ──TCP──▶ 交易所
//!   ◀──Egress(eg 环消费→broadcast) ◀──eg── ①去重②风控③冻结④登记  ◀──rep── 交易所回报
//! ```
//!
//! * Core：`OrderManager::submit_order`（去重/限频/风控六项/冻结/登记）→ 受理确认
//!   先回 SDK（不等交易所）→ WAL 追加（组提交异步刷盘）→ 转发 GW
//! * GW：交易所回报归一化为 FCP `Copy` 消息 → rep 环（热路径零分配）
//! * Egress：回报扇出（ReplayStore 续传窗口 + 每连接写线程，counter-ingress）

#![deny(unsafe_code)]
#![deny(missing_docs)]

/// 日志宏：写 stderr，忽略写失败（管道断裂不致命——交易线程绝不因日志崩溃）。
macro_rules! logln {
    ($($arg:tt)*) => {{
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

use counter_core::OrderManager;
use counter_core::{
    LiveStats, PipeEvent, PipelineRings, RepPayload, ReqPayload, Termination, KIND_ORDER,
    KIND_REPORT,
};
use counter_gw_sse::mapping as sse_mapping;
use counter_gw_sse::session::{GwState, Normalized as SseNormalized, SseGwSession};
use counter_gw_sse::SessionCfg as SseSessionCfg;
use counter_gw_szse::mapping as szse_mapping;
use counter_gw_szse::session::{
    GwState as SzseGwState, Normalized as SzseNormalized, SzseGwSession,
};
use counter_gw_szse::SessionCfg as SzseSessionCfg;
use counter_ingress::{
    AccountSnapshot, IngressHandler, IngressServer, OrderSnapshot, PositionSnapshot, Report,
    TradeSnapshot,
};
use counter_risk::stage::RiskStageStats;
use counter_wal::{WalRecord, WalWriter};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::types::ExecType;
use hft_infra::SeqLock;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 停机请求（信号触发；ingress 适配器据此拒绝新申报，GW 据此退出重连）。
pub static SHUTDOWN: AtomicBool = AtomicBool::new(false);

/// 查询请求（M4e 冷路径：ingress 连接线程 → core 消息请求 → 快照回传）。
///
/// 设计 §2.1「消息请求」式：core 独占 OrderManager，每轮循环限额处理查询、
/// 现场快照，经 oneshot 回传——热路径数据结构零共享、零锁。
pub enum QueryReq {
    /// 资金查询（account_id=0 全部）
    Account {
        /// 账户（0=全部）
        account_id: u32,
        /// 应答通道
        resp: std::sync::mpsc::Sender<Vec<AccountSnapshot>>,
    },
    /// 持仓查询（security_id=0 全部）
    Position {
        /// 账户（0=全部）
        account_id: u32,
        /// 证券（0=全部）
        security_id: u32,
        /// 应答通道
        resp: std::sync::mpsc::Sender<Vec<PositionSnapshot>>,
    },
    /// 当日委托查询（cl_ord_id=0 全部）
    Order {
        /// 订单号（0=全部）
        cl_ord_id: u64,
        /// 应答通道
        resp: std::sync::mpsc::Sender<Vec<OrderSnapshot>>,
    },
    /// 当日成交查询（cl_ord_id=0 / exec_id=0 全部）
    Trade {
        /// 订单号（0=全部）
        cl_ord_id: u64,
        /// 成交编号（0=全部）
        exec_id: u64,
        /// 应答通道
        resp: std::sync::mpsc::Sender<Vec<TradeSnapshot>>,
    },
}

/// 每轮循环处理查询请求上限（冷路径不挤占热路径）。
const QUERIES_PER_ITER: usize = 8;

// ---------------------------------------------------------------- Ingress 适配

/// ingress → ingest 的有界 MPSC（多连接线程生产、单一 ingest 线程消费）。
///
/// 契约（hft-infra SpscRing 单生产者）：**req 环只允许 ingest 线程 push**——
/// 历史实现由各连接线程直接 push 共享环，多连接下是对称索引的数据竞争；
/// 现各连接线程推入本通道，由 [`ingest_loop`] 作为环的唯一生产者串行入环。
#[derive(Clone)]
pub struct IngressPipe {
    /// 申报向有界通道（容量 = 环容量；满 = core 慢，自旋等待不丢申报）
    pub req_tx: std::sync::mpsc::SyncSender<PipeEvent>,
    /// seq 计数（多连接共享，原子分配保证全局唯一）
    pub seq: Arc<std::sync::atomic::AtomicU64>,
    /// 查询请求通道（→ core）
    pub qtx: std::sync::mpsc::Sender<QueryReq>,
}

impl IngressPipe {
    /// 发送查询请求并等待快照（冷路径阻塞；core 失联/超时返回空）。
    fn query<T: Send + 'static>(
        &self,
        build: impl FnOnce(std::sync::mpsc::Sender<Vec<T>>) -> QueryReq,
    ) -> Vec<T> {
        let (tx, rx) = std::sync::mpsc::channel();
        if self.qtx.send(build(tx)).is_err() {
            return Vec::new();
        }
        rx.recv_timeout(Duration::from_secs(2)).unwrap_or_default()
    }

    /// 申报入通道（背压：满即自旋——慢消费者阻塞 ingress，不丢申报）。
    fn submit(&self, ev: PipeEvent) {
        while self.req_tx.try_send(ev).is_err() && !SHUTDOWN.load(Ordering::Relaxed) {
            std::hint::spin_loop();
        }
    }
}

impl IngressHandler for IngressPipe {
    fn on_order(&mut self, order: NewOrderSingle) {
        if SHUTDOWN.load(Ordering::Relaxed) {
            return; // 停机窗口内拒收（SDK 侧无受理回报自然超时重试）
        }
        let seq = self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ev = PipeEvent {
            seq,
            kind: KIND_ORDER,
            t0: hft_infra::tsc::now_ticks(),
            req: ReqPayload::Nos(order),
            ..PipeEvent::default()
        };
        self.submit(ev);
    }

    fn on_cancel(&mut self, cancel: OrderCancel) {
        if SHUTDOWN.load(Ordering::Relaxed) {
            return;
        }
        let seq = self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ev = PipeEvent {
            seq,
            kind: KIND_ORDER,
            t0: hft_infra::tsc::now_ticks(),
            req: ReqPayload::Cancel(cancel),
            ..PipeEvent::default()
        };
        self.submit(ev);
    }

    fn query_account(&mut self, account_id: u32) -> Vec<AccountSnapshot> {
        self.query(|resp| QueryReq::Account { account_id, resp })
    }

    fn query_position(&mut self, account_id: u32, security_id: u32) -> Vec<PositionSnapshot> {
        self.query(|resp| QueryReq::Position {
            account_id,
            security_id,
            resp,
        })
    }

    fn query_order(&mut self, cl_ord_id: u64) -> Vec<OrderSnapshot> {
        self.query(|resp| QueryReq::Order { cl_ord_id, resp })
    }

    fn query_trade(&mut self, cl_ord_id: u64, exec_id: u64) -> Vec<TradeSnapshot> {
        self.query(|resp| QueryReq::Trade {
            cl_ord_id,
            exec_id,
            resp,
        })
    }
}

/// 管理指令（冷路径：控制面 → core 事件边界执行）。
pub enum AdminReq {
    /// 热更策略风控规则包（path 空 = 用适配器默认路径；加载失败保旧包）
    ReloadRisk {
        /// 规则包路径（空 = 默认）
        path: String,
        /// 应答通道
        resp: std::sync::mpsc::Sender<Result<(), String>>,
    },
}

/// 每轮循环处理管理指令上限（冷路径不挤占热路径）。
const ADMIN_PER_ITER: usize = 4;

/// **单一 ingest 线程**：MPSC 排空 → req 环唯一生产者。
///
/// 终结协议：本线程退出时置 `producer_done`（通道排空后 core 才承诺 gw）——
/// 停机顺序：主线程置 SHUTDOWN → 连接线程停止投递 → 通道排空 → 置 producer_done。
/// 返回排空转发的事件数。
pub fn ingest_loop(
    rx: std::sync::mpsc::Receiver<PipeEvent>,
    rings: &PipelineRings,
    term: &Termination,
) -> u64 {
    let mut n = 0u64;
    loop {
        match rx.try_recv() {
            Ok(ev) => {
                // 环满自旋（原 on_order 语义：不丢申报）
                while !rings.req.push(ev) && !SHUTDOWN.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
                n += 1;
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if SHUTDOWN.load(Ordering::Relaxed) {
                    term.producer_done.store(true, Ordering::Release);
                    return n;
                }
                std::hint::spin_loop();
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                term.producer_done.store(true, Ordering::Release);
                return n;
            }
        }
    }
}

// ---------------------------------------------------------------- GW 线程

/// GW 线程（读写分离 + 断线重连）：连接（指数退避重试）→ `try_clone` 拆分 →
/// 发送线程专职消费 to_gw（订单一到即发，不再被接收轮询窗口遮挡），
/// 接收线程专职收回报（数据到达即醒，超时仅用于停机检查粒度）。
///
/// 终结/重连协议（§3.6.2 / §7.2）：core `to_gw_done` 且排空 → 发送线程正常退出
/// → 接收线程排空 rep 后正常退出 → 会话终结；**运行期异常断开** → 协调器退避
/// 后重连重建收发线程（⚠ 分区 ReportIndex 同步补发为 M5 缺口——重连后的在途单
/// 状态以交易所后续回报收敛，可能需要依赖撤单重试策略）。
pub fn gw_loop_sse(
    addr: &str,
    cfg: SseSessionCfg,
    trade_date: u32,
    rings: &Arc<PipelineRings>,
    idx: usize,
    term: &'static Termination,
) -> u64 {
    let mut total = 0u64;
    let mut backoff = Duration::from_secs(1);
    loop {
        if SHUTDOWN.load(Ordering::Relaxed) {
            term.gw_rep_done[idx].store(true, Ordering::Release);
            return total;
        }
        let session = loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                term.gw_rep_done[idx].store(true, Ordering::Release);
                return total;
            }
            match SseGwSession::connect(addr, cfg.clone(), trade_date) {
                Ok(s) => {
                    backoff = Duration::from_secs(1);
                    break s;
                }
                Err(e) => {
                    logln!(
                        "[gw] 连接交易所 {addr} 失败：{e}，{}ms 后重试",
                        backoff.as_millis()
                    );
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        };
        assert_eq!(session.state(), GwState::Ready, "GW 登录未就绪");
        logln!("[gw] 交易所会话就绪（读写分离）：{addr}");

        // 拆分：本体作出向，克隆体作入向（共享 socket、独立读缓冲）
        let mut recv_half = session.try_clone().expect("GW 会话克隆失败");
        let mut send_half = session;
        let send_done = Arc::new(AtomicBool::new(false));

        let recv_hdl = std::thread::Builder::new()
            .name("gw-sse-recv".to_string())
            .spawn({
                let send_done = Arc::clone(&send_done);
                let cfg = cfg.clone();
                let rings = Arc::clone(rings);
                move || gw_sse_recv_loop(&mut recv_half, &cfg, idx, &rings, &send_done)
            })
            .expect("gw-sse-recv 线程创建失败");

        let (sent, normal) = gw_sse_send_loop(&mut send_half, &cfg, idx, rings, term, &send_done);
        let (received, recv_normal) = recv_hdl.join().unwrap_or((0, false));
        total += sent;
        logln!("[gw] 会话收发统计：发 {sent} / 收 {received}");
        if normal && recv_normal {
            term.gw_rep_done[idx].store(true, Ordering::Release);
            return total;
        }
        // 异常断开：退避后重连（分区同步补发为 M5 缺口，见函数头注释）
        logln!("[gw] 连接异常断开，{}ms 后重连", backoff.as_millis());
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

/// SSE 发送循环：to_gw → 交易所（订单一到即发；空闲自旋，hft 数据面风格）。
/// 返回 `(发送数, 是否正常终结)`（to_gw_done 排空 = 正常；发送失败 = 异常）。
#[allow(clippy::needless_pass_by_ref_mut)]
fn gw_sse_send_loop(
    session: &mut SseGwSession,
    cfg: &SseSessionCfg,
    idx: usize,
    rings: &PipelineRings,
    term: &Termination,
    send_done: &AtomicBool,
) -> (u64, bool) {
    let _ = cfg;
    let mut n = 0u64;
    let mut last_heartbeat = Instant::now();
    let heartbeat_every = Duration::from_secs((cfg.heart_bt_int as u64 / 2).max(1));
    let mut batch = [PipeEvent::default(); 32];
    loop {
        let mut did_work = false;
        let got = rings.to_gw[idx].pop_slice(&mut batch);
        for ev in &mut batch[..got] {
            ev.t_gw_in = hft_infra::tsc::now_ticks();
            let r = match ev.req {
                ReqPayload::Nos(ref m) => session.send_nos(m),
                ReqPayload::Cancel(ref m) => session.send_cancel(m),
                ReqPayload::Noop => Ok(()),
            };
            if let Err(e) = r {
                logln!("[gw] 发送失败（连接失效）：{e}");
                send_done.store(true, Ordering::Release);
                return (n, false);
            }
            n += 1;
            did_work = true;
        }
        if last_heartbeat.elapsed() >= heartbeat_every {
            let _ = session.send_heartbeat();
            last_heartbeat = Instant::now();
        }
        if term.to_gw_done[idx].load(Ordering::Acquire) && rings.to_gw[idx].is_empty() {
            send_done.store(true, Ordering::Release);
            return (n, true);
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// SSE 接收循环：交易所回报 → 归一化 → rep[idx]（专职收帧；20ms 超时仅为停机检查粒度）。
/// 返回 `(回报数, 是否正常终结)`（send_done 且 rep 排空 = 正常；IO 失败 = 异常）。
#[allow(clippy::needless_pass_by_ref_mut)]
fn gw_sse_recv_loop(
    session: &mut SseGwSession,
    cfg: &SseSessionCfg,
    idx: usize,
    rings: &PipelineRings,
    send_done: &AtomicBool,
) -> (u64, bool) {
    let mut n = 0u64;
    loop {
        let mut did_work = false;
        if rings.rep[idx].free_space() > 0 {
            match session.recv_normalized(Duration::from_millis(20), 0) {
                Ok(Some(frame)) => {
                    if let Some(payload) = normalize_sse(&frame, cfg) {
                        let ev = PipeEvent {
                            kind: KIND_REPORT,
                            t_gw_in: hft_infra::tsc::now_ticks(),
                            rep: payload,
                            ..PipeEvent::default()
                        };
                        while !rings.rep[idx].push(ev) {
                            std::hint::spin_loop();
                        }
                        n += 1;
                    }
                    did_work = true;
                }
                Ok(None) => {}
                Err(e) => {
                    logln!("[gw] 接收失败（连接失效）：{e}");
                    return (n, false);
                }
            }
        }
        // 发送侧完成且回报排空 → 本会话回报阶段完成（在途帧窗口与 v1 语义一致）
        if send_done.load(Ordering::Acquire) && rings.rep[idx].is_empty() {
            return (n, true);
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// SZSE GW 线程（读写分离 + 断线重连，与 [`gw_loop_sse`] 同构；深市协议）。
pub fn gw_loop_szse(
    addr: &str,
    cfg: SzseSessionCfg,
    rings: &Arc<PipelineRings>,
    idx: usize,
    term: &'static Termination,
) -> u64 {
    let mut total = 0u64;
    let mut backoff = Duration::from_secs(1);
    loop {
        if SHUTDOWN.load(Ordering::Relaxed) {
            term.gw_rep_done[idx].store(true, Ordering::Release);
            return total;
        }
        let session = loop {
            if SHUTDOWN.load(Ordering::Relaxed) {
                term.gw_rep_done[idx].store(true, Ordering::Release);
                return total;
            }
            match SzseGwSession::connect(addr, cfg.clone()) {
                Ok(s) => {
                    backoff = Duration::from_secs(1);
                    break s;
                }
                Err(e) => {
                    logln!(
                        "[gw-szse] 连接交易所 {addr} 失败：{e}，{}ms 后重试",
                        backoff.as_millis()
                    );
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        };
        assert_eq!(session.state(), SzseGwState::Ready, "GW 登录未就绪");
        logln!("[gw-szse] 交易所会话就绪（读写分离）：{addr}");

        let mut recv_half = session.try_clone().expect("GW 会话克隆失败");
        let mut send_half = session;
        let send_done = Arc::new(AtomicBool::new(false));

        let recv_hdl = std::thread::Builder::new()
            .name("gw-szse-recv".to_string())
            .spawn({
                let send_done = Arc::clone(&send_done);
                let cfg = cfg.clone();
                let rings = Arc::clone(rings);
                move || gw_szse_recv_loop(&mut recv_half, &cfg, idx, &rings, &send_done)
            })
            .expect("gw-szse-recv 线程创建失败");

        let (sent, normal) = gw_szse_send_loop(&mut send_half, &cfg, idx, rings, term, &send_done);
        let (received, recv_normal) = recv_hdl.join().unwrap_or((0, false));
        total += sent;
        logln!("[gw-szse] 会话收发统计：发 {sent} / 收 {received}");
        if normal && recv_normal {
            term.gw_rep_done[idx].store(true, Ordering::Release);
            return total;
        }
        logln!("[gw-szse] 连接异常断开，{}ms 后重连", backoff.as_millis());
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

/// SZSE 发送循环。
/// 返回 `(发送数, 是否正常终结)`。
#[allow(clippy::needless_pass_by_ref_mut)]
fn gw_szse_send_loop(
    session: &mut SzseGwSession,
    cfg: &SzseSessionCfg,
    idx: usize,
    rings: &PipelineRings,
    term: &Termination,
    send_done: &AtomicBool,
) -> (u64, bool) {
    let mut n = 0u64;
    let mut last_heartbeat = Instant::now();
    let heartbeat_every = Duration::from_secs((cfg.heart_btint.unsigned_abs() as u64 / 2).max(1));
    let mut batch = [PipeEvent::default(); 32];
    loop {
        let mut did_work = false;
        let got = rings.to_gw[idx].pop_slice(&mut batch);
        for ev in &mut batch[..got] {
            ev.t_gw_in = hft_infra::tsc::now_ticks();
            let r = match ev.req {
                ReqPayload::Nos(ref m) => session.send_nos(m),
                ReqPayload::Cancel(ref m) => session.send_cancel(m),
                ReqPayload::Noop => Ok(()),
            };
            if let Err(e) = r {
                logln!("[gw-szse] 发送失败（连接失效）：{e}");
                send_done.store(true, Ordering::Release);
                return (n, false);
            }
            n += 1;
            did_work = true;
        }
        if last_heartbeat.elapsed() >= heartbeat_every {
            let _ = session.send_heartbeat();
            last_heartbeat = Instant::now();
        }
        if term.to_gw_done[idx].load(Ordering::Acquire) && rings.to_gw[idx].is_empty() {
            send_done.store(true, Ordering::Release);
            return (n, true);
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// SZSE 接收循环。返回 `(回报数, 是否正常终结)`。
#[allow(clippy::needless_pass_by_ref_mut)]
fn gw_szse_recv_loop(
    session: &mut SzseGwSession,
    cfg: &SzseSessionCfg,
    idx: usize,
    rings: &PipelineRings,
    send_done: &AtomicBool,
) -> (u64, bool) {
    let mut n = 0u64;
    loop {
        let mut did_work = false;
        if rings.rep[idx].free_space() > 0 {
            match session.recv_normalized(Duration::from_millis(20)) {
                Ok(Some(frame)) => {
                    if let Some(payload) = normalize_szse(&frame, cfg) {
                        let ev = PipeEvent {
                            kind: KIND_REPORT,
                            t_gw_in: hft_infra::tsc::now_ticks(),
                            rep: payload,
                            ..PipeEvent::default()
                        };
                        while !rings.rep[idx].push(ev) {
                            std::hint::spin_loop();
                        }
                        n += 1;
                    }
                    did_work = true;
                }
                Ok(None) => {}
                Err(e) => {
                    logln!("[gw-szse] 接收失败（连接失效）：{e}");
                    return (n, false);
                }
            }
        }
        if send_done.load(Ordering::Acquire) && rings.rep[idx].is_empty() {
            return (n, true);
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// 沪市归一化回报 → FCP 回报载荷（热路径零分配：fin-proto 结构体 → `Copy` 消息）。
fn normalize_sse(n: &SseNormalized, cfg: &SseSessionCfg) -> Option<RepPayload> {
    match n {
        SseNormalized::Confirm(c) => Some(RepPayload::Confirm(sse_mapping::confirm_from_sse(
            c, 0, cfg,
        ))),
        SseNormalized::Report(r) => {
            Some(RepPayload::Trade(sse_mapping::report_from_sse(r, 0, cfg)))
        }
        SseNormalized::CancelReject(c) => Some(RepPayload::CancelReject(
            sse_mapping::cancel_reject_from_sse(c, 0),
        )),
        SseNormalized::OrderReject(r) => Some(RepPayload::Confirm(
            sse_mapping::order_reject_from_sse(r, 0, cfg),
        )),
        SseNormalized::PlatformState(_) | SseNormalized::Other(_) => None, // M4 不处理
    }
}

/// 深市归一化回报 → FCP 回报载荷。
fn normalize_szse(n: &SzseNormalized, cfg: &SzseSessionCfg) -> Option<RepPayload> {
    match n {
        SzseNormalized::Confirm(c) => {
            Some(RepPayload::Confirm(szse_mapping::confirm_from_szse(c, 0)))
        }
        SzseNormalized::Report(r) => {
            Some(RepPayload::Trade(szse_mapping::report_from_szse(r, 0, cfg)))
        }
        SzseNormalized::CancelReject(c) => Some(RepPayload::CancelReject(
            szse_mapping::cancel_reject_from_szse(c, 0),
        )),
        SzseNormalized::BusinessReject(r) => Some(RepPayload::Confirm(
            szse_mapping::business_reject_from_szse(r, 0),
        )),
        SzseNormalized::PlatformState(_) | SzseNormalized::Other(_) => None, // M4 不处理
    }
}

// ---------------------------------------------------------------- Core 线程

/// Core 线程依赖集合。
pub struct CoreDeps {
    /// 订单管理器（去重/限频/风控/记账/状态机，M4d）
    pub om: OrderManager,
    /// WAL（组提交后台刷盘；Arc 由 Core 独占，退出时 try_unwrap 排空停机）
    pub wal: Arc<WalWriter>,
    /// 查询请求接收端（M4e 冷路径）
    pub qrx: std::sync::mpsc::Receiver<QueryReq>,
    /// 管理指令接收端（规则热更等冷路径）
    pub arx: std::sync::mpsc::Receiver<AdminReq>,
    /// 策略风控统计（热线程写、冷侧 SeqLock 读）
    pub risk_live: Arc<SeqLock<RiskStageStats>>,
    /// 本进程接入的市场（资金查询快照按市场各出一行；来自配置网关节）
    pub markets: Vec<fcp_proto::types::Market>,
}

/// Core 真循环（M4）：req→申报主流程 / rep→回报推进 / eg→Egress。
///
/// 终结协议与 M1 相同：`producer_done`+req 排空 → `to_gw_done`；
/// `gw_rep_done`+rep 排空 → 退出。全程 check-then-pop 非阻塞（无环互等）。
pub fn core_loop_real(
    deps: &mut CoreDeps,
    rings: &PipelineRings,
    live: &SeqLock<LiveStats>,
    term: &Termination,
) -> LiveStats {
    let CoreDeps {
        om,
        wal,
        qrx,
        arx,
        risk_live,
        markets,
    } = deps;
    let (producer_done, to_gw_done, gw_rep_done) =
        (&term.producer_done, &term.to_gw_done, &term.gw_rep_done);
    // 终局只等已配置市场的网关：未配置的下标没有网关线程，其排空旗永远不会被置位
    let active = [
        markets.contains(&fcp_proto::types::Market::Sse),
        markets.contains(&fcp_proto::types::Market::Szse),
    ];
    let mut stats = LiveStats::default();
    let mut req_batch = [PipeEvent::default(); 32];
    let mut rep_batch = [PipeEvent::default(); 32];
    let mut publish = 0u32;
    let mut wal_failed = false;

    loop {
        let mut did_work = false;
        if !wal_failed {
            if let Err(e) = wal.check_health() {
                wal_failed = true;
                logln!("[fatal] WAL 组提交失败，停止接收新申报：{e}");
                SHUTDOWN.store(true, Ordering::Release);
            }
        }

        // ⓪ 查询请求（M4e 冷路径）：限额处理，快照自 Core 独占的 OrderManager
        for _ in 0..QUERIES_PER_ITER {
            match qrx.try_recv() {
                Ok(req) => answer_query(om, markets, req),
                Err(_) => break,
            }
        }

        // ⓪' 管理指令（冷路径）：规则热更等，core 事件边界执行
        for _ in 0..ADMIN_PER_ITER {
            match arx.try_recv() {
                Ok(AdminReq::ReloadRisk { path, resp }) => {
                    let r = match om.strategy_mut() {
                        Some(s) => s.reload(&path),
                        None => Err("策略风控未启用".into()),
                    };
                    match &r {
                        Ok(()) => logln!("[risk] 规则热更成功（{}）", display_path(&path)),
                        Err(e) => logln!(
                            "[risk] 规则热更失败，保留旧包（{}）：{e}",
                            display_path(&path)
                        ),
                    }
                    let _ = resp.send(r);
                }
                Err(_) => break,
            }
        }

        // ⓪'' 策略风控指令排空（引擎规则产出；v1 记日志，批量撤单编排待接）
        if let Some(s) = om.strategy_mut() {
            for d in s.take_directives() {
                logln!(
                    "[risk] 引擎指令：kind={} target={} ttl={}s",
                    d.kind,
                    d.target,
                    d.ttl_s
                );
            }
        }

        // ① 申报向：req → 申报主流程 → to_gw + eg(受理确认)
        let want = rings
            .to_gw
            .iter()
            .map(|r| r.free_space())
            .min()
            .unwrap_or(0)
            .min(req_batch.len());
        if want > 0 {
            let n = rings.req.pop_slice(&mut req_batch[..want]);
            for ev in &mut req_batch[..n] {
                stats.orders_in += 1;
                let oidx = match &ev.req {
                    ReqPayload::Nos(m) => counter_core::market_index(m.market.raw()),
                    ReqPayload::Cancel(m) => counter_core::market_index(m.market.raw()),
                    ReqPayload::Noop => 0,
                };
                if oidx == 0 {
                    stats.orders_in_sse += 1;
                } else {
                    stats.orders_in_szse += 1;
                }
                did_work = true;
                if wal_failed {
                    // WAL 已失效：只为完成终结协议排空输入，不再改变订单状态、回 SDK
                    // 受理或转发交易所。客户端连接随后随进程停机断开，可安全重试。
                    continue;
                }
                match ev.req {
                    ReqPayload::Nos(m) => {
                        let midx = counter_core::market_index(m.market.raw());
                        let fixed_px = sse_mapping::dec_to_fixed(m.price, -4);
                        match om.submit_order(&m) {
                            counter_core::SubmitOutcome::Accept => {
                                wal.append(&WalRecord::OrderSubmitted {
                                    market: m.market.raw(),
                                    cl_ord_id: m.cl_ord_id.get(),
                                    security_id: m.security_id.get(),
                                    side: m.side.raw(),
                                    price: fixed_px,
                                    qty: m.order_qty,
                                });
                                // 按市场路由转发交易所（check-then-pop 保证 push 成功）
                                let _ = rings.to_gw[midx].push(*ev);
                                // 受理确认先回 SDK（不等交易所）
                                let confirm = accept_confirm(&m);
                                push_egress(rings, RepPayload::Confirm(confirm));
                                stats.forwarded += 1;
                                if midx == 0 {
                                    stats.forwarded_sse += 1;
                                } else {
                                    stats.forwarded_szse += 1;
                                }
                            }
                            counter_core::SubmitOutcome::DuplicateInFlight => {}
                            counter_core::SubmitOutcome::DuplicateFinal(c) => {
                                push_egress(rings, RepPayload::Confirm(*c));
                            }
                            counter_core::SubmitOutcome::LocalReject(c) => {
                                wal.append(&WalRecord::OrderFinal {
                                    market: m.market.raw(),
                                    cl_ord_id: m.cl_ord_id.get(),
                                    kind: 8,
                                    leaves: 0,
                                });
                                push_egress(rings, RepPayload::Confirm(*c));
                            }
                        }
                    }
                    ReqPayload::Cancel(m) => match om.request_cancel(&m) {
                        counter_core::CancelOutcome::Forward => {
                            let _ =
                                rings.to_gw[counter_core::market_index(m.market.raw())].push(*ev);
                            stats.forwarded += 1;
                        }
                        counter_core::CancelOutcome::Reject(cr) => {
                            push_egress(rings, RepPayload::CancelReject(*cr));
                        }
                    },
                    ReqPayload::Noop => {}
                }
            }
        }

        // ② 回报向：rep[市场]（依次排空）→ 状态机/记账/WAL → eg；市场由环身份携带
        let want = rings.eg.free_space().min(rep_batch.len());
        if want > 0 {
            for (idx, rep_ring) in rings.rep.iter().enumerate() {
                let market_raw = if idx == 0 {
                    fcp_proto::types::Market::Sse.raw()
                } else {
                    fcp_proto::types::Market::Szse.raw()
                };
                let n = rep_ring.pop_slice(&mut rep_batch[..want]);
                for ev in &mut rep_batch[..n] {
                    ev.t_core_rep = hft_infra::tsc::now_ticks();
                    stats.reports_in += 1;
                    did_work = true;
                    match ev.rep {
                        RepPayload::Confirm(c) => {
                            let exec_raw = c.exec_type.raw();
                            // 受理(0)：状态推进即可，受理确认已在申报时先回，不重复下发
                            if let Some(out) = om.on_exchange_confirm(
                                market_raw,
                                c.cl_ord_id.get(),
                                exec_raw,
                                c.leaves_qty,
                                c.ord_rej_reason.unwrap_or(0) as u32,
                                c.transact_time.0,
                            ) {
                                if exec_raw != 0 {
                                    if exec_raw == 4 || exec_raw == 8 {
                                        wal.append(&WalRecord::OrderFinal {
                                            market: market_raw,
                                            cl_ord_id: c.cl_ord_id.get(),
                                            kind: exec_raw,
                                            leaves: c.leaves_qty,
                                        });
                                    }
                                    push_egress(rings, RepPayload::Confirm(out));
                                }
                            }
                        }
                        RepPayload::Trade(t) => {
                            if let Some(out) = om.on_exchange_trade(
                                market_raw,
                                t.cl_ord_id.get(),
                                t.last_qty,
                                sse_mapping::dec_to_fixed(t.last_px, -4),
                                t.transact_time.0,
                            ) {
                                wal.append(&WalRecord::Trade {
                                    market: market_raw,
                                    cl_ord_id: out.cl_ord_id.get(),
                                    exec_id: out.exec_id.get(),
                                    qty: out.last_qty,
                                    px: sse_mapping::dec_to_fixed(out.last_px, -4),
                                    ts: out.transact_time.0,
                                });
                                push_egress(rings, RepPayload::Trade(out));
                            }
                        }
                        RepPayload::CancelReject(cr) => {
                            if let Some(out) = om.on_cancel_rejected(
                                market_raw,
                                cr.orig_cl_ord_id.get(),
                                cr.cxl_rej_reason,
                            ) {
                                push_egress(rings, RepPayload::CancelReject(out));
                            }
                        }
                        RepPayload::Noop => {}
                    }
                }
            }
        }

        // ③ 上游停止且申报输入排空 → 承诺两市场 gw
        if to_gw_done.iter().all(|f| !f.load(Ordering::Acquire))
            && producer_done.load(Ordering::Acquire)
            && rings.req.is_empty()
        {
            for f in to_gw_done.iter() {
                f.store(true, Ordering::Release);
            }
        }
        // ④ 终局：已配置市场的 gw 均回报完成且回报输入排空
        if gw_rep_done
            .iter()
            .zip(active)
            .all(|(f, on)| !on || f.load(Ordering::Acquire))
            && rings.rep.iter().all(|r| r.is_empty())
        {
            live.store(stats);
            risk_live.store(om.strategy_stats());
            return stats;
        }

        publish = publish.wrapping_add(1);
        if did_work && publish.is_multiple_of(64) {
            live.store(stats);
            risk_live.store(om.strategy_stats());
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

/// 应答查询：从 Core 独占的 OrderManager 现场快照（冷路径）。
/// 资金查询按接入市场各出一行（单账本跨市场，数字一致）。
fn answer_query(om: &mut OrderManager, markets: &[fcp_proto::types::Market], req: QueryReq) {
    use fcp_proto::types::{OrdStatus, Side};
    match req {
        QueryReq::Account { account_id, resp } => {
            let c = om.ledger().cash();
            let rows: Vec<AccountSnapshot> = markets
                .iter()
                .map(|m| AccountSnapshot {
                    account_id: if account_id == 0 { 1 } else { account_id },
                    market: *m,
                    available: flexbin::Decimal::new(c.available, -4),
                    frozen: flexbin::Decimal::new(c.frozen, -4),
                    total_equity: flexbin::Decimal::new(c.total(), -4),
                    currency: "CNY".to_string(),
                })
                .collect();
            let _ = resp.send(rows);
        }
        QueryReq::Position {
            account_id,
            security_id,
            resp,
        } => {
            let _ = account_id;
            let mut by_security: Vec<(u32, counter_ledger::Position)> = if security_id != 0 {
                let p = om.ledger().position(security_id);
                if p.total_qty == 0 {
                    Vec::new()
                } else {
                    vec![(security_id, p)]
                }
            } else {
                om.ledger().positions().collect()
            };
            by_security.sort_by_key(|(sec, _)| *sec);
            let _ = resp.send(
                by_security
                    .into_iter()
                    .map(|(sec, p)| PositionSnapshot {
                        account_id: 1,
                        security_id: sec,
                        market: security_market(sec),
                        total_qty: p.total_qty,
                        leaves_qty: p.available_qty(),
                        frozen_qty: p.frozen_qty,
                        cost_price: flexbin::Decimal::new(p.cost_price, -4),
                        market_px: None,
                        pnl: None,
                    })
                    .collect(),
            );
        }
        QueryReq::Order { cl_ord_id, resp } => {
            let mut snaps: Vec<OrderSnapshot> = om
                .orders()
                .filter(|o| cl_ord_id == 0 || o.cl_ord_id == cl_ord_id)
                .map(|o| OrderSnapshot {
                    cl_ord_id: o.cl_ord_id,
                    security_id: o.security_id,
                    market: fcp_proto::types::Market::from_raw(o.market),
                    side: Side::from_raw(o.side),
                    ord_status: OrdStatus::from_raw(o.state.fb_status()),
                    price: flexbin::Decimal::new(o.price, -4),
                    order_qty: o.qty,
                    cum_qty: o.cum_qty,
                    leaves_qty: o.leaves_qty(),
                    transact_time: 0,
                })
                .collect();
            snaps.sort_by_key(|o| o.cl_ord_id);
            let _ = resp.send(snaps);
        }
        QueryReq::Trade {
            cl_ord_id,
            exec_id,
            resp,
        } => {
            let mut snaps: Vec<TradeSnapshot> = om
                .trades()
                .iter()
                .filter(|t| {
                    (cl_ord_id == 0 || t.cl_ord_id == cl_ord_id)
                        && (exec_id == 0 || t.exec_id == exec_id)
                })
                .filter_map(|t| {
                    let o = om.find_order(t.market, t.cl_ord_id)?;
                    Some(TradeSnapshot {
                        cl_ord_id: t.cl_ord_id,
                        exec_id: t.exec_id,
                        security_id: o.security_id,
                        market: fcp_proto::types::Market::from_raw(o.market),
                        side: Side::from_raw(o.side),
                        last_px: flexbin::Decimal::new(t.last_px, -4),
                        last_qty: t.last_qty,
                        transact_time: t.ts,
                    })
                })
                .collect();
            snaps.sort_by_key(|t| t.exec_id);
            let _ = resp.send(snaps);
        }
    }
}

/// 按证券代码推导市场：沪 60xxxx，其余归深（沪深编码空间实务不重叠）。
fn security_market(security_id: u32) -> fcp_proto::types::Market {
    if (600000..700000).contains(&security_id) {
        fcp_proto::types::Market::Sse
    } else {
        fcp_proto::types::Market::Szse
    }
}

/// 管理指令路径显示（空 = 适配器默认路径）。
fn display_path(path: &str) -> &str {
    if path.is_empty() {
        "<默认路径>"
    } else {
        path
    }
}

/// 生成受理确认（协议 §2.2：先回受理，不等交易所）。
fn accept_confirm(m: &NewOrderSingle) -> fcp_proto::business::order_confirm::OrderConfirm {
    fcp_proto::business::order_confirm::OrderConfirm {
        seq_num: 0, // broadcast 时由回报通道统一分配
        transact_time: flexbin::Timestamp(unix_nanos()),
        cl_ord_id: m.cl_ord_id,
        orig_cl_ord_id: None,
        order_qty: m.order_qty,
        leaves_qty: m.order_qty,
        ord_rej_reason: None,
        exec_type: ExecType::OrderConfirm,
        ord_status: fcp_proto::types::OrdStatus::New,
        security_id: m.security_id,
        market: m.market,
        side: m.side,
    }
}

/// 推送回报至 Egress 环（Core 是唯一生产者；eg 余量已在上游 check-then-pop 保证）。
fn push_egress(rings: &PipelineRings, rep: RepPayload) {
    let ev = PipeEvent {
        kind: KIND_REPORT,
        t_core_rep: hft_infra::tsc::now_ticks(),
        rep,
        ..PipeEvent::default()
    };
    while !rings.eg.push(ev) {
        std::hint::spin_loop();
    }
}

/// Egress 循环：eg 消费 → 回报扇出（写入 ReplayStore + 每连接下发）。
///
/// `done` 置位（Core 退出后由主线程设置）且环排空后退出。
pub fn egress_loop(rings: &PipelineRings, ingress: &IngressServer, done: &AtomicBool) -> u64 {
    let mut n = 0u64;
    loop {
        let mut did_work = false;
        while let Some(mut ev) = rings.eg.pop() {
            ev.t_done = hft_infra::tsc::now_ticks();
            let report = match ev.rep {
                RepPayload::Confirm(c) => Report::Confirm(c),
                RepPayload::Trade(t) => Report::Trade(t),
                RepPayload::CancelReject(cr) => Report::CancelReject(cr),
                RepPayload::Noop => continue,
            };
            let _ = ingress.broadcast(report);
            n += 1;
            did_work = true;
        }
        if done.load(Ordering::Acquire) && rings.eg.is_empty() {
            return n;
        }
        if !did_work {
            std::hint::spin_loop();
        }
    }
}

#[inline]
fn unix_nanos() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}
