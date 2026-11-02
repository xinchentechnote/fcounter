//! # counter-ingress
//!
//! 柜台 SDK 接入层（M3）：接受 SDK TCP 连接，处理 FB-SDK 会话（Logon 认证 /
//! Schema 协商 / 心跳），将业务消息解码后送入 Core 管道，将回报编码后下发。
//!
//! M3 版本：同步阻塞 per-connection 单线程。M5 扩展：多连接扇出 / ReplayStore。

#![deny(unsafe_code)]
#![deny(missing_docs)]

use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::codec::encode_fastpath_frame;
use fcp_proto::session::heartbeat::Heartbeat;
use fcp_proto::session::logon_rsp::LogonRsp;
use fcp_proto::session::objects::AccountBinding;
use fcp_proto::session::query_account_rsp::QueryAccountRsp;
use fcp_proto::session::query_order_rsp::QueryOrderRsp;
use fcp_proto::session::query_position_rsp::QueryPositionRsp;
use fcp_proto::session::query_trade_rsp::QueryTradeRsp;
use fcp_proto::session::report_sync_rsp::ReportSyncRsp;
use fcp_proto::types::*;
use fcp_proto::{decode, encode_tlv_frame, Incoming, SessionMsg};
use fcp_proto::{Decimal, Timestamp};
use flexbin::frame::{self, Frame};
use flexbin::limit::Limits;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

pub mod replay;

pub use replay::ReplayStore;
use std::sync::Arc;
use std::time::Duration;

/// 柜台账户绑定条目。
#[derive(Clone, Debug)]
pub struct AccountEntry {
    /// 柜台账户映射 ID
    pub account_id: u32,
    /// 市场
    pub market: Market,
    /// 股东代码
    pub account_code: String,
}

/// 柜台接入配置。
#[derive(Clone, Debug, Default)]
pub struct IngressCfg {
    /// 绑定地址（如 "127.0.0.1:9100"；:0 = 随机端口）
    pub bind_addr: String,
    /// 账户绑定表
    pub accounts: Vec<AccountEntry>,
    /// 登录令牌（§3.8 认证：非空时校验 Logon.token，不匹配回 AUTH_FAILED 并断开）
    pub auth_token: String,
    /// 交易日（YYYYMMDD；LogonRsp 回填，0 = 未设置）
    pub trade_date: u32,
}

/// 回报下发队列水位（同步有界通道；满 = 慢消费者，按决策 #9 断开 + ReplayStore 续传）。
const REPORT_QUEUE_CAP: usize = 4096;
/// 查询成功但无匹配记录；应答中的业务字段为零值，仅 `is_last` 有效。
const QUERY_STATUS_NO_DATA: u16 = 1;

/// 活动连接句柄：有界扇出队列 + 强断用 socket 克隆。
struct ConnHandle {
    tx: std::sync::mpsc::SyncSender<Vec<u8>>,
    /// 强制断开（shutdown Both）用；正常路径由读循环持有原 socket
    sock: TcpStream,
}

/// 柜台入向业务回调（Ingress → Core 桥）。
pub trait IngressHandler: Send + 'static {
    /// 收到委托
    fn on_order(&mut self, order: NewOrderSingle);
    /// 收到撤单
    fn on_cancel(&mut self, cancel: OrderCancel);

    // ---- 查询（冷路径：M4e；返回快照数据，IsLast 由 Ingress 统一设置） ----

    /// 资金查询（account_id=0 全部）
    fn query_account(&mut self, _account_id: u32) -> Vec<AccountSnapshot> {
        Vec::new()
    }

    /// 持仓查询（security_id=0 全部证券）
    fn query_position(&mut self, _account_id: u32, _security_id: u32) -> Vec<PositionSnapshot> {
        Vec::new()
    }

    /// 当日委托查询（cl_ord_id=0 全部）
    fn query_order(&mut self, _cl_ord_id: u64) -> Vec<OrderSnapshot> {
        Vec::new()
    }

    /// 当日成交查询（cl_ord_id=0 全部）
    fn query_trade(&mut self, _cl_ord_id: u64, _exec_id: u64) -> Vec<TradeSnapshot> {
        Vec::new()
    }
}

/// 资金快照（查询引擎 → Rsp 组包）。
#[derive(Clone, Debug)]
pub struct AccountSnapshot {
    /// 账户
    pub account_id: u32,
    /// 市场
    pub market: Market,
    /// 可用资金
    pub available: Decimal,
    /// 冻结资金
    pub frozen: Decimal,
    /// 总资金
    pub total_equity: Decimal,
    /// 币种
    pub currency: String,
}

/// 持仓快照。
#[derive(Clone, Debug)]
pub struct PositionSnapshot {
    /// 账户
    pub account_id: u32,
    /// 证券
    pub security_id: u32,
    /// 市场
    pub market: Market,
    /// 总持仓
    pub total_qty: i64,
    /// 可用持仓
    pub leaves_qty: i64,
    /// 冻结数量
    pub frozen_qty: i64,
    /// 成本价
    pub cost_price: Decimal,
    /// 最新价（无行情为 None）
    pub market_px: Option<Decimal>,
    /// 浮动盈亏（有行情时计算）
    pub pnl: Option<Decimal>,
}

/// 委托快照。
#[derive(Clone, Copy, Debug)]
pub struct OrderSnapshot {
    /// 订单号
    pub cl_ord_id: u64,
    /// 证券
    pub security_id: u32,
    /// 市场
    pub market: Market,
    /// 方向
    pub side: Side,
    /// 状态
    pub ord_status: OrdStatus,
    /// 委托价
    pub price: Decimal,
    /// 委托量
    pub order_qty: i64,
    /// 累计成交
    pub cum_qty: i64,
    /// 剩余
    pub leaves_qty: i64,
    /// 最后变更时间（纳秒）
    pub transact_time: i64,
}

/// 成交快照。
#[derive(Clone, Copy, Debug)]
pub struct TradeSnapshot {
    /// 订单号
    pub cl_ord_id: u64,
    /// 成交编号
    pub exec_id: u64,
    /// 证券
    pub security_id: u32,
    /// 市场
    pub market: Market,
    /// 方向
    pub side: Side,
    /// 成交价
    pub last_px: Decimal,
    /// 成交量
    pub last_qty: i64,
    /// 成交时间（纳秒）
    pub transact_time: i64,
}

/// 回报消息（Core → Ingress → SDK）。
#[derive(Clone, Debug)]
pub enum Report {
    /// 委托确认
    Confirm(OrderConfirm),
    /// 成交
    Trade(Trade),
    /// 撤单拒绝
    CancelReject(fcp_proto::business::cancel_reject::CancelReject),
}

/// 柜台接入服务句柄。
/// 柜台接入服务。
pub struct IngressServer {
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    report_seq: Arc<AtomicU64>,
    cfg: IngressCfg,
    /// 回报重放缓存（跨连接共享——重连/新连接均可续传）
    replay: Arc<Mutex<ReplayStore>>,
    /// 活动连接注册表（回报扇出）
    conns: Arc<Mutex<HashMap<u64, ConnHandle>>>,
    next_conn_id: Arc<AtomicU64>,
}

impl IngressServer {
    /// 绑定并监听（重放窗口默认 65536）。
    pub fn bind(cfg: IngressCfg) -> std::io::Result<Self> {
        Self::bind_with_replay(cfg, 65536)
    }

    /// 绑定并指定重放窗口（2 的幂；测试用小窗口）。
    pub fn bind_with_replay(cfg: IngressCfg, replay_capacity: usize) -> std::io::Result<Self> {
        let listener = TcpListener::bind(&cfg.bind_addr)?;
        Ok(IngressServer {
            listener,
            shutdown: Arc::new(AtomicBool::new(false)),
            report_seq: Arc::new(AtomicU64::new(0)),
            cfg,
            replay: Arc::new(Mutex::new(ReplayStore::new(replay_capacity))),
            conns: Arc::new(Mutex::new(HashMap::new())),
            next_conn_id: Arc::new(AtomicU64::new(1)),
        })
    }

    /// 实际监听地址。
    pub fn local_addr(&self) -> std::io::Result<String> {
        self.listener.local_addr().map(|a| a.to_string())
    }

    /// **回报扇出**（Core 调用）：分配 SeqNum → 编码 → 写重放缓存 → 广播至全部活动连接。
    ///
    /// 返回分配的 SeqNum。无活动连接时仍入缓存（供后续续传）。
    pub fn broadcast(&self, report: Report) -> u64 {
        // 序号分配也置于发布临界区内；即使未来出现多个 broadcast 调用线程，
        // ReplayStore 的追加顺序仍与 SeqNum 一致。
        let mut replay = self.replay.lock().unwrap();
        let seq = self.report_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut frame = Vec::new();
        match &report {
            Report::Confirm(mut m) => {
                m.seq_num = seq;
                encode_fastpath_frame(&m, &mut frame, false);
            }
            Report::Trade(mut m) => {
                m.seq_num = seq;
                encode_fastpath_frame(&m, &mut frame, false);
            }
            Report::CancelReject(mut m) => {
                m.seq_num = seq;
                encode_fastpath_frame(&m, &mut frame, false);
            }
        }
        // 固定锁序 replay → conns，并覆盖“缓存追加 + 实时扇出”：与登录时的
        // “缓存补发 + 注册连接”形成原子边界，避免边界回报重复或遗漏。
        assert!(replay.push(seq, &frame), "ReplayStore 序号必须连续");
        // 扇出：try_send 非阻塞；队列满 = 慢消费者 → shutdown 断开（决策 #9：
        // 回报不可丢、不可阻塞扇出——续传由 ReplayStore 兜底）
        let mut kicked: Vec<u64> = Vec::new();
        {
            let mut conns = self.conns.lock().unwrap();
            for (id, conn) in conns.iter() {
                match conn.tx.try_send(frame.clone()) {
                    Ok(()) => {}
                    Err(std::sync::mpsc::TrySendError::Full(_))
                    | Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                        let _ = conn.sock.shutdown(std::net::Shutdown::Both);
                        kicked.push(*id);
                    }
                }
            }
            for id in &kicked {
                conns.remove(id);
            }
        }
        drop(replay);
        if !kicked.is_empty() {
            eprintln!("[ingress] 慢消费者断开（队列水位超限）：conn {kicked:?}");
        }
        seq
    }

    /// 运行接入循环（阻塞在独立线程中调用）。
    ///
    /// 模型语义（§3.8 v1）：**每连接一个 Ingress/Egress 线程**——accept 循环只做
    /// 派发，serve_connection 在独立线程阻塞至连接断开（多策略并行接入）。
    /// `stop()` 停止 accept；存量连接由各自线程随断开自然退出。
    pub fn run<H: IngressHandler + Send + Clone + 'static>(
        &self,
        handler: H,
    ) -> std::io::Result<()> {
        self.listener.set_nonblocking(true)?;
        loop {
            if self.shutdown.load(Ordering::Acquire) {
                return Ok(());
            }
            match self.listener.accept() {
                Ok((stream, _)) => {
                    let handler = handler.clone();
                    let cfg = self.cfg.clone();
                    let replay = Arc::clone(&self.replay);
                    let conns = Arc::clone(&self.conns);
                    let next_conn_id = Arc::clone(&self.next_conn_id);
                    let _ = std::thread::Builder::new()
                        .name("ingress-conn".to_string())
                        .spawn(move || {
                            serve_connection(stream, &cfg, handler, &replay, &conns, &next_conn_id);
                        });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// 请求停机。
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Release);
    }
}

fn serve_connection<H: IngressHandler>(
    mut stream: TcpStream,
    cfg: &IngressCfg,
    mut handler: H,
    replay: &Mutex<ReplayStore>,
    conns: &Arc<Mutex<HashMap<u64, ConnHandle>>>,
    next_conn_id: &Arc<AtomicU64>,
) {
    // 每连接单 writer：登录应答、补发、查询和实时回报均经同一队列，避免克隆 socket
    // 上并发 write_all 导致帧字节交错。只有 Logon 成功后才加入实时回报扇出表。
    let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
    let (conn_tx, conn_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(REPORT_QUEUE_CAP);
    let kick_sock = stream.try_clone().expect("socket clone");
    stream.set_nodelay(true).ok();
    stream
        .set_read_timeout(Some(Duration::from_millis(20)))
        .ok();

    // 唯一 socket writer：所有出向帧按入队顺序串行写出。
    if let Ok(mut wstream) = stream.try_clone() {
        // 防止失速客户端让 writer 永久阻塞，进而填满有界队列并卡住登录补发/实时扇出。
        wstream.set_write_timeout(Some(Duration::from_secs(2))).ok();
        let conns = Arc::clone(conns);
        let _ = std::thread::Builder::new()
            .name(format!("ingress-wr-{conn_id}"))
            .spawn(move || {
                while let Ok(frame) = conn_rx.recv() {
                    if wstream.write_all(&frame).is_err() {
                        conns.lock().unwrap().remove(&conn_id);
                        return;
                    }
                }
            });
    }

    let lim = Limits::default();
    let mut rbuf = Vec::with_capacity(4096);
    let mut logged_in = false;

    loop {
        // 读
        let mut tmp = [0u8; 4096];
        match stream.read(&mut tmp) {
            Ok(0) => {
                conns.lock().unwrap().remove(&conn_id);
                return;
            }
            Ok(n) => {
                rbuf.extend_from_slice(&tmp[..n]);
                while let Ok(Some(total)) = frame::frame_len(&rbuf) {
                    if rbuf.len() < total {
                        break;
                    }
                    let raw: Vec<u8> = rbuf.drain(..total).collect();
                    if let Ok(f) = Frame::decode(&raw, &lim) {
                        match decode(&f, &lim) {
                            Ok(Incoming::Session(SessionMsg::Logon(logon))) => {
                                // Token 认证（§3.8：Token → 账户绑定表）；auth_token
                                // 为空 = 不校验（开发/测试形态）
                                if !cfg.auth_token.is_empty()
                                    && logon.token != Some(cfg.auth_token.as_bytes())
                                {
                                    let deny = LogonRsp {
                                        session_status: SessionStatus::AUTH_FAILED,
                                        trade_date: cfg.trade_date,
                                        heart_bt_int: 1,
                                        account_bindings: Vec::new(),
                                        text: Some("token mismatch"),
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0047, &deny, &mut out, false);
                                    let _ = conn_tx.send(out);
                                    eprintln!("[ingress] 登录认证失败（token 不匹配），断开");
                                    return;
                                }
                                let rsp = LogonRsp {
                                    session_status: SessionStatus::SUCCESS,
                                    trade_date: if cfg.trade_date != 0 {
                                        cfg.trade_date
                                    } else {
                                        20260930
                                    },
                                    heart_bt_int: 1,
                                    account_bindings: cfg
                                        .accounts
                                        .iter()
                                        .map(|a| AccountBinding {
                                            account_id: AccountID::new(a.account_id),
                                            market: a.market,
                                            account_code: &a.account_code,
                                        })
                                        .collect(),
                                    text: None,
                                };
                                let mut out = Vec::new();
                                encode_tlv_frame(0x0047, &rsp, &mut out, false);
                                // 持有 ReplayStore 锁完成续传并注册，和 broadcast 的
                                // replay→conns 锁顺序一致，保证“缓存补发末尾/实时扇出开头”无缝。
                                {
                                    let store = replay.lock().unwrap();
                                    if conn_tx.send(out).is_err() {
                                        return;
                                    }
                                    if logon.last_report_seq > 0 {
                                        let from = logon.last_report_seq.saturating_add(1);
                                        let mut send_failed = false;
                                        store.replay_from(from, |frame| {
                                            if conn_tx.send(frame.to_vec()).is_err() {
                                                send_failed = true;
                                            }
                                        });
                                        if send_failed {
                                            return;
                                        }
                                    }
                                    conns.lock().unwrap().insert(
                                        conn_id,
                                        ConnHandle {
                                            tx: conn_tx.clone(),
                                            sock: kick_sock.try_clone().expect("socket clone"),
                                        },
                                    );
                                }
                                logged_in = true;
                            }
                            Ok(Incoming::Session(SessionMsg::SchemaNegotiate(_))) => {
                                let rsp = fcp_proto::session::negotiate::SchemaNegotiateRsp {
                                    negot_results: vec![],
                                    schema_defines: vec![],
                                    text: None,
                                };
                                let mut out = Vec::new();
                                encode_tlv_frame(0x004E, &rsp, &mut out, false);
                                if conn_tx.send(out).is_err() {
                                    conns.lock().unwrap().remove(&conn_id);
                                    return;
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::ReportSync(sync))) => {
                                if !logged_in {
                                    continue;
                                }
                                // 会话中缺口补发：先应答实际窗口，再按原 SeqNum 重放。
                                let store = replay.lock().unwrap();
                                let from = sync.from_seq_num;
                                let (actual_from, to) = store.replay_bounds(from);
                                let insufficient = actual_from > from.max(1);
                                let rsp = ReportSyncRsp {
                                    session_status: if insufficient {
                                        SessionStatus::RETENTION_INSUFFICIENT
                                    } else {
                                        SessionStatus::SUCCESS
                                    },
                                    from_seq_num: Some(actual_from),
                                    to_seq_num: Some(to),
                                    text: insufficient.then_some("retention window insufficient"),
                                };
                                let mut out = Vec::new();
                                encode_tlv_frame(0x004B, &rsp, &mut out, false);
                                if conn_tx.send(out).is_err() {
                                    conns.lock().unwrap().remove(&conn_id);
                                    return;
                                }
                                let mut send_failed = false;
                                store.replay_from(actual_from, |frame| {
                                    if conn_tx.send(frame.to_vec()).is_err() {
                                        send_failed = true;
                                    }
                                });
                                if send_failed {
                                    conns.lock().unwrap().remove(&conn_id);
                                    return;
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::QueryAccount(q))) => {
                                if !logged_in {
                                    continue;
                                }
                                let snaps = handler.query_account(q.account_id);
                                if snaps.is_empty() {
                                    let rsp = QueryAccountRsp {
                                        session_status: QUERY_STATUS_NO_DATA,
                                        account_id: q.account_id,
                                        market: Market::from_raw(0),
                                        available: Decimal::new(0, -4),
                                        frozen: Decimal::new(0, -4),
                                        total_equity: Decimal::new(0, -4),
                                        currency: None,
                                        is_last: true,
                                        text: Some("no data"),
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0051, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                    continue;
                                }
                                for (i, sn) in snaps.iter().enumerate() {
                                    let rsp = QueryAccountRsp {
                                        session_status: 0,
                                        account_id: sn.account_id,
                                        market: sn.market,
                                        available: sn.available,
                                        frozen: sn.frozen,
                                        total_equity: sn.total_equity,
                                        currency: Some(&sn.currency),
                                        is_last: i + 1 == snaps.len(),
                                        text: None,
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0051, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::QueryPosition(q))) => {
                                if !logged_in {
                                    continue;
                                }
                                let snaps = handler.query_position(q.account_id, q.security_id);
                                if snaps.is_empty() {
                                    let rsp = QueryPositionRsp {
                                        session_status: QUERY_STATUS_NO_DATA,
                                        account_id: q.account_id,
                                        security_id: q.security_id,
                                        market: Market::from_raw(0),
                                        total_qty: 0,
                                        leaves_qty: 0,
                                        frozen_qty: 0,
                                        cost_price: Decimal::new(0, -4),
                                        market_px: None,
                                        pnl: None,
                                        is_last: true,
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0053, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                    continue;
                                }
                                for (i, sn) in snaps.iter().enumerate() {
                                    let rsp = QueryPositionRsp {
                                        session_status: 0,
                                        account_id: sn.account_id,
                                        security_id: sn.security_id,
                                        market: sn.market,
                                        total_qty: sn.total_qty,
                                        leaves_qty: sn.leaves_qty,
                                        frozen_qty: sn.frozen_qty,
                                        cost_price: sn.cost_price,
                                        market_px: sn.market_px,
                                        pnl: sn.pnl,
                                        is_last: i + 1 == snaps.len(),
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0053, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::QueryOrder(q))) => {
                                if !logged_in {
                                    continue;
                                }
                                let snaps = handler.query_order(q.cl_ord_id);
                                if snaps.is_empty() {
                                    let rsp = QueryOrderRsp {
                                        session_status: QUERY_STATUS_NO_DATA,
                                        cl_ord_id: q.cl_ord_id,
                                        security_id: 0,
                                        market: Market::from_raw(0),
                                        side: Side::from_raw(0),
                                        ord_status: OrdStatus::from_raw(0),
                                        price: Decimal::new(0, -4),
                                        order_qty: 0,
                                        cum_qty: 0,
                                        leaves_qty: 0,
                                        transact_time: Timestamp(0),
                                        is_last: true,
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0055, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                    continue;
                                }
                                for (i, sn) in snaps.iter().enumerate() {
                                    let rsp = QueryOrderRsp {
                                        session_status: 0,
                                        cl_ord_id: sn.cl_ord_id,
                                        security_id: sn.security_id,
                                        market: sn.market,
                                        side: sn.side,
                                        ord_status: sn.ord_status,
                                        price: sn.price,
                                        order_qty: sn.order_qty,
                                        cum_qty: sn.cum_qty,
                                        leaves_qty: sn.leaves_qty,
                                        transact_time: Timestamp(sn.transact_time),
                                        is_last: i + 1 == snaps.len(),
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0055, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::QueryTrade(q))) => {
                                if !logged_in {
                                    continue;
                                }
                                let snaps = handler.query_trade(q.cl_ord_id, q.exec_id);
                                if snaps.is_empty() {
                                    let rsp = QueryTradeRsp {
                                        session_status: QUERY_STATUS_NO_DATA,
                                        cl_ord_id: q.cl_ord_id,
                                        exec_id: q.exec_id,
                                        security_id: 0,
                                        market: Market::from_raw(0),
                                        side: Side::from_raw(0),
                                        last_px: Decimal::new(0, -4),
                                        last_qty: 0,
                                        transact_time: Timestamp(0),
                                        is_last: true,
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0057, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                    continue;
                                }
                                for (i, sn) in snaps.iter().enumerate() {
                                    let rsp = QueryTradeRsp {
                                        session_status: 0,
                                        cl_ord_id: sn.cl_ord_id,
                                        exec_id: sn.exec_id,
                                        security_id: sn.security_id,
                                        market: sn.market,
                                        side: sn.side,
                                        last_px: sn.last_px,
                                        last_qty: sn.last_qty,
                                        transact_time: Timestamp(sn.transact_time),
                                        is_last: i + 1 == snaps.len(),
                                    };
                                    let mut out = Vec::new();
                                    encode_tlv_frame(0x0057, &rsp, &mut out, false);
                                    if conn_tx.send(out).is_err() {
                                        conns.lock().unwrap().remove(&conn_id);
                                        return;
                                    }
                                }
                            }
                            Ok(Incoming::Session(SessionMsg::Heartbeat(h))) => {
                                if !logged_in {
                                    continue;
                                }
                                // 心跳回显（§9.5；回填对端最后收到的回报序号）
                                let rsp = Heartbeat {
                                    last_recv_seq_num: h.last_recv_seq_num,
                                };
                                let mut out = Vec::new();
                                encode_tlv_frame(0x0049, &rsp, &mut out, false);
                                if conn_tx.send(out).is_err() {
                                    conns.lock().unwrap().remove(&conn_id);
                                    return;
                                }
                            }
                            Ok(Incoming::Session(_)) => {}
                            Ok(Incoming::Business(fcp_proto::FbSdkMsg::NewOrderSingle(m))) => {
                                if logged_in {
                                    handler.on_order(m);
                                }
                            }
                            Ok(Incoming::Business(fcp_proto::FbSdkMsg::OrderCancel(m))) => {
                                if logged_in {
                                    handler.on_cancel(m);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => {
                conns.lock().unwrap().remove(&conn_id);
                return;
            }
        }
    }
}
