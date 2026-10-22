//! SZSE GW 客户端会话（同步阻塞 TCP——GW 专用线程模型）。
//!
//! 状态机：`断开 → 登录中 → 就绪`（登录取证 = 收到 PlatformStateInfo
//! `{platform_id=1 现货集中竞价, platform_state=2 Open}`，mock 与网关共同约定）。

use crate::frame::{decode_frame, encode_frame};
use crate::mapping;
use crate::SessionCfg;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use szse_binary::cancel_reject::CancelReject as SzCancelReject;
use szse_binary::execution_confirm::ExecutionConfirm as SzExecConfirm;
use szse_binary::execution_report::ExecutionReport as SzExecReport;
use szse_binary::heartbeat::Heartbeat;
use szse_binary::logon::Logon;
use szse_binary::order_cancel_request::OrderCancelRequest;
use szse_binary::platform_state_info::PlatformStateInfo;
use szse_binary::szse_binary::{SzseBinary, SzseBinaryBodyEnum};

/// 会话状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GwState {
    /// 未连接
    Disconnected,
    /// 已发 Logon，等待 PlatformStateInfo
    LoggingIn,
    /// 登录成功
    Ready,
}

/// SZSE 网关会话错误。
#[derive(Debug)]
pub enum GwError {
    /// 网络 IO
    Io(std::io::Error),
    /// 帧解码失败
    Decode,
    /// 登录超时
    LoginTimeout,
    /// 会话未就绪
    NotReady,
}

impl std::fmt::Display for GwError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GwError::Io(e) => write!(f, "io: {e}"),
            GwError::Decode => write!(f, "frame decode failed"),
            GwError::LoginTimeout => write!(f, "logon timeout"),
            GwError::NotReady => write!(f, "session not ready"),
        }
    }
}
impl std::error::Error for GwError {}
impl From<std::io::Error> for GwError {
    fn from(e: std::io::Error) -> Self {
        GwError::Io(e)
    }
}

/// SZSE GW 会话客户端。
pub struct SzseGwSession {
    stream: TcpStream,
    cfg: SessionCfg,
    state: GwState,
    /// 最近一次入向帧的 PartitionNo+ReportIndex 游标（观察口，M4 Core 接管）
    pub last_report_index: i64,
    rbuf: bytes::BytesMut,
}

impl SzseGwSession {
    /// 连接并发起登录。
    pub fn connect(addr: &str, cfg: SessionCfg) -> Result<Self, GwError> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let mut s = SzseGwSession {
            stream,
            cfg,
            state: GwState::Disconnected,
            last_report_index: 0,
            rbuf: bytes::BytesMut::with_capacity(4096),
        };
        s.logon()?;
        Ok(s)
    }

    /// 当前会话状态。
    pub fn state(&self) -> GwState {
        self.state
    }

    /// 克隆会话（GW 读写分离用）：共享底层 socket，独立读缓冲。
    /// 克隆体与本体必须分方向使用（一个只写、一个只读），否则读缓冲互相偷帧。
    pub fn try_clone(&self) -> Result<Self, GwError> {
        Ok(SzseGwSession {
            stream: self.stream.try_clone()?,
            cfg: self.cfg.clone(),
            state: self.state,
            last_report_index: self.last_report_index,
            rbuf: bytes::BytesMut::with_capacity(4096),
        })
    }

    /// 会话配置引用。
    pub fn cfg(&self) -> &SessionCfg {
        &self.cfg
    }

    fn logon(&mut self) -> Result<(), GwError> {
        let body = Logon {
            sender_comp_id: self.cfg.sender_comp_id.clone(),
            target_comp_id: self.cfg.target_comp_id.clone(),
            heart_btint: self.cfg.heart_btint,
            password: self.cfg.password.clone(),
            default_appl_ver_id: self.cfg.default_appl_ver_id.clone(),
        };
        self.send_raw(crate::frame::root(1, SzseBinaryBodyEnum::Logon(body)))?;
        self.state = GwState::LoggingIn;
        // 登录就绪证据：PlatformStateInfo{Open}（真实网关/mock 约定），
        // 或 Logon 应答（exchange-simulator-rs 等以 Logon 回执确认的网关）
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Some(frame) = self.recv_frame(Duration::from_millis(500))? {
                match &frame.body {
                    SzseBinaryBodyEnum::PlatformStateInfo(p) => {
                        if p.platform_state == 2 {
                            self.state = GwState::Ready;
                            return Ok(());
                        }
                    }
                    SzseBinaryBodyEnum::Logon(_) => {
                        self.state = GwState::Ready;
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        Err(GwError::LoginTimeout)
    }

    /// 发送心跳。
    pub fn send_heartbeat(&mut self) -> Result<(), GwError> {
        self.send_raw(crate::frame::root(
            3,
            SzseBinaryBodyEnum::Heartbeat(Heartbeat {}),
        ))
    }

    /// FB-SDK 委托 → SZSE NewOrder 发送（消息号 100101 系按 ApplID 派发，ApplID=010 → 100101）。
    pub fn send_nos(&mut self, m: &NewOrderSingle) -> Result<(), GwError> {
        if self.state != GwState::Ready {
            return Err(GwError::NotReady);
        }
        let body = mapping::nos_to_szse(m, &self.cfg);
        self.send_raw(crate::frame::root(
            100_101,
            SzseBinaryBodyEnum::NewOrder(body),
        ))
    }

    /// FB-SDK 撤单 → SZSE OrderCancelRequest（190007）。
    pub fn send_cancel(&mut self, m: &OrderCancel) -> Result<(), GwError> {
        if self.state != GwState::Ready {
            return Err(GwError::NotReady);
        }
        let body = OrderCancelRequest {
            appl_id: self.cfg.appl_id.clone(),
            submitting_pbuid: self.cfg.submitting_pbuid.clone(),
            security_id: m.security_id.get().to_string(),
            security_id_source: self.cfg.security_id_source.clone(),
            owner_type: 0,
            clearing_firm: self.cfg.clearing_firm.clone(),
            transact_time: crate::time::ns_to_szse(0),
            user_info: self.cfg.user_info.clone(),
            cl_ord_id: m.cl_ord_id.get().to_string(),
            orig_cl_ord_id: m.orig_cl_ord_id.get().to_string(),
            side: "1".to_string(), // FB-SDK OrderCancel.side 字段语义（暂填买向，M3 校准）
            order_id: String::new(),
            order_qty: 0,
        };
        self.send_raw(crate::frame::root(
            190_007,
            SzseBinaryBodyEnum::OrderCancelRequest(body),
        ))
    }

    fn send_raw(&mut self, msg: SzseBinary) -> Result<(), GwError> {
        let mut buf = bytes::BytesMut::new();
        encode_frame(&msg, &mut buf);
        self.stream.write_all(&buf)?;
        Ok(())
    }

    /// 期限内收帧；None = 期限内无帧。
    pub fn recv_frame(&mut self, timeout: Duration) -> Result<Option<SzseBinary>, GwError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some((frame, _)) = decode_frame(&mut self.rbuf) {
                match &frame.body {
                    SzseBinaryBodyEnum::ExecutionConfirm(c) => {
                        self.last_report_index = c.report_index
                    }
                    SzseBinaryBodyEnum::ExecutionReport(r) => {
                        self.last_report_index = r.report_index
                    }
                    SzseBinaryBodyEnum::CancelReject(c) => self.last_report_index = c.report_index,
                    _ => {}
                }
                return Ok(Some(frame));
            }
            let remain = deadline.saturating_duration_since(std::time::Instant::now());
            if remain.is_zero() {
                return Ok(None);
            }
            self.stream
                .set_read_timeout(Some(remain.min(Duration::from_millis(100))))?;
            let mut tmp = [0u8; 4096];
            match self.stream.read(&mut tmp) {
                Ok(0) => {
                    return Err(GwError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "对端关闭",
                    )))
                }
                Ok(n) => self.rbuf.extend_from_slice(&tmp[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    if std::time::Instant::now() >= deadline {
                        return Ok(None);
                    }
                }
                Err(e) => return Err(GwError::Io(e)),
            }
        }
    }

    /// 收帧并归一化。
    pub fn recv_normalized(&mut self, timeout: Duration) -> Result<Option<Normalized>, GwError> {
        match self.recv_frame(timeout)? {
            None => Ok(None),
            Some(f) => Ok(Some(match f.body {
                SzseBinaryBodyEnum::ExecutionConfirm(c) => Normalized::Confirm(c),
                SzseBinaryBodyEnum::ExecutionReport(r) => Normalized::Report(r),
                SzseBinaryBodyEnum::CancelReject(c) => Normalized::CancelReject(c),
                SzseBinaryBodyEnum::BusinessReject(r) => Normalized::BusinessReject(r),
                SzseBinaryBodyEnum::PlatformStateInfo(p) => Normalized::PlatformState(p),
                other => Normalized::Other(other),
            })),
        }
    }
}

/// 入向帧归一化。
#[derive(Debug)]
pub enum Normalized {
    /// 委托确认（ExecType 三合一）
    Confirm(SzExecConfirm),
    /// 成交回报
    Report(SzExecReport),
    /// 撤单拒绝
    CancelReject(SzCancelReject),
    /// 业务拒绝（适配失败/重复订单号等前置拒绝；business_reject_ref_id=ClOrdID）
    BusinessReject(szse_binary::business_reject::BusinessReject),
    /// 平台状态
    PlatformState(PlatformStateInfo),
    /// 其他
    Other(SzseBinaryBodyEnum),
}
