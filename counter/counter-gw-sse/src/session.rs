//! SSE GW 客户端会话（同步阻塞 TCP——GW 专用线程模型，counter-design §2.1）。
//!
//! 状态机：`断开 → 登录中 → 就绪`（登录取证 = 收到 PlatformState「Open」，
//! mock 与真实网关的共同约定）。出向 MsgSeqNum 递增；回报 ReportIndex 游标由
//! Core 维护（M4），此处提供观察口。

use crate::frame::{decode_frame, encode_frame};
use crate::mapping;
use crate::SessionCfg;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_cancel::OrderCancel;
use sse_binary::cancel_reject::CancelReject as SseCancelReject;
use sse_binary::confirm::Confirm as SseConfirm;
use sse_binary::heartbeat::Heartbeat;
use sse_binary::logon::Logon;
use sse_binary::order_cancel::OrderCancel as SseOrderCancel;
use sse_binary::order_reject::OrderReject as SseOrderReject;
use sse_binary::platform_state::PlatformState;
use sse_binary::report::Report as SseReport;
use sse_binary::sse_binary::{SseBinary, SseBinaryBodyEnum};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// 会话状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GwState {
    /// 未连接
    Disconnected,
    /// 已发 Logon，等待 PlatformState
    LoggingIn,
    /// 登录成功
    Ready,
}

/// SSE 网关会话错误。
#[derive(Debug)]
pub enum GwError {
    /// 网络 IO
    Io(std::io::Error),
    /// 帧解码失败
    Decode,
    /// 登录超时（未在期限内收到 PlatformState Open）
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

/// SSE GW 会话客户端。
pub struct SseGwSession {
    stream: TcpStream,
    cfg: SessionCfg,
    state: GwState,
    out_seq: u64,
    /// 最近一次入向帧的 SetID 分区回报游标（观察口，M4 Core 接管）
    pub last_report_index: u64,
    /// 检测到的回报序号跳跃（交易所缺号——M6 触发分区同步补发）
    pub gaps_detected: u64,
    rbuf: bytes::BytesMut,
}

impl SseGwSession {
    /// 连接并发起登录；`trade_date` 为 YYYYMMDD 数值。
    pub fn connect(addr: &str, cfg: SessionCfg, trade_date: u32) -> Result<Self, GwError> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let mut s = SseGwSession {
            stream,
            cfg,
            state: GwState::Disconnected,
            out_seq: 0,
            last_report_index: 0,
            gaps_detected: 0,
            rbuf: bytes::BytesMut::with_capacity(4096),
        };
        s.logon(trade_date)?;
        Ok(s)
    }

    /// 当前会话状态。
    pub fn state(&self) -> GwState {
        self.state
    }

    /// 会话配置引用。
    pub fn cfg(&self) -> &SessionCfg {
        &self.cfg
    }

    /// 克隆会话（GW 读写分离用）：共享底层 socket，独立读缓冲。
    /// 克隆体与本体必须分方向使用（一个只写、一个只读），否则读缓冲互相偷帧。
    pub fn try_clone(&self) -> Result<Self, GwError> {
        Ok(SseGwSession {
            stream: self.stream.try_clone()?,
            cfg: self.cfg.clone(),
            state: self.state,
            out_seq: self.out_seq,
            last_report_index: self.last_report_index,
            gaps_detected: self.gaps_detected,
            rbuf: bytes::BytesMut::with_capacity(4096),
        })
    }

    /// 出向序号（下一次发送使用值）。
    pub fn next_seq(&mut self) -> u64 {
        self.out_seq += 1;
        self.out_seq
    }

    fn logon(&mut self, trade_date: u32) -> Result<(), GwError> {
        let body = Logon {
            sender_comp_id: self.cfg.biz_pbu.clone(),
            target_comp_id: self.cfg.biz_pbu.clone(),
            heart_bt_int: self.cfg.heart_bt_int,
            prtcl_version: self.cfg.prtcl_version.clone(),
            trade_date,
            q_size: 0,
        };
        let seq = self.next_seq();
        self.send_raw(SseBinary {
            msg_type: 40,
            msg_seq_num: seq,
            msg_body_len: 0,
            body: SseBinaryBodyEnum::Logon(body),
            checksum: 0,
        })?;
        self.state = GwState::LoggingIn;
        // 等待登录就绪证据：PlatformState(Open)（真实网关/mock 约定），
        // 或 Logon 应答（exchange-simulator-rs 等以 Logon 回执确认的网关）
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            match self.recv_frame(Duration::from_millis(500))? {
                Some(frame) => match &frame.body {
                    SseBinaryBodyEnum::PlatformState(p) => {
                        if p.platform_state == 2 {
                            self.state = GwState::Ready;
                            return Ok(());
                        }
                    }
                    SseBinaryBodyEnum::Logon(_) => {
                        self.state = GwState::Ready;
                        return Ok(());
                    }
                    _ => {}
                },
                None => continue,
            }
        }
        Err(GwError::LoginTimeout)
    }

    /// 发送心跳。
    pub fn send_heartbeat(&mut self) -> Result<(), GwError> {
        let seq = self.next_seq();
        self.send_raw(SseBinary {
            msg_type: 33,
            msg_seq_num: seq,
            msg_body_len: 0,
            body: SseBinaryBodyEnum::Heartbeat(Heartbeat {}),
            checksum: 0,
        })
    }

    /// FB-SDK 委托 → SSE NewOrderSingle 发送。
    pub fn send_nos(&mut self, m: &NewOrderSingle) -> Result<(), GwError> {
        if self.state != GwState::Ready {
            return Err(GwError::NotReady);
        }
        let body = mapping::nos_to_sse(m, &self.cfg);
        let seq = self.next_seq();
        self.send_raw(SseBinary {
            msg_type: 58,
            msg_seq_num: seq,
            msg_body_len: 0,
            body: SseBinaryBodyEnum::NewOrderSingle(body),
            checksum: 0,
        })
    }

    /// FB-SDK 撤单 → SSE OrderCancel 发送（cl_ord_id 为撤单请求号）。
    pub fn send_cancel(&mut self, m: &OrderCancel) -> Result<(), GwError> {
        if self.state != GwState::Ready {
            return Err(GwError::NotReady);
        }
        let body = SseOrderCancel {
            biz_id: self.cfg.biz_id,
            biz_pbu: self.cfg.biz_pbu.clone(),
            cl_ord_id: mapping::u64_to_field(m.cl_ord_id.get()),
            security_id: mapping::sec_to_field(m.security_id.get()),
            account: self.cfg.account.clone(),
            owner_type: 0,
            side: mapping::side_to_field(m.side).to_string(),
            orig_cl_ord_id: mapping::u64_to_field(m.orig_cl_ord_id.get()),
            transact_time: m.seq_num,
            branch_id: self.cfg.branch_id.clone(),
            user_info: self.cfg.user_info.clone(),
        };
        let seq = self.next_seq();
        self.send_raw(SseBinary {
            msg_type: 61,
            msg_seq_num: seq,
            msg_body_len: 0,
            body: SseBinaryBodyEnum::OrderCancel(body),
            checksum: 0,
        })
    }

    fn send_raw(&mut self, msg: SseBinary) -> Result<(), GwError> {
        let mut buf = bytes::BytesMut::new();
        encode_frame(&msg, &mut buf);
        self.stream.write_all(&buf)?;
        Ok(())
    }

    /// 非阻塞式收帧（`timeout` 期限内）；None = 期限内无帧。
    pub fn recv_frame(&mut self, timeout: Duration) -> Result<Option<SseBinary>, GwError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            // 已缓冲完整帧？
            if let Some((frame, _)) = decode_frame(&mut self.rbuf) {
                let ri = match &frame.body {
                    SseBinaryBodyEnum::Confirm(c) => Some(c.report_index),
                    SseBinaryBodyEnum::Report(r) => Some(r.report_index),
                    SseBinaryBodyEnum::CancelReject(c) => Some(c.report_index),
                    _ => None,
                };
                if let Some(ri) = ri {
                    if self.last_report_index > 0 && ri > self.last_report_index + 1 {
                        self.gaps_detected += 1; // 交易所缺号
                    }
                    self.last_report_index = ri;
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

    /// 归一化便捷入口：SSE 帧直接映射为 FB-SDK 业务消息。
    pub fn recv_normalized(
        &mut self,
        timeout: Duration,
        next_fb_seq: u64,
    ) -> Result<Option<Normalized>, GwError> {
        match self.recv_frame(timeout)? {
            None => Ok(None),
            Some(f) => Ok(Some(self.normalize(f, next_fb_seq))),
        }
    }

    fn normalize(&self, f: SseBinary, _next_fb_seq: u64) -> Normalized {
        match f.body {
            SseBinaryBodyEnum::Confirm(c) => Normalized::Confirm(c),
            SseBinaryBodyEnum::Report(r) => Normalized::Report(r),
            SseBinaryBodyEnum::CancelReject(c) => Normalized::CancelReject(c),
            SseBinaryBodyEnum::OrderReject(r) => Normalized::OrderReject(r),
            SseBinaryBodyEnum::PlatformState(p) => Normalized::PlatformState(p),
            other => Normalized::Other(other),
        }
    }
}

/// 入向帧归一化包装（业务四类 + 平台状态 + 其他）。
#[derive(Debug)]
pub enum Normalized {
    /// 委托确认（三合一）
    Confirm(SseConfirm),
    /// 成交回报
    Report(SseReport),
    /// 撤单拒绝
    CancelReject(SseCancelReject),
    /// 委托拒绝（独立报文）
    OrderReject(SseOrderReject),
    /// 平台状态
    PlatformState(PlatformState),
    /// 其他（心跳/回报同步系等，M3+ 处理）
    Other(SseBinaryBodyEnum),
}
