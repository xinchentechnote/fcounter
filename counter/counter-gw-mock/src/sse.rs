//! SSE 可编程交易所桩（counter-design §3.9）。
//!
//! 行为约定：
//! * `Logon` → 回 `PlatformState{竞价平台, Open}`（登录成功约定，与 GW 会话一致）
//! * `NewOrderSingle` → 按脚本回 `Confirm(ExecType=0)`；脚本配置追加成交 `Report`
//! * `OrderCancel` → 按脚本回 `Confirm(ExecType=4)` 或 `CancelReject`
//! * `Heartbeat` → 忽略（不回显，减少噪声）
//! * 回报 `report_index` 从 1 连续递增；`set_id` 固定

use crate::MockHandle;
use binary_codec::BinaryCodec;
use bytes::BytesMut;
use sse_binary::cancel_reject::CancelReject;
use sse_binary::confirm::Confirm;
use sse_binary::logout::Logout;
use sse_binary::new_order_single::NewOrderSingle as SseNos;
use sse_binary::order_cancel::OrderCancel;
use sse_binary::order_reject::OrderReject;
use sse_binary::platform_state::PlatformState;
use sse_binary::report::Report;
use sse_binary::sse_binary::{SseBinary, SseBinaryBodyEnum};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// 单条委托的应答脚本。
#[derive(Clone, Debug)]
pub enum NosAction {
    /// 仅回受理确认
    Accept,
    /// 受理确认 + 全量成交（`px` 为交易所定点价，`trade_date` YYYYMMDD）
    Fill {
        /// 成交价（交易所定点）
        px: i64,
        /// 交易日 YYYYMMDD
        trade_date: u32,
    },
    /// 直接拒绝（OrderReject 独立报文）
    Reject {
        /// 拒绝码
        reason: u32,
        /// 交易日 YYYYMMDD
        trade_date: u32,
    },
}

/// 撤单的应答脚本。
#[derive(Clone, Debug)]
pub enum CancelAction {
    /// 撤单确认（Confirm ExecType=4）
    ConfirmCancel,
    /// 撤单拒绝
    Reject {
        /// 拒绝码
        reason: u32,
    },
}

/// 桩行为脚本（顺序消费；耗尽后退化为 Accept/ConfirmCancel）。
#[derive(Clone, Debug, Default)]
pub struct Script {
    /// NewOrderSingle 应答序列
    pub nos: Vec<NosAction>,
    /// OrderCancel 应答序列
    pub cancel: Vec<CancelAction>,
    /// 会话字段回显基准
    pub cfg: EchoCfg,
    /// 故障注入：回报 ReportIndex 跳跃次数（第 k 次 index 生成时额外 +1，制造缺口）
    pub index_gap_count: usize,
}

/// 回显字段基准（从委托原样回显之外需自定的字段）。
#[derive(Clone, Debug)]
pub struct EchoCfg {
    /// 竞价平台分区号
    pub set_id: u32,
    /// 业务编号回显
    pub biz_id: u32,
}

impl Default for EchoCfg {
    fn default() -> Self {
        EchoCfg {
            set_id: 1,
            biz_id: 1,
        }
    }
}

struct Shared {
    script: Script,
    report_index: AtomicU64,
    shutdown: Arc<AtomicBool>,
    /// 剩余跳跃次数
    remaining_gaps: AtomicUsize,
    /// 首条回报标记（首条正常建立游标，之后才注入跳跃）
    first_seen: AtomicBool,
}

/// 启动桩（监听 `127.0.0.1:0` 随机端口，单连接循环接受）。
pub fn spawn(script: Script) -> std::io::Result<MockHandle> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let remaining_gaps = script.index_gap_count;
    let shutdown = Arc::new(AtomicBool::new(false));
    let shared = Arc::new(Shared {
        script,
        report_index: AtomicU64::new(0),
        shutdown: Arc::clone(&shutdown),
        remaining_gaps: AtomicUsize::new(remaining_gaps),
        first_seen: AtomicBool::new(false),
    });
    let shutdown = Arc::clone(&shared.shutdown);
    let join = std::thread::Builder::new()
        .name("sse-mock".to_string())
        .spawn(move || {
            listener.set_nonblocking(true).ok();
            while !shared.shutdown.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        serve_connection(stream, &shared);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        })?;
    Ok(MockHandle {
        addr,
        shutdown,
        join: Some(join),
    })
}

fn serve_connection(mut stream: TcpStream, shared: &Shared) {
    stream.set_nodelay(true).ok();
    let mut rbuf = Vec::with_capacity(4096);
    let mut nos_i = 0usize;
    let mut cxl_i = 0usize;
    while !shared.shutdown.load(Ordering::Acquire) {
        // 解帧循环
        while let Some(frame) = try_decode(&mut rbuf) {
            let replies = handle_frame(frame, shared, &mut nos_i, &mut cxl_i);
            for r in replies {
                let mut buf = BytesMut::new();
                r.encode(&mut buf);
                if stream.write_all(&buf).is_err() {
                    return;
                }
            }
        }
        // 收包
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .ok();
        let mut tmp = [0u8; 4096];
        match stream.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => return,
        }
    }
    // 优雅回 Logout 再断
    let lo = SseBinary {
        msg_type: 41,
        msg_seq_num: 9999,
        msg_body_len: 0,
        body: SseBinaryBodyEnum::Logout(Logout {
            session_status: 3,
            text: "mock shutdown".into(),
        }),
        checksum: 0,
    };
    let mut buf = BytesMut::new();
    lo.encode(&mut buf);
    let _ = stream.write_all(&buf);
}

fn try_decode(rbuf: &mut Vec<u8>) -> Option<SseBinary> {
    if rbuf.len() < 16 {
        return None;
    }
    let body_len = u32::from_be_bytes([rbuf[12], rbuf[13], rbuf[14], rbuf[15]]) as usize;
    let total = 16 + body_len + 4;
    if rbuf.len() < total {
        return None;
    }
    let mut frame = bytes::Bytes::from(rbuf[..total].to_vec());
    rbuf.drain(..total);
    SseBinary::decode(&mut frame)
}

fn handle_frame(
    frame: SseBinary,
    shared: &Shared,
    nos_i: &mut usize,
    cxl_i: &mut usize,
) -> Vec<SseBinary> {
    let next_ri = || {
        let base = shared.report_index.fetch_add(1, Ordering::Relaxed) + 1;
        let first = !shared.first_seen.swap(true, Ordering::Relaxed);
        if !first && shared.remaining_gaps.load(Ordering::Relaxed) > 0 {
            shared.remaining_gaps.fetch_sub(1, Ordering::Relaxed);
            shared.report_index.fetch_add(1, Ordering::Relaxed); // 制造缺口
            base + 1
        } else {
            base
        }
    };
    let cfg = &shared.script.cfg;
    match frame.body {
        SseBinaryBodyEnum::Logon(_) => {
            vec![SseBinary {
                msg_type: 209,
                msg_seq_num: 1,
                msg_body_len: 0,
                body: SseBinaryBodyEnum::PlatformState(PlatformState {
                    platform_id: 0,
                    platform_state: 2, // Open
                }),
                checksum: 0,
            }]
        }
        SseBinaryBodyEnum::Heartbeat(_) => vec![],
        SseBinaryBodyEnum::NewOrderSingle(nos) => {
            let action = shared
                .script
                .nos
                .get(*nos_i)
                .cloned()
                .unwrap_or(NosAction::Accept);
            *nos_i += 1;
            match action {
                NosAction::Accept => vec![confirm_from_nos(&nos, cfg, next_ri(), "0", "0", 0)],
                NosAction::Fill { px, trade_date } => vec![
                    confirm_from_nos(&nos, cfg, next_ri(), "0", "0", 0),
                    report_from_nos(&nos, cfg, next_ri(), px, trade_date),
                ],
                NosAction::Reject { reason, trade_date } => vec![SseBinary {
                    msg_type: 204,
                    msg_seq_num: 0,
                    msg_body_len: 0,
                    body: SseBinaryBodyEnum::OrderReject(OrderReject {
                        biz_id: nos.biz_id,
                        biz_pbu: nos.biz_pbu.clone(),
                        cl_ord_id: nos.cl_ord_id.clone(),
                        security_id: nos.security_id.clone(),
                        ord_rej_reason: reason,
                        trade_date,
                        transact_time: nos.transact_time,
                        user_info: nos.user_info.clone(),
                    }),
                    checksum: 0,
                }],
            }
        }
        SseBinaryBodyEnum::OrderCancel(cxl) => {
            let action = shared
                .script
                .cancel
                .get(*cxl_i)
                .cloned()
                .unwrap_or(CancelAction::ConfirmCancel);
            *cxl_i += 1;
            match action {
                CancelAction::ConfirmCancel => vec![cancel_confirm(&cxl, cfg, next_ri())],
                CancelAction::Reject { reason } => vec![SseBinary {
                    msg_type: 59,
                    msg_seq_num: 0,
                    msg_body_len: 0,
                    body: SseBinaryBodyEnum::CancelReject(CancelReject {
                        pbu: cxl.biz_pbu.clone(),
                        set_id: cfg.set_id,
                        report_index: next_ri(),
                        biz_id: cxl.biz_id,
                        biz_pbu: cxl.biz_pbu.clone(),
                        cl_ord_id: cxl.cl_ord_id.clone(),
                        security_id: cxl.security_id.clone(),
                        orig_cl_ord_id: cxl.orig_cl_ord_id.clone(),
                        branch_id: cxl.branch_id.clone(),
                        cxl_rej_reason: reason,
                        trade_date: 20260929,
                        transact_time: cxl.transact_time,
                        user_info: cxl.user_info.clone(),
                    }),
                    checksum: 0,
                }],
            }
        }
        _ => vec![],
    }
}

fn confirm_from_nos(
    nos: &SseNos,
    cfg: &EchoCfg,
    ri: u64,
    exec_type: &str,
    ord_status: &str,
    _rej: u32,
) -> SseBinary {
    SseBinary {
        msg_type: 32,
        msg_seq_num: 0,
        msg_body_len: 0,
        body: SseBinaryBodyEnum::Confirm(Confirm {
            pbu: nos.biz_pbu.clone(),
            set_id: cfg.set_id,
            report_index: ri,
            biz_id: nos.biz_id,
            exec_type: exec_type.into(),
            biz_pbu: nos.biz_pbu.clone(),
            cl_ord_id: nos.cl_ord_id.clone(),
            security_id: nos.security_id.clone(),
            account: nos.account.clone(),
            owner_type: nos.owner_type,
            side: nos.side.clone(),
            price: nos.price,
            order_qty: nos.order_qty,
            leaves_qty: if exec_type == "4" { 0 } else { nos.order_qty },
            cxl_qty: if exec_type == "4" { nos.order_qty } else { 0 },
            ord_type: nos.ord_type.clone(),
            time_in_force: nos.time_in_force.clone(),
            ord_status: ord_status.into(),
            credit_tag: nos.credit_tag.clone(),
            orig_cl_ord_id: String::new(),
            clearing_firm: nos.clearing_firm.clone(),
            branch_id: nos.branch_id.clone(),
            ord_rej_reason: 0,
            ord_cnfm_id: format!("O{ri:015}"),
            orig_ord_cnfm_id: String::new(),
            trade_date: 20260929,
            transact_time: nos.transact_time,
            user_info: nos.user_info.clone(),
        }),
        checksum: 0,
    }
}

fn report_from_nos(nos: &SseNos, cfg: &EchoCfg, ri: u64, px: i64, trade_date: u32) -> SseBinary {
    SseBinary {
        msg_type: 103,
        msg_seq_num: 0,
        msg_body_len: 0,
        body: SseBinaryBodyEnum::Report(Report {
            pbu: nos.biz_pbu.clone(),
            set_id: cfg.set_id,
            report_index: ri,
            biz_id: nos.biz_id,
            exec_type: "F".into(),
            biz_pbu: nos.biz_pbu.clone(),
            cl_ord_id: nos.cl_ord_id.clone(),
            security_id: nos.security_id.clone(),
            account: nos.account.clone(),
            owner_type: nos.owner_type,
            order_entry_time: nos.transact_time,
            last_px: px,
            last_qty: nos.order_qty,
            gross_trade_amt: (nos.order_qty as i128 * px as i128 / 10_000) as i64,
            side: nos.side.clone(),
            order_qty: nos.order_qty,
            leaves_qty: 0,
            ord_status: "0".into(),
            credit_tag: nos.credit_tag.clone(),
            clearing_firm: nos.clearing_firm.clone(),
            branch_id: nos.branch_id.clone(),
            trd_cnfm_id: format!("T{ri:015}"),
            ord_cnfm_id: format!("O{ri:015}"),
            trade_date,
            transact_time: nos.transact_time + 1,
            user_info: nos.user_info.clone(),
        }),
        checksum: 0,
    }
}

fn cancel_confirm(cxl: &OrderCancel, cfg: &EchoCfg, ri: u64) -> SseBinary {
    SseBinary {
        msg_type: 32,
        msg_seq_num: 0,
        msg_body_len: 0,
        body: SseBinaryBodyEnum::Confirm(Confirm {
            pbu: cxl.biz_pbu.clone(),
            set_id: cfg.set_id,
            report_index: ri,
            biz_id: cxl.biz_id,
            exec_type: "4".into(),
            biz_pbu: cxl.biz_pbu.clone(),
            cl_ord_id: cxl.cl_ord_id.clone(),
            security_id: cxl.security_id.clone(),
            account: cxl.account.clone(),
            owner_type: cxl.owner_type,
            side: cxl.side.clone(),
            price: 0,
            order_qty: 0,
            leaves_qty: 0,
            cxl_qty: 0,
            ord_type: "2".into(),
            time_in_force: "0".into(),
            ord_status: "4".into(),
            credit_tag: "00".into(),
            orig_cl_ord_id: cxl.orig_cl_ord_id.clone(),
            clearing_firm: String::new(),
            branch_id: cxl.branch_id.clone(),
            ord_rej_reason: 0,
            ord_cnfm_id: format!("O{ri:015}"),
            orig_ord_cnfm_id: String::new(),
            trade_date: 20260929,
            transact_time: cxl.transact_time,
            user_info: cxl.user_info.clone(),
        }),
        checksum: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sse_binary::logon::Logon;

    #[test]
    fn mock_accepts_and_fills() {
        let script = Script {
            nos: vec![NosAction::Fill {
                px: 1_700_550_000,
                trade_date: 20260929,
            }],
            cancel: vec![CancelAction::Reject { reason: 2001 }],
            cfg: EchoCfg::default(),
            index_gap_count: 0,
        };
        let handle = spawn(script).unwrap();
        let mut client = TcpStream::connect(handle.addr()).unwrap();
        client.set_nodelay(true).unwrap();

        // Logon → PlatformState
        let logon = SseBinary {
            msg_type: 40,
            msg_seq_num: 1,
            msg_body_len: 0,
            body: SseBinaryBodyEnum::Logon(Logon {
                sender_comp_id: "S".into(),
                target_comp_id: "T".into(),
                heart_bt_int: 1,
                prtcl_version: "0.57".into(),
                trade_date: 20260929,
                q_size: 0,
            }),
            checksum: 0,
        };
        let mut buf = BytesMut::new();
        logon.encode(&mut buf);
        client.write_all(&buf).unwrap();

        // 读 PlatformState
        let mut rbuf = Vec::new();
        let mut got = None;
        for _ in 0..50 {
            let mut tmp = [0u8; 1024];
            client
                .set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            if let Ok(n) = client.read(&mut tmp) {
                rbuf.extend_from_slice(&tmp[..n]);
                while let Some(f) = try_decode(&mut rbuf) {
                    got = Some(f);
                }
            }
            if got.is_some() {
                break;
            }
        }
        let f = got.expect("应收到 PlatformState");
        assert_eq!(f.msg_type, 209);
        handle.stop();
    }
}
