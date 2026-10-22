//! SZSE 可编程交易所桩（与 SSE 桩同构：Logon → PlatformStateInfo / NewOrder → Confirm/Report / Cancel）。

use crate::MockHandle;
use binary_codec::BinaryCodec;
use bytes::BytesMut;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use szse_binary::cancel_reject::CancelReject;
use szse_binary::execution_confirm::{ExecutionConfirm, ExecutionConfirmApplExtendEnum};
use szse_binary::execution_report::{ExecutionReport, ExecutionReportApplExtendEnum};
use szse_binary::extend_200102::Extend200102;
use szse_binary::extend_200115::Extend200115;
use szse_binary::logon::Logon;
use szse_binary::logout::Logout;
use szse_binary::new_order::{NewOrder as SzNewOrder, NewOrderApplExtendEnum};
use szse_binary::order_cancel_request::OrderCancelRequest;
use szse_binary::platform_state_info::PlatformStateInfo;
use szse_binary::szse_binary::{SzseBinary, SzseBinaryBodyEnum};

/// 单条委托应答脚本（与 SSE 桩同构）。
#[derive(Clone, Debug)]
pub enum NosAction {
    /// 仅回受理确认（ExecType=0）
    Accept,
    /// 受理确认 + 全量成交（`px` 为 N13(4) 定点，`trade_date` YYYYMMDDHHMMSSsss 格式 i64）
    Fill {
        /// 成交价（N13(4) 定点）
        px: i64,
        /// 回报时间（YYYYMMDDHHMMSSsss）
        ts: i64,
    },
    /// 直接拒绝（ExecType=8）
    Reject {
        /// 拒绝码
        reason: u16,
        /// 回报时间
        ts: i64,
    },
}

/// 撤单应答脚本。
#[derive(Clone, Debug)]
pub enum CancelAction {
    /// 撤单确认（Confirm ExecType=4）
    ConfirmCancel,
    /// 撤单拒绝
    Reject {
        /// 拒绝码
        reason: u16,
    },
}

/// 桩行为脚本。
#[derive(Clone, Debug, Default)]
pub struct Script {
    /// NewOrder 应答序列（耗尽后退化为 Accept）
    pub nos: Vec<NosAction>,
    /// OrderCancelRequest 应答序列（耗尽后退化为 ConfirmCancel）
    pub cancel: Vec<CancelAction>,
}

struct Shared {
    script: Script,
    report_index: AtomicI64,
    shutdown: Arc<AtomicBool>,
}

/// 启动桩（监听 `127.0.0.1:0` 随机端口，单连接循环接受）。
pub fn spawn(script: Script) -> std::io::Result<MockHandle> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shared = Arc::new(Shared {
        script,
        report_index: AtomicI64::new(0),
        shutdown: Arc::clone(&shutdown),
    });
    let join = std::thread::Builder::new()
        .name("szse-mock".to_string())
        .spawn(move || {
            listener.set_nonblocking(true).ok();
            while !shared.shutdown.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => serve_connection(stream, &shared),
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
    let lo = SzseBinary {
        msg_type: 2,
        body_length: 0,
        body: SzseBinaryBodyEnum::Logout(Logout {
            session_status: 3,
            text: "mock shutdown".into(),
        }),
        checksum: 0,
    };
    let mut buf = BytesMut::new();
    lo.encode(&mut buf);
    let _ = stream.write_all(&buf);
}

fn try_decode(rbuf: &mut Vec<u8>) -> Option<SzseBinary> {
    if rbuf.len() < 8 {
        return None;
    }
    let body_len = u32::from_be_bytes([rbuf[4], rbuf[5], rbuf[6], rbuf[7]]) as usize;
    let total = 8 + body_len + 4;
    if rbuf.len() < total {
        return None;
    }
    let mut frame = bytes::Bytes::from(rbuf[..total].to_vec());
    rbuf.drain(..total);
    SzseBinary::decode(&mut frame)
}

fn handle_frame(
    frame: SzseBinary,
    shared: &Shared,
    nos_i: &mut usize,
    cxl_i: &mut usize,
) -> Vec<SzseBinary> {
    let next_ri = || shared.report_index.fetch_add(1, Ordering::Relaxed) + 1;
    match frame.body {
        SzseBinaryBodyEnum::Logon(Logon { .. }) => vec![SzseBinary {
            msg_type: 6,
            body_length: 0,
            body: SzseBinaryBodyEnum::PlatformStateInfo(PlatformStateInfo {
                platform_id: 1,    // 现货集中竞价
                platform_state: 2, // Open
            }),
            checksum: 0,
        }],
        SzseBinaryBodyEnum::Heartbeat(_) => vec![],
        SzseBinaryBodyEnum::NewOrder(nos) => {
            let action = shared
                .script
                .nos
                .get(*nos_i)
                .cloned()
                .unwrap_or(NosAction::Accept);
            *nos_i += 1;
            match action {
                NosAction::Accept => vec![exec_confirm_from_nos(&nos, next_ri(), "0", "0", 0)],
                NosAction::Fill { px, ts } => vec![
                    exec_confirm_from_nos(&nos, next_ri(), "0", "0", 0),
                    exec_report_from_nos(&nos, next_ri(), px, ts),
                ],
                NosAction::Reject { reason, ts } => {
                    vec![exec_confirm_from_nos(&nos, next_ri(), "8", "8", reason)]
                        .into_iter()
                        .map(|mut c| {
                            if let SzseBinaryBodyEnum::ExecutionConfirm(ec) = &mut c.body {
                                ec.transact_time = ts;
                            }
                            c
                        })
                        .collect()
                }
            }
        }
        SzseBinaryBodyEnum::OrderCancelRequest(cxl) => {
            let action = shared
                .script
                .cancel
                .get(*cxl_i)
                .cloned()
                .unwrap_or(CancelAction::ConfirmCancel);
            *cxl_i += 1;
            match action {
                CancelAction::ConfirmCancel => vec![cancel_confirm(&cxl, next_ri())],
                CancelAction::Reject { reason } => vec![SzseBinary {
                    msg_type: 290_008,
                    body_length: 0,
                    body: SzseBinaryBodyEnum::CancelReject(CancelReject {
                        partition_no: 1,
                        report_index: next_ri(),
                        appl_id: cxl.appl_id.clone(),
                        reporting_pbuid: cxl.submitting_pbuid.clone(),
                        submitting_pbuid: cxl.submitting_pbuid.clone(),
                        security_id: cxl.security_id.clone(),
                        security_id_source: cxl.security_id_source.clone(),
                        owner_type: cxl.owner_type,
                        clearing_firm: cxl.clearing_firm.clone(),
                        transact_time: cxl.transact_time,
                        user_info: cxl.user_info.clone(),
                        cl_ord_id: cxl.cl_ord_id.clone(),
                        orig_cl_ord_id: cxl.orig_cl_ord_id.clone(),
                        side: cxl.side.clone(),
                        ord_status: "0".into(),
                        cxl_rej_reason: reason,
                        reject_text: "mock".into(),
                        order_id: String::new(),
                    }),
                    checksum: 0,
                }],
            }
        }
        _ => vec![],
    }
}

fn exec_confirm_from_nos(
    nos: &SzNewOrder,
    ri: i64,
    exec_type: &str,
    ord_status: &str,
    rej: u16,
) -> SzseBinary {
    SzseBinary {
        msg_type: 200_102,
        body_length: 0,
        body: SzseBinaryBodyEnum::ExecutionConfirm(ExecutionConfirm {
            partition_no: 1,
            report_index: ri,
            appl_id: nos.appl_id.clone(),
            reporting_pbuid: nos.submitting_pbuid.clone(),
            submitting_pbuid: nos.submitting_pbuid.clone(),
            security_id: nos.security_id.clone(),
            security_id_source: nos.security_id_source.clone(),
            owner_type: nos.owner_type,
            clearing_firm: nos.clearing_firm.clone(),
            transact_time: nos.transact_time,
            user_info: nos.user_info.clone(),
            order_id: format!("SZ{ri:08}"),
            cl_ord_id: nos.cl_ord_id.clone(),
            quote_msg_id: String::new(),
            orig_cl_ord_id: String::new(),
            exec_id: format!("E{ri:08}"),
            exec_type: exec_type.into(),
            ord_status: ord_status.into(),
            ord_rej_reason: rej,
            leaves_qty: if exec_type == "4" { 0 } else { nos.order_qty },
            cum_qty: 0,
            side: nos.side.clone(),
            ord_type: nos.ord_type.clone(),
            order_qty: nos.order_qty,
            price: nos.price,
            account_id: nos.account_id.clone(),
            branch_id: nos.branch_id.clone(),
            order_restrictions: nos.order_restrictions.clone(),
            appl_extend: ExecutionConfirmApplExtendEnum::Extend200102(Extend200102 {
                stop_px: 0,
                min_qty: 0,
                max_price_levels: 0,
                time_in_force: "0".into(),
                cash_margin: "1".into(),
            }),
        }),
        checksum: 0,
    }
}

fn exec_report_from_nos(nos: &SzNewOrder, ri: i64, px: i64, ts: i64) -> SzseBinary {
    SzseBinary {
        msg_type: 200_115,
        body_length: 0,
        body: SzseBinaryBodyEnum::ExecutionReport(ExecutionReport {
            partition_no: 1,
            report_index: ri,
            appl_id: nos.appl_id.clone(),
            reporting_pbuid: nos.submitting_pbuid.clone(),
            submitting_pbuid: nos.submitting_pbuid.clone(),
            security_id: nos.security_id.clone(),
            security_id_source: nos.security_id_source.clone(),
            owner_type: nos.owner_type,
            clearing_firm: nos.clearing_firm.clone(),
            transact_time: ts,
            user_info: nos.user_info.clone(),
            order_id: format!("SZ{ri:08}"),
            cl_ord_id: nos.cl_ord_id.clone(),
            quote_msg_id: String::new(),
            exec_id: format!("E{ri:08}"),
            exec_type: "F".into(),
            ord_status: "2".into(), // 全部成交
            last_px: px,
            last_qty: nos.order_qty,
            leaves_qty: 0,
            cum_qty: nos.order_qty,
            side: nos.side.clone(),
            account_id: nos.account_id.clone(),
            branch_id: nos.branch_id.clone(),
            appl_extend: ExecutionReportApplExtendEnum::Extend200115(Extend200115 {
                cash_margin: "1".into(),
            }),
        }),
        checksum: 0,
    }
}

fn cancel_confirm(cxl: &OrderCancelRequest, ri: i64) -> SzseBinary {
    SzseBinary {
        msg_type: 200_102,
        body_length: 0,
        body: SzseBinaryBodyEnum::ExecutionConfirm(ExecutionConfirm {
            partition_no: 1,
            report_index: ri,
            appl_id: cxl.appl_id.clone(),
            reporting_pbuid: cxl.submitting_pbuid.clone(),
            submitting_pbuid: cxl.submitting_pbuid.clone(),
            security_id: cxl.security_id.clone(),
            security_id_source: cxl.security_id_source.clone(),
            owner_type: cxl.owner_type,
            clearing_firm: cxl.clearing_firm.clone(),
            transact_time: cxl.transact_time,
            user_info: cxl.user_info.clone(),
            order_id: format!("SZ{ri:08}"),
            cl_ord_id: cxl.cl_ord_id.clone(),
            quote_msg_id: String::new(),
            orig_cl_ord_id: cxl.orig_cl_ord_id.clone(),
            exec_id: format!("E{ri:08}"),
            exec_type: "4".into(),
            ord_status: "4".into(),
            ord_rej_reason: 0,
            leaves_qty: 0,
            cum_qty: 0,
            side: cxl.side.clone(),
            ord_type: "2".into(),
            order_qty: 0,
            price: 0,
            account_id: String::new(),
            branch_id: String::new(),
            order_restrictions: String::new(),
            appl_extend: ExecutionConfirmApplExtendEnum::Extend200102(Extend200102 {
                stop_px: 0,
                min_qty: 0,
                max_price_levels: 0,
                time_in_force: "0".into(),
                cash_margin: "1".into(),
            }),
        }),
        checksum: 0,
    }
}

// 让 match 的 NewOrderApplExtendEnum 产生 unused warning 消除
#[allow(unused)]
fn _touch_extend(e: &NewOrderApplExtendEnum) {}
