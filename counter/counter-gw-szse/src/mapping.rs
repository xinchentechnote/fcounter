//! FB-SDK ↔ SZSE Binary 字段级映射（ApplID=010 现货竞价子集，counter-design §3.6）。

use crate::time::ns_to_szse;
use crate::SessionCfg;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::types::*;
use flexbin::Decimal;
use szse_binary::cancel_reject::CancelReject as SzCancelReject;
use szse_binary::execution_confirm::{ExecutionConfirm, ExecutionConfirmApplExtendEnum};
use szse_binary::execution_report::{ExecutionReport, ExecutionReportApplExtendEnum};
use szse_binary::extend_100101::Extend100101;
use szse_binary::extend_200102::Extend200102;
use szse_binary::extend_200115::Extend200115;
use szse_binary::new_order::{NewOrder as SzNewOrder, NewOrderApplExtendEnum};

// ---------------------------------------------------------------- 出向

/// FB-SDK OrdType → 深市 OrdType 字符（协议 §4.2；市价子类型映射待实测校准：
/// 2/4/5 统一降级 '1' 市价 + Extend 默认参数，映射表配置化在 M3 接入）。
pub fn ord_type_to_szse(t: OrdType) -> &'static str {
    match t {
        OrdType::Limit => "2",
        OrdType::SelfBest => "U",
        OrdType::OpponentBest | OrdType::BestFiveThenLimit | OrdType::ImmediateOrCancel => "1",
        OrdType::Other(_) => "2",
    }
}

/// 深市 OrdType 字符 → FB-SDK OrdType。
pub fn ord_type_from_szse(s: &str) -> OrdType {
    match s.trim() {
        "2" => OrdType::Limit,
        "U" => OrdType::SelfBest,
        "1" => OrdType::OpponentBest, // 占位：市价子类型依赖 Extend 参数，M3 校准
        other => OrdType::Other(other.as_bytes().first().copied().unwrap_or(0)),
    }
}

/// FB-SDK 委托 → SZSE NewOrder（ApplID=010，含 Extend100101）。
pub fn nos_to_szse(m: &NewOrderSingle, cfg: &SessionCfg) -> SzNewOrder {
    let market_px = {
        let shift = m.price.scale as i32 - cfg.price_scale as i32;
        if shift >= 0 {
            m.price
                .mantissa
                .saturating_mul(10i64.checked_pow(shift as u32).unwrap_or(i64::MAX))
        } else {
            m.price.mantissa / 10i64.pow((-shift) as u32)
        }
    };
    SzNewOrder {
        appl_id: cfg.appl_id.clone(),
        submitting_pbuid: cfg.submitting_pbuid.clone(),
        security_id: m.security_id.get().to_string(),
        security_id_source: cfg.security_id_source.clone(),
        owner_type: 0,
        clearing_firm: cfg.clearing_firm.clone(),
        transact_time: ns_to_szse(0), // 占位：M3 接入实时时间
        user_info: cfg.user_info.clone(),
        cl_ord_id: m.cl_ord_id.get().to_string(),
        account_id: cfg.account_id.clone(),
        branch_id: cfg.branch_id.clone(),
        order_restrictions: "    ".to_string(),
        side: match m.side {
            Side::Buy => "1".to_string(),
            _ => "2".to_string(),
        },
        ord_type: ord_type_to_szse(m.ord_type).to_string(),
        order_qty: m.order_qty,
        price: market_px,
        appl_extend: NewOrderApplExtendEnum::Extend100101(Extend100101 {
            stop_px: 0,
            min_qty: 0,
            max_price_levels: 0,
            time_in_force: "0".to_string(),
            cash_margin: "1".to_string(),
        }),
    }
}

// ---------------------------------------------------------------- 入向

/// 深市 ExecType 字符 → FB-SDK ExecType（'0'/'4'/'8'；'F'=Trade 走 ExecutionReport）。
pub fn exec_type_from_szse(s: &str) -> ExecType {
    match s.trim() {
        "0" => ExecType::OrderConfirm,
        "4" => ExecType::CancelConfirm,
        "8" => ExecType::OrderReject,
        _ => ExecType::OrderConfirm,
    }
}

/// 深市 OrdStatus 字符 → FB-SDK OrdStatus（深市含 1 部分成交 / 2 全部成交）。
pub fn ord_status_from_szse(s: &str) -> OrdStatus {
    match s.trim() {
        "0" => OrdStatus::New,
        "1" => OrdStatus::PartiallyFilled,
        "2" => OrdStatus::Filled,
        "4" => OrdStatus::Cancelled,
        "8" => OrdStatus::Rejected,
        _ => OrdStatus::New,
    }
}

/// SZSE ExecutionConfirm（ExecType 0/4/8 三合一）→ FB-SDK OrderConfirm。
pub fn confirm_from_szse(c: &ExecutionConfirm, seq: u64) -> OrderConfirm {
    let exec_type = exec_type_from_szse(&c.exec_type);
    OrderConfirm {
        seq_num: seq,
        transact_time: flexbin::Timestamp(0), // 占位：M3 接入 szse_to_ns
        cl_ord_id: ClOrdID::new(c.cl_ord_id.trim().parse().unwrap_or(0)),
        orig_cl_ord_id: c
            .orig_cl_ord_id
            .trim()
            .parse()
            .ok()
            .filter(|v| *v > 0)
            .map(ClOrdID::new),
        order_qty: c.order_qty,
        leaves_qty: c.leaves_qty,
        ord_rej_reason: (exec_type == ExecType::OrderReject).then_some(c.ord_rej_reason),
        exec_type,
        ord_status: ord_status_from_szse(&c.ord_status),
        security_id: SecurityID::new(c.security_id.trim().parse().unwrap_or(0)),
        market: Market::Szse,
        side: if c.side.trim() == "2" {
            Side::Sell
        } else {
            Side::Buy
        },
    }
}

/// SZSE ExecutionReport（成交）→ FB-SDK Trade。
pub fn report_from_szse(r: &ExecutionReport, seq: u64, cfg: &SessionCfg) -> Trade {
    Trade {
        seq_num: seq,
        transact_time: flexbin::Timestamp(0), // 占位：M3 接入 szse_to_ns
        cl_ord_id: ClOrdID::new(r.cl_ord_id.trim().parse().unwrap_or(0)),
        exec_id: ExecID::new(0), // 柜台成交编号由 Core 分配
        last_qty: r.last_qty,
        cum_qty: r.cum_qty,
        leaves_qty: r.leaves_qty,
        last_px: Decimal::new(r.last_px, cfg.price_scale),
        security_id: SecurityID::new(r.security_id.trim().parse().unwrap_or(0)),
        market: Market::Szse,
        side: if r.side.trim() == "2" {
            Side::Sell
        } else {
            Side::Buy
        },
        ord_status: ord_status_from_szse(&r.ord_status),
    }
}

/// SZSE CancelReject → FB-SDK CancelReject。
pub fn cancel_reject_from_szse(
    c: &SzCancelReject,
    seq: u64,
) -> fcp_proto::business::cancel_reject::CancelReject {
    fcp_proto::business::cancel_reject::CancelReject {
        seq_num: seq,
        transact_time: flexbin::Timestamp(0), // 占位：M3
        cl_ord_id: ClOrdID::new(c.cl_ord_id.trim().parse().unwrap_or(0)),
        orig_cl_ord_id: ClOrdID::new(c.orig_cl_ord_id.trim().parse().unwrap_or(0)),
        security_id: SecurityID::new(c.security_id.trim().parse().unwrap_or(0)),
        cxl_rej_reason: c.cxl_rej_reason,
        ord_status: ord_status_from_szse(&c.ord_status),
        market: Market::Szse,
    }
}

/// SZSE BusinessReject（前置拒绝，business_reject_ref_id=ClOrdID）→ FB-SDK OrderConfirm（ExecType=8）。
pub fn business_reject_from_szse(
    r: &szse_binary::business_reject::BusinessReject,
    seq: u64,
) -> OrderConfirm {
    OrderConfirm {
        seq_num: seq,
        transact_time: flexbin::Timestamp(0), // 占位：M3 接入 szse_to_ns
        cl_ord_id: ClOrdID::new(r.business_reject_ref_id.trim().parse().unwrap_or(0)),
        orig_cl_ord_id: None,
        order_qty: 0,
        leaves_qty: 0,
        ord_rej_reason: Some(r.business_reject_reason),
        exec_type: ExecType::OrderReject,
        ord_status: OrdStatus::Rejected,
        security_id: SecurityID::new(r.security_id.trim().parse().unwrap_or(0)),
        market: Market::Szse,
        side: Side::Buy,
    }
}

/// 空成交扩展（构造 mock 报文用）。
pub fn empty_report_extend() -> ExecutionReportApplExtendEnum {
    ExecutionReportApplExtendEnum::Extend200115(Extend200115 {
        cash_margin: "1".to_string(),
    })
}

/// 空确认扩展（构造 mock 报文用）。
pub fn empty_confirm_extend() -> ExecutionConfirmApplExtendEnum {
    ExecutionConfirmApplExtendEnum::Extend200102(Extend200102 {
        stop_px: 0,
        min_qty: 0,
        max_price_levels: 0,
        time_in_force: "0".to_string(),
        cash_margin: "1".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_maps() {
        assert_eq!(ord_type_to_szse(OrdType::Limit), "2");
        assert_eq!(ord_type_to_szse(OrdType::SelfBest), "U");
        assert_eq!(ord_type_from_szse("2"), OrdType::Limit);
        assert_eq!(ord_type_from_szse("U"), OrdType::SelfBest);
        assert_eq!(exec_type_from_szse("8"), ExecType::OrderReject);
        assert_eq!(ord_status_from_szse("1"), OrdStatus::PartiallyFilled);
        assert_eq!(ord_status_from_szse("2"), OrdStatus::Filled);
    }

    /// golden 往返：FB-SDK 委托 → SZSE 结构 → 编码 → 解码 → 字段一致。
    #[test]
    fn nos_golden_roundtrip() {
        use binary_codec::BinaryCodec;
        use bytes::{Bytes, BytesMut};

        let cfg = SessionCfg::default();
        let m = NewOrderSingle {
            seq_num: 1,
            cl_ord_id: ClOrdID::new(42),
            order_qty: 200,
            price: Decimal::new(12345, -3),  // 12.345
            security_id: SecurityID::new(1), // 000001
            account_id: AccountID::new(0),
            market: Market::Szse,
            side: Side::Sell,
            ord_type: OrdType::Limit,
            time_in_force: None,
        };
        let sz = nos_to_szse(&m, &cfg);
        assert_eq!(sz.cl_ord_id.trim(), "42");
        assert_eq!(sz.security_id.trim(), "1");
        assert_eq!(sz.price, 123_450); // 12.345 × 10^4
        assert_eq!(sz.ord_type.trim(), "2");
        assert_eq!(sz.side.trim(), "2");

        let mut buf = BytesMut::new();
        sz.encode(&mut buf);
        let mut bytes: Bytes = buf.freeze();
        let back = SzNewOrder::decode(&mut bytes).unwrap();
        // 编解码后定长字段补空格被 trim——比较业务语义等价字段
        assert_eq!(back.cl_ord_id.trim(), sz.cl_ord_id.trim());
        assert_eq!(back.security_id.trim(), sz.security_id.trim());
        assert_eq!(back.price, sz.price);
        assert_eq!(back.order_qty, sz.order_qty);
        assert_eq!(back.ord_type.trim(), sz.ord_type.trim());
        assert_eq!(back.side.trim(), sz.side.trim());
        assert_eq!(back.appl_id.trim(), sz.appl_id.trim());
    }

    /// 确认/成交/撤单拒 映射字段正确性。
    #[test]
    fn inbound_mapping() {
        let cfg = SessionCfg::default();
        let ec = ExecutionConfirm {
            partition_no: 1,
            report_index: 5,
            appl_id: "010".into(),
            reporting_pbuid: "PBU".into(),
            submitting_pbuid: "PBU".into(),
            security_id: "1       ".into(),
            security_id_source: "102".into(),
            owner_type: 0,
            clearing_firm: "00".into(),
            transact_time: 20_260_930_093_000_000,
            user_info: String::new(),
            order_id: "SZ000001".into(),
            cl_ord_id: "77      ".into(),
            quote_msg_id: String::new(),
            orig_cl_ord_id: String::new(),
            exec_id: "E1".into(),
            exec_type: "0".into(),
            ord_status: "0".into(),
            ord_rej_reason: 0,
            leaves_qty: 100,
            cum_qty: 0,
            side: "1".into(),
            ord_type: "2".into(),
            order_qty: 100,
            price: 123_450,
            account_id: "ACC".into(),
            branch_id: "BR".into(),
            order_restrictions: "    ".into(),
            appl_extend: empty_confirm_extend(),
        };
        let fc = confirm_from_szse(&ec, 3);
        assert_eq!(fc.seq_num, 3);
        assert_eq!(fc.cl_ord_id.get(), 77);
        assert_eq!(fc.security_id.get(), 1);
        assert_eq!(fc.exec_type, ExecType::OrderConfirm);
        assert_eq!(fc.ord_status, OrdStatus::New);
        assert_eq!(fc.leaves_qty, 100);

        let er = ExecutionReport {
            partition_no: 1,
            report_index: 6,
            appl_id: "010".into(),
            reporting_pbuid: "PBU".into(),
            submitting_pbuid: "PBU".into(),
            security_id: "1       ".into(),
            security_id_source: "102".into(),
            owner_type: 0,
            clearing_firm: "00".into(),
            transact_time: 20_260_930_093_000_001,
            user_info: String::new(),
            order_id: "SZ000001".into(),
            cl_ord_id: "77      ".into(),
            quote_msg_id: String::new(),
            exec_id: "E2".into(),
            exec_type: "F".into(),
            ord_status: "2".into(),
            last_px: 123_500,
            last_qty: 100,
            leaves_qty: 0,
            cum_qty: 100,
            side: "1".into(),
            account_id: "ACC".into(),
            branch_id: "BR".into(),
            appl_extend: empty_report_extend(),
        };
        let ft = report_from_szse(&er, 4, &cfg);
        assert_eq!(ft.seq_num, 4);
        assert_eq!(ft.last_qty, 100);
        assert_eq!(ft.cum_qty, 100);
        assert_eq!(ft.last_px.to_string(), "12.35");
        assert_eq!(ft.ord_status, OrdStatus::Filled);
    }
}
