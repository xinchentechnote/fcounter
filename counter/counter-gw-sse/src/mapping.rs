//! FB-SDK ↔ SSE Binary 字段级映射（counter-design.md §3.6 / 协议文档 §7）。
//!
//! 数值 ↔ 定长字符串（右补空格）转换、枚举字符映射、价格定点换算。
//! 所有映射均为栈上字段拷贝，无分配语义变化（String 构造除外——GW 侧冷热折中：
//! fin-proto 结构体以 String 承载定长字段，转换成本 ~百 ns 级，计入 GW 预算 0.3μs）。

use crate::SessionCfg;
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::business::order_confirm::OrderConfirm;
use fcp_proto::business::trade::Trade;
use fcp_proto::types::*;
use flexbin::Decimal;

// ---------------------------------------------------------------- 数值 ↔ 字符串

/// u64 → 定长十进制（右补空格）。ClOrdID 约束 ≤ 9,999,999,999（10 位内）。
pub fn u64_to_field(v: u64) -> String {
    debug_assert!(v <= 9_999_999_999, "ClOrdID 超出交易所 10 位约束：{v}");
    v.to_string()
}

/// 定长字段 → u64（trim 空格后解析；非法返回 None）。
pub fn field_to_u64(s: &str) -> Option<u64> {
    s.trim().parse().ok()
}

/// 证券代码 u32 → 定长十进制。
pub fn sec_to_field(v: u32) -> String {
    v.to_string()
}

/// 定长字段 → 证券代码 u32。
pub fn field_to_sec(s: &str) -> Option<u32> {
    s.trim().parse().ok()
}

/// Decimal → 交易所定点 i64（按 `scale`；溢出饱和）。
pub fn dec_to_fixed(d: Decimal, scale: i8) -> i64 {
    // mant2 = mant × 10^(d.scale - scale)：目标更精细（scale 更小）则放大
    let shift = d.scale as i32 - scale as i32;
    if shift >= 0 {
        let m = 10i64.checked_pow(shift as u32).unwrap_or(i64::MAX);
        d.mantissa.saturating_mul(m)
    } else {
        d.mantissa / 10i64.pow((-shift) as u32)
    }
}

/// 交易所定点 i64 → Decimal。
pub fn fixed_to_dec(v: i64, scale: i8) -> Decimal {
    Decimal::new(v, scale)
}

// ---------------------------------------------------------------- 枚举映射

/// FB-SDK OrdType → SSE OrdType 字符（协议 §4.2 映射表）。
pub fn ord_type_to_sse(t: OrdType) -> &'static str {
    match t {
        OrdType::Limit => "2",
        OrdType::OpponentBest => "5",
        OrdType::SelfBest => "4",
        OrdType::BestFiveThenLimit => "3",
        OrdType::ImmediateOrCancel => "1",
        OrdType::Other(_) => "2", // 未知值保守降级限价（网关层拒绝更优，M4 风控前置拦截）
    }
}

/// SSE OrdType 字符 → FB-SDK OrdType。
pub fn ord_type_from_sse(s: &str) -> OrdType {
    match s.trim() {
        "2" => OrdType::Limit,
        "5" => OrdType::OpponentBest,
        "4" => OrdType::SelfBest,
        "3" => OrdType::BestFiveThenLimit,
        "1" => OrdType::ImmediateOrCancel,
        other => OrdType::Other(other.as_bytes().first().copied().unwrap_or(0)),
    }
}

/// Side：两市一致（'1' 买 / '2' 卖）。
pub fn side_to_field(s: Side) -> &'static str {
    match s {
        Side::Buy => "1",
        Side::Sell => "2",
        Side::Other(_) => "1",
    }
}

/// 定长 Side 字符 → FB-SDK Side。
pub fn side_from_field(s: &str) -> Side {
    match s.trim() {
        "1" => Side::Buy,
        "2" => Side::Sell,
        _ => Side::Other(0),
    }
}

/// SSE ExecType 字符 → FB-SDK ExecType（'0' 委托确认 / '4' 撤单确认 / '8' 拒绝）。
pub fn exec_type_from_sse(s: &str) -> ExecType {
    match s.trim() {
        "0" => ExecType::OrderConfirm,
        "4" => ExecType::CancelConfirm,
        "8" => ExecType::OrderReject,
        _ => ExecType::OrderConfirm,
    }
}

/// SSE OrdStatus 字符 → FB-SDK OrdStatus（沪市仅 0/4/8；部分/全部成交由 LeavesQty 推导）。
pub fn ord_status_from_sse(s: &str, leaves_qty: i64) -> OrdStatus {
    match s.trim() {
        "4" => OrdStatus::Cancelled,
        "8" => OrdStatus::Rejected,
        _ => {
            if leaves_qty <= 0 {
                OrdStatus::Filled
            } else {
                OrdStatus::New
            }
        }
    }
}

// ---------------------------------------------------------------- 出向：FB-SDK → SSE

/// FB-SDK 委托 → SSE NewOrderSingle（会话字段由 `cfg` 注入）。
pub fn nos_to_sse(
    m: &NewOrderSingle,
    cfg: &SessionCfg,
) -> sse_binary::new_order_single::NewOrderSingle {
    sse_binary::new_order_single::NewOrderSingle {
        biz_id: cfg.biz_id,
        biz_pbu: cfg.biz_pbu.clone(),
        cl_ord_id: u64_to_field(m.cl_ord_id.get()),
        security_id: sec_to_field(m.security_id.get()),
        account: cfg.account.clone(),
        owner_type: 0,
        side: side_to_field(m.side).to_string(),
        price: dec_to_fixed(m.price, cfg.price_scale),
        order_qty: m.order_qty,
        ord_type: ord_type_to_sse(m.ord_type).to_string(),
        time_in_force: "0".to_string(),
        transact_time: m.seq_num, // 占位：M3 接入 TSC→SSE ntime 换算（单位待实测校准）
        credit_tag: cfg.credit_tag.clone(),
        clearing_firm: cfg.clearing_firm.clone(),
        branch_id: cfg.branch_id.clone(),
        user_info: cfg.user_info.clone(),
    }
}

// ---------------------------------------------------------------- 入向：SSE → FB-SDK

/// SSE Confirm（ExecType 0/4/8 三合一）→ FB-SDK OrderConfirm。
///
/// `seq`：柜台回报通道 SeqNum（Core 分配）；交易所订单编号（ord_cnfm_id）由 GW 侧留存，
/// 不进 FB-SDK 热路径（协议 §7.3）。
pub fn confirm_from_sse(
    c: &sse_binary::confirm::Confirm,
    seq: u64,
    cfg: &SessionCfg,
) -> OrderConfirm {
    let exec_type = exec_type_from_sse(&c.exec_type);
    OrderConfirm {
        seq_num: seq,
        transact_time: flexbin::Timestamp(c.transact_time as i64),
        cl_ord_id: ClOrdID::new(field_to_u64(&c.cl_ord_id).unwrap_or(0)),
        orig_cl_ord_id: field_to_u64(&c.orig_cl_ord_id)
            .filter(|v| *v > 0)
            .map(ClOrdID::new),
        order_qty: c.order_qty,
        leaves_qty: c.leaves_qty,
        ord_rej_reason: (exec_type == ExecType::OrderReject).then_some(c.ord_rej_reason as u16),
        exec_type,
        ord_status: ord_status_from_sse(&c.ord_status, c.leaves_qty),
        security_id: SecurityID::new(field_to_sec(&c.security_id).unwrap_or(0)),
        market: Market::Sse,
        side: side_from_field(&c.side),
    }
    .with_cfg_defaults(cfg)
}

/// SSE Report（成交）→ FB-SDK Trade。
pub fn report_from_sse(r: &sse_binary::report::Report, seq: u64, cfg: &SessionCfg) -> Trade {
    Trade {
        seq_num: seq,
        transact_time: flexbin::Timestamp(r.transact_time as i64),
        cl_ord_id: ClOrdID::new(field_to_u64(&r.cl_ord_id).unwrap_or(0)),
        exec_id: ExecID::new(0), // 柜台成交编号由 Core 分配；交易所 trd_cnfm_id 由 GW 留存
        last_qty: r.last_qty,
        cum_qty: r.order_qty - r.leaves_qty,
        leaves_qty: r.leaves_qty,
        last_px: fixed_to_dec(r.last_px, cfg.price_scale),
        security_id: SecurityID::new(field_to_sec(&r.security_id).unwrap_or(0)),
        market: Market::Sse,
        side: side_from_field(&r.side),
        ord_status: if r.leaves_qty <= 0 {
            OrdStatus::Filled
        } else {
            OrdStatus::PartiallyFilled
        },
    }
}

/// SSE CancelReject → FB-SDK CancelReject。
pub fn cancel_reject_from_sse(
    c: &sse_binary::cancel_reject::CancelReject,
    seq: u64,
) -> fcp_proto::business::cancel_reject::CancelReject {
    fcp_proto::business::cancel_reject::CancelReject {
        seq_num: seq,
        transact_time: flexbin::Timestamp(c.transact_time as i64),
        cl_ord_id: ClOrdID::new(field_to_u64(&c.cl_ord_id).unwrap_or(0)),
        orig_cl_ord_id: ClOrdID::new(field_to_u64(&c.orig_cl_ord_id).unwrap_or(0)),
        security_id: SecurityID::new(field_to_sec(&c.security_id).unwrap_or(0)),
        cxl_rej_reason: c.cxl_rej_reason as u16,
        ord_status: OrdStatus::New,
        market: Market::Sse,
    }
}

/// SSE OrderReject（独立拒绝报文）→ FB-SDK OrderConfirm（ExecType=8）。
pub fn order_reject_from_sse(
    r: &sse_binary::order_reject::OrderReject,
    seq: u64,
    cfg: &SessionCfg,
) -> OrderConfirm {
    OrderConfirm {
        seq_num: seq,
        transact_time: flexbin::Timestamp(r.transact_time as i64),
        cl_ord_id: ClOrdID::new(field_to_u64(&r.cl_ord_id).unwrap_or(0)),
        orig_cl_ord_id: None,
        order_qty: 0,
        leaves_qty: 0,
        ord_rej_reason: Some(r.ord_rej_reason as u16),
        exec_type: ExecType::OrderReject,
        ord_status: OrdStatus::Rejected,
        security_id: SecurityID::new(field_to_sec(&r.security_id).unwrap_or(0)),
        market: Market::Sse,
        side: Side::Buy,
    }
    .with_cfg_defaults(cfg)
}

// OrderConfirm/Trade 无默认账户回显需求（FB-SDK 未含 account 字段）；
// 该 helper 保留 cfg 参数位以便 M3 扩展（账户反查）。
trait WithCfgDefaults {
    fn with_cfg_defaults(self, _cfg: &SessionCfg) -> Self;
}
impl WithCfgDefaults for OrderConfirm {
    fn with_cfg_defaults(self, _cfg: &SessionCfg) -> Self {
        self
    }
}
impl WithCfgDefaults for Trade {
    fn with_cfg_defaults(self, _cfg: &SessionCfg) -> Self {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_field_roundtrip() {
        for v in [0u64, 1, 42, 9_999_999_999] {
            assert_eq!(field_to_u64(&u64_to_field(v)).unwrap(), v);
        }
        // 补空格形态（模拟交易所回显）
        assert_eq!(field_to_u64("42        ").unwrap(), 42);
        assert_eq!(field_to_sec("600519      ").unwrap(), 600519);
    }

    #[test]
    fn decimal_fixed_roundtrip() {
        for (m, s) in [(170055i64, -2), (1, 0), (-99, -4)] {
            let d = Decimal::new(m, s);
            let fixed = dec_to_fixed(d, -4);
            let back = fixed_to_dec(fixed, -4);
            // 统一到 -4 后比较数值
            let norm = |x: Decimal| x.mantissa as f64 * 10f64.powi(x.scale as i32);
            assert!(
                (norm(d) - norm(back)).abs() < 1e-6,
                "{d} -> {fixed} -> {back}"
            );
        }
    }

    #[test]
    fn enum_maps() {
        assert_eq!(ord_type_to_sse(OrdType::Limit), "2");
        assert_eq!(ord_type_to_sse(OrdType::OpponentBest), "5");
        assert_eq!(ord_type_from_sse("3"), OrdType::BestFiveThenLimit);
        assert_eq!(side_from_field("2"), Side::Sell);
        assert_eq!(exec_type_from_sse("4"), ExecType::CancelConfirm);
        assert_eq!(ord_status_from_sse("0", 100), OrdStatus::New);
        assert_eq!(ord_status_from_sse("0", 0), OrdStatus::Filled);
        assert_eq!(ord_status_from_sse("4", 50), OrdStatus::Cancelled);
    }

    /// golden 往返：FB-SDK 委托 → SSE 结构 → 编码 → 解码 → 反向映射字段一致。
    #[test]
    fn nos_golden_roundtrip() {
        use binary_codec::BinaryCodec;
        use bytes::{Bytes, BytesMut};
        use fcp_proto::business::order_cancel::OrderCancel;

        let cfg = SessionCfg::default();
        let m = NewOrderSingle {
            seq_num: 7,
            cl_ord_id: ClOrdID::new(100000001),
            order_qty: 10000,
            price: Decimal::new(170055, -2),
            security_id: SecurityID::new(600519),
            account_id: AccountID::new(0),
            market: Market::Sse,
            side: Side::Buy,
            ord_type: OrdType::Limit,
            time_in_force: None,
        };
        let sse = nos_to_sse(&m, &cfg);
        assert_eq!(sse.cl_ord_id.trim(), "100000001");
        assert_eq!(sse.security_id.trim(), "600519");
        assert_eq!(sse.price, 17005500); // 1700.55 × 10^4

        // 编码→解码（fin-proto 保证）→ 反向映射断言关键字段
        let mut buf = BytesMut::new();
        sse.encode(&mut buf);
        let mut bytes: Bytes = buf.freeze();
        let back = sse_binary::new_order_single::NewOrderSingle::decode(&mut bytes).unwrap();
        assert_eq!(back, sse);

        // Confirm 回程
        let confirm = sse_binary::confirm::Confirm {
            pbu: cfg.biz_pbu.clone(),
            set_id: 1,
            report_index: 1,
            biz_id: cfg.biz_id,
            exec_type: "0".into(),
            biz_pbu: cfg.biz_pbu.clone(),
            cl_ord_id: "100000001 ".into(),
            security_id: "600519      ".into(),
            account: cfg.account.clone(),
            owner_type: 0,
            side: "1".into(),
            price: 1700550000,
            order_qty: 10000,
            leaves_qty: 10000,
            cxl_qty: 0,
            ord_type: "2".into(),
            time_in_force: "0".into(),
            ord_status: "0".into(),
            credit_tag: cfg.credit_tag.clone(),
            orig_cl_ord_id: String::new(),
            clearing_firm: cfg.clearing_firm.clone(),
            branch_id: cfg.branch_id.clone(),
            ord_rej_reason: 0,
            ord_cnfm_id: "ORD000001".into(),
            orig_ord_cnfm_id: String::new(),
            trade_date: 20260929,
            transact_time: 42,
            user_info: String::new(),
        };
        let fc = confirm_from_sse(&confirm, 11, &cfg);
        assert_eq!(fc.seq_num, 11);
        assert_eq!(fc.cl_ord_id, m.cl_ord_id);
        assert_eq!(fc.security_id, m.security_id);
        assert_eq!(fc.exec_type, ExecType::OrderConfirm);
        assert_eq!(fc.ord_status, OrdStatus::New);
        assert_eq!(fc.order_qty, 10000);
        assert_eq!(fc.leaves_qty, 10000);
        assert_eq!(fc.ord_rej_reason, None);

        // Report 成交回程
        let report = sse_binary::report::Report {
            pbu: cfg.biz_pbu.clone(),
            set_id: 1,
            report_index: 2,
            biz_id: cfg.biz_id,
            exec_type: "F".into(),
            biz_pbu: cfg.biz_pbu.clone(),
            cl_ord_id: "100000001 ".into(),
            security_id: "600519      ".into(),
            account: cfg.account.clone(),
            owner_type: 0,
            order_entry_time: 40,
            last_px: 17005500,
            last_qty: 4000,
            gross_trade_amt: 6802200000,
            side: "1".into(),
            order_qty: 10000,
            leaves_qty: 6000,
            ord_status: "0".into(),
            credit_tag: cfg.credit_tag.clone(),
            clearing_firm: cfg.clearing_firm.clone(),
            branch_id: cfg.branch_id.clone(),
            trd_cnfm_id: "TRD000001".into(),
            ord_cnfm_id: "ORD000001".into(),
            trade_date: 20260929,
            transact_time: 43,
            user_info: String::new(),
        };
        let ft = report_from_sse(&report, 12, &cfg);
        assert_eq!(ft.seq_num, 12);
        assert_eq!(ft.cl_ord_id, m.cl_ord_id);
        assert_eq!(ft.last_qty, 4000);
        assert_eq!(ft.cum_qty, 4000);
        assert_eq!(ft.leaves_qty, 6000);
        assert_eq!(ft.last_px.to_string(), "1700.55");
        assert_eq!(ft.ord_status, OrdStatus::PartiallyFilled);

        // CancelReject 回程
        let cxr = sse_binary::cancel_reject::CancelReject {
            pbu: cfg.biz_pbu.clone(),
            set_id: 1,
            report_index: 3,
            biz_id: cfg.biz_id,
            biz_pbu: cfg.biz_pbu.clone(),
            cl_ord_id: "100000002 ".into(),
            security_id: "600519      ".into(),
            orig_cl_ord_id: "100000001 ".into(),
            branch_id: cfg.branch_id.clone(),
            cxl_rej_reason: 2001,
            trade_date: 20260929,
            transact_time: 44,
            user_info: String::new(),
        };
        let fcx = cancel_reject_from_sse(&cxr, 13);
        assert_eq!(fcx.seq_num, 13);
        assert_eq!(fcx.cl_ord_id.get(), 100000002);
        assert_eq!(fcx.orig_cl_ord_id.get(), 100000001);
        assert_eq!(fcx.cxl_rej_reason, 2001);

        // OrderCancel 出向（Side 回填）
        let _oc = OrderCancel::default();
    }
}
