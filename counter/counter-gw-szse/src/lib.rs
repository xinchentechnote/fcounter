//! # counter-gw-szse
//!
//! 深交所网关（M2）：SZSE Binary v1.29 会话层 + FB-SDK 映射层。
//!
//! * [`mapping`]：交易所结构体 ↔ FB-SDK 消息字段级双向转换（含 ApplID=010 现货竞价
//!   的 Extend 组构造与解析、ns ↔ YYYYMMDDHHMMSSsss 时间格式转换）
//! * [`frame`]：SZSE 帧流式切分（8B 头 + body_length + 校验和尾）
//! * [`session`]：GW 客户端会话（同步阻塞 TCP；登录 → PlatformStateInfo 约定）
//!
//! 编解码本体由 fin-proto（`szse-binary`，.pdsl 同源生成）承担。

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod frame;
pub mod mapping;
pub mod session;
pub mod time;

/// SZSE 会话级配置。
#[derive(Clone, Debug)]
pub struct SessionCfg {
    /// 应用标识（现货竞价 A 股 = "010"）
    pub appl_id: String,
    /// 申报交易单元（char[6]）
    pub submitting_pbuid: String,
    /// 证券账户（char[12]）
    pub account_id: String,
    /// 证券代码源（char[4]，102=深圳）
    pub security_id_source: String,
    /// 营业部代码（char[4]）
    pub branch_id: String,
    /// 结算机构代码（char[2]）
    pub clearing_firm: String,
    /// 用户私有信息（char[8]）
    pub user_info: String,
    /// 登录 SenderCompID（char[20]）
    pub sender_comp_id: String,
    /// 登录 TargetCompID（char[20]）
    pub target_comp_id: String,
    /// 登录密码
    pub password: String,
    /// 通信版本号（char[32]，如 "1.29"）
    pub default_appl_ver_id: String,
    /// 心跳间隔（秒）
    pub heart_btint: i32,
    /// 价格定点小数位（N13(4) 规范，深市明确 -4）
    pub price_scale: i8,
}

impl Default for SessionCfg {
    fn default() -> Self {
        SessionCfg {
            appl_id: "010".to_string(),
            submitting_pbuid: "000001".to_string(),
            account_id: "123456789012".to_string(),
            security_id_source: "102".to_string(),
            branch_id: "0001".to_string(),
            clearing_firm: "00".to_string(),
            user_info: String::new(),
            sender_comp_id: "SENDER".to_string(),
            target_comp_id: "TARGET".to_string(),
            password: String::new(),
            default_appl_ver_id: "1.29".to_string(),
            heart_btint: 1,
            price_scale: -4,
        }
    }
}
