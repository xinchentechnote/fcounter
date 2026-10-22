//! # counter-gw-sse
//!
//! 上交所网关（M2）：SSE Binary v0.57 会话层 + FB-SDK 映射层。
//!
//! * [`mapping`]：交易所结构体 ↔ FB-SDK 消息（`Copy`）字段级双向转换，golden 往返测试锁定
//! * [`frame`]：SSE 帧流式切分（16B 头 + body_len + CRC-32 尾）与校验和验证
//! * [`session`]：GW 客户端会话（同步阻塞 TCP，GW 专用线程模型；登录/序号/心跳/回报游标）
//!
//! 编解码本体由 fin-proto（`sse-binary`，.pdsl 同源生成）承担。

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod frame;
pub mod mapping;
pub mod session;

/// SSE 会话级配置（登录时注入的柜台侧身份字段，协议文档 §7.2「会话配置下沉」）。
#[derive(Clone, Debug)]
pub struct SessionCfg {
    /// 业务编号
    pub biz_id: u32,
    /// 业务 PBU（char[8]，前 5 位有效）
    pub biz_pbu: String,
    /// 证券账户（char[13]，前 10 位有效；与 FB-SDK AccountID 的映射在 M3 账户绑定表实现）
    pub account: String,
    /// 结算会员代码（char[8]）
    pub clearing_firm: String,
    /// 营业部代码（char[8]）
    pub branch_id: String,
    /// 信用标签（现货竞价默认 "00"）
    pub credit_tag: String,
    /// 用户私有信息（char[32]）
    pub user_info: String,
    /// 价格定点小数位（SSE price i64 单位；**待实测校准**，暂按与深市一致 -4）
    pub price_scale: i8,
    /// Logon 心跳间隔（秒）
    pub heart_bt_int: u16,
    /// 协议版本（char[8]，如 "0.57"）
    pub prtcl_version: String,
}

impl Default for SessionCfg {
    fn default() -> Self {
        SessionCfg {
            biz_id: 1,
            biz_pbu: "00001".to_string(),
            account: "1234567890".to_string(),
            clearing_firm: "00001".to_string(),
            branch_id: "00001".to_string(),
            credit_tag: "00".to_string(),
            user_info: String::new(),
            price_scale: -4,
            heart_bt_int: 1,
            prtcl_version: "0.57".to_string(),
        }
    }
}
