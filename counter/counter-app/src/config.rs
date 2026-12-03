#![allow(dead_code)]
//! M4 配置：极简 `key = value` 解析（INI 子集，零依赖）。
//!
//! 约定：`[section]` 行 + `key = value`；`#` 注释；值解析为 u64/bool/字符串。
//! 列表型配置（账户绑定表/证券静态表）用逗号分隔、字段用冒号分隔。

use std::collections::HashMap;

/// 解析错误。
#[derive(Debug, PartialEq)]
pub struct ParseError {
    pub line: usize,
    pub msg: String,
}

/// 扁平键表：`section.key` → 原始值。
pub struct FlatConf {
    map: HashMap<String, String>,
}

impl FlatConf {
    /// 解析配置文本。
    pub fn parse(text: &str) -> Result<Self, ParseError> {
        let mut map = HashMap::new();
        let mut section = String::new();
        for (i, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some(s) = line.strip_prefix('[') {
                let name = s.strip_suffix(']').ok_or_else(|| ParseError {
                    line: i + 1,
                    msg: format!("节头缺少右括号: {line}"),
                })?;
                section = name.trim().to_string();
                continue;
            }
            let (k, v) = line.split_once('=').ok_or_else(|| ParseError {
                line: i + 1,
                msg: format!("期望 key = value: {line}"),
            })?;
            let key = if section.is_empty() {
                k.trim().to_string()
            } else {
                format!("{section}.{}", k.trim())
            };
            map.insert(key, v.trim().to_string());
        }
        Ok(FlatConf { map })
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(|s| s.as_str())
    }

    /// 是否存在以 `prefix.` 开头的键（节级存在性检测）。
    pub fn has_prefix(&self, prefix: &str) -> bool {
        let p = format!("{prefix}.");
        self.map.keys().any(|k| k.starts_with(&p))
    }

    pub fn get_u64(&self, key: &str, default: u64) -> u64 {
        self.get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    pub fn get_bool(&self, key: &str, default: bool) -> bool {
        self.get(key)
            .map(|v| matches!(v, "true" | "1" | "yes" | "on"))
            .unwrap_or(default)
    }

    pub fn get_opt_u64(&self, key: &str) -> Option<u64> {
        self.get(key).and_then(|v| v.parse().ok())
    }

    pub fn get_str(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }
}

/// 账户绑定表条目（SDK 账户 ↔ 交易所股东代码）。
#[derive(Clone, Debug)]
pub struct BindingConf {
    pub account_id: u32,
    pub market_raw: u8,
    pub account_code: String,
}

/// 证券静态表条目（风控六项的涨跌停/整手/停牌依据）。
#[derive(Clone, Copy, Debug)]
pub struct SecurityConf {
    pub security_id: u32,
    pub tick_size: i64,
    pub lot_size: i64,
    pub limit_up: i64,
    pub limit_down: i64,
    pub trading_status: u8,
}

/// 单市场网关配置（`[gw.sse]` / `[gw.szse]` 嵌套节；出现即启用该市场）。
#[derive(Clone, Debug)]
pub struct GwConf {
    /// 市场：sse | szse
    pub exchange: String,
    /// 交易所网关地址
    pub addr: String,
    /// 交易日（YYYYMMDD；0 = 当日 UTC）
    pub trade_date: u32,
    /// 交易所侧账户（SessionCfg.account；模拟器即资金账户 uid）
    pub account: String,
    /// 业务 PBU
    pub biz_pbu: String,
    /// 心跳间隔（秒）
    pub heart_bt_int: u16,
}

/// 策略风控（内嵌引擎）配置。
#[derive(Clone, Debug)]
pub struct RiskConf {
    /// off | shadow | enforce（off = 不启用，行为与历史版本一致）
    pub mode: String,
    /// 规则包路径（TOML；shadow/enforce 必配）
    pub package: String,
    /// 单次评估预算（微秒；引擎 L1 门限 30）
    pub budget_us: u64,
    /// 预算超限收口：true = 拒绝（fail-closed）；false = 放行 + 计数
    pub fail_closed: bool,
}

impl Default for RiskConf {
    fn default() -> Self {
        RiskConf {
            mode: "off".to_string(),
            package: String::new(),
            budget_us: 30,
            fail_closed: true,
        }
    }
}

/// 进程配置。
#[derive(Clone, Debug)]
pub struct Config {
    /// 运行时长（ms）；0 = 服务模式，直至收到信号
    pub duration_ms: u64,
    /// 统计打印间隔（ms）
    pub print_interval_ms: u64,
    /// 各 SPSC 环容量（2 的幂指数，实际容量 2^n）
    pub ring_pow2: u32,
    /// 线程绑核：core / gw（gw_sse/gw_szse 缺省回退 gw）
    pub pin_core: Option<u64>,
    pub pin_gw: Option<u64>,
    pub pin_gw_sse: Option<u64>,
    pub pin_gw_szse: Option<u64>,

    /// Ingress 监听地址
    pub ingress_bind: String,
    /// Ingress 登录令牌（空 = 仅限本地开发环境的免认证模式）
    pub ingress_auth_token: String,
    /// 账户绑定表
    pub bindings: Vec<BindingConf>,

    /// 市场网关（`[gw.sse]` / `[gw.szse]`；出现即启用，两节齐备 = 双市场）
    pub gws: Vec<GwConf>,

    /// 初始资金（定点 -4；首启写入 WAL Deposit，重启由 WAL 恢复）
    pub initial_cash: i64,
    /// 柜台自保护限频（单/秒；0 = 不限）
    pub rate_per_sec: u32,
    /// 限频桶容量
    pub rate_burst: u32,
    /// 证券静态表（风控依据；缺项证券 fail-closed 拒绝）
    pub securities: Vec<SecurityConf>,

    /// WAL 文件路径（必填；打开失败时柜台拒绝启动）
    pub wal_path: String,
    /// WAL 组提交刷盘间隔（ms）
    pub wal_flush_interval_ms: u64,
    /// 策略风控（内嵌引擎）
    pub risk: RiskConf,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            duration_ms: 0,
            print_interval_ms: 5000,
            ring_pow2: 10,
            pin_core: None,
            pin_gw: None,
            pin_gw_sse: None,
            pin_gw_szse: None,
            ingress_bind: "127.0.0.1:9100".to_string(),
            ingress_auth_token: String::new(),
            bindings: vec![BindingConf {
                account_id: 1,
                market_raw: 1,
                account_code: "A123456789".to_string(),
            }],
            gws: vec![GwConf {
                exchange: "sse".to_string(),
                addr: "127.0.0.1:9010".to_string(),
                trade_date: 0,
                account: "10002".to_string(),
                biz_pbu: "00001".to_string(),
                heart_bt_int: 30,
            }],
            initial_cash: 1_000_000_000_000, // 1 亿（定点 -4）
            rate_per_sec: 0,
            rate_burst: 1024,
            securities: vec![],
            wal_path: "data/counter.wal".to_string(),
            wal_flush_interval_ms: 20,
            risk: RiskConf::default(),
        }
    }
}

/// 解析账户绑定表：`id:market:code[,id:market:code...]`。
fn parse_bindings(s: &str) -> Vec<BindingConf> {
    s.split(',')
        .filter(|e| !e.trim().is_empty())
        .filter_map(|e| {
            let mut it = e.trim().split(':');
            Some(BindingConf {
                account_id: it.next()?.parse().ok()?,
                market_raw: it.next()?.parse().ok()?,
                account_code: it.next()?.to_string(),
            })
        })
        .collect()
}

/// 解析证券静态表：`id:tick:lot:limit_up:limit_down:status[,...]`（定点均为 -4）。
fn parse_securities(s: &str) -> Vec<SecurityConf> {
    s.split(',')
        .filter(|e| !e.trim().is_empty())
        .filter_map(|e| {
            let mut it = e.trim().split(':');
            Some(SecurityConf {
                security_id: it.next()?.parse().ok()?,
                tick_size: it.next()?.parse().ok()?,
                lot_size: it.next()?.parse().ok()?,
                limit_up: it.next()?.parse().ok()?,
                limit_down: it.next()?.parse().ok()?,
                trading_status: it.next().and_then(|v| v.parse().ok()).unwrap_or(0),
            })
        })
        .collect()
}

/// 收集单市场网关配置：`gw.<name>.addr` 存在即启用该市场。
fn gw_market(conf: &FlatConf, name: &str) -> Option<GwConf> {
    let addr = conf.get(&format!("gw.{name}.addr"))?.to_string();
    Some(GwConf {
        exchange: name.to_string(),
        addr,
        trade_date: conf.get_u64(&format!("gw.{name}.trade_date"), 0) as u32,
        account: conf.get_str(&format!("gw.{name}.account"), "10002"),
        biz_pbu: conf.get_str(&format!("gw.{name}.biz_pbu"), "00001"),
        heart_bt_int: conf.get_u64(&format!("gw.{name}.heart_bt_int"), 30) as u16,
    })
}

impl Config {
    /// 从扁平键表加载（缺失项用默认值）。
    pub fn from_conf(conf: &FlatConf) -> Self {
        let d = Config::default();
        Config {
            duration_ms: conf.get_u64("app.duration_ms", d.duration_ms),
            print_interval_ms: conf.get_u64("app.print_interval_ms", d.print_interval_ms),
            ring_pow2: conf.get_u64("app.ring_pow2", d.ring_pow2 as u64) as u32,
            pin_core: conf.get_opt_u64("pin.core"),
            pin_gw: conf.get_opt_u64("pin.gw"),
            pin_gw_sse: conf.get_opt_u64("pin.gw_sse"),
            pin_gw_szse: conf.get_opt_u64("pin.gw_szse"),
            ingress_bind: conf.get_str("ingress.bind", &d.ingress_bind),
            ingress_auth_token: conf.get_str("ingress.token", &d.ingress_auth_token),
            bindings: conf
                .get("ingress.bindings")
                .map(parse_bindings)
                .unwrap_or_else(|| d.bindings.clone()),
            gws: ["sse", "szse"]
                .iter()
                .filter_map(|name| gw_market(conf, name))
                .collect(),
            initial_cash: conf.get_u64("core.initial_cash", d.initial_cash as u64) as i64,
            rate_per_sec: conf.get_u64("core.rate_per_sec", d.rate_per_sec as u64) as u32,
            rate_burst: conf.get_u64("core.rate_burst", d.rate_burst as u64) as u32,
            securities: conf
                .get("core.securities")
                .map(parse_securities)
                .unwrap_or_default(),
            wal_path: conf.get_str("wal.path", &d.wal_path),
            wal_flush_interval_ms: conf.get_u64("wal.flush_interval_ms", d.wal_flush_interval_ms),
            risk: RiskConf {
                mode: conf.get_str("risk.mode", &d.risk.mode),
                package: conf.get_str("risk.package", &d.risk.package),
                budget_us: conf.get_u64("risk.budget_us", d.risk.budget_us),
                fail_closed: conf.get_bool("risk.fail_closed", d.risk.fail_closed),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sections_and_lists() {
        let text = "# 注释\n[app]\nduration_ms = 500\n\n[ingress]\nbind = 127.0.0.1:9100\ntoken = secret\nbindings = 1:1:A123456789,2:2:B987\n\n[core]\nsecurities = 600000:100:1:9999999999:1:0,600519:100:100:210000000000:1:0\n";
        let c = FlatConf::parse(text).unwrap();
        let cfg = Config::from_conf(&c);
        assert_eq!(cfg.duration_ms, 500);
        assert_eq!(cfg.ingress_auth_token, "secret");
        assert_eq!(cfg.bindings.len(), 2);
        assert_eq!(cfg.bindings[1].account_code, "B987");
        assert_eq!(cfg.bindings[1].market_raw, 2);
        assert_eq!(cfg.securities.len(), 2);
        assert_eq!(cfg.securities[0].security_id, 600000);
        assert_eq!(cfg.securities[0].lot_size, 1);
        assert_eq!(cfg.securities[1].trading_status, 0);
    }

    #[test]
    fn parse_errors() {
        assert!(FlatConf::parse("badline").is_err());
        assert!(FlatConf::parse("[unclosed").is_err());
    }

    #[test]
    fn defaults_on_empty() {
        let cfg = Config::from_conf(&FlatConf::parse("").unwrap());
        assert_eq!(cfg.duration_ms, 0); // 服务模式
        assert_eq!(cfg.ingress_bind, "127.0.0.1:9100");
        // 未配置网关节 → 空（main 侧 fail-fast）；默认值仅示例
        assert!(cfg.gws.is_empty());
    }

    /// 嵌套节：出现即启用对应市场；单节 = 单市场，两节 = 双市场。
    #[test]
    fn nested_gw_sections() {
        let text = "[gw.sse]\naddr = 127.0.0.1:19301\naccount = 20001\n\n[gw.szse]\naddr = 127.0.0.1:19302\nbiz_pbu = 00099\n";
        let cfg = Config::from_conf(&FlatConf::parse(text).unwrap());
        assert_eq!(cfg.gws.len(), 2);
        assert_eq!(cfg.gws[0].exchange, "sse");
        assert_eq!(cfg.gws[0].addr, "127.0.0.1:19301");
        assert_eq!(cfg.gws[0].account, "20001");
        assert_eq!(cfg.gws[0].biz_pbu, "00001"); // 缺省
        assert_eq!(cfg.gws[1].exchange, "szse");
        assert_eq!(cfg.gws[1].addr, "127.0.0.1:19302");
        assert_eq!(cfg.gws[1].biz_pbu, "00099");
        assert_eq!(cfg.gws[1].heart_bt_int, 30); // 缺省
    }

    /// 旧版 [gw] 单市场配置不再兼容：gw.exchange 键被检测（main 侧 fail-fast）。
    #[test]
    fn legacy_gw_key_detectable() {
        let c = FlatConf::parse("[gw]\nexchange = sse\naddr = 127.0.0.1:9010\n").unwrap();
        assert!(c.get("gw.exchange").is_some());
        // 嵌套节局部配置（缺 addr）可被检出
        let c2 = FlatConf::parse("[gw.szse]\nheart_bt_int = 30\n").unwrap();
        assert!(c2.has_prefix("gw.szse"));
        assert!(c2.get("gw.szse.addr").is_none());
    }
}
