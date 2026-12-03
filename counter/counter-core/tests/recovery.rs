//! M6 验收：WAL 持久化 → 崩溃（截断）→ 重放恢复 → 状态一致；
//! 日切闭环（归档 + T+1 晋升）；对账汇总。

use counter_core::order::{OrderManager, OrderState, SubmitOutcome};
use counter_core::{daily_summary, rebuild, state_digest};
use counter_risk::SecurityStatic;
use counter_wal::{read_all, WalRecord, WalWriter};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use fcp_proto::Decimal;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// 第 4 帧（Trade exec_id=2）的编码长度（测试固定常量：1+4+40+4 = 49）。
fn frame4_len() -> usize {
    1 + 4 + 40 + 4
}

fn securities() -> Vec<Option<SecurityStatic>> {
    let mut v = vec![None; 700000];
    v[600519] = Some(SecurityStatic {
        tick_size: 100,
        lot_size: 100,
        limit_up: 18_700_000,
        limit_down: 15_300_000,
        trading_status: 0,
    });
    v
}

const PX: i64 = 17_000_000;

fn order(cl: u64, qty: i64) -> NewOrderSingle {
    NewOrderSingle {
        seq_num: cl,
        cl_ord_id: ClOrdID::new(cl),
        order_qty: qty,
        price: Decimal::new(17000000, -4),
        security_id: SecurityID::new(600519),
        account_id: AccountID::new(0),
        market: Market::Sse,
        side: Side::Buy,
        ord_type: OrdType::Limit,
        time_in_force: None,
    }
}

/// 生成一段真实业务流：入金 → 委托1(全量成交) → 委托2(在场，部分成交后撤单成功)
/// → 返回 (WAL 记录, 状态摘要)。
fn gen_business(w: &mut WalWriter, om: &mut OrderManager) {
    w.append(&WalRecord::Deposit {
        amount: 200_000_000_000,
    });
    om.ledger_mut().deposit(200_000_000_000);

    // 委托 1：全量成交
    assert!(matches!(
        om.submit_order(&order(1, 1000)),
        SubmitOutcome::Accept
    ));
    w.append(&WalRecord::OrderSubmitted {
        cl_ord_id: 1,
        market: 1,
        security_id: 600519,
        side: 1,
        price: PX,
        qty: 1000,
    });
    om.on_exchange_confirm(1, 1, 0, 1000, 0, 1);
    om.on_exchange_trade(1, 1, 1000, PX, 2).unwrap();
    w.append(&WalRecord::Trade {
        cl_ord_id: 1,
        market: 1,
        exec_id: 1,
        qty: 1000,
        px: PX,
        ts: 2,
    });

    // 委托 2：部分成交 400 后撤单成功（终态释放剩余 600）
    assert!(matches!(
        om.submit_order(&order(2, 1000)),
        SubmitOutcome::Accept
    ));
    w.append(&WalRecord::OrderSubmitted {
        cl_ord_id: 2,
        market: 1,
        security_id: 600519,
        side: 1,
        price: PX,
        qty: 1000,
    });
    om.on_exchange_confirm(1, 2, 0, 1000, 0, 3);
    om.on_exchange_trade(1, 2, 400, PX, 4).unwrap();
    w.append(&WalRecord::Trade {
        cl_ord_id: 2,
        market: 1,
        exec_id: 2,
        qty: 400,
        px: PX,
        ts: 4,
    });
    om.on_exchange_confirm(1, 2, 4, 600, 0, 5);
    w.append(&WalRecord::OrderFinal {
        cl_ord_id: 2,
        market: 1,
        kind: 4,
        leaves: 600,
    });
}

/// 崩溃恢复测试：业务流写入 WAL → 模拟崩溃（不做优雅停机，直接读文件重放）
/// → 重建 OrderManager → 状态摘要与原实例一致。
#[test]
fn wal_crash_recovery_state_consistent() {
    let dir = std::env::temp_dir().join("m6-crash");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("wal.bin");
    let _ = std::fs::remove_file(&path);

    // 原实例：业务流
    let mut om = OrderManager::new(securities(), 0, 1_000_000, 1_000_000);
    let mut w = WalWriter::open(&path, 1).unwrap();
    gen_business(&mut w, &mut om);
    // **模拟 kill -9**：不调用 stop，直接 drop writer（Drop 会 flush 队列——
    // 等价于「已 append 的记录不丢失」的弱持久化承诺）
    drop(w);

    // 崩溃后：读 WAL 重放
    let records = read_all(&path).expect("WAL 可读");
    assert_eq!(records.len(), 6, "Deposit+2×Submit+2×Trade+1×Final");
    let mut rebuilt = rebuild(securities(), 1_000_000, 1_000_000, &records, None);

    // 状态一致
    assert_eq!(state_digest(&om), state_digest(&rebuilt));
    // 关键不变量抽查
    assert_eq!(rebuilt.find_order(1, 1).unwrap().state, OrderState::Filled);
    assert_eq!(
        rebuilt.find_order(1, 2).unwrap().state,
        OrderState::Cancelled
    );
    let p = rebuilt.ledger().position(600519);
    assert_eq!(p.total_qty, 1400, "1000 全量成交 + 400 部分成交");
    assert_eq!(
        rebuilt.ledger().position(600519).available_qty(),
        0,
        "全部为今日买入，T+1 不可卖"
    );
    assert_eq!(rebuilt.ledger().cash().frozen, 0, "全部终态，无在途冻结");

    // 恢复后可继续交易（委托 3 成交）
    assert!(matches!(
        rebuilt.submit_order(&order(3, 100)),
        SubmitOutcome::Accept
    ));
    rebuilt.on_exchange_confirm(1, 3, 0, 100, 0, 9);
    rebuilt.on_exchange_trade(1, 3, 100, PX, 10).unwrap();
    assert_eq!(rebuilt.find_order(1, 3).unwrap().state, OrderState::Filled);
    assert_eq!(
        rebuilt.ledger().position(600519).total_qty,
        1500,
        "1400 + 100"
    );

    let _ = std::fs::remove_file(&path);
}

/// 日切闭环：day_roll → T+1 晋升 + WAL DayRoll 记录 → 重放后可卖状态一致 + 归档文件存在。
#[test]
fn day_roll_cycle_with_archive() {
    let dir = std::env::temp_dir().join("m6-dayroll");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("wal.bin");
    let archived = dir.join("wal.day");
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&archived);

    let mut om = OrderManager::new(securities(), 0, 1_000_000, 1_000_000);
    let mut w = WalWriter::open(&path, 1).unwrap();
    gen_business(&mut w, &mut om);
    om.day_roll();
    w.append(&WalRecord::DayRoll);
    w.rotate("day").unwrap(); // 日切归档
    w.stop().unwrap();

    // 归档文件含昨日全部记录；新文件仅空
    assert!(archived.exists());
    assert_eq!(read_all(&archived).unwrap().len(), 7, "昨日 6 条 + DayRoll");
    assert_eq!(read_all(&path).unwrap().len(), 0);

    // 重放归档：T+1 晋升生效（今日买入归零 → 可卖 = 总仓）
    let records = read_all(&archived).unwrap();
    let rebuilt = rebuild(securities(), 1_000_000, 1_000_000, &records, None);
    let p = rebuilt.ledger().position(600519);
    assert_eq!(p.total_qty, 1400);
    assert_eq!(p.available_qty(), 1400, "日切后 T+1 买入晋升为可卖");
    assert!(rebuilt.find_order(1, 1).is_none(), "缓存清空");

    // 对账汇总（文本非空且含关键字段）
    let summary = daily_summary(&rebuilt);
    assert!(summary.contains("日切对账汇总"));
    assert!(summary.contains("持仓 600519"));

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&archived);
}

/// 截断崩溃：最后一条 WAL 记录写一半 → 重放丢弃尾部，前面的完整记录保留。
#[test]
fn truncated_tail_recovery() {
    let dir = std::env::temp_dir().join("m6-trunc");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("wal.bin");
    let _ = std::fs::remove_file(&path);

    // 手写：3 条完整帧 + 1 条截断帧（模拟写一半时 kill -9）
    use counter_wal::WalWriter;
    let mut w = WalWriter::open(&path, 1).unwrap();
    w.append(&WalRecord::Deposit {
        amount: 200_000_000_000,
    });
    w.append(&WalRecord::OrderSubmitted {
        cl_ord_id: 1,
        market: 1,
        security_id: 600519,
        side: 1,
        price: PX,
        qty: 1000,
    });
    w.append(&WalRecord::Trade {
        cl_ord_id: 1,
        market: 1,
        exec_id: 1,
        qty: 500,
        px: PX,
        ts: 1,
    });
    // 第 4 帧：先编码完整帧，截取前 8 字节追加（模拟写一半）
    w.append(&WalRecord::Trade {
        cl_ord_id: 1,
        market: 1,
        exec_id: 2,
        qty: 500,
        px: PX,
        ts: 2,
    });
    w.stop().unwrap();
    let full = std::fs::read(&path).unwrap();
    // 找到第 4 帧起点：前三帧长度和 = 17 + 38 + 45；直接取第 4 帧完整字节
    // （第 4 帧是文件末尾追加的那条：full 尾部 45 字节 = 1+4+32+4+4? 用帧长解析定位）
    let records_full = read_all(&path).unwrap();
    assert_eq!(records_full.len(), 4);
    // 截断：文件截到「前 3 帧总长 + 第 4 帧前 8 字节」
    let frame4_start = full.len() - frame4_len();
    let cut = frame4_start + 8;
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.set_len(cut as u64).unwrap();

    // 重放：截断帧丢弃，前 3 条保留
    let records = read_all(&path).unwrap();
    assert_eq!(records.len(), 3, "截断尾部丢弃");

    let rebuilt = rebuild(securities(), 1_000_000, 1_000_000, &records, None);
    assert_eq!(rebuilt.ledger().position(600519).total_qty, 500);
    assert_eq!(state_digest(&rebuilt).next_exec, 2);

    let _ = std::fs::remove_file(&path);
}

/// 后台刷盘线程停机验证（stop 后 join 不阻塞——M5 教训回归）。
#[test]
fn wal_writer_stop_no_hang() {
    let dir = std::env::temp_dir().join("m6-stop");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("wal.bin");
    let _ = std::fs::remove_file(&path);

    let shutdown = Arc::new(AtomicBool::new(false));
    let _flag = Arc::clone(&shutdown);

    let mut w = WalWriter::open(&path, 1).unwrap();
    for i in 0..1000 {
        w.append(&WalRecord::Deposit { amount: i });
    }
    w.stop().unwrap();
    assert_eq!(read_all(&path).unwrap().len(), 1000);
    let _ = std::fs::remove_file(&path);
}
