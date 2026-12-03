//! M4e 验收：查询全链路——SDK req_query_xxx → Ingress（provider=OrderManager 缓存快照）
//! → QueryXxxRsp → Spi 回调。
//!
//! 前置：通过 OrderManager 产生真实订单/成交数据，再查询并断言字段。

use counter_core::order::{OrderManager, OrderState, SubmitOutcome};
use counter_ingress::{AccountEntry, IngressCfg, IngressHandler, IngressServer, Report};
use counter_risk::SecurityStatic;
use fbsdk_rt::{FbTraderApi, TraderSpi};
use fcp_proto::business::new_order_single::NewOrderSingle;
use fcp_proto::types::*;
use flexbin::Decimal;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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

// ---------------------------------------------------------------- SDK Spi

struct QuerySpi {
    connected: Arc<AtomicBool>,
    account_rsp: Arc<AtomicU32>,
    position_qty: Arc<Mutex<Option<i64>>>,
    position_last: Arc<AtomicBool>,
    order_qty: Arc<Mutex<Option<i64>>>,
    order_last: Arc<AtomicBool>,
    trade_qty: Arc<Mutex<Option<i64>>>,
    trade_last: Arc<AtomicBool>,
}

impl TraderSpi for QuerySpi {
    fn on_front_connected(&mut self) {
        self.connected.store(true, Ordering::SeqCst);
    }
    fn on_disconnected(&mut self, _r: &str) {}
    fn on_order_confirm(&mut self, _c: &fcp_proto::business::order_confirm::OrderConfirm) {}
    fn on_trade(&mut self, _t: &fcp_proto::business::trade::Trade) {}
    fn on_cancel_reject(&mut self, _r: &fcp_proto::business::cancel_reject::CancelReject) {}

    fn on_query_account_rsp(&mut self, _rsp: &fbsdk_rt::QueryAccountRspOwned) {
        self.account_rsp.fetch_add(1, Ordering::SeqCst);
    }

    fn on_query_position_rsp(&mut self, rsp: &fbsdk_rt::QueryPositionRspOwned) {
        *self.position_qty.lock().unwrap() = Some(rsp.total_qty);
        if rsp.is_last {
            self.position_last.store(true, Ordering::SeqCst);
        }
    }

    fn on_query_order_rsp(&mut self, rsp: &fbsdk_rt::QueryOrderRspOwned) {
        *self.order_qty.lock().unwrap() = Some(rsp.cum_qty);
        if rsp.is_last {
            self.order_last.store(true, Ordering::SeqCst);
        }
    }

    fn on_query_trade_rsp(&mut self, rsp: &fbsdk_rt::QueryTradeRspOwned) {
        *self.trade_qty.lock().unwrap() = Some(rsp.last_qty);
        if rsp.is_last {
            self.trade_last.store(true, Ordering::SeqCst);
        }
    }
}

// ---------------------------------------------------------------- 柜台桥（业务 + 查询）

#[derive(Clone)]
struct Bridge {
    om: Arc<Mutex<OrderManager>>,
    ingress: Arc<IngressServer>,
}

impl IngressHandler for Bridge {
    fn on_order(&mut self, order: NewOrderSingle) {
        let mut om = self.om.lock().unwrap();
        match om.submit_order(&order) {
            SubmitOutcome::Accept => {
                // 模拟交易所：受理 + 全量成交（即时回显，便于测试闭环）
                if let Some(c) =
                    om.on_exchange_confirm(1, order.cl_ord_id.get(), 0, order.order_qty, 0, 1)
                {
                    let _ = self.ingress.broadcast(Report::Confirm(c));
                }
                if let Some(t) =
                    om.on_exchange_trade(1, order.cl_ord_id.get(), order.order_qty, PX, 2)
                {
                    let _ = self.ingress.broadcast(Report::Trade(t));
                }
            }
            SubmitOutcome::LocalReject(c) => {
                let _ = self.ingress.broadcast(Report::Confirm(*c));
            }
            _ => {}
        }
    }

    fn on_cancel(&mut self, _cancel: fcp_proto::business::order_cancel::OrderCancel) {}

    fn query_account(&mut self, account_id: u32) -> Vec<counter_ingress::AccountSnapshot> {
        let om = self.om.lock().unwrap();
        let c = om.ledger().cash();
        let _ = account_id;
        vec![counter_ingress::AccountSnapshot {
            account_id: 1,
            market: Market::Sse,
            available: Decimal::new(c.available, -4),
            frozen: Decimal::new(c.frozen, -4),
            total_equity: Decimal::new(c.total(), -4),
            currency: "CNY".to_string(),
        }]
    }

    fn query_position(
        &mut self,
        _account_id: u32,
        security_id: u32,
    ) -> Vec<counter_ingress::PositionSnapshot> {
        let om = self.om.lock().unwrap();
        if security_id != 0 {
            let p = om.ledger().position(security_id);
            if p.total_qty == 0 {
                return vec![];
            }
            return vec![counter_ingress::PositionSnapshot {
                account_id: 1,
                security_id,
                market: Market::Sse,
                total_qty: p.total_qty,
                leaves_qty: p.available_qty(),
                frozen_qty: p.frozen_qty,
                cost_price: Decimal::new(p.cost_price, -4),
                market_px: None,
                pnl: None,
            }];
        }
        om.ledger()
            .positions()
            .map(|(sec, p)| counter_ingress::PositionSnapshot {
                account_id: 1,
                security_id: sec,
                market: Market::Sse,
                total_qty: p.total_qty,
                leaves_qty: p.available_qty(),
                frozen_qty: p.frozen_qty,
                cost_price: Decimal::new(p.cost_price, -4),
                market_px: None,
                pnl: None,
            })
            .collect()
    }

    fn query_order(&mut self, cl_ord_id: u64) -> Vec<counter_ingress::OrderSnapshot> {
        let om = self.om.lock().unwrap();
        om.orders()
            .filter(|o| cl_ord_id == 0 || o.cl_ord_id == cl_ord_id)
            .map(|o| counter_ingress::OrderSnapshot {
                cl_ord_id: o.cl_ord_id,
                security_id: o.security_id,
                market: Market::from_raw(o.market),
                side: Side::from_raw(o.side),
                ord_status: OrdStatus::from_raw(o.state.fb_status()),
                price: Decimal::new(o.price, -4),
                order_qty: o.qty,
                cum_qty: o.cum_qty,
                leaves_qty: o.leaves_qty(),
                transact_time: 0,
            })
            .collect()
    }

    fn query_trade(
        &mut self,
        cl_ord_id: u64,
        _exec_id: u64,
    ) -> Vec<counter_ingress::TradeSnapshot> {
        let om = self.om.lock().unwrap();
        om.trades()
            .iter()
            .filter(|t| cl_ord_id == 0 || t.cl_ord_id == cl_ord_id)
            .map(|t| counter_ingress::TradeSnapshot {
                cl_ord_id: t.cl_ord_id,
                exec_id: t.exec_id,
                security_id: 600519,
                market: Market::Sse,
                side: Side::Buy,
                last_px: Decimal::new(t.last_px, -4),
                last_qty: t.last_qty,
                transact_time: t.ts,
            })
            .collect()
    }
}

// ---------------------------------------------------------------- 测试

#[test]
fn query_full_loop() {
    // 1. OrderManager 预置真实数据（委托→成交）
    let om = OrderManager::new(securities(), 20_000_000_000, 1_000_000, 1_000_000);
    let om = Arc::new(Mutex::new(om));
    {
        let mut m = om.lock().unwrap();
        let o = NewOrderSingle {
            seq_num: 1,
            cl_ord_id: ClOrdID::new(77),
            order_qty: 1000,
            price: Decimal::new(17000000, -4),
            security_id: SecurityID::new(600519),
            account_id: AccountID::new(0),
            market: Market::Sse,
            side: Side::Buy,
            ord_type: OrdType::Limit,
            time_in_force: None,
        };
        assert!(matches!(m.submit_order(&o), SubmitOutcome::Accept));
        m.on_exchange_confirm(1, 77, 0, 1000, 0, 1).unwrap();
        m.on_exchange_trade(1, 77, 1000, PX, 2).unwrap();
        assert_eq!(m.find_order(1, 77).unwrap().state, OrderState::Filled);
    }

    // 2. Ingress（桥接业务+查询）
    let ingress_server = IngressServer::bind(IngressCfg {
        bind_addr: "127.0.0.1:0".into(),
        accounts: vec![AccountEntry {
            account_id: 1,
            market: Market::Sse,
            account_code: "A123456789".into(),
        }],
        ..Default::default()
    })
    .unwrap();
    let ingress = std::sync::Arc::new(ingress_server);
    let addr = ingress.local_addr().unwrap();
    let bridge = Bridge {
        om: Arc::clone(&om),
        ingress: Arc::clone(&ingress),
    };
    std::thread::Builder::new()
        .name("ingress".into())
        .spawn(move || {
            let _ = ingress.run(bridge);
        })
        .unwrap();

    // 3. SDK 连接
    let spi = QuerySpi {
        connected: Arc::new(AtomicBool::new(false)),
        account_rsp: Arc::new(AtomicU32::new(0)),
        position_qty: Arc::new(Mutex::new(None)),
        position_last: Arc::new(AtomicBool::new(false)),
        order_qty: Arc::new(Mutex::new(None)),
        order_last: Arc::new(AtomicBool::new(false)),
        trade_qty: Arc::new(Mutex::new(None)),
        trade_last: Arc::new(AtomicBool::new(false)),
    };
    let (connected, account_rsp) = (Arc::clone(&spi.connected), Arc::clone(&spi.account_rsp));
    let (position_qty, position_last) = (
        Arc::clone(&spi.position_qty),
        Arc::clone(&spi.position_last),
    );
    let (order_qty, order_last) = (Arc::clone(&spi.order_qty), Arc::clone(&spi.order_last));
    let (trade_qty, trade_last) = (Arc::clone(&spi.trade_qty), Arc::clone(&spi.trade_last));

    let mut api = FbTraderApi::create();
    api.register_spi(spi);
    api.init(&addr).expect("SDK init");

    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while !connected.load(Ordering::SeqCst) {
        if std::time::Instant::now() > dl {
            panic!("连接超时");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let wait = |flag: &AtomicBool| {
        let dl = std::time::Instant::now() + Duration::from_secs(3);
        while !flag.load(Ordering::SeqCst) {
            if std::time::Instant::now() > dl {
                panic!("查询应答超时");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    // 4. 四类查询
    api.req_query_account(1).unwrap();
    let dl = std::time::Instant::now() + Duration::from_secs(3);
    while account_rsp.load(Ordering::SeqCst) == 0 {
        if std::time::Instant::now() > dl {
            panic!("资金查询超时");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    api.req_query_position(1, 600519).unwrap();
    wait(&position_last);
    assert_eq!(
        *position_qty.lock().unwrap(),
        Some(1000),
        "持仓查询：总持仓 1000"
    );

    api.req_query_order(77).unwrap();
    wait(&order_last);
    assert_eq!(
        *order_qty.lock().unwrap(),
        Some(1000),
        "委托查询：累计成交 1000"
    );

    api.req_query_trade(77, 0).unwrap();
    wait(&trade_last);
    assert_eq!(
        *trade_qty.lock().unwrap(),
        Some(1000),
        "成交查询：成交量 1000"
    );

    api.join();
}
