//! M0 验收性能测试（counter-design.md §9）：
//! * SPSC 往返（跨线程 ping-pong RT）< 100ns
//! * TSC 打点开销 < 15ns
//!
//! 运行：cargo test --release -p hft-infra --test perf -- --ignored --nocapture
//! CI 中作为信息性步骤（计时受环境噪声影响，不作断言门禁）。

use hft_infra::spsc::SpscRing;
use hft_infra::tsc::{self, TscClock};
use hft_infra::LatencyHist;
use std::sync::Arc;

#[test]
#[ignore]
fn spsc_pingpong_roundtrip() {
    let clock = TscClock::calibrate(4, 5);
    let to_cons = Arc::new(SpscRing::<u64>::with_capacity_pow2(64));
    let to_prod = Arc::new(SpscRing::<u64>::with_capacity_pow2(64));

    let prod = {
        let (to_cons, to_prod) = (Arc::clone(&to_cons), Arc::clone(&to_prod));
        std::thread::spawn(move || {
            let mut rt_hist = LatencyHist::new();
            let n = 200_000u64;
            for i in 0..n {
                let t0 = tsc::now_ticks();
                while !to_cons.push(i) {
                    std::hint::spin_loop();
                }
                while to_prod.pop().is_none() {
                    std::hint::spin_loop();
                }
                let t1 = tsc::now_ticks();
                rt_hist.record(clock.delta_ns(t0, t1));
            }
            rt_hist
        })
    };
    let cons = {
        let (to_cons, to_prod) = (Arc::clone(&to_cons), Arc::clone(&to_prod));
        std::thread::spawn(move || {
            let mut expect = 0u64;
            while expect < 200_000 {
                if to_cons.pop().is_some() {
                    while !to_prod.push(expect) {
                        std::hint::spin_loop();
                    }
                    expect += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
        })
    };
    let hist = prod.join().unwrap();
    cons.join().unwrap();
    println!("SPSC ping-pong RT: {}", hist.summary());
}

#[test]
#[ignore]
fn tsc_stamp_overhead() {
    let clock = TscClock::calibrate(4, 5);
    // 方法：N 次连续打点的总耗时 / N —— 含循环开销，为上界估计
    let n = 10_000_000u64;
    let t0 = tsc::now_ticks();
    let mut sink = 0u64;
    for i in 0..n {
        sink ^= tsc::now_ticks().wrapping_add(i);
    }
    let t1 = tsc::now_ticks();
    assert_ne!(sink, 0xDEAD);
    let per = clock.delta_ns(t0, t1) as f64 / n as f64;
    println!("TSC 打点开销: {per:.2}ns/次（含循环与异或，上界）");
}

#[test]
#[ignore]
fn spsc_single_thread_throughput() {
    let clock = TscClock::calibrate(4, 5);
    let r = SpscRing::<u64>::with_capacity_pow2(1024);
    let n = 10_000_000u64;
    let t0 = tsc::now_ticks();
    for i in 0..n {
        while !r.push(i) {
            std::hint::spin_loop();
        }
        let _ = r.pop();
    }
    let t1 = tsc::now_ticks();
    let per = clock.delta_ns(t0, t1) as f64 / n as f64;
    println!("SPSC push+pop 单线程: {per:.2}ns/对");
}
