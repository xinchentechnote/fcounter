//! # hft-infra
//!
//! 极速柜台热路径基础设施（counter-design.md §3.2 / 里程碑 M0）。
//!
//! | 组件 | 说明 |
//! | ---- | ---- |
//! | [`SpscRing`] | 有界 SPSC 环，cache line 对齐 + 对侧索引缓存 + bulk 传输；热路径零分配、永不阻塞 |
//! | [`MemPool`] | 预分配对象池，u32 句柄化 |
//! | [`tsc`] | 标定 TSC/CNTVCT 单调时钟（x86_64 rdtsc / aarch64 cntvct_el0） |
//! | [`pin`] | 线程→核绑定、内存锁页 |
//! | [`LatencyHist`] | 对数线性延迟直方图（每跳打点、冷线程聚合；零依赖自研，可替换 hdrhistogram crate） |
//! | [`SeqLock`] | 单写多读快照（热线程写 / 冷线程读） |
//!
//! # unsafe 政策
//!
//! crate 级 `deny(unsafe_code)`；仅四个模块按项放开（`spsc`/`tsc`/`pin`/`seqlock`），
//! 每处 unsafe 均附成立条件注释。协议层 crate（flexbin / fbsdk-proto）保持全禁不变。

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod hist;
pub mod pin;
pub mod pool;
pub mod seqlock;
pub mod spsc;
pub mod tsc;

pub use hist::LatencyHist;
pub use pool::MemPool;
pub use seqlock::SeqLock;
pub use spsc::{Consumer, Producer, SpscRing};
