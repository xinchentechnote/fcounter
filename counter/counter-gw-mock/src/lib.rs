//! # counter-gw-mock
//!
//! 交易所测试桩（M2）：可编程受理/成交/拒绝序列、回报 ReportIndex 连续递增。
//! 故障注入（序号跳跃/断连/乱序）接口预留给 M5。
//!
//! 基于 fin-proto 协议包直接编写（与被测 GW 共享编解码事实源——桩的行为面
//! 才是它要提供的东西，编解码复用使闭环测试聚焦会话逻辑本身）。

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub mod sse;
pub mod szse;

/// 桩进程句柄（drop 时停机）。
pub struct MockHandle {
    addr: String,
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl MockHandle {
    /// 桩监听地址。
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// 请求停机并等待线程退出。
    pub fn stop(mut self) {
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}
