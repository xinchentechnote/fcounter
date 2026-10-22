//! SDK ↔ 柜台互测集成测试容器（无产品代码，测试见 tests/）。
//!
//! SDK 侧产物在 [fbsdk](https://github.com/xinchentechnote/fbsdk) 仓库（fbsdk-rt / fbsdk-ffi），
//! 其单测/布局锁随彼仓 CI；本 crate 以 git tag 消费 SDK，与 counter 组件（mock/ingress/core/
//! risk/gw）组网跑闭环：
//!
//! * `full_loop`   —— SDK ↔ in-process ingress/gw/mock 全链路
//! * `query_loop`  —— SDK 查询链路 ↔ core/risk/ingress
//! * `latency_sim` —— SDK ↔ in-process 柜台组件 ↔ exchange-simulator-rs（`--ignored`，
//!   `scripts/latency_e2e.sh` 编排）
//! * `latency_app` —— SDK ↔ 真实 counter-app 进程 ↔ exchange-simulator-rs（`--ignored`，
//!   `scripts/latency_m4.sh` 编排）
//! * `ffi_loop`    —— C ABI 全链路（句柄 + POD + 回调表 ↔ mock）
