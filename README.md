# fcounter — FB-SDK 极速柜台

极速柜台（Counter）本体：策略与交易所之间的**唯一必经点**。v1 覆盖沪深现货集中竞价（A 股）主链路：
委托/撤单/成交、前置风控、资金持仓记账、双市场网关、WAL 崩溃恢复与日切。

架构与开发方案见 [flex-bin/counter-design.md](https://github.com/xinchentechnote/flex-bin/blob/main/counter-design.md)。

## 成员

| crate | 说明 |
|---|---|
| `hft-infra` | 热路径基础设施：SPSC 环 / 内存池 / TSC 时钟 / CPU 亲和 / 延迟直方图 / SeqLock |
| `counter-core` | 订单核心：管道事件与 Core 线程循环 |
| `counter-ingress` | SDK 接入层：FB-SDK 服务端会话/认证/协商/回报下发 |
| `counter-gw-sse` | 上交所网关：SSE Binary 会话层 + FB-SDK 映射 |
| `counter-gw-szse` | 深交所网关：SZSE Binary 会话层 + FB-SDK 映射 |
| `counter-gw-mock` | 交易所测试桩：可编程受理/成交/拒绝、回报序号连续（故障注入留 M5） |
| `counter-risk` | 内联前置校验：字段/涨跌停/资金/持仓/停牌/频率，fail-closed |
| `counter-ledger` | 资金/持仓记账：预冻结/释放/轧差、T+1 可卖、加权平均成本价、浮动盈亏 |
| `counter-wal` | WAL：组提交刷盘/截断恢复/日切归档 |
| `counter-app` | 柜台进程组装：配置/信号/线程编排 |
| `fbsdk-interop` | SDK ↔ 柜台互测集成测试（test-only） |

## 依赖与验证

分层消费（均 git tag 固版）：

* 协议层 [fcp](https://github.com/xinchentechnote/fcp)（`fcp-proto` / `flexbin`，tag `v0.3.0`）
* 交易所编解码 [fin-proto 系列仓](https://github.com/xinchentechnote)（`sse-binary` / `szse-binary` / `binary-codec`，tag `v0.1.0`）
* SDK 层 [fbsdk](https://github.com/xinchentechnote/fbsdk)（`fbsdk-rt` / `fbsdk-ffi`，tag `v0.3.0`，仅 `fbsdk-interop` 测试依赖）

> fcp / fbsdk 暂为私有仓库：本地构建走系统 git 凭证（`.cargo/config.toml` 的
> `git-fetch-with-cli` 为配套项），CI 需对两仓只读的 fine-grained PAT 配为
> secret `XC_READ_TOKEN`（注入步骤见 [.github/workflows/rust-ci.yml](.github/workflows/rust-ci.yml)）。

```sh
./scripts/test.sh            # fmt / clippy / test（与 CI 同一套）
./scripts/latency_e2e.sh     # 端到端延迟测量（经 fbsdk-interop）
```
