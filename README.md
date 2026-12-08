# fcounter — FB-SDK 极速柜台

极速柜台（Counter）本体：策略与交易所之间的**唯一必经点**。当前代码已覆盖沪深现货
集中竞价（A 股）的委托/撤单/成交、前置风控、资金持仓记账和双市场网关；运行形态按
配置选择——`[gw.sse]` / `[gw.szse]` 嵌套节出现即启用对应市场，**单节即单市场实例
（故障域隔离），两节齐备即单进程双市场同时在线**（两根网关线程 + core 按市场路由，
资金账本跨市场统一）。

本地 WAL 截断读取/重放和日切基础原语已经实现；交易所 ReportIndex 同步校正、完整日切/
盘后对账编排，以及本文档中的性能与 soak 指标仍是待完成、待验收项。

架构与开发方案见 [fjournal/design/counter-design.md](https://github.com/xinchentechnote/fjournal/blob/main/design/counter-design.md)。

## 成员

| crate | 说明 |
|---|---|
| `hft-infra` | 热路径基础设施：SPSC 环 / 内存池 / TSC 时钟 / CPU 亲和 / 延迟直方图 / SeqLock |
| `counter-core` | 订单核心：管道事件与 Core 线程循环 |
| `counter-ingress` | SDK 接入层：FB-SDK 服务端会话/认证/协商/回报下发 |
| `counter-gw-sse` | 上交所网关：SSE Binary 会话层 + FB-SDK 映射 |
| `counter-gw-szse` | 深交所网关：SZSE Binary 会话层 + FB-SDK 映射 |
| `counter-gw-mock` | 交易所测试桩：沪深可编程受理/成交/拒绝；SSE 支持 ReportIndex 缺口注入 |
| `counter-risk` | 内联前置校验：字段/涨跌停/资金/持仓/停牌/频率，fail-closed；策略风控插槽 `PreTradeRisk` |
| `counter-risk-adapter` | 内嵌风控引擎适配层：omni-rt-engine 事前规则链 → 策略风控阶段 |
| `counter-ledger` | 资金/持仓记账：预冻结/释放/轧差、T+1 可卖、加权平均成本价、浮动盈亏 |
| `counter-wal` | WAL：内存批队列 + 后台组提交 `sync_data`、截断恢复、日切归档原语 |
| `counter-app` | 柜台进程组装：配置/信号/线程编排 |
| `fbsdk-interop` | SDK ↔ 柜台互测集成测试（test-only） |

## 当前运行拓扑与设计边界

```text
SDK connections
  → ingress-conn ×N（读/会话）
  → bounded MPSC
  → ingest
  → req SPSC
  → core（按订单 market 路由）
  → to_gw[0] SPSC → gw-sse（收发拆分）→ rep[0] SPSC ↘
  → to_gw[1] SPSC → gw-szse（收发拆分）→ rep[1] SPSC ↗
  → core（每轮依次排空两市场回报环）
  → eg SPSC
  → egress
  → bounded per-connection queue
  → ingress-wr ×N（写）
```

市场形态：`[gw.sse]` / `[gw.szse]` 出现即启用对应市场（单节=单市场进程，两节=双市场
同时在线）；账本跨市场统一，跨市场回报到达顺序不保证。发往未启用市场的申报本地
拒绝（`0x0013`），不会入队等待。停机时 core 只等已配置市场的网关排空。

WAL 另有 `wal-flush` 后台线程。查询请求由连接线程通过消息发给 Core，Core 每轮限额处理并
回传快照；当前没有独立的 async 查询/对账线程池。

需要区分以下设计目标与当前实现：

* 当前是“同步专用线程 + 有界 MPSC/SPSC 混合”，不是严格全 SPSC、无锁、零分配；
  连接表、重放缓存和 WAL 批队列含锁，编码、查询和订单表仍存在动态分配。
* 申报入口队列满时会自旋等待并阻塞连接，不会立即返回流控拒绝；回报出口队列满时才会
  断开慢消费者，并依赖 ReplayStore 续传。
* WAL 路径必填；读取/打开失败时应用拒绝启动，后台组提交每批执行 `sync_data`。异步 I/O
  失败会被 Core 检测并触发停机，不再降级到 `/dev/null` 继续交易。
* 网关已维护并检查 ReportIndex 游标，但重连后的交易所同步请求与状态校正尚未实现；
  这是当前恢复链路的主要缺口。
* ReplayStore 与回报 SeqNum 只在内存中；柜台进程重启后缓存为空且 SeqNum 从 1 重新开始，
  因而“SDK 按 LastReportSeq 续传”当前只覆盖柜台进程存活时的连接断开。
* `ingress.token` 已接入单 token 校验（空值仅用于本地开发免认证）；连接只在 Logon 成功后
  加入扇出表，所有出向帧由单 writer 串行写 socket。多 token→不同账户绑定仍未实现。
* ReportSync 会先返回实际补发范围；窗口不足时回状态 5，SDK fail-closed 通知断开，要求
  查询/对账后重建会话。四类空查询也会返回 `status=1, is_last=true` 的终止应答。
* SDK 的 `on_front_connected` 已等到 `LogonRsp(SUCCESS)`，但 Logon 续传没有独立的“补发
  完成”标记；该回调不代表历史回报已全部应用，恢复完成门禁仍需补协议/编排。
* 配置可下发多条账户绑定，但 Core/Ledger 当前是单账户模型，查询也没有真正按账户隔离；
  多账户/PBU 部署应继续采用多实例，不能把 bindings 列表理解为多账户账本。
* 双市场形态（两根网关线程 + core 按市场路由、账本跨市场统一）的演进方案与实施记录见
  [fjournal/design/counter-multi-market.md](https://github.com/xinchentechnote/fjournal/blob/main/design/counter-multi-market.md)。
* stdout 的 `M4 启动` 行只表示 ingress 已绑定，早于 GW 登录/恢复校正；它不是生产级就绪
  门禁。停机时会排空主数据管线，但 ingress accept/连接线程未统一 join。

## 内嵌风控引擎（counter-risk-adapter，可选）

柜台在 Core 线程的下单流水（去重→限频→内联六项→**策略风控**→冻结→登记）中预留了
`PreTradeRisk` 插槽（`counter-risk::stage`），可由
[omni-rt-engine](https://github.com/xinchentechnote/omni-rt-engine) 的事前规则链内核填充
（tag `v0.1.1` 固版）。适配层绕过 rbp 帧直接走协议无关接缝（五个因子视图 +
`run_pre_chain_budgeted`），资金/持仓读穿透柜台账本（真值不双写），频率窗口/在途簿由
引擎状态层维护，WAL 重放同步回灌（崩溃恢复后引擎状态一致）。

**是否内嵌由两层配置控制**：

1. **构建层（是否把引擎编进二进制）**：`counter-app` 的 `risk-engine` feature，**默认关闭**——
   默认构建不含引擎代码、不拉 omni-rt-engine 私有仓：

   ```sh
   cargo build --release                                  # 无引擎形态
   cargo build --release --features risk-engine           # 内嵌引擎形态
   ```

2. **运行层（内嵌后是否启用/灰度）**：`[risk] mode`（`configs/counter.conf.example`）：

   ```ini
   [risk]
   mode = shadow            # off | shadow | enforce
   package = configs/risk-package.example.toml
   budget_us = 30           # 单次评估预算（引擎 L1 门限）；超限按 fail_closed 收口
   fail_closed = true       # true = 预算超限拒单（0x0007）；false = 放行 + 计数
   ```

   两者不匹配即启动 fail-fast：`mode = shadow|enforce` 但二进制无引擎 → 进程退出并提示
   重新构建；`mode = off` 两种形态均可运行（引擎不参与决策，行为与历史版本一致）。

* **上线节奏**：`shadow` 双跑观察（`shadow_block` 计数，不拒单）→ `enforce`。
* **拒绝码**：引擎 Block `0x0006`（`RiskBlocked{rule_id}`）/ 预算超限 `0x0007` / Kill-Switch `0x0008`。
* **热更**：`./scripts/counterctl.sh reload`（即 `kill -USR1 <pid>`）重读规则包；加载失败保旧包（fail-safe），结果写 stderr 并由 counterctl 回显。
* **指令**：规则可下发 KillSwitch / BlockSecurity / FreezeInflow / Bypass 等，
  enforce 模式下适配层直接落地语义，并透传 Core 冷路径日志；CancelAllOrders 编排待接。
* **观测**：统计随主循环打印（eval/pass/warn/block/shadow_block/budget/halted）。
* **验证**：`./scripts/test.sh` 覆盖两种构建形态（引擎形态需 omni-rt-engine 访问权）。

## 运行

`scripts/counterctl.sh` 负责进程生命周期，建立在 app 的运行约定上：stdout 就绪行
（`M4 启动：ingress <addr>`）/ stderr 运行日志 / SIGTERM 逐级排空优雅停机 /
SIGUSR1 风控规则热更：

```sh
cp configs/counter.conf.example configs/counter.conf   # 按环境修改（该路径已 gitignore）
./scripts/counterctl.sh start     # 后台拉起并等待就绪；配置错误或 fail-fast 视为启动失败
./scripts/counterctl.sh status    # pid / ingress / 最近统计（退出码 0 运行中，3 未运行）
./scripts/counterctl.sh reload    # 热更风控规则包并回显结果（对应 kill -USR1）
./scripts/counterctl.sh stop      # SIGTERM 优雅停机，超时 SIGKILL 兜底
./scripts/counterctl.sh restart | logs | run
```

配置内相对路径（如 `wal.path = data/counter.wal`）以 `COUNTER_HOME`（默认仓根）为
基准；pid 与日志在 `run/`。容器 / systemd 托管用 `run`（前台 exec）模式，单元示例见
[configs/counter.service.example](configs/counter.service.example)。

## 依赖与验证

分层消费（均 git tag 固版）：

* 协议层 [fcp](https://github.com/xinchentechnote/fcp)（`fcp-proto` / `flexbin`，tag `v0.3.0`）
* 交易所编解码 [fin-proto 系列仓](https://github.com/xinchentechnote)（`sse-binary` / `szse-binary` / `binary-codec`，tag `v0.1.0`）
* SDK 层 [fbsdk](https://github.com/xinchentechnote/fbsdk)（`fbsdk-rt` / `fbsdk-ffi`，tag `v0.3.0`，仅 `fbsdk-interop` 测试依赖）
* 风控引擎 [omni-rt-engine](https://github.com/xinchentechnote/omni-rt-engine)（`rt-core` / `rt-engine-rules` / `rt-engine-state`，tag `v0.1.1`，仅 `counter-risk-adapter` 依赖）

> fcp / fbsdk / omni-rt-engine 暂为私有仓库：本地构建走系统 git 凭证（`.cargo/config.toml` 的
> `git-fetch-with-cli` 为配套项），CI 需对各仓只读的 fine-grained PAT 配为
> secret `XC_READ_TOKEN`（注入步骤见 [.github/workflows/rust-ci.yml](.github/workflows/rust-ci.yml)）。

```sh
./scripts/test.sh            # fmt / clippy / test（与 CI 同一套）
./scripts/latency_e2e.sh     # 端到端延迟测量（经 fbsdk-interop）
```

`counter-app` 的进程级集成测试通过 Cargo 注入的 `CARGO_BIN_EXE_counter-app` 启动子进程；
该绝对路径会编进测试二进制。若检出目录在构建后移动，旧 `target/` 可能继续引用原路径并报
`counter-app 启动: No such file or directory`。此时删除对应测试产物，或用新的 target 目录
重跑（例如 `CARGO_TARGET_DIR=$(mktemp -d) cargo test --workspace`）；这类报错不是柜台启动
逻辑本身失败。

gt-auto 全链路发布验收（SDK ↔ 柜台 ↔ 交易所模拟，沪深两市场）已于 2026-10 迁至
[fc-e2e](https://github.com/xinchentechnote/fc-e2e) 仓：用例权威副本
`e2e/gtauto/` + 编排脚本 `scripts/e2e_gt_auto.sh`，验收独立于本仓演进。
