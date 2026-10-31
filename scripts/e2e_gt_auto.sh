#!/bin/sh
# fcounter <-> fb-sdk <-> gt-auto 全链路自动化验收（沪 + 深两市场）
#
# 拓扑（每市场一轮）：
#   gt-auto fbsdk 模拟器(真实 Go SDK, cgo) --> fcounter ingress
#   fcounter counter-gw-sse/szse ---------> gt-auto 交易所侧（会话自动应答）
#
# 用例（fcounter 仓 e2e/gtauto/ 维护——柜台的发布验收标准）：
#   沪：SDK 发单 -> 交易所收单校验 -> 交易所回受理确认+成交 -> SDK 逐字段校验；撤单拒绝
#   深：同构（SZSE 二进制协议，字段映射独立）
#
# 前置：本仓（fcounter）与 ../fbsdk、../gt-auto 同级检出；Rust + Go 工具链。
set -eu
cd "$(dirname "$0")/.."

GT_AUTO_DIR=${GT_AUTO_DIR:-../gt-auto}
FBSDK_DIR=${FBSDK_DIR:-../fbsdk}
WORK=$(mktemp -d /tmp/fcounter-gtauto.XXXXXX)
trap 'kill ${APP_PID:-0} 2>/dev/null || true; rm -rf "$WORK"' EXIT

echo "=== 1/4 构建 fcounter-app ==="
cargo build --release -p counter-app

echo "=== 2/4 构建 fbsdk-ffi cdylib ==="
(cd "$FBSDK_DIR" && cargo build -p fbsdk-ffi --release)

echo "=== 3/4 构建 gt-auto（-tags fbsdk）==="
# cgo 链接需 fbsdk-ffi cdylib 的路径（模块缓存内不含 Rust 产物）
(cd "$GT_AUTO_DIR" && CGO_ENABLED=1 CGO_LDFLAGS="-L$(cd "$FBSDK_DIR" && pwd)/target/release" go build -tags fbsdk -o bin/gt-auto-fcounter ./cmd/gt-auto)

# run_market <标签> <交易所 sse|szse> <gt-auto 监听口> <gt-auto 配置> <用例>
run_market() {
    tag=$1; exch=$2; gt_port=$3; gt_conf=$4; gt_case=$5
    echo "--- [$tag] 启动柜台（gw=${exch}）---"
    cat > "$WORK/counter-$tag.conf" <<CFG
[app]
duration_ms = 0
[ingress]
bind = 127.0.0.1:19401
bindings = 1:1:A123456789
[gw]
exchange = $exch
addr = 127.0.0.1:$gt_port
account = 10002
biz_pbu = 00001
heart_bt_int = 30
[core]
initial_cash = 1000000000000
securities = 600519:100:100:18700000:15300000:0
[wal]
path = $WORK/counter-$tag.wal
CFG

    ./target/release/counter-app --config "$WORK/counter-$tag.conf" \
        >"$WORK/counter-$tag.out" 2>"$WORK/counter-$tag.err" &
    APP_PID=$!
    for _ in $(seq 1 50); do
        grep -q "M4 启动" "$WORK/counter-$tag.out" 2>/dev/null && break
        sleep 0.1
    done

    RC=0
    (cd "$GT_AUTO_DIR" && ./bin/gt-auto-fcounter \
        --casePath "$FC_DIR/e2e/gtauto/$gt_case" \
        --config   "$FC_DIR/e2e/gtauto/$gt_conf" \
        --report   "$WORK/gtauto-report-$tag.json") || RC=$?

    # 停机确定性：TERM -> 2s 宽限 -> KILL（counter 热线程为忙轮询设计，必须确保退出）
    kill "$APP_PID" 2>/dev/null || true
    for _ in $(seq 1 20); do
        kill -0 "$APP_PID" 2>/dev/null || break
        sleep 0.1
    done
    kill -9 "$APP_PID" 2>/dev/null || true
    wait "$APP_PID" 2>/dev/null || true

    if [ "$RC" != "0" ]; then
        echo "[$tag] 失败；柜台日志：$WORK/counter-$tag.err；报告：$WORK/gtauto-report-$tag.json" >&2
        return 1
    fi
    echo "[$tag] 验收通过"
}

FC_DIR=$PWD  # 用例由 fcounter 仓维护（e2e/gtauto/）；子壳 cd 后 PWD 会变

echo "=== 4/4 两市场验收 ==="
TOTAL=0
run_market sse  sse  19301 gw-auto-fcounter.toml      fcounter_test_case.csv      || TOTAL=1
run_market szse szse 19302 gw-auto-fcounter-szse.toml fcounter_szse_test_case.csv || TOTAL=1

if [ "$TOTAL" = "0" ]; then
    echo "GT-AUTO 全链路验收（沪+深）：PASS"
else
    echo "GT-AUTO 全链路验收：FAIL" >&2
fi
exit "$TOTAL"
