#!/bin/sh
# fcounter ↔ fb-sdk ↔ gt-auto 全链路自动化验收（SSE 市场）
#
# 拓扑：
#   gt-auto fbsdk 模拟器(真实 Go SDK, cgo) ──▶ fcounter ingress
#   fcounter counter-gw-sse ────────────────▶ gt-auto SSE 交易所侧
#
# 用例（gt-auto/pkg/testcase/testdata/fcounter_test_case.csv）：
#   SDK 发单 → 交易所收单校验 → 交易所回受理确认+成交 → SDK 收确认+成交逐字段校验
#   SDK 撤单未知订单 → 柜台回撤单拒绝(0x0020) 逐字段校验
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
(cd "$GT_AUTO_DIR" && CGO_ENABLED=1 go build -tags fbsdk -o bin/gt-auto-fcounter ./cmd/gt-auto)

echo "=== 4/4 起柜台并跑用例 ==="
FC_DIR=$PWD  # 用例由 fcounter 仓维护（e2e/gtauto/）；子壳 cd 后 PWD 会变
cat > "$WORK/counter.conf" <<EOF
[app]
duration_ms = 0
[ingress]
bind = 127.0.0.1:19401
bindings = 1:1:A123456789
[gw]
exchange = sse
addr = 127.0.0.1:19301
account = 10002
biz_pbu = 00001
heart_bt_int = 30
[core]
initial_cash = 1000000000000
securities = 600519:100:100:18700000:15300000:0
[wal]
path = $WORK/counter.wal
EOF

./target/release/counter-app --config "$WORK/counter.conf" >"$WORK/counter.out" 2>"$WORK/counter.err" &
APP_PID=$!
for _ in $(seq 1 50); do
    grep -q "M4 启动" "$WORK/counter.out" 2>/dev/null && break
    sleep 0.1
done

RC=0
# 用例与配置由 fcounter 仓维护（e2e/gtauto/）：它们是柜台的发布验收标准
(cd "$GT_AUTO_DIR" && ./bin/gt-auto-fcounter \
    --casePath "$FC_DIR/e2e/gtauto/fcounter_test_case.csv" \
    --config   "$FC_DIR/e2e/gtauto/gw-auto-fcounter.toml" \
    --report   "$WORK/gtauto-report.json") || RC=$?

# 停机确定性：TERM → 2s 宽限 → KILL（counter 热线程为忙轮询设计，必须确保退出）
kill "$APP_PID" 2>/dev/null || true
for _ in $(seq 1 20); do
    kill -0 "$APP_PID" 2>/dev/null || break
    sleep 0.1
done
kill -9 "$APP_PID" 2>/dev/null || true
wait "$APP_PID" 2>/dev/null || true

if [ "$RC" = "0" ]; then
    echo "GT-AUTO 全链路验收：PASS"
else
    echo "GT-AUTO 全链路验收：FAIL（rc=${RC}）；柜台日志：$WORK/counter.err；报告：$WORK/gtauto-report.json" >&2
fi
exit "$RC"
