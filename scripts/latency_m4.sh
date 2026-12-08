#!/bin/sh
# M4 全链路时延测试编排：真实 counter-app 进程 ↔ exchange-simulator-rs。
#
# 链路：SDK(harness) → counter-app:9100（ingress→core 风控/记账/WAL→gw-sse）
#       → simulator:9010（撮合）→ 回报原路返回。
#
# 步骤：编译两仓库 → 清两侧 WAL → 启动模拟器 → 预置对手盘（uid 10003 挂卖
# 9500@1000，柜台 uid 10002 买入吃单）→ 启动 counter-app → 跑 latency_app。
#
# 用法：
#   scripts/latency_m4.sh                        # 默认预热 50 + 800 单 ping-pong
#   LAT_N=2000 LAT_BURST=256 scripts/latency_m4.sh
set -eu
cd "$(dirname "$0")/.."

SIM_REPO="${SIM_REPO:-$HOME/workspace/exchange-simulator-rs}"
LAT_WARMUP="${LAT_WARMUP:-50}"
LAT_N="${LAT_N:-800}"
LAT_BURST="${LAT_BURST:-0}"
LAT_CSV="${LAT_CSV:-/tmp/latency_m4.csv}"
OUT="${OUT:-/tmp/latency_m4_report.txt}"

# stop_pid <pid>：TERM → 等退出（最多 3s）→ 仍存活则 KILL 并提示。
# 只发一次 TERM 而不等退出，遇到不响应 TERM 的进程就会遗留——柜台曾因单市场停机
# 挂死而在本脚本跑完后满核自旋数日。
stop_pid() {
    [ -n "$1" ] || return 0
    kill "$1" 2>/dev/null || return 0
    i=0
    while kill -0 "$1" 2>/dev/null && [ "$i" -lt 30 ]; do
        sleep 0.1
        i=$((i + 1))
    done
    if kill -0 "$1" 2>/dev/null; then
        kill -9 "$1" 2>/dev/null || true
        echo "pid $1 未在 3s 内响应 SIGTERM，已 SIGKILL" >&2
    fi
}

EXCHANGE="${EXCHANGE:-sse}"
APP_BIND="${APP_BIND:-127.0.0.1:9100}"
APP_PID=""

WORK=/tmp/latency_m4_work
mkdir -p "$WORK"

# 市场差异：端口 / 数据目录 / 账户 / 标的（深市 000001 以 SecurityID=1 表达）
if [ "$EXCHANGE" = "szse" ]; then
    SIM_HTTP="${SIM_HTTP:-127.0.0.1:8081}"
    SIM_SSE="${SIM_SSE:-127.0.0.1:9011}"
    SIM_DATA="$SIM_REPO/data/szse"
    MAKER_UID=20003      # 1000 万
    COUNTER_UID=20002    # 50 万
    SYMBOL_ID=1
else
    SIM_HTTP="${SIM_HTTP:-127.0.0.1:8080}"
    SIM_SSE="${SIM_SSE:-127.0.0.1:9010}"
    SIM_DATA="$SIM_REPO/data/sse"
    MAKER_UID=10003      # 1000 万
    COUNTER_UID=10002    # 50 万
    SYMBOL_ID=600000
fi
SIM_HTTP_PORT="${SIM_HTTP##*:}"

echo "=== 1/5 编译（release） ==="
cargo build --release -p counter-app -p fbsdk-interop --test latency_app
(cd "$SIM_REPO" && cargo build --release)

echo "=== 2/5 清理并启动模拟器 ==="
pkill -f 'exchange-simulator-rs --config' 2>/dev/null || true
pkill -f 'target/release/counter-app' 2>/dev/null || true
sleep 0.3
pkill -9 -f 'exchange-simulator-rs --config' 2>/dev/null || true
pkill -9 -f 'target/release/counter-app' 2>/dev/null || true
rm -f "$SIM_DATA"/wal.log "$SIM_DATA"/orders.jsonl
rm -f "$WORK"/counter.wal
# & 作用于整个「cd && exec」子壳，$! 即模拟器本身的 PID。此前写成
# 「cd X && nohup sim … &」：& 绑定的是整条 && 列表，$! 拿到的是包着一层的子壳，
# 杀掉它只会让模拟器变成孤儿继续运行（曾因此遗留满核自旋的进程数日）。
(cd "$SIM_REPO" && exec nohup ./target/release/exchange-simulator-rs --config conf/config.toml \
    > "$WORK/sim.log" 2>&1) &
SIM_PID=$!
echo "$SIM_PID" > "$WORK/sim.pid"
trap 'stop_pid "${SIM_PID:-}"; stop_pid "${APP_PID:-}"' EXIT

i=0
while ! curl -sf "http://$SIM_HTTP/health" > /dev/null; do
    i=$((i + 1))
    if [ "$i" -gt 50 ]; then
        echo "模拟器健康检查超时："
        tail -20 "$WORK/sim.log"
        exit 1
    fi
    sleep 0.2
done

# 对手盘：uid 10003 挂 GTC 卖 9500@100（其资金 1000 万，冻结 95 万）；
# 柜台会话 uid 10002（资金 50 万）买入吃单，单笔 5 股净耗 ~452，914 单约 41 万
curl -sf -X POST "http://$SIM_HTTP/place" -H 'Content-Type: application/json' \
    -d "{\"order_id\":900001,\"user_id\":${MAKER_UID},\"action\":\"2\",\"order_type\":\"GTC\",\"price\":100,\"size\":9500,\"symbol\":${SYMBOL_ID}}" \
    | tee /tmp/latency_m4_maker.json | grep -q '"accepted":true' || { echo "对手盘挂单失败："; cat /tmp/latency_m4_maker.json; exit 1; }
echo "模拟器就绪：HTTP $SIM_HTTP / $(echo $EXCHANGE | tr a-z A-Z) ${SIM_SSE}(pid ${SIM_PID})，对手盘已挂 9500@100 (${SYMBOL_ID})"

echo "=== 3/5 启动 counter-app ==="
cat > "$WORK/counter.conf" <<EOF
[app]
duration_ms = 0
print_interval_ms = 100000

[ingress]
bind = $APP_BIND
bindings = 1:1:A123456789

[gw.$EXCHANGE]
addr = $SIM_SSE
account = $COUNTER_UID

[core]
initial_cash = 1000000000000
securities = ${SYMBOL_ID}:100:1:9999999999:1:0

[wal]
path = $WORK/counter.wal
EOF
rm -f "$WORK/app.log"
nohup ./target/release/counter-app --config "$WORK/counter.conf" \
    > "$WORK/app.log" 2>&1 & echo $! > "$WORK/app.pid"
APP_PID=$(cat "$WORK/app.pid")

i=0
while ! grep -q "counter-app M4 启动" "$WORK/app.log" 2>/dev/null; do
    i=$((i + 1))
    if [ "$i" -gt 100 ]; then
        echo "counter-app 启动超时："
        tail -20 "$WORK/app.log"
        exit 1
    fi
    sleep 0.1
done
grep "counter-app M4 启动" "$WORK/app.log"

echo "=== 4/5 全链路时延测试 ==="
LAT_MARKET="$EXCHANGE" LAT_SYMBOL="$SYMBOL_ID" LAT_PX=100 LAT_QTY=5 \
LAT_WARMUP="$LAT_WARMUP" LAT_N="$LAT_N" LAT_BURST="$LAT_BURST" LAT_CSV="$LAT_CSV" \
    cargo test --release -p fbsdk-interop --test latency_app -- \
        --ignored --nocapture --test-threads=1 2>&1 | tee "$OUT"

echo "=== 5/5 完成 ==="
echo "报告: $OUT"
echo "逐单明细: $LAT_CSV"
echo "app 日志: $WORK/app.log；模拟器日志: $WORK/sim.log"
