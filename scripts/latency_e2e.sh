#!/bin/sh
# 全链路时延测试编排：SDK ↔ 柜台 ↔ exchange-simulator-rs。
#
# 1. 编译两仓库（release）
# 2. 清理模拟器 WAL 后启动（保证订单号不冲突、对手盘资金足额）
# 3. 运行 fbsdk-interop/tests/latency_sim.rs（SDK 下单 → 柜台 → SSE 网关 → 撮合 → 回报）
# 4. 输出分段时延报告（控制台 + $OUT 文件，逐单明细见 $CSV）
#
# 用法：
#   scripts/latency_e2e.sh                    # 默认预热 50 + 正式 500 单 ping-pong
#   LAT_N=2000 LAT_BURST=512 scripts/latency_e2e.sh
#
# 环境变量：SIM_REPO（模拟器仓库路径，默认 ~/workspace/exchange-simulator-rs）、
#           LAT_WARMUP / LAT_N / LAT_BURST / LAT_CSV / OUT
set -eu
cd "$(dirname "$0")/.."

SIM_REPO="${SIM_REPO:-$HOME/workspace/exchange-simulator-rs}"
LAT_WARMUP="${LAT_WARMUP:-50}"
LAT_N="${LAT_N:-500}"
LAT_BURST="${LAT_BURST:-0}"
LAT_CSV="${LAT_CSV:-/tmp/latency_e2e.csv}"
OUT="${OUT:-/tmp/latency_e2e_report.txt}"

SIM_HTTP_ADDR="${SIM_HTTP_ADDR:-127.0.0.1:8080}"
SIM_SSE_ADDR="${SIM_SSE_ADDR:-127.0.0.1:9010}"
SIM_HTTP_PORT="${SIM_HTTP_ADDR##*:}"

echo "=== 1/4 编译 flex-bin（release） ==="
cargo build --release -p fbsdk-interop --test latency_sim

echo "=== 2/4 编译并启动 exchange-simulator-rs ==="
(cd "$SIM_REPO" && cargo build --release)

pkill -f 'exchange-simulator-rs --config' 2>/dev/null || true
sleep 0.3
# 清 WAL/审计：模拟器订单号全局去重且资金状态跨运行累积，必须从干净状态起测
rm -f "$SIM_REPO"/data/sse/wal.log "$SIM_REPO"/data/sse/orders.jsonl
(cd "$SIM_REPO" && nohup ./target/release/exchange-simulator-rs --config conf/config.toml \
    > /tmp/sim_latency.log 2>&1 & echo $! > /tmp/sim_latency.pid)
SIM_PID=$(cat /tmp/sim_latency.pid)
trap 'kill "$SIM_PID" 2>/dev/null || true' EXIT

i=0
while ! curl -sf "http://$SIM_HTTP_ADDR/health" > /dev/null; do
    i=$((i + 1))
    if [ "$i" -gt 50 ]; then
        echo "模拟器健康检查超时（/tmp/sim_latency.log）:"
        tail -20 /tmp/sim_latency.log
        exit 1
    fi
    sleep 0.2
done
echo "模拟器已就绪：HTTP $SIM_HTTP_ADDR / SSE ${SIM_SSE_ADDR} (pid ${SIM_PID})"

echo "=== 3/4 全链路时延测试 ==="
# 注意：不通过 cargo test 的默认并发，--test-threads=1 保证打点线程布局稳定
SIM_HTTP_ADDR="$SIM_HTTP_ADDR" SIM_SSE_ADDR="$SIM_SSE_ADDR" \
LAT_WARMUP="$LAT_WARMUP" LAT_N="$LAT_N" LAT_BURST="$LAT_BURST" LAT_CSV="$LAT_CSV" \
    cargo test --release -p fbsdk-interop --test latency_sim -- \
        --ignored --nocapture --test-threads=1 2>&1 | tee "$OUT"

echo "=== 4/4 完成 ==="
echo "报告: $OUT"
echo "逐单明细: $LAT_CSV"
echo "模拟器日志: /tmp/sim_latency.log"
