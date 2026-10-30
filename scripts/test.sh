#!/bin/sh
# 本地全量验证：fmt / clippy / 单测+集成测（两种构建形态）
# 与 GitHub Actions rust-ci 执行同一套检查：
#   默认构建 —— 不内嵌风控引擎（无需访问 omni-rt-engine）
#   引擎内嵌 —— counter-app --features risk-engine + counter-risk-adapter 独立验证
# （fbdl 对拍与性能冒烟随协议层迁移至 fcp 仓库的同名脚本）
set -eu
cd "$(dirname "$0")/.."

echo "=== 1/5 rustfmt（workspace + adapter）==="
cargo fmt --all --check
rustfmt --edition 2021 --check counter/counter-risk-adapter/src/lib.rs

echo "=== 2/5 clippy（默认构建：不内嵌引擎）==="
cargo clippy --workspace --all-targets -- -D warnings

echo "=== 3/5 cargo test（默认构建）==="
cargo test --workspace

echo "=== 4/5 clippy（内嵌引擎 risk-engine feature）==="
cargo clippy -p counter-app --features risk-engine --all-targets -- -D warnings
( cd counter/counter-risk-adapter && cargo clippy --all-targets -- -D warnings )

echo "=== 5/5 cargo test（内嵌引擎 + adapter）==="
cargo test -p counter-app --features risk-engine
( cd counter/counter-risk-adapter && cargo test )
echo "ALL GREEN"
