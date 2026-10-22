#!/bin/sh
# 本地全量验证：fmt / clippy / 单测+集成测
# 与 GitHub Actions rust-ci 执行同一套检查
# （fbdl 对拍与性能冒烟随协议层迁移至 fcp 仓库的同名脚本）
set -eu
cd "$(dirname "$0")/.."

echo "=== 1/3 rustfmt ==="
cargo fmt --all --check

echo "=== 2/3 clippy ==="
cargo clippy --workspace --all-targets -- -D warnings

echo "=== 3/3 cargo test ==="
cargo test --workspace
echo "ALL GREEN"
