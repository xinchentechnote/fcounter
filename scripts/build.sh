#!/bin/sh
# 编译整个 workspace（--release 可选）
set -eu
cd "$(dirname "$0")/.."

if [ "${1:-}" = "--release" ]; then
    cargo build --workspace --release --all-targets
else
    cargo build --workspace --all-targets
fi
