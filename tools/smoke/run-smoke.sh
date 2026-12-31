#!/usr/bin/env bash
# ENG-01 本地冒烟运行包装（说明见 docs/08-CI冒烟与测试说明.md §4/§6）。
# 用法: tools/smoke/run-smoke.sh [bootstrap=localhost:9092] [extra args...]
# 环境变量 KM_SMOKE_PREFIX 可指定资源前缀（默认 km-smoke-<UTC 时间戳>）。
# 退出码原样透传：0=PASS / 1=FAIL 或环境不可用 / 2=参数或用法错误。
set -u

BOOTSTRAP="${1:-localhost:9092}"
if [ "$#" -gt 0 ]; then shift; fi
PREFIX="${KM_SMOKE_PREFIX:-km-smoke-$(date -u +%Y%m%d-%H%M%S)}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

echo "run-smoke: bootstrap=$BOOTSTRAP prefix=$PREFIX"
cd "$REPO_ROOT" || exit 2
cargo run -p km-kafka --example smoke -- "$BOOTSTRAP" --prefix "$PREFIX" "$@"
code=$?
echo "run-smoke: exit=$code"
if [ "$code" -ne 0 ]; then
  echo "run-smoke: FAILED - 看上方 [FAIL]/[ERROR]/[SUMMARY] 行；判定与排查见 docs/08 §4.3、§7；workflow 见 docs/05 §11"
fi
exit "$code"
