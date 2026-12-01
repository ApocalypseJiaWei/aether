#!/usr/bin/env bash
#
# 在真实 FreeSWITCH 上跑 esl 包的联调/软电话测试。
#
# 为什么需要这个脚本：macOS 宿主无法直接连到容器内 FreeSWITCH 的 ESL
# （宿主 8021 端口被遗留监听占用，且容器的 ESL ACL 只放行容器网段），
# 所以把测试二进制交叉编译后放进一个「共享 FreeSWITCH 网络命名空间」的
# 旁挂容器里运行：
#   - 127.0.0.1:8021 直接命中 FreeSWITCH 的 ESL
#   - 宿主用 docker pause 冻结 FreeSWITCH 时，测试进程不会被一起冻结，
#     才能验证「心跳检测 → 重连 → 恢复」
#
# 用法：
#   scripts/live-test.sh                 # 全部用例
#   scripts/live-test.sh TestLive_Softphone   # 只跑匹配的用例
#   AETHER_LIVE_CALLS=100 AETHER_LIVE_CONNS=4 scripts/live-test.sh   # 压测规模
#   AETHER_FREEZE_TEST=1 scripts/live-test.sh TestLive_FreezeDuringLoad  # 需配合暂停（见下）
#
# 冻结场景需要另开一个终端配合：
#   docker pause freeswitch; sleep 7; docker unpause freeswitch
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS_CONTAINER="${FS_CONTAINER:-freeswitch}"
FS_IMAGE="${FS_IMAGE:-freeswitch-custom:v1.11.1}"
RUN_PATTERN="${1:-TestLive_}"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# go 可能由 mise 管理（项目 .mise.toml 锁定版本），两种都支持
run_go() {
  if command -v go >/dev/null 2>&1; then
    go "$@"
  elif command -v mise >/dev/null 2>&1; then
    mise exec -- go "$@"
  else
    echo "!! 找不到 go 或 mise" >&2
    exit 1
  fi
}

echo "==> 交叉编译测试二进制 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go test -c -o "$WORK/esl.test" ./esl/

if ! docker inspect -f '{{.State.Running}}' "$FS_CONTAINER" >/dev/null 2>&1; then
  echo "!! 容器 $FS_CONTAINER 不存在；先创建或改名 FS_CONTAINER" >&2
  exit 1
fi
if [ "$(docker inspect -f '{{.State.Running}}' "$FS_CONTAINER")" != "true" ]; then
  echo "==> 启动 FreeSWITCH 容器"
  docker start "$FS_CONTAINER" >/dev/null
  for _ in $(seq 1 30); do
    docker exec "$FS_CONTAINER" sh -c 'fs_cli -x status' 2>/dev/null | head -1 | grep -q UP && break
    sleep 1
  done
fi

echo "==> 在共享 netns 的旁挂容器中运行 $RUN_PATTERN"
docker run --rm \
  --network "container:$FS_CONTAINER" \
  -e FS_ADDR=127.0.0.1:8021 \
  -e AETHER_LIVE_CALLS="${AETHER_LIVE_CALLS:-}" \
  -e AETHER_LIVE_CONNS="${AETHER_LIVE_CONNS:-}" \
  -e AETHER_FREEZE_TEST="${AETHER_FREEZE_TEST:-}" \
  -v "$WORK":/work \
  --entrypoint /work/esl.test \
  "$FS_IMAGE" \
  -test.run "$RUN_PATTERN" -test.v -test.timeout "${TEST_TIMEOUT:-300s}"
