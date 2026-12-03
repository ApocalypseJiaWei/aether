#!/usr/bin/env bash
# 在 FreeSWITCH 的网络命名空间里抓一份 socket 应用的原始帧。
#
# 用法：
#   scripts/inbound-capture/run.sh                      # 只收不发
#   PROBE=answer scripts/inbound-capture/run.sh         # 连上 1.5s 后发 answer
#   ORIGINATE='loopback/9196 &socket(127.0.0.1:8084 async full)' run.sh
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
BARESIP_IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
PROBE="${PROBE:-}"
ORIGINATE="${ORIGINATE:-null/ &socket(127.0.0.1:8084 async full)}"
WORK="$(mktemp -d)"
CAP_NAME="inbound-capture"
cleanup() { rm -rf "$WORK"; docker rm -f "$CAP_NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

if [ "$(docker inspect -f '{{.State.Running}}' "$FS" 2>/dev/null || echo false)" != "true" ]; then
  echo "==> 启动 $FS"; docker start "$FS" >/dev/null
fi
for _ in $(seq 1 40); do
  docker exec "$FS" sh -c 'fs_cli -x status' 2>/dev/null | head -1 | grep -q UP && break
  sleep 1
done

echo "==> 编译抓包器 (linux/arm64)"
cd "$REPO_ROOT"
run_go() {
  if command -v go >/dev/null 2>&1; then go "$@"; else mise exec -- go "$@"; fi
}
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go build -o "$WORK/capture" ./scripts/inbound-capture

docker rm -f "$CAP_NAME" >/dev/null 2>&1 || true
docker run -d --name "$CAP_NAME" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/capture "$BARESIP_IMAGE" \
  -listen :8084 -probe "$PROBE" -duration 8s >/dev/null
sleep 1

echo "==> 触发 socket 应用：$ORIGINATE"
docker exec "$FS" sh -c "fs_cli -x 'originate {origination_uuid=capture-$(date +%s)} ${ORIGINATE}'" 2>&1 | head -2
sleep 9

echo "=== 抓包结果 ==="
docker logs "$CAP_NAME" 2>&1
