#!/usr/bin/env bash
# Inbound（outbound socket）真机验证：
#   FS 通过 dialplan 的 socket action 连到本服务端 → 接起 → 收事件 → 收 DTMF → 挂断
#
# 用法：scripts/inbound-live.sh
# 依赖：freeswitch 容器在跑、aether-baresip:1 镜像存在
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
DEMO="inbound-demo"
EXT="7777"
WORK="$(mktemp -d)"
DIALPLAN="/usr/local/freeswitch/conf/dialplan/default/00_inbound_socket.xml"

cleanup() {
  docker rm -f "$DEMO" >/dev/null 2>&1 || true
  docker exec -u 0 "$FS" sh -c "rm -f $DIALPLAN" >/dev/null 2>&1 || true
  docker exec "$FS" sh -c 'fs_cli -x reloadxml' >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

run_go() { if command -v go >/dev/null 2>&1; then go "$@"; else mise exec -- go "$@"; fi; }

echo "==> 编译 demo 服务端 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go build -o "$WORK/inbound-demo" ./scripts/inbound-demo

echo "==> 安装 dialplan：$EXT → socket(127.0.0.1:8084 async full)"
cat > "$WORK/00_inbound_socket.xml" <<XML
<include>
  <extension name="inbound_socket_test">
    <condition field="destination_number" expression="^${EXT}\$">
      <action application="socket" data="127.0.0.1:8084 async full"/>
    </condition>
  </extension>
</include>
XML
docker cp "$WORK/00_inbound_socket.xml" "$FS:$DIALPLAN" >/dev/null
docker exec "$FS" sh -c 'fs_cli -x reloadxml' >/dev/null

echo "==> 启动 demo 服务端"
docker rm -f "$DEMO" >/dev/null 2>&1 || true
docker run -d --name "$DEMO" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/inbound-demo "$IMAGE" -listen :8084 -hold 2s >/dev/null
sleep 1

echo "==> 通过 dialplan 触发呼叫（loopback/$EXT/default）"
docker exec "$FS" sh -c "fs_cli -x 'originate loopback/$EXT/default &park'" >/dev/null

# 等 CALL 出现并拿到 UUID
UUID=""
for _ in $(seq 1 40); do
  UUID="$(docker logs "$DEMO" 2>&1 | grep -oE "CALL [0-9a-f-]{36}" | awk '{print $2}' | head -1 || true)"
  [ -n "$UUID" ] && break
  sleep 0.25
done
[ -n "$UUID" ] || { echo "!! 未收到 CALL"; docker logs "$DEMO" 2>&1; exit 1; }

echo "==> 注入收到的 DTMF（uuid_recv_dtmf $UUID 7）"
docker exec "$FS" sh -c "fs_cli -x 'uuid_recv_dtmf $UUID 7'" >/dev/null
sleep 4

LOG="$(docker logs "$DEMO" 2>&1)"
fail=0
check() { if grep -q "$1" <<<"$LOG"; then echo "  ✅ $1"; else echo "  ❌ 缺少: $1"; fail=1; fi; }

echo "==> 断言"
check "CALL $UUID"
check "mode=async control=full"
check "ANSWERED $UUID"
check "EVENT CHANNEL_ANSWER"
check "EVENT DTMF"
check "digits=7"
check "HUNGUP $UUID"
check "EVENT CHANNEL_HANGUP_COMPLETE"

if [ "$fail" -ne 0 ]; then
  echo "---- demo 日志 ----"; echo "$LOG"
  exit 1
fi
echo "==> 全部通过"
