#!/usr/bin/env bash
# TLS 真机验证：FreeSWITCH（只懂明文）→ 明文代理 → TLS → aether inbound。
#
# 拓扑（等价于线上用 stunnel 终结 TLS）：
#   FS --plain--> 127.0.0.1:8084 [proxy] --TLS--> 127.0.0.1:18084 [aether TLS]
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
SRV="inbound-tls-srv"
PRX="inbound-tls-prx"
EXT="7777"
WORK="$(mktemp -d)"
DIALPLAN="/usr/local/freeswitch/conf/dialplan/default/00_inbound_socket.xml"

cleanup() {
  docker rm -f "$SRV" "$PRX" >/dev/null 2>&1 || true
  docker exec -u 0 "$FS" sh -c "rm -f $DIALPLAN" >/dev/null 2>&1 || true
  docker exec "$FS" sh -c 'fs_cli -x reloadxml' >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

run_go() { if command -v go >/dev/null 2>&1; then go "$@"; else mise exec -- go "$@"; fi; }

echo "==> 编译"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go build -o "$WORK/inbound-demo" ./scripts/inbound-demo

echo "==> dialplan：$EXT → socket(127.0.0.1:8084 async full)（明文入口是代理）"
cat > "$WORK/dp.xml" <<XML
<include>
  <extension name="inbound_socket_test">
    <condition field="destination_number" expression="^${EXT}\$">
      <action application="socket" data="127.0.0.1:8084 async full"/>
    </condition>
  </extension>
</include>
XML
docker cp "$WORK/dp.xml" "$FS:$DIALPLAN" >/dev/null
docker exec "$FS" sh -c 'fs_cli -x reloadxml' >/dev/null

echo "==> 启动 aether 服务端（TLS，自签，:18084）"
docker rm -f "$SRV" "$PRX" >/dev/null 2>&1 || true
docker run -d --name "$SRV" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/inbound-demo "$IMAGE" \
  -listen :18084 -self-signed -hold 1s -stats-interval 0 >/dev/null
sleep 1
docker logs "$SRV" 2>&1 | head -1

echo "==> 启动明文→TLS 代理（模拟 stunnel）：:8084 → tls :18084"
docker run -d --name "$PRX" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/inbound-demo "$IMAGE" \
  -proxy-listen :8084 -proxy-target 127.0.0.1:18084 >/dev/null
sleep 1

echo "==> 发起真实呼叫（走 TLS 通道）"
docker exec "$FS" sh -c "fs_cli -x 'originate loopback/$EXT/default &park'" >/dev/null

UUID=""
for _ in $(seq 1 60); do
  sleep 0.5
  UUID=$(docker logs "$SRV" 2>&1 | grep -oE "CALL [0-9a-f-]{36}" | awk '{print $2}' | head -1 || true)
  [ -n "$UUID" ] && break
done
[ -n "$UUID" ] || { echo "!! TLS 通道下未收到 CALL"; docker logs "$SRV" 2>&1 | tail -5; docker logs "$PRX" 2>&1 | tail -5; exit 1; }

sleep 4
LOG="$(docker logs "$SRV" 2>&1)"
fail=0
check() { if grep -q "$1" <<<"$LOG"; then echo "  ✅ $1"; else echo "  ❌ 缺少: $1"; fail=1; fi; }
echo "==> 断言"
check "TLS enabled"
check "CALL $UUID"
check "mode=async control=full"
check "ANSWERED $UUID"
check "HUNGUP $UUID"

# 负向：明文客户端直接打 TLS 端口 → 服务端应记录 TLS handshake failed
echo "==> 负向：明文客户端直接打 TLS 端口"
docker run --rm --network "container:$FS" -v "$WORK":/work:ro --entrypoint /work/inbound-demo "$IMAGE" \
  -plain-probe 127.0.0.1:18084 >/dev/null 2>&1 || true
sleep 1
if grep -q "TLS handshake failed" <<<"$(docker logs "$SRV" 2>&1)"; then
  echo "  ✅ 明文打 TLS 端口被拒并记录 TLS handshake failed"
else
  echo "  ❌ 未记录 TLS 握手失败"; fail=1
fi

if [ "$fail" -ne 0 ]; then echo "---- 服务端日志 ----"; echo "$LOG" | tail -20; exit 1; fi
echo "==> TLS 真机验证通过"
