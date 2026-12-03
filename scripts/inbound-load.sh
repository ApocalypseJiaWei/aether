#!/usr/bin/env bash
# Inbound 并发压测：N 通并发呼叫打到 inbound 服务端，观察并发上限、内存与 goroutine。
#
# 用法：CALLS=50 scripts/inbound-load.sh
#   CALLS          并发呼叫数（默认 50）
#   HOLD           每通接起后保持时长（默认 1s）
#   MAX_SESSIONS   服务端并发上限（默认 1000；设小可测背压）
#   WAIT           等待全部完成的秒数（默认 90）
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
DEMO="inbound-load"
EXT="7777"
CALLS="${CALLS:-50}"
HOLD="${HOLD:-1s}"
MAX_SESSIONS="${MAX_SESSIONS:-1000}"
WAIT="${WAIT:-90}"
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

echo "==> 编译 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go build -o "$WORK/inbound-demo" ./scripts/inbound-demo

echo "==> 安装 dialplan：$EXT → socket(..., async full)"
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

echo "==> 启动服务端：max-sessions=$MAX_SESSIONS hold=$HOLD"
docker rm -f "$DEMO" >/dev/null 2>&1 || true
docker run -d --name "$DEMO" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/inbound-demo "$IMAGE" \
  -listen :8084 -hold "$HOLD" -max-sessions "$MAX_SESSIONS" \
  -quiet -stats-interval 500ms >/dev/null
sleep 1

echo "==> 并发发起 $CALLS 通呼叫"
START=$(date +%s)
for i in $(seq 1 "$CALLS"); do
  docker exec "$FS" sh -c "fs_cli -x 'bgapi originate loopback/$EXT/default &park'" >/dev/null 2>&1 || true
done

echo "==> 等待全部完成（最多 ${WAIT}s）"
for _ in $(seq 1 "$((WAIT * 2))"); do
  sleep 0.5
  LAST="$(docker logs "$DEMO" 2>&1 | grep '^STATS' | tail -1 || true)"
  [ -z "$LAST" ] && continue
  ACC=$(sed -n 's/.*accepted=\([0-9]*\).*/\1/p' <<<"$LAST")
  ACT=$(sed -n 's/.*active=\([0-9]*\).*/\1/p' <<<"$LAST")
  # 全部连接都已处理完且无活跃会话即视为结束：背压场景下 completed 会小于 CALLS
  if [ -n "${ACC:-}" ] && [ "$ACC" -ge "$CALLS" ] && [ "${ACT:-0}" -eq 0 ]; then
    break
  fi
done
ELAPSED=$(( $(date +%s) - START ))

# 停服务端（SIGTERM）让它输出 FINAL；Serve 返回后才有最终统计
docker stop -t 10 "$DEMO" >/dev/null 2>&1 || true
for _ in $(seq 1 20); do
  FINAL="$(docker logs "$DEMO" 2>&1 | grep '^FINAL' || true)"
  [ -n "$FINAL" ] && break
  sleep 0.25
done

LOG="$(docker logs "$DEMO" 2>&1)"
echo "==> 运行统计（采样）"
echo "$LOG" | grep '^STATS' | tail -6
echo "==> 最终统计"
echo "$LOG" | grep -E '^(FINAL|listening)' || true

get() { echo "$FINAL" | sed -n "s/.*$1=\([0-9.]*\).*/\1/p"; }
ACC=$(get accepted); COMP=$(get completed); REJ=$(get rejected); DROP=$(get dropped)
PEAK=$(get peak); GOR=$(get goroutines); BASE=$(echo "$LOG" | sed -n 's/.*baseline_goroutines=\([0-9]*\).*/\1/p' | head -1)

echo "==> 断言"
fail=0
[ "${ACC:-0}" -ge "$CALLS" ] && echo "  ✅ accepted=$ACC ≥ $CALLS" || { echo "  ❌ accepted=$ACC < $CALLS"; fail=1; }
if [ "$MAX_SESSIONS" -lt "$CALLS" ]; then
  # 背压场景：完成数受上限约束，且必须有拒绝
  if [ "${COMP:-0}" -le "$MAX_SESSIONS" ] && [ "${REJ:-0}" -gt 0 ]; then
    echo "  ✅ 背压生效：completed=$COMP ≤ 上限 ${MAX_SESSIONS}，rejected=${REJ}，peak=$PEAK"
  else
    echo "  ❌ 背压未生效：completed=$COMP rejected=$REJ peak=$PEAK"; fail=1
  fi
else
  [ "${COMP:-0}" -ge "$CALLS" ] && echo "  ✅ completed=$COMP ≥ $CALLS" || { echo "  ❌ completed=$COMP"; fail=1; }
  [ "${DROP:-0}" -eq 0 ] && echo "  ✅ 无事件丢弃" || echo "  · dropped=${DROP}（处理器未读事件时属正常）"
fi
echo "  · peak=$PEAK elapsed=${ELAPSED}s"
if [ "${GOR:-0}" -le $(( BASE + 5 )) ]; then
  echo "  ✅ goroutine 回落：baseline=$BASE final=$GOR"
else
  echo "  ❌ goroutine 泄漏：baseline=$BASE final=$GOR"; fail=1
fi

if [ "$fail" -ne 0 ]; then
  echo "---- 服务端日志 ----"; echo "$LOG"
  exit 1
fi
echo "==> 压测通过"
