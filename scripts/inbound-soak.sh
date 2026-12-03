#!/usr/bin/env bash
# Inbound 长稳测试：持续发起呼叫若干分钟，观察 goroutine/堆是否单调上涨。
#
# 用法：DURATION=30m scripts/inbound-soak.sh
#   DURATION  总时长（默认 30m；测试时可设 2m）
#   BATCH     每批并发呼叫数（默认 10）
#   INTERVAL  批次间隔（默认 2s）
#   HOLD      每通接起后保持时长（默认 1s）
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
DEMO="inbound-soak"
EXT="7777"
DURATION="${DURATION:-30m}"
BATCH="${BATCH:-10}"
INTERVAL="${INTERVAL:-2s}"
HOLD="${HOLD:-1s}"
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
to_seconds() { local v="$1"; case "$v" in *m) echo $(( ${v%m} * 60 ));; *s) echo "${v%s}";; *h) echo $(( ${v%h} * 3600 ));; *) echo "$v";; esac; }
TOTAL_S=$(to_seconds "$DURATION")

echo "==> 编译"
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

echo "==> 启动服务端（hold=${HOLD}）"
docker rm -f "$DEMO" >/dev/null 2>&1 || true
docker run -d --name "$DEMO" --network "container:$FS" -v "$WORK":/work:ro \
  --entrypoint /work/inbound-demo "$IMAGE" \
  -listen :8084 -hold "$HOLD" -max-sessions 500 -quiet -stats-interval 60s >/dev/null
sleep 1
BASE=$(docker logs "$DEMO" 2>&1 | sed -n 's/.*baseline_goroutines=\([0-9]*\).*/\1/p' | head -1)
echo "==> baseline_goroutines=${BASE}，开始 ${DURATION} 长稳（每 ${INTERVAL} 发 ${BATCH} 通）"

START=$(date +%s)
SENT=0
while :; do
  NOW=$(date +%s); ELAPSED=$(( NOW - START ))
  [ "$ELAPSED" -ge "$TOTAL_S" ] && break
  for i in $(seq 1 "$BATCH"); do
    docker exec "$FS" sh -c "fs_cli -x 'bgapi originate loopback/$EXT/default &park'" >/dev/null 2>&1 || true
    SENT=$(( SENT + 1 ))
  done
  sleep "$INTERVAL"
done
echo "==> 发送结束（共 $SENT 通），等待收尾"
sleep 5

docker stop -t 15 "$DEMO" >/dev/null 2>&1 || true
for _ in $(seq 1 40); do
  FINAL="$(docker logs "$DEMO" 2>&1 | grep '^FINAL' || true)"
  [ -n "$FINAL" ] && break
  sleep 0.25
done
LOG="$(docker logs "$DEMO" 2>&1)"

echo "==> 采样曲线（每 60s 一条，取首/中/末）"
SAMPLES=$(echo "$LOG" | grep '^STATS')
echo "$SAMPLES" | head -2
echo "  ..."
echo "$SAMPLES" | tail -2
echo "==> 最终"
echo "$LOG" | grep -E '^(FINAL|listening)' || true

get() { sed -n "s/.*$1=\([0-9.]*\).*/\1/p" <<<"$FINAL"; }
ACC=$(get accepted); COMP=$(get completed); REJ=$(get rejected); GOR=$(get goroutines)
HP_FIRST=$(echo "$SAMPLES" | head -1 | sed -n 's/.*heapMB=\([0-9.]*\).*/\1/p')
HP_LAST=$(echo "$SAMPLES" | tail -1 | sed -n 's/.*heapMB=\([0-9.]*\).*/\1/p')

fail=0
echo "==> 断言"
[ "${ACC:-0}" -ge $(( SENT * 90 / 100 )) ] && echo "  ✅ accepted=$ACC ≥ 90% of sent=$SENT" || { echo "  ❌ accepted=$ACC < 90% of $SENT"; fail=1; }
[ "${REJ:-0}" -eq 0 ] && echo "  ✅ 无拒绝（上限 500 足够）" || echo "  · rejected=${REJ}（上限触顶时属正常）"
if [ "${GOR:-0}" -le $(( BASE + 5 )) ]; then
  echo "  ✅ goroutine 回落：baseline=$BASE final=$GOR"
else
  echo "  ❌ goroutine 未回落：baseline=$BASE final=$GOR"; fail=1
fi
if [ -n "$HP_FIRST" ] && [ -n "$HP_LAST" ]; then
  # 允许 2 倍波动，超过即视为疑似泄漏
  OK=$(awk -v a="$HP_FIRST" -v b="$HP_LAST" 'BEGIN{print (b <= a*2 + 8) ? 1 : 0}')
  if [ "$OK" = "1" ]; then
    echo "  ✅ 堆无异常增长：首 ${HP_FIRST}MB → 末 ${HP_LAST}MB"
  else
    echo "  ❌ 堆疑似泄漏：首 ${HP_FIRST}MB → 末 ${HP_LAST}MB"; fail=1
  fi
fi

if [ "$fail" -ne 0 ]; then echo "---- 服务端日志尾部 ----"; echo "$LOG" | tail -30; exit 1; fi
echo "==> 长稳通过（${DURATION}，共 ${SENT} 通）"
