#!/usr/bin/env bash
#
# 全方位软电话测试：aether（ESL）↔ FreeSWITCH ↔ baresip（真实 SIP 软电话）
#
# 架构（全部在同一个网络命名空间里）：
#
#   ┌──────────── 软电话实验室容器（--network container:freeswitch）────────────┐
#   │  aether 测试进程 ──ESL:8021──> FreeSWITCH ──SIP/RTP──> baresip × N        │
#   │        │  测试进程通过 FIFO 驱动软电话：/run/baresip-<ext>.in              │
#   │        └── 读软电话日志断言信令/媒体：/var/log/baresip-<ext>.log           │
#   └───────────────────────────────────────────────────────────────────────────┘
#
# 软电话按「真实使用者行为」配置：
#   1000:5080 auto   自动接听（对方接起）
#   1001:5081 manual 不接听，测试用 /accept 手动接（模拟人按键）
#   1002:5082 auto   只允许 1 通（用于测 USER_BUSY 占线）
#   1003:5083 early  只回 180/183（用于测早期媒体）
#
# 用法：
#   scripts/sip-test.sh                          # 全部 SIP 用例
#   scripts/sip-test.sh TestLive_SIP             # 按前缀筛选
#   scripts/sip-test.sh TestLive_Transparent     # 连接透明性专项
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS_CONTAINER="${FS_CONTAINER:-freeswitch}"
BARESIP_IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
RUN_PATTERN="${1:-TestLive_}"
SOFTPHONES="${SOFTPHONES:-1000:5080:auto:16:60 1001:5081:manual:8:60 1002:5082:auto:1:60 1003:5083:early:8:60}"

WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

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

# ── 1. 确保 FreeSWITCH 在跑 ───────────────────────────────────────────────
if [ "$(docker inspect -f '{{.State.Running}}' "$FS_CONTAINER" 2>/dev/null || echo false)" != "true" ]; then
  echo "==> 启动 FreeSWITCH"
  docker start "$FS_CONTAINER" >/dev/null
fi
for _ in $(seq 1 40); do
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x status' 2>/dev/null | head -1 | grep -q UP && break
  sleep 1
done
FS_IP="$(docker exec "$FS_CONTAINER" hostname -i | awk '{print $1}')"
echo "==> FreeSWITCH 就绪，IP=${FS_IP}"

# ── 2. 让 FreeSWITCH 对外宣告软电话可达的地址 ─────────────────────────────
# 默认来自 STUN 的公网 IP，同命名空间的软电话会把 200 OK/RTP 发到公网。
CUR_EXT="$(docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "sofia status profile internal" 2>/dev/null' | awk '/Ext-SIP-IP/{print $2}')"
if [ "$CUR_EXT" != "$FS_IP" ]; then
  echo "==> 修正 internal profile 对外地址：${CUR_EXT:-?} → ${FS_IP}"
  docker exec -u 0 "$FS_CONTAINER" sh -c "
    cp -a /usr/local/freeswitch/conf/sip_profiles/internal.xml /usr/local/freeswitch/conf/sip_profiles/internal.xml.bak 2>/dev/null || true
    sed -i -E 's|<param name=\"ext-sip-ip\" value=\"[^\"]*\"/>|<param name=\"ext-sip-ip\" value=\"${FS_IP}\"/>|' /usr/local/freeswitch/conf/sip_profiles/internal.xml
    sed -i -E 's|<param name=\"ext-rtp-ip\" value=\"[^\"]*\"/>|<param name=\"ext-rtp-ip\" value=\"${FS_IP}\"/>|' /usr/local/freeswitch/conf/sip_profiles/internal.xml
  "
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x reloadxml' >/dev/null 2>&1
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "sofia profile internal restart"' >/dev/null 2>&1
  sleep 2
fi

# ── 3. 清理上一次可能残留的软电话容器（它们占着共享命名空间的 SIP 端口）──
for c in $(docker ps -aq --filter "name=aether-softphone-lab" 2>/dev/null); do
  docker rm -f "$c" >/dev/null 2>&1 || true
done

# ── 4. 编译测试二进制 ─────────────────────────────────────────────────────
echo "==> 交叉编译测试二进制 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go test -c -o "$WORK/esl.test" ./esl/

# ── 5. 起软电话实验室，并在其中运行测试 ───────────────────────────────────
echo "==> 启动软电话实验室并运行 $RUN_PATTERN"
docker run --rm --name aether-softphone-lab --network "container:$FS_CONTAINER" \
  -e SOFTPHONES="$SOFTPHONES" \
  -e SIP_SERVER="${FS_IP}:5060" \
  -e AETHER_SIP=1 \
  -e AETHER_SIP_AUTO_URI="sofia/internal/sip:1000@${FS_IP}:5080" \
  -e AETHER_SIP_MANUAL_URI="sofia/internal/sip:1001@${FS_IP}:5081" \
  -e AETHER_SIP_BUSY_URI="sofia/internal/sip:1002@${FS_IP}:5082" \
  -e AETHER_SIP_EARLY_URI="sofia/internal/sip:1003@${FS_IP}:5083" \
  -e AETHER_MIN_EVENTS="${AETHER_MIN_EVENTS:-}" \
  -e AETHER_CPS="${AETHER_CPS:-}" \
  -e AETHER_CPS_DURATION="${AETHER_CPS_DURATION:-}" \
  -e AETHER_POOL_CONNS="${AETHER_POOL_CONNS:-}" \
  -e AETHER_POOL_MAXCALLS="${AETHER_POOL_MAXCALLS:-}" \
  -e AETHER_EVENT_CONNS="${AETHER_EVENT_CONNS:-}" \
  -e FS_ADDR=127.0.0.1:8021 \
  -e FS_PASSWORD="${FS_PASSWORD:-ClueCon}" \
  -v "$WORK":/work \
  --entrypoint /opt/aether/lab.sh \
  "$BARESIP_IMAGE" \
  /work/esl.test -test.run "$RUN_PATTERN" -test.v -test.timeout "${TEST_TIMEOUT:-300s}"
