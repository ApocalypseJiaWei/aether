#!/usr/bin/env bash
#
# 闭环测试：aether（ESL）↔ FreeSWITCH ↔ baresip（真实 SIP 软电话）
#
# 拓扑（三者共用一个网络命名空间，SIP/RTP/ESL 全走 127.0.0.1 或容器自身 IP）：
#
#   aether 测试进程 ──ESL:8021──> FreeSWITCH ──SIP/RTP──> baresip(1000/1001/1002)
#                                        ▲
#                                        └── 180/200/BYE 事件回到 aether
#
# baresip 起三个实例，模拟三种真实软电话行为：
#   1000:5080 auto   自动接听
#   1001:5081 manual 不接听（主叫超时）
#   1002:5082 early  只回 180 振铃
#
# 用法：
#   scripts/sip-test.sh                       # 全部 SIP 用例
#   scripts/sip-test.sh TestLive_SIPAnswer    # 单个用例
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS_CONTAINER="${FS_CONTAINER:-freeswitch}"
FS_IMAGE="${FS_IMAGE:-freeswitch-custom:v1.11.1}"
BARESIP_IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
RUN_PATTERN="${1:-TestLive_SIP}"

WORK="$(mktemp -d)"
STARTED=()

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

cleanup() {
  for c in "${STARTED[@]:-}"; do
    [ -n "$c" ] && docker rm -f "$c" >/dev/null 2>&1 || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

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

# ── 2. 让 FreeSWITCH 对外宣告一个软电话可达的地址 ─────────────────────────
# 默认 ext-sip-ip / ext-rtp-ip 来自 STUN（公网 IP），同命名空间的软电话
# 会往公网回包，导致 200 OK/RTP 全部丢失。这里改成容器自身 IP。
CUR_EXT="$(docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "sofia status profile internal" 2>/dev/null' | awk '/Ext-SIP-IP/{print $2}')"
if [ "$CUR_EXT" != "$FS_IP" ]; then
  echo "==> 修正 internal profile 对外地址：${CUR_EXT:-?} → ${FS_IP}（备份 internal.xml.bak）"
  docker exec -u 0 "$FS_CONTAINER" sh -c "
    cp -a /usr/local/freeswitch/conf/sip_profiles/internal.xml /usr/local/freeswitch/conf/sip_profiles/internal.xml.bak 2>/dev/null || true
    sed -i -E 's|<param name=\"ext-sip-ip\" value=\"[^\"]*\"/>|<param name=\"ext-sip-ip\" value=\"${FS_IP}\"/>|' /usr/local/freeswitch/conf/sip_profiles/internal.xml
    sed -i -E 's|<param name=\"ext-rtp-ip\" value=\"[^\"]*\"/>|<param name=\"ext-rtp-ip\" value=\"${FS_IP}\"/>|' /usr/local/freeswitch/conf/sip_profiles/internal.xml
  "
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x reloadxml' >/dev/null 2>&1
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "sofia profile internal restart"' >/dev/null 2>&1
  sleep 2
fi

# ── 3. 起三个 baresip 软电话 ──────────────────────────────────────────────
start_softphone() {
  local name="$1" user="$2" port="$3" mode="$4" ctrl="$5" regint="${6:-0}"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" --network "container:$FS_CONTAINER" \
    -e SIP_USER="$user" -e SIP_PORT="$port" -e ANSWERMODE="$mode" \
    -e SIP_SERVER="${FS_IP}:5060" -e CTRL_PORT="$ctrl" -e REGINT="$regint" \
    "$BARESIP_IMAGE" >/dev/null
  STARTED+=("$name")
  echo "==> 软电话 ${name}: ${user}@${FS_IP}:${port} answermode=${mode}"
}

# auto 实例向交换机注册（真实软电话行为），其余实例不注册、按 URI 直拨
start_softphone baresip-auto   1000 5080 auto   4444 60
start_softphone baresip-manual 1001 5081 manual 4445 0
start_softphone baresip-early  1002 5082 early  4446 0

# 等 baresip 就绪（日志出现 "baresip is ready"）
for c in "${STARTED[@]}"; do
  for _ in $(seq 1 30); do
    docker logs "$c" 2>&1 | grep -q "baresip is ready" && break
    sleep 1
  done
done
sleep 1

# 等 auto 实例注册成功（user/ 直呼依赖它）
echo "==> 等待 1000 注册到交换机"
for _ in $(seq 1 20); do
  docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "show registrations" 2>/dev/null' | grep -qE '^1000,|,1000,' && break
  sleep 1
done
docker exec "$FS_CONTAINER" sh -c 'fs_cli -x "show registrations" 2>/dev/null' | grep -qE '^1000,|,1000,' \
  && echo "==> 1000 已注册" || echo "!! 1000 未注册（注册相关用例会跳过或失败）"

# ── 4. 编译并运行 aether 测试 ─────────────────────────────────────────────
echo "==> 交叉编译测试二进制 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go test -c -o "$WORK/esl.test" ./esl/

echo "==> 运行 $RUN_PATTERN"
docker run --rm --network "container:$FS_CONTAINER" \
  -e AETHER_SIP=1 \
  -e FS_ADDR=127.0.0.1:8021 \
  -e AETHER_SIP_AUTO_URI="sofia/internal/sip:1000@${FS_IP}:5080" \
  -e AETHER_SIP_MANUAL_URI="sofia/internal/sip:1001@${FS_IP}:5081" \
  -e AETHER_SIP_EARLY_URI="sofia/internal/sip:1002@${FS_IP}:5082" \
  -v "$WORK":/work \
  --entrypoint /work/esl.test \
  "$FS_IMAGE" \
  -test.run "$RUN_PATTERN" -test.v -test.timeout "${TEST_TIMEOUT:-300s}"
