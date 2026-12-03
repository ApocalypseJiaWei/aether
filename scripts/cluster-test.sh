#!/usr/bin/env bash
#
# 双节点 Cluster 真机测试：两个 FreeSWITCH + 四部软电话 + 一个测试进程
#
#   aether-cluster 网络
#   ├── fs-cluster-a (ESL 8021)  ← 软电话 1000/1001（共享其网络命名空间）
#   ├── fs-cluster-b (ESL 8021)  ← 软电话 1002/1003
#   └── cluster-runner           跑 esl.test -run TestClusterLive_
#
# 用法：
#   scripts/cluster-test.sh                 # 全部真机用例
#   scripts/cluster-test.sh TestClusterLive_Uncertain   # 单个用例
#   KEEP=1 scripts/cluster-test.sh          # 失败后保留容器排查
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS_IMAGE="${FS_IMAGE:-freeswitch-custom:v1.11.1}"
BARESIP_IMAGE="${BARESIP_IMAGE:-aether-baresip:1}"
NET="${NET:-aether-cluster}"
RUN_PATTERN="${1:-TestClusterLive_}"
FS_PASSWORD="${FS_PASSWORD:-ClueCon}"
TEST_TIMEOUT="${TEST_TIMEOUT:-300s}"
KEEP="${KEEP:-0}"

A_NAME="fs-cluster-a"
B_NAME="fs-cluster-b"
A_SOFT="aether-cluster-soft-a"
B_SOFT="aether-cluster-soft-b"

WORK="$(mktemp -d)"
cleanup() {
  local code=$?
  if [ "$KEEP" != "1" ] || [ $code -eq 0 ]; then
    for c in "$A_SOFT" "$B_SOFT" "$A_NAME" "$B_NAME"; do
      docker rm -f "$c" >/dev/null 2>&1 || true
    done
    docker network rm "$NET" >/dev/null 2>&1 || true
  else
    echo "!! KEEP=1，保留容器: $A_NAME $B_NAME $A_SOFT $B_SOFT"
  fi
  rm -rf "$WORK"
  exit $code
}
trap cleanup EXIT

run_go() {
  if command -v go >/dev/null 2>&1; then go "$@"; else mise exec -- go "$@"; fi
}

wait_fs() {
  local name="$1"
  for _ in $(seq 1 60); do
    if docker exec "$name" sh -c 'fs_cli -x status' 2>/dev/null | head -1 | grep -q UP; then
      return 0
    fi
    sleep 1
  done
  echo "!! $name 未在 60s 内就绪" >&2
  docker logs --tail 20 "$name" >&2 || true
  return 1
}

start_fs() {
  local name="$1" acl="$2"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" --network "$NET" \
    -e ACL_DOMAINS="$acl" \
    "$FS_IMAGE" >/dev/null
  wait_fs "$name"
}

# ── 1. 网络 ───────────────────────────────────────────────────────────────
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
SUBNET="$(docker network inspect -f '{{range .IPAM.Config}}{{.Subnet}}{{end}}' "$NET")"
# ESL ACL 必须放行：集群网络网段、本机、以及容器常用的私有网段
ACL="${SUBNET},127.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.0.0.0/8"
echo "==> 网络 $NET (${SUBNET})，ACL=${ACL}"

# ── 2. 两个 FreeSWITCH ────────────────────────────────────────────────────
echo "==> 启动 $A_NAME"
start_fs "$A_NAME" "$ACL"
echo "==> 启动 $B_NAME"
start_fs "$B_NAME" "$ACL"

A_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$A_NAME")"
B_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$B_NAME")"
echo "==> fs-a=${A_IP}  fs-b=${B_IP}"

# 让每台交换机对外宣告自己容器内可达的地址（默认取自 STUN 公网 IP，
# 同命名空间的软电话会把 200 OK/RTP 发到公网导致没有音频）
patch_sip_ip() {
  local name="$1" ip="$2"
  docker exec -u 0 "$name" sh -c "
    f=/usr/local/freeswitch/conf/sip_profiles/internal.xml
    [ -f \$f.bak ] || cp -a \$f \$f.bak
    sed -i -E 's|<param name=\"ext-sip-ip\" value=\"[^\"]*\"/>|<param name=\"ext-sip-ip\" value=\"${ip}\"/>|' \$f
    sed -i -E 's|<param name=\"ext-rtp-ip\" value=\"[^\"]*\"/>|<param name=\"ext-rtp-ip\" value=\"${ip}\"/>|' \$f
  "
  docker exec "$name" sh -c 'fs_cli -x reloadxml' >/dev/null 2>&1 || true
  docker exec "$name" sh -c 'fs_cli -x "sofia profile internal restart"' >/dev/null 2>&1 || true
  sleep 2
}
patch_sip_ip "$A_NAME" "$A_IP"
patch_sip_ip "$B_NAME" "$B_IP"

# ── 3. 软电话（各自与所属交换机共享网络命名空间）──────────────────────────
start_softphones() {
  local name="$1" fs="$2" ip="$3" specs="$4"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" --network "container:$fs" \
    -e SOFTPHONES="$specs" \
    -e SIP_SERVER="${ip}:5060" \
    --entrypoint /opt/aether/lab.sh \
    "$BARESIP_IMAGE" sleep 900 >/dev/null
  for _ in $(seq 1 40); do
    local ready
    ready="$(docker exec "$name" sh -c 'grep -l "baresip is ready" /var/log/baresip-*.log 2>/dev/null | wc -l' 2>/dev/null | tr -d ' ')"
    [ "${ready:-0}" -ge 2 ] && { echo "==> $name 软电话就绪 ($ready)"; return 0; }
    sleep 1
  done
  echo "!! $name 软电话未就绪" >&2
  docker logs --tail 20 "$name" >&2 || true
  return 1
}
echo "==> 启动 A 侧软电话 1000/1001"
start_softphones "$A_SOFT" "$A_NAME" "$A_IP" "1000:5080:auto:8:60 1001:5081:auto:8:60"
echo "==> 启动 B 侧软电话 1002/1003"
start_softphones "$B_SOFT" "$B_NAME" "$B_IP" "1002:5082:auto:8:60 1003:5083:auto:8:60"

# ── 4. 编译并运行 ─────────────────────────────────────────────────────────
echo "==> 交叉编译测试二进制 (linux/arm64)"
cd "$REPO_ROOT"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 run_go test -c -o "$WORK/esl.test" ./esl/
chmod +x "$WORK/esl.test"

echo "==> 运行 $RUN_PATTERN"
docker run --rm --name cluster-runner --network "$NET" \
  -e CLUSTER_FS_A="${A_NAME}:8021" \
  -e CLUSTER_FS_B="${B_NAME}:8021" \
  -e CLUSTER_EXT_A=1000 \
  -e CLUSTER_EXT_B=1002 \
  -e FS_PASSWORD="$FS_PASSWORD" \
  -v "$WORK":/work:ro \
  --entrypoint /work/esl.test \
  "$BARESIP_IMAGE" \
  -test.run "$RUN_PATTERN" -test.v -test.timeout "$TEST_TIMEOUT"
