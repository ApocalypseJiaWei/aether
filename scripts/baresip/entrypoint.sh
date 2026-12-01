#!/bin/bash
# baresip 软电话侧入口：生成配置 → 起 baresip → 执行传入命令
#
# 环境变量：
#   SIP_USER    分机号（默认 1000）
#   SIP_PASS    认证密码（默认 1234）
#   SIP_SERVER  FreeSWITCH 的 SIP 地址（默认 127.0.0.1:5060）
#   SIP_PORT    本机 baresip 监听端口（默认 5080）
#   CTRL_PORT   ctrl_tcp 控制端口（默认 4444）
#   ANSWERMODE  接听行为：auto 自动接听 / manual 不接听 / early 只振铃
#               （分别对应真实软电话的「接听」「忽略」「响铃未接」）
#   REGINT      注册周期（秒）；0 = 不注册（测试里按 URI 直拨），>0 会向交换机注册
#
# 用法（与 FreeSWITCH 共享网络命名空间，SIP/RTP 全走 127.0.0.1）：
#   docker run --rm --network container:freeswitch aether-baresip:1
#   docker run --rm --network container:freeswitch aether-baresip:1 /work/esl.test -test.run TestLive_SIP
set -euo pipefail

SIP_USER="${SIP_USER:-1000}"
SIP_PASS="${SIP_PASS:-1234}"
SIP_SERVER="${SIP_SERVER:-127.0.0.1:5060}"
SIP_PORT="${SIP_PORT:-5080}"
CTRL_PORT="${CTRL_PORT:-4444}"
ANSWERMODE="${ANSWERMODE:-auto}"
REGINT="${REGINT:-0}"
CFG=/root/.baresip

mkdir -p "$CFG"

# ── baresip 主配置 ────────────────────────────────────────────────────────
# 无声卡环境：auloop 把音频环回，既当采集源也当播放器（baresip 官方测试模块），
# 这样容器里不装 ALSA/PulseAudio 也能建立真实双向媒体。
cat > "$CFG/config" <<EOF
sip_listen           0.0.0.0:${SIP_PORT}
call_max_calls       8
audio_player         auloop
audio_source         auloop
audio_alert          auloop
ausrc_srate          8000
auplay_srate         8000
ausrc_channels       1
auplay_channels      1

module_path          /usr/lib/baresip/modules
# g711: PCMU/PCMA 编解码；account: 解析 accounts 文件（必需）；ctrl_tcp: 控制接口；
# auloop: 无音频硬件时的采集与播放（不要同时加载 ausine：它会抢占音频源且只支持 48kHz）
module               g711.so
module               account.so
module               ctrl_tcp.so
module               auloop.so

ctrl_tcp_listen      127.0.0.1:${CTRL_PORT}
EOF

# ── 账号 ──────────────────────────────────────────────────────────────────
# regint=0：不注册，改为「按 URI 直拨」（sofia/internal/sip:<user>@<ip>:<port>）；
# regint>0：像真实软电话一样向交换机注册，可用 user/<分机号> 呼叫。
# 一台交换机上因此可以并存多个不同接听行为 / 不同注册状态的软电话实例。
cat > "$CFG/accounts" <<EOF
<sip:${SIP_USER}@${SIP_SERVER}>;auth_user=${SIP_USER};auth_pass=${SIP_PASS};regint=${REGINT};answermode=${ANSWERMODE};answerdelay=0
EOF

echo "baresip: user=${SIP_USER} server=${SIP_SERVER} listen=${SIP_PORT} ctrl=127.0.0.1:${CTRL_PORT} answermode=${ANSWERMODE} regint=${REGINT}"

# 后台起 baresip（无 TTY，stdin 关闭）
cd "$CFG"
baresip -f "$CFG" </dev/null >/var/log/baresip.log 2>&1 &
BPID=$!
trap 'kill $BPID 2>/dev/null || true' EXIT
echo "baresip pid=${BPID}"

# 等 ctrl_tcp 端口就绪（bash 的 /dev/tcp 探测）
for i in $(seq 1 30); do
  if (echo > /dev/tcp/127.0.0.1/"$CTRL_PORT") 2>/dev/null; then
    echo "ctrl_tcp ready after ${i}s"
    break
  fi
  sleep 1
done

if [ $# -gt 0 ]; then
  "$@"
  exit $?
fi

# 无参数时保持前台，便于手工观察（日志同时打到 stdout）
tail -f /var/log/baresip.log &
wait $BPID
