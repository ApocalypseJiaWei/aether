#!/bin/bash
# 软电话实验室：在一个容器里起 N 个 baresip 实例，然后执行传入的命令。
#
# 容器与 FreeSWITCH 共享网络命名空间，因此：
#   - ESL: 127.0.0.1:8021
#   - SIP/RTP: 127.0.0.1 / 容器自身 IP
#
# 每个实例通过命名管道（FIFO）接收控制台命令，测试可以直接写：
#   /accept   /hangup   /dial <uri>   /callstat   /listcalls
# FIFO 路径约定：/run/baresip-<ext>.in
#
# 实例规格由 SOFTPHONES 指定，格式（空格分隔）：
#   <ext>:<port>:<answermode>:<maxcalls>[:<regint>]
#     answermode: auto | manual | early
#     maxcalls:   call_max_calls（1 = 占线即拒接，用于测 USER_BUSY）
#     regint:     注册周期，缺省 60（注册为分机，支持 user/<ext> 直呼）
#
# 用法：
#   SOFTPHONES="1000:5080:auto:8 1001:5081:manual:8" \
#     docker run --rm --network container:freeswitch ... /opt/aether/lab.sh /work/esl.test
set -uo pipefail

SIP_SERVER="${SIP_SERVER:-127.0.0.1:5060}"
SIP_PASS="${SIP_PASS:-1234}"
SOFTPHONES="${SOFTPHONES:-1000:5080:auto:8}"

mkdir -p /run /var/log

start_one() {
  local spec="$1"
  local ext port mode maxcalls regint
  ext="${spec%%:*}"
  spec="${spec#*:}"
  port="${spec%%:*}"
  spec="${spec#*:}"
  mode="${spec%%:*}"
  spec="${spec#*:}"
  maxcalls="${spec%%:*}"
  regint="${spec#*:}"
  [ "$regint" = "$maxcalls" ] && regint=60
  [ -z "$maxcalls" ] && maxcalls=8

  local cfg="/root/.baresip-${ext}"
  local fifo="/run/baresip-${ext}.in"
  mkdir -p "$cfg"
  rm -f "$fifo"
  mkfifo "$fifo"

  cat > "$cfg/config" <<EOF
sip_listen           0.0.0.0:${port}
call_max_calls       ${maxcalls}
audio_player         auloop
audio_source         auloop
audio_alert          auloop
ausrc_srate          8000
auplay_srate         8000
ausrc_channels       1
auplay_channels      1

module_path          /usr/lib/baresip/modules
# g711: PCMU/PCMA；account: 解析 accounts；menu: 控制台命令（/accept 等）；
# auloop: 无硬件音频；stdio: 从 FIFO 读命令
module               g711.so
module               account.so
module               menu.so
module               auloop.so
module               stdio.so
EOF

  printf '%s\n' "<sip:${ext}@${SIP_SERVER}>;auth_user=${ext};auth_pass=${SIP_PASS};regint=${regint};answermode=${mode};answerdelay=0" \
    > "$cfg/accounts"

  ( cd "$cfg" && exec 3<>"$fifo" && exec baresip -f "$cfg" <&3 >>"/var/log/baresip-${ext}.log" 2>&1 ) &
  echo "softphone ${ext}: port=${port} mode=${mode} maxcalls=${maxcalls} regint=${regint} ctl=${fifo}"
}

for spec in $SOFTPHONES; do
  start_one "$spec"
done

# 等所有实例就绪（日志出现 "baresip is ready"）；就绪不全会让测试挂住，必须显式失败
total=0
for spec in $SOFTPHONES; do total=$((total + 1)); done
ready=0
for _ in $(seq 1 60); do
  ready=0
  for spec in $SOFTPHONES; do
    ext="${spec%%:*}"
    grep -q "baresip is ready" "/var/log/baresip-${ext}.log" 2>/dev/null && ready=$((ready + 1))
  done
  [ "$ready" -eq "$total" ] && break
  sleep 1
done
echo "softphones ready: ${ready}/${total}"
if [ "$ready" -ne "$total" ]; then
  for spec in $SOFTPHONES; do
    ext="${spec%%:*}"
    grep -q "baresip is ready" "/var/log/baresip-${ext}.log" 2>/dev/null && continue
    echo "!! 软电话 ${ext} 未就绪，日志尾部："
    tail -20 "/var/log/baresip-${ext}.log" 2>/dev/null
  done
  exit 1
fi

if [ $# -gt 0 ]; then
  "$@"
  exit $?
fi

wait
