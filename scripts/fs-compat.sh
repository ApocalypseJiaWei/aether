#!/usr/bin/env bash
# 新 FreeSWITCH 构建的适配体检：一次跑完"版本探测 → 协议自检 → 呼入真机"。
#
# 用法：
#   FS_CONTAINER=fs-1.12 scripts/fs-compat.sh
#   FS_CONTAINER=fs-1.12 SKIP_INBOUND=1 scripts/fs-compat.sh   # 只跑协议自检
#
# 报告会打印每个环节的结论，任何一步失败都以非 0 退出，便于放进发布门禁。
set -uo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FS="${FS_CONTAINER:-freeswitch}"
SKIP_INBOUND="${SKIP_INBOUND:-0}"
REPORT="$(mktemp)"
FAIL=0

say()  { printf '%s\n' "$*" | tee -a "$REPORT"; }
ok()   { printf '  ✅ %s\n' "$*" | tee -a "$REPORT"; }
bad()  { printf '  ❌ %s\n' "$*" | tee -a "$REPORT"; FAIL=1; }
head1() { printf '\n== %s\n' "$*" | tee -a "$REPORT"; }

cd "$REPO_ROOT"

head1 "0. 环境"
if [ "$(docker inspect -f '{{.State.Running}}' "$FS" 2>/dev/null || echo false)" != "true" ]; then
  bad "容器 $FS 未运行"; echo; sed -n '1,200p' "$REPORT"; exit 1
fi
VER="$(docker exec "$FS" sh -c 'fs_cli -x "version"' 2>/dev/null | head -1)"
if [ -n "$VER" ]; then ok "FreeSWITCH 版本：$VER"; else bad "取不到版本（fs_cli 不可用？）"; fi
SHORT="$(printf '%s' "$VER" | sed -n 's/.*Version \([0-9][0-9.]*\).*/\1/p')"
[ -n "$SHORT" ] && say "  短版本：${SHORT}（写进 README 适配表用这个）"

head1 "1. ESL 协议自检（9 项）"
if FS_CONTAINER="$FS" timeout 600 ./scripts/sip-test.sh 'TestFSCompatibility' >>"$REPORT" 2>&1; then
  ok "协议自检通过"
else
  bad "协议自检失败（详见下方日志）"
fi

if [ "$SKIP_INBOUND" != "1" ]; then
  head1 "2. 呼入真机（8 项断言）"
  if FS_CONTAINER="$FS" timeout 600 ./scripts/inbound-live.sh >>"$REPORT" 2>&1; then
    ok "呼入链路通过（connect / async full / 事件 / DTMF / 挂断尾事件）"
  else
    bad "呼入链路失败"
  fi
fi

head1 "结论"
if [ "$FAIL" -eq 0 ]; then
  say "✅ 该构建可用于 aether（协议与呼入链路均已验证）"
  say "   下一步：把 \"$SHORT\" 加进 README 版本适配表，并写明验证范围"
else
  say "❌ 该构建存在不兼容项，请附完整日志排查"
  say "   常见差异点：connect 首帧字段、事件头位置（text/event-plain 正文）、"
  say "   async/full 标志是否生效、hangup 尾事件是否可达"
fi
[ "$FAIL" -ne 0 ] && { echo; echo "---- 完整日志 ----"; sed -n '1,400p' "$REPORT"; }
rm -f "$REPORT"
exit "$FAIL"
