#!/usr/bin/env bash
# 文档一致性检查：防止文档与代码/仓库事实漂移（"幻读"）。
#
# 检查项：
#   1. 相对链接是否都存在
#   2. go 代码块里出现的标识符是否都在真实 API 中
#   3. 文档引用的 scripts/*.sh 是否存在
#   4. 提到的 vX.Y.Z 是否都是真实 tag（规划版本可加 allowlist 注释）
#   5. 是否混入了本机私有信息（家目录、DSH 记忆、临时路径、令牌）
#
# 用法：scripts/docs-check.sh
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

run_go() { if command -v go >/dev/null 2>&1; then go "$@"; else mise exec -- go "$@"; fi; }

echo "==> 导出真实 API"
run_go doc -all ./esl > /tmp/docs-check-api.txt 2>/dev/null || true
run_go doc -all ./inbound >> /tmp/docs-check-api.txt 2>/dev/null || true
run_go doc -all ./transport >> /tmp/docs-check-api.txt 2>/dev/null || true

echo "==> 运行检查"
REPO_ROOT="$REPO_ROOT" python3 - <<'PY'
import os, re, pathlib, subprocess, sys

root = pathlib.Path(os.environ["REPO_ROOT"])
docs = [root / "README.md"] + sorted((root / "docs").rglob("*.md"))
api = pathlib.Path("/tmp/docs-check-api.txt").read_text(errors="ignore")
tags = set(subprocess.run(["git", "tag", "-l", "v*"], cwd=root,
                          capture_output=True, text=True).stdout.split())
problems = []

# 规划版本：CHANGELOG 的 [Unreleased]/Planned 与 RELEASE-PLAN 允许出现未发布版本
PLANNED = {"1.1.1", "1.3.2", "1.4.0", "2.0.0"}

# 1. 相对链接
for f in docs:
    for m in re.finditer(r'\]\(([^)#\s]+)(?:#[^)]*)?\)', f.read_text()):
        target = m.group(1)
        if target.startswith(("http", "mailto", "#")):
            continue
        if not (f.parent / target).resolve().exists():
            problems.append(f"[链接] {f.relative_to(root)} -> {target}")

# 设计稿豁免：文件里出现 <!-- docs-check: proposed-api --> 时，
# 视为"待实现的设计"，跳过 API 与版本检查（链接/脚本/私有信息仍然检查）。
def is_proposal(path):
    return "docs-check: proposed-api" in path.read_text(errors="ignore")

# 2. 文档 go 代码块里的标识符
NOISE = {"Background", "Cancel", "Context", "Minute", "Second", "Hour", "Fatal",
         "WARN", "Escape", "Printf", "Sprintf", "String", "Error", "OK", "JSON"}
for f in docs:
    if is_proposal(f):
        continue
    for m in re.finditer(r'```go\n(.*?)```', f.read_text(), re.S):
        for ident in re.findall(r'\b([A-Z][A-Za-z0-9]{2,})\b', m.group(1)):
            if ident in NOISE or ident in api:
                continue
            problems.append(f"[API] {f.relative_to(root)}: {ident} 不在真实 API 中")

# 3. 脚本引用
for f in docs:
    for m in re.finditer(r'scripts/([A-Za-z0-9\-]+\.sh)', f.read_text()):
        if not (root / "scripts" / m.group(1)).exists():
            problems.append(f"[脚本] {f.relative_to(root)} -> scripts/{m.group(1)} 不存在")

# 4. 版本号
for f in docs:
    if is_proposal(f):
        continue
    for v in set(re.findall(r'\bv(\d+\.\d+\.\d+)\b', f.read_text())):
        if f"v{v}" in tags or v in PLANNED:
            continue
        problems.append(f"[版本] {f.relative_to(root)}: v{v} 不是真实 tag")

# 5. 本机私有信息
LEAK = re.compile(r'/Users/[A-Za-z]+|/private/tmp|~/\.dsh|DSH-\d+|github_pat_|baresip-lab|jarvis-gin|Jarvis-gin', re.I)
for f in list(docs) + sorted((root / "reports").glob("*.md")):
    for i, line in enumerate(f.read_text().splitlines(), 1):
        if LEAK.search(line):
            problems.append(f"[私有] {f.relative_to(root)}:{i}: {line.strip()[:70]}")

if problems:
    print(f"发现 {len(problems)} 个问题：")
    for p in problems:
        print("  -", p)
    sys.exit(1)
print("✅ 文档一致：链接/API/脚本/版本/私有信息 全部通过")
PY
