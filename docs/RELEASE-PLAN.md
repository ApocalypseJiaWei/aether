# 版本排期与上线时间节点

本文是 Aether 的发布计划：每个版本做什么、什么时候发、发之前必须过哪些门禁。
时间以**工作日**估算，含缓冲；日期基于 2026-12-02 起算。

## 一、发布节奏

| 类型 | 频率 | 说明 |
|---|---|---|
| **Patch**（x.y.**Z**） | 按需，目标每月 1 次 | 只修 bug、补文档，不改公开 API |
| **Minor**（x.**Y**.0） | 每 8~10 周 | 新能力（Cluster、Inbound），向后兼容 |
| **Major**（**X**.0.0） | 暂无计划 | 破坏性变更 |

规则：

- 任何改公开 API 的版本必须是 Minor。
- Patch 版本必须能在 24 小时内用「打补丁 + 重发 tag」完成，不带新功能。
- 冻结后只接受「阻塞上线」的修复，其余进下一个版本。

## 二、发布门禁（每次发布都要过）

| # | 门禁 | 命令 / 证据 |
|---|---|---|
| 1 | 编译与静态检查 | `go build ./... && go vet ./...` |
| 2 | 全量单测（含竞态） | `go test ./... -race` |
| 3 | 覆盖率不低于上一版 | `go tool cover -func` |
| 4 | **文档一致性** | `scripts/docs-check.sh`（链接/API/脚本/版本/私有信息） |
| 5 | 真机功能 | `scripts/inbound-live.sh`、`scripts/sip-test.sh` |
| 6 | 并发与背压 | `scripts/inbound-load.sh`（含 `MAX_SESSIONS` 场景） |
| 7 | 长稳 | `scripts/inbound-soak.sh`（发布前至少 30 分钟） |
| 8 | 版本适配表更新 | `README.md` 只列已实测组合 |
| 9 | 发布说明 | `docs/release-notes-vX.Y.Z.md` + `CHANGELOG.md` |

> 门禁 4 是 v1.3.1 之后新增的：文档曾出现"文档里存在、代码里没有"的 API
> （`AllowedCIDRs`、`ReadDigits`）和过期状态（"待合并"），对读者构成幻读。

## 三、版本路线与时间节点

| 版本 | 状态 | 冻结 | 目标发布 | 主要内容 | 依赖 |
|---|---|---|---|---|---|
| **v1.0.0** | ✅ 已发布 | 2026-12-01 | **2026-12-01** | 连接透明池、心跳/看门狗、双平面、软电话测试实验室 | — |
| **v1.0.1** | ✅ 已发布 | 2026-12-02 | **2026-12-02** | 修 `PoolStats.EventConns/ReadyEventConns` 未赋值（issue #2）+ 回归测试 | v1.0.0 |
| **v1.1.0** | ✅ 已发布 | 2026-12-03 | **2026-12-03** | `esl.Cluster`：多节点路由策略、节点故障转移、集群健康与容量（[设计文档](design/cluster-v1.1.md)） | v1.0.1 |
| ~~v1.1.1~~ | ⏭️ 取消（合入 v1.2.0） | — | — | Cluster 补丁窗口；实际直接进入 v1.2.0，未单独发布 | v1.1.0 |
| **v1.2.0** | ✅ 已发布 | 2026-12-03 | **2026-12-03** | `inbound`：库自带呼入服务端（业务只写 handler），比排期提前约 3 个月 | v1.1.0 |
| **v1.2.1** | ✅ 已发布 | 2026-12-03 | **2026-12-03** | inbound 加固：100/200 并发、30 分钟长稳、覆盖率 ≥90%、错误信息上下文（[设计](design/inbound-v1.2.1.md)） | v1.2.0 |
| **v1.3.0** | ✅ 已发布 | 2026-12-03 | **2026-12-03** | TLS 监听（配合 stunnel 网关边界）+ `Server.Metrics()`（[设计](design/inbound-v1.3.0.md)） | v1.2.1 |
| **v1.3.1** | ✅ 已发布 | 2026-12-04 | **2026-12-04** | 事件两级队列：高负载下不丢 DTMF/挂断（[发布说明](release-notes-v1.3.1.md)） | v1.3.0 |
| **v1.3.2** | ✅ 已发布 | 2026-12-04 | **2026-12-04** | 滚动升级支持（`Drain`/`NodesInfo`/`WithMinFSVersion`）+ 新构建体检脚本 + esl 薄封装线级断言（[发布说明](release-notes-v1.3.2.md)） | v1.3.1 |
| **v1.4.0** | ✅ 已发布 | 2026-12-04 | **2026-12-04** | 集群级事件流 + 在途通话记账 + 节点权重 + `WaitDrained`（[设计](design/cluster-v1.4.md)） | v1.3.3 |

### v1.1.0 里程碑（5 周）

| 阶段 | 时间 | 产出 |
|---|---|---|
| 设计定稿 | ✅ 已完成（12-02） | [docs/design/cluster-v1.1.md](design/cluster-v1.1.md)：API、四种策略语义、故障转移状态机、`ErrCallUncertain`、测试计划 |
| 实现 | 12-15 ~ 12-26 | `cluster.go` + 单测；节点健康聚合、按策略选路 |
| 真机验证 | 12-29 ~ 01-02 | 双 FreeSWITCH 容器：选路、宕机切换、集群统计 |
| 冻结与回归 | 01-05 ~ 01-07 | 全量单测 + 真机 24 例 + 1.5× 压测 + CHANGELOG |
| **发布** | **01-08** | tag `v1.1.0` + Release Notes |

### v1.2.0 里程碑（8 周，含协议缓冲）

| 阶段 | 时间 | 产出 | 风险 |
|---|---|---|---|
| **P0 协议抓包** | 01-11 ~ 01-15 | 字节级 dump 夹具 + `channel-data` 头块/命令/回复/事件 codec | **最高**：协议与文档不一致（已实测到连接后无数据） |
| P1 Server/Session | 01-18 ~ 01-29 | 监听、会话生命周期、限流、超时、优雅关停 | 中 |
| P2 Call 控制 | 02-01 ~ 02-05 | `inbound.Call` + `internal` 共享层抽取（`esl` 公开 API 不变） | 低 |
| P3 真机验证 | 02-08 ~ 02-19 | baresip 呼入 → 接起 → 按键 → 桥接 → 挂断；异常路径 | 中 |
| 冻结与回归 | 02-22 ~ 03-04 | 全量回归 + 文档 + CHANGELOG | — |
| **发布** | **03-05** | tag `v1.2.0` + Release Notes | — |

> 若 P0 在 01-15 前无法把协议钉死，**整体顺延 2 周**并把 v1.2.0 拆成
> v1.2.0（Server + 应答/挂断）与 v1.2.1（按键/桥接）。

## 四、每个版本的门禁（缺一不发）

| # | 门禁 | 命令 / 做法 | 适用 |
|---|---|---|---|
| 1 | 单测 + race | `go test ./... -race -count=1` | 全部 |
| 2 | 静态检查 | `gofmt -l .`、`go vet ./...` | 全部 |
| 3 | 真机功能 | `./scripts/sip-test.sh`（当前 24 例） | 全部 |
| 4 | 兼容性自检 | `go test ./esl -run TestFSCompatibility -v`（9/9） | 全部 |
| 5 | 压测 | `AETHER_MIN_EVENTS=1 AETHER_CPS=<目标×1.5>` 零失败 | Minor |
| 6 | 长稳 | 2 小时 30% 压力，goroutine/RSS 无单调上涨 | Minor |
| 7 | 文档四件套 | README（含版本适配表）、CHANGELOG、ROADMAP/RELEASE-PLAN、Release Notes | 全部 |
| 8 | 版本适配表更新 | README 的「版本与 FreeSWITCH 适配表」新增该版本行 | 全部 |
| 9 | tag 与推送 | annotated tag + push main/tag | 全部 |
| 10 | 回滚预案 | 明确"退到哪个版本、怎么退" | Minor |

## 五、发布流程（8 步）

1. **冻结**：停止合入，只留阻塞修复。
2. **建分支**：`git switch -c release/vX.Y.Z`（从 `main`）。
3. **改版本相关文档**：CHANGELOG 新条目、README 适配表、RELEASE-PLAN 状态列。
4. **跑门禁**：第 3 节 1~6 全过。
5. **打 tag**：`git tag -a vX.Y.Z -m "<版本> — <一句话>；验证：<证据>"`。
6. **推送**：`git push origin main --follow-tags`。
7. **发 Release Notes**：把 CHANGELOG 对应段落贴到 GitHub Release。
8. **回收**：release 分支上的修复回灌 `main`。

## 六、风险与缓冲

| 风险 | 影响版本 | 缓冲策略 |
|---|---|---|
| Inbound 协议与文档不一致 | v1.2.0 | P0 单独占 1 周；未钉死则顺延 2 周并拆分版本 |
| Cluster 故障转移出现双呼 | v1.1.0 | 安全边界写死：`originate` 已返回 UUID 后禁止换节点重试；单测覆盖 |
| 真实 FreeSWITCH 版本差异 | 全部 | 每次发布跑 `TestFSCompatibility`；版本适配表只标"已实测" |
| 上游 issue 积压 | Patch | 每月一次 Patch 窗口，只收"有复现步骤"的 issue |

## 七、当前状态（2026-12-02）

- v1.0.0 已公开发布（`github.com/ApocalypseJiaWei/aether`），tag 与 main 同步。
- v1.0.1 已修复 issue #2 并补回归测试，待本文件提交后打 tag。
- v1.1.0 实现完成，分支 `feat/v1.1-cluster` 待复核合并（比排期提前约 5 周）。
- v1.2.0 已发布（`inbound` 包）；发布说明见 [release-notes-v1.2.0.md](release-notes-v1.2.0.md)。
- v1.2.1 设计已定稿：[docs/design/inbound-v1.2.1.md](design/inbound-v1.2.1.md)
  —— 明确 TLS 属 minor（v1.3.0），patch 位只放无 API 变更的加固。
