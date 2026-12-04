# Release Notes — v1.1.0（多节点 Cluster）

> 状态：**已发布**（tag `v1.1.0`，2026-12-03）。
> 设计文档：[docs/design/cluster-v1.1.md](design/cluster-v1.1.md)
> API 复核：[reports/cluster-api-review-v1.1.0.md](../reports/cluster-api-review-v1.1.0.md)

## 一句话

一个进程管多台 FreeSWITCH：业务只给号码，选路、中继、健康、故障切换全部由库负责；
**回应丢失时绝不重弹，宁可返回"结果未知"**。

## 新增能力

### 1. 四种选路策略

| 策略 | 行为 | 适用 |
|---|---|---|
| `RoundRobin`（默认） | 可用节点间轮询 | 最可预测，排障友好 |
| `LeastActive` | 按 `CallsActive / Capacity` 水位选最闲，平手退化为轮询 | 均衡负载 |
| `HashKey` | 同 key 固定节点（节点集合变化会重映射） | 租户/坐席状态本地化 |
| `Priority` | 按声明顺序主备，主恢复后自动回切 | 主备部署 |

### 2. 业务代码零路由

```go
c.Originate(ctx, esl.OriginateRequest{Destination: "13800138000", App: "park"})
```

路由解析顺序：**显式 `WithRoute` > `RouteRules` 最长前缀 > 不限制**。
匹配到的路由会把号码改写成 `sofia/gateway/<route>/<dn>`；已经带 `/` 或 `:` 的完整拨号串原样透传。

指定了路由但没有任何节点声明它 → `ErrRouteUnavailable`，**绝不落到没有该中继的节点**
（打错运营商比打不出去更糟）。

### 3. 不双呼保证

| 失败类型 | 判定 | 动作 |
|---|---|---|
| 写失败 / 连接断开 | 命令未到达对端 | 换节点（安全） |
| `-ERR` / `-USAGE` / 忙 / 无应答 | 明确的业务失败 | 不换节点，原样返回 |
| **超时 / 取消 / 回应丢失** | **结果未知** | **不重试**，返回 `ErrCallUncertain`，`UncertainCalls++` |
| 已拿到 UUID | 呼叫已建立 | 绑定该节点，永不切换 |

`UncertainCalls > 0` 应当告警——它意味着有一通电话的去向你还不确定，需要去 FreeSWITCH 核对。

### 4. 健康与观测

- 每节点一个 `Pool`，自愈/心跳/看门狗/双平面全部沿用；
- 连续 `UnhealthyAfter`（默认 2）次不健康后摘除，恢复后立即回归；
- 选路时同时检查 `Pool.Ready()`，**巡检间隔内也不会把呼叫派给刚掉线的节点**；
- `ClusterStats` 提供每节点 `PoolStats` + `Placements` + `Failovers` + `UncertainCalls` + `RouteMismatches`。

## 兼容性

- `esl` 现有公开 API **零变更**（导出符号 107 → 131，无删除、无签名修改）；
- v1.0.x 用户升级无感知；`Pool` 仍可单独使用；
- 无新增第三方依赖。

## 验证

| 项目 | 结果 |
|---|---|
| 单元测试 | 118 个函数，`-race` 全绿 |
| 覆盖率 | `policy.go` 100%、`failover.go` 100%、`cluster.go` 99.9% |
| 双节点真机 | 6 个用例全绿（`scripts/cluster-test.sh`） |
| 不双呼真机验证 | 假交换机收到 originate 后不回复 → `ErrCallUncertain`，健康节点通道数不变 |
| v1.0.x 回归 | 25 个单池真机用例全绿 |
| API 复核 | 见 [复核报告](../reports/cluster-api-review-v1.1.0.md) |

## 已知边界

- **`HashKey` 不做一致性哈希**：节点集合变化会重映射 key。需要稳定分片请等 v1.2。
- **`Zone` 不参与选路**：v1.1 仅用于日志/指标标注。
- **无节点权重**：`Priority` 顺序 + `LeastActive` 已覆盖主备与均衡。
- **30 分钟长稳未跑**：排在 v1.1.1 补丁窗口（真机夹具已就绪，加一个长跑参数即可）。
- **单条中继故障**由 FreeSWITCH 的 `bridge(a,b)` 顺序回退处理，库不重发 originate。

## 升级指引

v1.0.x → v1.1.0 无需改动业务代码。启用多节点：

1. 为每个节点准备 `esl.Node`（Addr/Password + 该节点的池参数）；
2. 运维侧维护 `RouteRules`（号段 → 路由名）与每个节点的 `Routes`；
3. 启动后调用一次 `RefreshRoutes(ctx)`，看日志里有没有 `route mismatch` 告警；
4. 监控加两条：`UncertainCalls`（应长期为 0）、`Failovers`（异常升高说明节点不稳）。
