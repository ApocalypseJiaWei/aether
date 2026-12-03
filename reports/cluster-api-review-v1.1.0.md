# v1.1.0 Cluster API 复核报告（合并门禁 #4）

> 日期：2026-12-02　分支：`feat/v1.1-cluster`　对照文档：`docs/design/cluster-v1.1.md`
> 结论：**通过**，附 4 项偏差说明与 1 项建议。

## 一、复核方法

1. `go doc -all ./esl` 导出符号全集，与 `main` 分支做差集，确认**无删除/无签名变更**；
2. 逐条对照设计文档 §3（API 设计）、§4（策略语义）、§4.5（拨号路由）、§5（故障转移边界）；
3. 脚本检查每个导出符号是否有 godoc 注释；
4. 人工核对 godoc 描述与实现行为是否一致。

## 二、兼容性结论（硬证据）

```
main   导出符号数: 107
分支   导出符号数: 131
被删除/改签名的: （空）
新增: 24 个
```

**`esl` 现有公开 API 一行未动**，v1.0.x 用户升级不会感知任何变化。

## 三、逐项对照

| 设计项（§3） | 实现 | 状态 |
|---|---|---|
| `type Node {Name, Addr, Password, Zone, Routes, Pool}` | 一致 | ✅ |
| `type ClusterConfig {Nodes, Policy, MaxAttempts, UnhealthyAfter, HealthInterval, RouteRules, Logger}` | 一致，另有 `DisableHealthCheck`（见偏差 1） | ✅ |
| `type Policy` + 四个常量 | `RoundRobin/LeastActive/HashKey/Priority` 全部导出并有注释 | ✅ |
| `NewCluster(ctx, cfg)` | 一致 | ✅ |
| `Cluster.NewCall(ctx, opts...) (*Call, string, error)` | 一致（第二返回值为节点名） | ✅ |
| `Cluster.Originate(ctx, req, opts...) (*Call, string, error)` | 一致 | ✅ |
| `WaitReady / Ready / Stats / Nodes / Close / Shutdown` | 一致 | ✅ |
| `WithNode / WithKey / WithRoute / WithZone` | 一致 | ✅ |
| `ClusterStats` | 一致，另有 `RouteMismatches`（见偏差 2） | ✅ |
| `ErrRouteUnavailable` | 一致 | ✅ |
| `ErrCallUncertain` | 一致（§5 要求） | ✅ |
| `RouteGateway / RouteUser / RouteLoopback`（§4.5） | 一致 | ✅ |

策略行为（§4）：过滤→选路顺序、RoundRobin 按可用列表取模、LeastActive 平手退化为轮询、
HashKey 空 key 退化轮询、Priority 声明顺序与回切——均有单测断言（`policy_test.go` 14 例）。

故障转移（§5）：四态判定 `OK / RetrySafe / Terminal / Unknown` 与设计一致；
超时/取消归 `Unknown` 且绝不重试，`UncertainCalls` 计数——单测 19 例 + 真机 1 例。

## 四、偏差清单（均已回写设计文档 §14）

| # | 偏差 | 原因 | 影响 |
|---|---|---|---|
| 1 | 新增 `DisableHealthCheck bool` | 设计写「`HealthInterval=0` 表示关闭」，与「默认 5s」在 Go 零值上冲突 | 向后兼容（零值 = 启用巡检，默认行为不变） |
| 2 | 新增 `ClusterStats.RouteMismatches` | §4.5 要求「启动校验不一致要告警」，需要计数承载 | 纯增量字段 |
| 3 | `RefreshRoutes` 提前到 v1.1 实现 | §4.5 原写「留 v1.2」，但启动校验需要它，且只做校验不改选路 | 只增不减，符合设计意图 |
| 4 | `CallOption` 的参数类型未导出 | 选项集合封闭，避免外部构造非法选项 | godoc 已注明「用 With* 构造」 |

## 五、godoc 覆盖检查

脚本扫描 `esl/{policy,cluster,options,failover,errors}.go` 的导出 `func/type/const`：

```
缺少 godoc 的导出符号：无（全部有注释）
```

## 六、建议（不影响合并）

`CallOption` 的底层类型是 `func(*callOptions)`，godoc 里会显示未导出的 `callOptions`，
对阅读者略有困扰。已在注释中说明「选项集合封闭，用 With* 构造」。
若未来需要允许用户自定义选项，可改为导出的 `CallOptions` 结构体——但那是破坏性变更，
留到 v2。

## 七、复核结论

- 门禁 #4「导出 API 有 godoc，行为与设计一致」：**通过**
- 现有 API 无破坏性变更：**通过**
- 4 项偏差均已记录并回写设计文档（门禁 #9 同时满足）
