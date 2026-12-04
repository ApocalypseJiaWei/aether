# Release Notes — v1.3.3（排水语义修正）

补丁版本，修复 v1.3.2 引入的一个语义问题。

## 问题

滚动升级工具上线后，用「全部节点排水」模拟维护窗口时发现：

```go
c.Drain("fs-old", true)
c.Drain("fs-new", true)

c.Ready()                      // → true      ← 但没有任何节点能接单
c.NewCall(ctx, ...)            // → "no ready node ... (nodes with it are unavailable)"
```

两个问题：

1. **看板说谎**：`Ready()` 只看健康，不看排水。排水中的节点是健康的，所以集群
   显示 Ready；但所有呼叫都会失败。维护窗口恰好是最需要看板准确的时刻。
2. **错误归因错误**：把"运维刻意排水"说成"节点不可用"。排障的人会去查交换机故障，
   而实际上只是还在维护。

## 修复

### `Ready()` 语义改为「能接单」

- 排水中的节点：`healthy=true`，但 `ready=false`；
- 全部排水 → `Ready() == false`（诚实地表示"现在不接单"）。

### 新增 `Healthy()`

「至少一台交换机是活的」，忽略排水。

```
Healthy() && !Ready()   // 维护窗口的特征：设备都在，但不接业务
```

这条组合让看板能区分三种状态：

| Ready | Healthy | 含义 |
|---|---|---|
| true | true | 正常 |
| false | true | **维护中**（全部排水）或部分排水但无可用节点 |
| false | false | **真故障**（交换机不可达） |

### 新增 `ErrAllNodesDraining`

四种失败语义现在可以区分：

| 错误 | 含义 | 该做什么 |
|---|---|---|
| `ErrRouteUnavailable (no node declares it)` | 配置错误 | 检查 `Node.Routes` |
| **`ErrAllNodesDraining`** | **全部排水中** | **等维护结束/放回节点** |
| `ErrVersionUnavailable (need >= x)` | 滚动升级未完成 | 等新版本节点就绪 |
| `ErrRouteUnavailable (nodes with it are unavailable)` | 真故障 | 查交换机 |

## 验证

| 项目 | 结果 |
|---|---|
| 全量 `-race` | ✅ 三个包 |
| B1 回归用例 | `TestAllDrainingSemantics`、`TestDrainingVsUnavailableErrors` |
| 兼容性 | 现有用例全绿；`Ready()` 在"部分排水"时行为不变 |
| 文档一致性 | `scripts/docs-check.sh` 通过 |

## 升级指引

```bash
go get github.com/ApocalypseJiaWei/aether@v1.3.3
```

**行为变化（仅一处）**：全部节点排水时 `Ready()` 由 `true` 变 `false`。
如果你用 `Ready()` 做"交换机是否在线"的判断，改用 `Healthy()`。

## 已知边界

- `WaitDrained`（等排水节点存量归零）仍未提供，在路线图 v1.4.x；
- 节点级在途通话枚举仍缺（集群级可观测，v1.4.0）。
