# Release Notes — v1.4.0（集群级可观测 + 节点权重）

> 设计稿：[docs/design/cluster-v1.4.md](design/cluster-v1.4.md)（含审核结论与实现时的范围调整）
> 来源：HA 环境评估报告中的 G1/G3/G2/G4。

## 一句话

**集群现在能"看见"全部节点**：事件带节点标签、在途通话可枚举、节点挂了能说出丢了哪几通；
另外补上了节点权重和维护窗口的等待。

## 一、集群级事件流（G1）

```go
cluster, _ := esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes:  []esl.Node{{Name: "fs1", ...}, {Name: "fs2", ...}},
    Events: []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "DTMF", "CHANNEL_HANGUP_COMPLETE"},
})

for ev := range cluster.Events() {
    // ev.Node = "fs1" / "fs2"；ev.Event = 原始 ESL 事件
}
```

**为什么用独立观察连接而不是改 `Conn`**：aether 的事件本来就只按 UUID 分发
（`Conn.subscribe(uuid)`），没有"全量事件"入口。观察连接是每节点一条独立 ESL 连接，
因此：

- **不碰 `Call` 的事件热路径**——全局消费者慢了只会丢自己的事件，不会拖慢任何通话；
- **能看见不归本进程管的通话**（Kamailio 呼入、别的系统发起的呼叫）——这正是需求。

**代价**：每节点 +1 连接；`Events` 为空时零开销、零连接。

**背压**：两级丢弃（DTMF/接听/挂断有独立预算），`EventDropped()` 报告普通/临界丢弃数。

## 二、在途通话记账与流失标记（G3）

```go
cluster.CallsOn("fs1")        // 该节点上我发起的在途 UUID
cluster.Inflight()            // 全集群快照
cluster.AckLost("fs1")        // 取走并清空"丢失"记录

// 节点判死时回调 + 合成事件
OnNodeDown: func(node string, lost []string) { /* 逐条写失败记录 */ }
```

节点被摘除时，其在途 UUID 整体转入 lost 集合，同时发一条
`AETHER_NODE_DOWN` 合成事件（带 `Lost-Count`、`Lost-UUIDs`）。

**局限（已在设计稿与文档写明）**：只记**本集群发起的**通话。经 Kamailio 直接落到
节点的外部呼入不在账上——`Reconcile`（拉全量通道表补账）留到有真实需求时。

## 三、节点权重（G2）

```go
{Name: "fs1", Weight: 3}, {Name: "fs2", Weight: 1}
```

- `RoundRobin`：平滑加权（无状态实现，不出现连续多通压在同一台）；
- `LeastActive`：`active/cap/weight` 作水位，重节点"看起来更闲"；
- `Priority` / `HashKey`：**不使用权重**（给哈希加权会重映射 key、移动在线会话）。

**兼容性硬保证**：权重全为 1（默认）时，分配序列与 v1.3.3 **逐项相同**，有测试钉死。

## 四、`WaitDrained`（G4）

```go
_ = cluster.Drain("fs1", true)
_ = cluster.WaitDrained(ctx, "fs1")   // 等存量归零
// 升级交换机
_ = cluster.Drain("fs1", false)
```

## 五、验证

| 项目 | 结果 |
|---|---|
| 全量 `-race` | ✅ 三个包 |
| 新增单测 | fanout 优先级/节点标注、记账生命周期、判死→lost+回调、`WaitDrained` 三态、权重比例（3:1 → 300/100，无连续 4 个）、等权序列一致性 |
| **真机（HA 环境）** | 双节点 2/2 观察连接；`CHANNEL_CREATE` 分别带 `fs-a` / `fs-b`；节点版本读出 1.11.4 |
| 协议兼容 | 1.11.4 9/9 通过（v1.3.2 起） |
| 文档一致性 | `scripts/docs-check.sh` 通过 |

## 六、升级指引

纯新增，无破坏性变更：

```bash
go get github.com/ApocalypseJiaWei/aether@v1.4.0
```

## 七、已知边界

- 事件订阅是**启动时固定列表**，运行时改订阅留后续小版本；
- `Priority` 组内暂不按权重分配（平滑加权需要跨调用状态）；
- 外部呼入不计入在途/流失记账；
- `HashKey` 不做一致性哈希（v1.4 未包含）。
