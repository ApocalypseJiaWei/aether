# v1.4.0 设计稿（审核用）：集群级可观测 + 节点权重

> 状态：**已定稿并实现**（v1.4.0，2026-12-04）。审核结论记录在 §11。
> 来源：HA 环境评估报告（[06-aether-ESL能力缺口.md]）中的 G1 / G3 / G2 / G4。
> 基线：v1.3.3。

## 一、目标与非目标

### 目标

| 编号 | 能力 | 解决什么 |
|---|---|---|
| G1 | 集群级事件流，每帧带来源节点 | 业务能看到**全部节点**的通话，不需要自己为每台建池 |
| G3 | 节点级在途通话枚举 + 流失标记 | 节点挂掉时能说出"丢了哪几通"，而不是只有数字 |
| G2 | 节点权重 | 与 Kamailio `dispatcher.list` 的权重语义对齐 |
| G4 | `WaitDrained` | 维护/升级时"等存量归零"不必手写轮询 |

### 非目标（明确不做）

- 不做 CDR / 回执 / 录音索引（业务侧）；
- 不做跨节点会话迁移（FreeSWITCH 本身不迁移通道）；
- 不做 Kamailio 配置生成（节点表同源是业务/运维的事，库只提供结构）；
- 不改 `Call.Events()` 的既有语义。

## 二、决定性约束（先说清楚，否则设计会走偏）

### 现状：事件只按 UUID 分发

`esl/conn.go` 里事件循环的唯一出口是 `c.subscribers[uuid]`：

```go
// subscribe registers an event channel for a UUID.
func (c *Conn) subscribe(uuid string) (<-chan *Event, func())
```

也就是说：**没有 UUID 就没有事件**。未命中任何订阅者的事件会被丢弃（只留在 race cache 里短暂存放）。

这带来一个直接后果：**"别人打到 fs2 的通话"在 aether 里完全不可见**——不是 Cluster 没做聚合，
而是底层就没有"全量事件"这个入口。

### 因此有两条实现路径

| 方案 | 做法 | 优点 | 缺点 |
|---|---|---|---|
| **A. 连接内置事件 tap** | 在 `Conn` 事件循环里加一个 fan-out 出口，把**所有**事件（含未匹配的）送出去 | 少一条连接；与调用事件同源 | 动热路径，回归风险高；与现有丢弃策略耦合 |
| **B. 每节点一条观察连接** | Cluster 为每个节点开一条**独立 ESL 连接**，只做 `event plain <list>`，把事件打上节点名后 fan-out | 完全不碰 `Call` 的事件路径；能看见**任何来源**的通话（含 Kamailio 呼入）；实现可独立测试 | 每节点 +1 连接；事件在两条连接上各到一次（互不干扰） |

**推荐 B。** 理由：G1 的诉求恰恰是"看见不归我管的通话"，而 A 的 tap 仍然只服务于
本进程创建的 Call 所在的那条连接——真正要的是"独立订阅者"。B 还把风险限制在新增代码里。

## 三、G1 设计：`Cluster.Events()`

### 3.1 API

```go
type NodeEvent struct {
    Node  string   // "fs1"
    Event *esl.Event
}

type ClusterConfig struct {
    // ... 现有字段 ...

    // Events, when non-empty, makes the cluster open one observer connection per
    // node and stream every event it sees, tagged with the node name.
    // Empty (default) keeps the current behaviour and costs no connection.
    Events []string // e.g. []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "DTMF", "CHANNEL_HANGUP_COMPLETE"}

    // EventBuffer is the per-cluster buffer for the aggregated stream. Default 1024.
    EventBuffer int

    // OnNodeDown, when set, is called with the UUIDs that were in flight on a
    // node when it was demoted (see G3); nil means no callback.
    OnNodeDown func(node string, lostUUIDs []string)
}

func (c *Cluster) Events() <-chan NodeEvent
```

### 3.2 行为

- `Events` 非空才开观察连接；**默认行为完全不变**（零成本、零连接）；
- 每节点一条连接，订阅 `Events` 列表；断线自动重连（复用 `Conn` 的重连逻辑）；
- 每条事件打上 `Node` 标签后进入集群级队列；
- 队列满时**按两级优先级丢弃**（复用 v1.3.1 的模型）：
  - 临界事件（`DTMF`/`CHANNEL_ANSWER`/`CHANNEL_HANGUP*`）独立预算，不被噪音挤掉；
  - 普通事件丢最旧，计数。
- `Events()` 返回的通道在 `Cluster.Close()` 时关闭。

### 3.3 与 `Call.Events()` 的关系

**两者独立、互不影响**：

| | 来源 | 谁读 | 丢不丢 |
|---|---|---|---|
| `Call.Events()` | 命令连接（或事件面连接）上该 UUID 的订阅 | 该通电话的处理者 | 慢读者丢自己的 |
| `Cluster.Events()` | 每节点观察连接 | 全局消费方（指标/CDR/坐席状态） | 慢读者丢全局流，**不影响任何 Call** |

这是刻意设计：**不能让一个全局消费者把通话的事件拖慢**。

### 3.4 开销核算

- 每节点 +1 TCP 连接（2 节点 = +2）；
- 每帧多一次 `Node` 字段赋值（无拷贝，指针共享）；
- 事件率按 1k CPS 估算 ≈ 5k 事件/秒/节点，队列 1024 只是抖动缓冲。

## 四、G3 设计：在途通话记账与流失标记

### 4.1 记账来源

Cluster 自己创建的通话（`NewCall`/`Originate`）天然可记账：

```go
type Cluster struct {
    ...
    inflight map[string]map[string]struct{} // node -> uuids
}

func (c *Cluster) CallsOn(node string) []string
func (c *Cluster) Inflight() map[string][]string   // 全集群快照
```

- `NewCall` 成功后登记 `uuid`；`Call.Close()` 时注销（通过既有 hook 或 `Cluster` 持有的 wrapper）；
- 内存：10k 并发通话 ≈ 10k 个 string（约 400KB），可接受。

### 4.2 流失语义

节点被判不健康（健康巡检连续失败）时：

1. 把该节点的 inflight 集合**整体移出**到 `lost` 集合；
2. 触发 `OnNodeDown(node, uuids)`（若配置）；
3. 同时在 `Cluster.Events()` 里合成一条 `NodeDown` 事件（若 G1 开启）：

```text
// 合成事件，Node 填节点名，头里放 Lost-UUIDs（逗号分隔）与 Lost-Count
Event-Name: AETHER_NODE_DOWN
```

4. 该节点恢复后，lost 集合**不自动清空**（业务消费后调用 `Cluster.AckLost(node)` 清理）。

### 4.3 局限（必须写进文档）

我们只能记账**自己发起的**通话。通过 Kamailio 直接落到节点的**外部呼入**不在我们的账上
（那些通话没有经过 `Cluster.NewCall`）。

两种补偿方案，二选一（**待你拍板，见 §8**）：

| 方案 | 做法 | 代价 |
|---|---|---|
| G3-a | 只记账自己发起的（文档说明局限） | 零成本，外部呼入的流失看不到 |
| G3-b | 额外提供 `Cluster.Reconcile(ctx, node)`：`api show channels as json` 拉全量通道表并记账 | 定时/按需调用；多一次 API 往返 |

## 五、G2 设计：节点权重

### 5.1 字段

```go
type Node struct {
    ...
    Weight int // 默认 1；<=0 视为 1；仅影响 RoundRobin / LeastActive / Priority
}
```

### 5.2 各策略语义

| 策略 | 权重怎么用 |
|---|---|
| `RoundRobin` | 平滑加权轮询（nginx 的 smooth WRR），不出现"连发三通到同一台"的成簇现象 |
| `LeastActive` | 比较 `(active+1)/weight`——权重高的节点"看起来更闲" |
| `Priority` | 同优先级组内按权重分配；主备语义不变 |
| `HashKey` | **不参与**。加权会改变节点集合，导致 key 重映射；保持现有"同 key 固定节点" |

### 5.3 兼容性

`Weight` 为零值 → 按 1 处理，**现有行为完全不变**。等价性由测试保证：
权重全为 1 时，`RoundRobin` 的分配序列必须与 v1.3.3 逐项相同。

## 六、G4 设计：`WaitDrained`

```go
// WaitDrained blocks until the node has no in-flight calls (per G3 accounting)
// or ctx expires. It returns immediately if the node is unknown or already empty.
func (c *Cluster) WaitDrained(ctx context.Context, node string) error
```

- 基于 G3 的记账（不是轮询 `api show channels`），因此不需要与交换机往返；
- 内部用条件变量/短轮询（50ms）实现；
- 若节点未启用 G3 记账（不会——G3 无条件开启），退化为轮询 `NodesInfo().Active`。

## 七、API 汇总（全部新增，零破坏）

```go
// 新增类型
type NodeEvent struct { Node string; Event *Event }

// ClusterConfig 新增字段
Events      []string
EventBuffer int
OnNodeDown  func(node string, lostUUIDs []string)

// Node 新增字段
Weight int

// Cluster 新增方法
func (c *Cluster) Events() <-chan NodeEvent
func (c *Cluster) CallsOn(node string) []string
func (c *Cluster) Inflight() map[string][]string
func (c *Cluster) AckLost(node string) []string
func (c *Cluster) WaitDrained(ctx context.Context, node string) error
```

## 八、审核结论（已拍板）

| # | 问题 | 结论 |
|---|---|---|
| 1 | G1 实现路径 | **B（每节点观察连接）** —— 不碰 `Conn` 热路径，且能看见非本进程发起的通话 |
| 2 | 外部呼入流失记账 | **只记自己发起的**；`Reconcile` 留到有真实需求 |
| 3 | 事件订阅粒度 | **配置固定列表**；运行时改订阅留 v1.4.x |
| 4 | `Weight` 对 `HashKey` | **不参与**（加权会重映射 key，移动在线会话） |

### 实现时的两处范围调整（如实记录）

1. **`Priority` 暂不使用权重**：设计要求"同优先级组内按权重分配"，但平滑加权需要
   跨调用状态（current weight 数组），放在纯函数 `choosePlacementVersion` 里会破坏
   它的可测试性。v1.4.0 只让权重影响 `RoundRobin` 与 `LeastActive`；`Priority`
   组内仍按声明顺序，组内加权留后续小版本。
2. **`Weight` 的平滑加权是"无状态"实现**：用 `((k+1)*w) mod total` 选最大者，
   测试证明 3:1 权重下 400 次分配恰为 300/100，且不出现连续 4 个同节点。

## 九、测试计划

| 层次 | 内容 |
|---|---|
| 单测 | 观察连接的事件打标与分发；两级丢弃；`CallsOn`/`Inflight` 记账与注销；节点判死时的 lost 迁移与 `OnNodeDown`；`WaitDrained` 三种结局（归零/超时/未知节点）；权重分配的**等价性**（全 1 时与 v1.3.3 序列逐项相同）与**比例性**（3:1 权重跑 400 次） |
| 真机（HA 环境） | 双节点：`Cluster.Events()` 能同时收到 fs1 与 fs2 的 `CHANNEL_CREATE`；对 fs2 打一通，事件里 `Node == "fs2"` |
| 真机（故障） | 停掉 fs2 ESL → `OnNodeDown` 收到该节点在途 UUID；`WaitDrained` 在存量归零后返回 |
| 回归 | v1.3.3 全部用例；`Weight` 缺省时行为不变 |

## 十、分期与风险

| 阶段 | 内容 | 风险 |
|---|---|---|
| P1 | G1（观察连接 + 事件流 + 两级丢弃） | 中：新增连接与重连路径 |
| P2 | G3（记账 + lost + OnNodeDown） | 低：纯内存结构 |
| P3 | G2（权重） | 中：必须证明"全 1 时序列不变" |
| P4 | G4 + 真机验证 + 文档 | 低 |

**版本**：v1.4.0（minor，全部新增）。若审核后只想先做 G1+G3，G2/G4 可推到后续小版本。
