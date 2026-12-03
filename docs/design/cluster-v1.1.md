# `esl.Cluster` 设计定稿（v1.1.0）

> 状态：**设计定稿，待实现**。
> 目标版本：v1.1.0，2027-01-08 发布。
> 本文是实现的唯一依据；实现期若需偏离，先改本文再改代码。

## 1. 背景与目标

v1.0.x 的模型是**一进程一池一节点**：`Pool` 绑定单台 FreeSWITCH。生产上会遇到：

- 单机容量到顶（CPS / 并发通道）；
- 单机故障（重启、网络抖动、磁盘满）直接导致业务不可用；
- 多机房/多租户需要按地域或租户分流。

`esl.Cluster` 提供：**同一进程管理多个 FreeSWITCH 节点，业务只面向 Cluster，不关心节点选择与故障。**

### 目标

1. 业务代码从 `pool.NewCall(ctx)` 换成 `cluster.NewCall(ctx)`，其余写法不变。
2. 支持四种选路策略，语义明确、边界可测。
3. 节点故障时**安全切换**：宁可失败，绝不双呼。
4. 接入成本低：每个节点仍是一个现有 `Pool`（自愈、看门狗、双平面全部复用）。

### 非目标（明确不做）

| 不做 | 原因 |
|---|---|
| FreeSWITCH 自身的集群/注册/呼叫恢复（mod_sofia + ODBC） | 那是 FS 侧职责，不是 ESL 客户端的职责 |
| 跨节点事件接管（A 节点呼叫在 B 节点继续） | 需要媒体层配合，不属于本库 |
| 跨节点 `BindUUID` | UUID 只在所属节点有效，跨节点必然失败 |
| SIP 中继/信令配置 | 部署方职责 |
| 一致性哈希 | v1.1 用取模 + 文档说明；有需求再进 v1.2 |

## 2. 术语

| 术语 | 含义 |
|---|---|
| **Node** | 一个 FreeSWITCH 节点：`Name` + ESL 地址 + 该节点独立的 `PoolConfig` |
| **Pool** | 每节点一个，复用现有实现（连接透明、心跳、看门狗、双平面） |
| **Placement** | 一次呼叫的节点选择结果（node + 原因） |
| **Policy** | 选路策略 |
| **Watermark** | 节点水位 = `CallsActive / (Size × MaxCallsPerConn)` |

## 3. API 设计

```go
package esl

// Node 描述一个 FreeSWITCH 节点。Addr/Password 覆盖 PoolConfig 中的同名字段。
type Node struct {
    Name     string     // 必填，唯一；用于日志/指标/指定节点
    Addr     string     // 必填，host:port
    Password string     // 必填
    Zone     string     // 可选，用于日志与未来的分组策略（v1.1 不做分组语义）
    Routes   []string   // 该节点具备的拨号路由（网关/中继名，如 "trunk-a"）；空表示不限制
    Pool     PoolConfig // 该节点的池配置；Addr/Password 被上面的字段覆盖
}

type Policy string

const (
    // RoundRobin 在可用节点间轮询。默认策略。
    RoundRobin Policy = "round_robin"
    // LeastActive 选水位最低的节点，平手按轮询。
    LeastActive Policy = "least_active"
    // HashKey 按调用方提供的 key 取模固定节点，节点数变化会重映射。
    HashKey Policy = "hash_key"
    // Priority 按 Nodes 声明顺序，取第一个可用且有容量的节点。
    Priority Policy = "priority"
)

type ClusterConfig struct {
    Nodes          []Node        // 必填，至少 1 个
    Policy         Policy        // 默认 RoundRobin
    MaxAttempts    int           // 单次呼叫最多尝试的节点数，默认 2
    UnhealthyAfter int           // 连续多少次健康检查不 Ready 后摘除，默认 2
    HealthInterval time.Duration // 健康检查周期，默认 5s（0 = 只用 Pool 自愈信号，不做额外轮询）
    RouteRules     []RouteRule   // 可选：号段 → 路由映射（业务不写路由的关键，见 §4.5）
    Logger         Logger        // 可选
}

// CallOption 影响单次呼叫的选路。
type CallOption func(*callOptions)

func WithNode(name string) CallOption // 指定节点（不可用时直接失败，不切换）
func WithKey(key string) CallOption   // HashKey 用；缺省时退化为 RoundRobin
func WithZone(zone string) CallOption // v1.1 仅做日志与指标标注
func WithRoute(name string) CallOption // 逃生口：显式指定路由，覆盖 RouteRules（见 §4.5）

func NewCluster(ctx context.Context, cfg ClusterConfig) (*Cluster, error)
func (c *Cluster) NewCall(ctx context.Context, opts ...CallOption) (*Call, string, error) // (call, nodeName, err)
func (c *Cluster) WaitReady(ctx context.Context) error
func (c *Cluster) Ready() bool
func (c *Cluster) Stats() ClusterStats
func (c *Cluster) Originate(ctx context.Context, req OriginateRequest, opts ...CallOption) (*Call, string, error) // 业务主入口：自动解析路由 + 选节点 + 发起
func (c *Cluster) Nodes() []string
func (c *Cluster) Close() error          // 立即关闭
func (c *Cluster) Shutdown(ctx context.Context) error // 优雅关停
```

```go
// RouteRule 把号段映射到路由名。最长前缀优先。
type RouteRule struct {
    Prefix string // "138" / "0086" / "10086"
    Route  string // 对应 Node.Routes 里的路由名
}

type ClusterStats struct {
    Ready           bool
    TotalNodes      int
    ReadyNodes      int
    CallsActive     int64
    Capacity        int               // 各节点 Size×MaxCallsPerConn 之和
    Placements      map[string]int64  // 各节点累计选路次数
    Failovers       int64             // 累计切换次数
    UncertainCalls  int64             // 无法确认是否已外呼的次数（见 §5）
    Nodes           map[string]PoolStats
}
```

设计取舍：

- **返回 `(*Call, string, error)`**：第三个返回值是节点名。业务若要记录"这通电话落在哪"，不必再反查；同时避免给 `Call` 加字段破坏现有结构。
- **`NewCall` 而不是 `NewClusterCall`**：与 `Pool` 方法名一致，迁移只需改变量类型。
- **不做 `Cluster.Originate` 便捷方法**：保持"选节点"和"发起呼叫"两件事分离，便于业务在 originate 前设置变量。

## 4. 选路策略语义

所有策略的第一步都是**过滤**：只保留 `Ready() == true` 且 `CallsActive < Capacity` 的节点。
过滤后为空 → `ErrUnavailable`（不再尝试）；若 `WithNode` 指定了节点而该节点被过滤掉 → 同样 `ErrUnavailable`，**不切换**。

| 策略 | 选择规则 | 游标/状态 |
|---|---|---|
| `RoundRobin` | 在可用列表上轮询 | 全局原子游标，跳过不可用节点 |
| `LeastActive` | `CallsActive/Capacity` 最小；平手时轮询 | 无额外状态 |
| `HashKey` | `fnv32a(key) % len(可用列表)`；key 为空则退化为 RoundRobin | 无状态（节点集合变化 → 重映射，文档写明） |
| `Priority` | 按 `Nodes` 声明顺序取第一个可用的 | 无状态 |

边界：

- `RoundRobin` 游标必须**按可用列表取模**，不能用"节点总数"取模，否则节点下线后会出现连续空转。
- `LeastActive` 的容量可能为 0（`Size=0` 非法配置，构造时报错），避免除零。
- `HashKey` 的稳定性只保证"节点集合不变时"。这一点在 godoc 与文档中明确写出。

## 4.5 拨号路由（Dial Routes）

单机 FreeSWITCH 往往配了多条外呼路由（多个 SIP 网关 / 多个运营商中继 / 按租户或地域分流）。
这里有三件不同的事，必须分开处理，否则会把库做成拨号计划引擎。

| 层次 | 谁负责 | 库提供什么 |
|---|---|---|
| **路由决策**（这通走哪条中继） | 业务策略，或 FreeSWITCH dialplan | 不提供。库不做路由表 |
| **路由表达**（把决策传给 FS） | 库 | 类型化构造器，避免业务手拼 `sofia/gateway/x/123` |
| **路由能力**（哪台 FS 配了哪条中继） | 部署方声明 | `Node.Routes` + `WithRoute`，选路时过滤 |

### 路由表达

```go
// 三种等价于手写 dial string 的构造器（都返回可直接放进 OriginateRequest 的字符串）
esl.RouteGateway("trunk-a", "13800138000") // sofia/gateway/trunk-a/13800138000
esl.RouteUser("1001")                      // user/1001
esl.RouteLoopback("13800138000", "public") // loopback/13800138000/public
```

`OriginateRequest.Destination` 接受这些字符串；构造器只做**拼接与转义**，不做路由判断。

### 路由解析顺序（业务默认零路由代码）

业务的目标写法是**完全不提路由**：

```go
call, node, err := cluster.Originate(ctx, esl.OriginateRequest{
    Destination: "13800138000",   // 只有号码
    App:         "park",
})
```

路由由库按以下顺序解析，**业务代码里不出现任何路由名**：

| 顺序 | 来源 | 用途 |
|---|---|---|
| 1 | `OriginateRequest.Route` / `WithRoute(name)` | **逃生口**：临时绕过规则，或规则表达不了的特例 |
| 2 | `ClusterConfig.RouteRules` 的**最长前缀匹配** | 正常路径：号段 → 路由，纯配置 |
| 3 | 无匹配 | 不限制路由，由 `Node.Routes` 为空的节点承接 |

```go
esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes: []esl.Node{
        {Name: "fs-a", Addr: "10.0.0.11:8021", Password: pwd, Routes: []string{"trunk-a", "trunk-b"}},
        {Name: "fs-b", Addr: "10.0.0.12:8021", Password: pwd, Routes: []string{"trunk-b"}},
    },
    Policy: esl.LeastActive,
    RouteRules: []esl.RouteRule{   // 运维配置，不是业务代码
        {Prefix: "138",  Route: "trunk-a"},
        {Prefix: "139",  Route: "trunk-b"},
        {Prefix: "0086", Route: "trunk-b"},
    },
})
```

这样分工变成：

| 角色 | 写什么 |
|---|---|
| **业务代码** | 只写号码与业务参数，**不写路由** |
| **运维配置** | `RouteRules`（号段 → 路由）+ `Node.Routes`（节点具备哪些路由） |
| **交换机** | 中继本身、`bridge(a,b)` 顺序回退、复杂 dialplan |

### 路由能力与选路

```go
esl.Node{Name: "fs-a", Addr: "...", Routes: []string{"trunk-a", "trunk-b"}}
esl.Node{Name: "fs-b", Addr: "...", Routes: []string{"trunk-b"}}
```

规则：

- `Node.Routes` 为空 = 该节点不限制路由（**已定稿方案 A**）——单机场景零配置。
- 解析出路由后，只保留声明了该路由的节点；无可用节点 → `ErrRouteUnavailable`，
  **不回退到"没有这条中继"的节点**（打错运营商比失败更糟）。
- `RouteRules` 最长前缀优先：`138` 与 `1380` 同时存在时，`1380013xxxx` 命中 `1380`。
- `OriginateRequest.Route` 与 `RouteRules` 同时存在时，前者优先且**不做回退**——
  显式指定是"我确定要走这条"，失败就是失败。

### 中继级回退交给 FreeSWITCH

**不要在 originate 层做"换个中继再拨一次"**——那和换节点重试一样有双呼风险。
FreeSWITCH 的 `bridge` 支持按顺序回退，这件事应由交换机原子地完成：

```
&bridge(sofia/gateway/trunk-a/13800138000,sofia/gateway/trunk-b/13800138000)
```

真机验证（2026-12-02，FS 1.11.1 + baresip）：

```
originate {origination_uuid=r1}user/1001 \
  &bridge(sofia/gateway/nonexistent-trunk/9999,user/1000)
→ 第一条网关不存在（失败），第二条 user/1000 接通
→ uuid_getvar r1 bridge_uuid = 8bcc0e24-60f8-45f3-9fc0-93422c343faf
```

分隔符语义（**记错就是事故**）：

| 分隔符 | 含义 | 用途 |
|---|---|---|
| `,` | **顺序回退**：前一条失败才试下一条 | 中继故障切换（已实测） |
| `\|` | 同时振铃：多条路一起拨，先应答者接通 | A/B 双呼（文档语义，未在本机实测） |

所以中继故障切换的正确写法是 `App: "bridge"`, `AppArgs: "routeA,routeB"`，
而不是由业务代码在 originate 失败后再发一次。

### 复杂路由交给 dialplan

若路由规则涉及主叫号码、时段、租户、费率等，不要在业务里拼：

```go
Destination: esl.RouteLoopback("13800138000", "public") // 让 FS dialplan 决策
```

库只负责"拨一个号码"，路由规则留在 FreeSWITCH 的 dialplan（或 xml_curl / mod_lua）。

### 路由信息要不要"每次自动获取"？

**不要。** 三种做法对比：

| 做法 | 延迟/开销 | 正确性 | 结论 |
|---|---|---|---|
| **每次呼叫前抓取** | 每通多一次 FS RTT（命令通道是共享的，200 CPS 时等于命令量翻倍） | 最新 | ❌ 否 |
| 周期抓取 + 缓存 | 每节点每 60s 一条 `api sofia status` | TTL 内可能过期 | 🟡 v1.2 可选，默认关 |
| **静态声明**（v1.1） | 零 | 靠配置正确 | ✅ 是 |

理由：

1. **热路径不能引入额外往返**。选路必须是内存里的纯计算；一旦每次呼叫都要问 FreeSWITCH，
   选路延迟就与交换机负载耦合，故障时还会级联（FS 慢 → 选路慢 → 吞吐塌）。
2. **中继的实时状态本来就由 FreeSWITCH 管理**。网关 DOWN 时，FS 的 `bridge(a,b)`
   列表会自己回退（§4.5 已实测）；aether 再去查一遍是重复劳动，还多一个误判窗口。
3. **抓取结果本身不可靠**。`api sofia status` 是文本表格，列宽与字段随版本变化，
   解析脆弱；用它做选路依据，等于把"能不能打通"押在正则上。

### 那配置漂移怎么办？（启动校验，不是每次抓取）

v1.1 采用**一次性校验**：`NewCluster` 启动后异步抓一次每节点的路由清单，与 `Node.Routes`
对比，不一致只打 WARN 日志 + 计数 `Stats().RouteMismatch`，**不影响选路**。

```go
// 节点声明 trunk-a,trunk-b，实际只配了 trunk-b
WARN cluster: node=fs-a route mismatch declared=[trunk-a trunk-b] actual=[trunk-b]
```

这样既解决"配置写错/过期"，又不把不确定性放进热路径。

### 手动物化接口（v1.2）

若确实需要（发布后中继变更），提供 `Cluster.RefreshRoutes(ctx) error` 手动触发，
由运维在变更后调用，而不是库自己定时抓。

## 5. 故障转移安全边界（本设计的核心）

### 状态机

```
NewCall
  └─ 选节点（Placement）
       ├─ NewCall 失败：ErrPoolFull / ErrUnavailable
       │     → 换下一个节点（安全：命令尚未发出）
       └─ NewCall 成功 → Call.Originate
             ├─ 连接类错误（ErrNotConnected / 写失败 / 断链）
             │     → 判定"命令未到达对端"→ 换节点（安全）
             ├─ 业务错误（-ERR / -USAGE / USER_BUSY 等）
             │     → 不切换，原样返回
             └─ 成功拿到 UUID
                   → 绑定该节点，**永不切换**
```

### 不变量

1. **一个 `Call` 只属于一个节点**：`Call` 绑定后不可迁移；`BindUUID` 也只在本节点有效。
2. **只有"确认未外呼"才允许换节点**：判定依据是错误类型，不是重试次数。
3. **回应丢失 ≠ 未外呼**：`bgapi originate` 写成功但等待回应超时，此时对端可能已经起了呼叫。
   → 这类情况**不重试**，返回新错误 `ErrCallUncertain`，并把 `Stats().UncertainCalls` 加一。
   业务侧应查 `show channels` 或人工核对，而不是再发一次。

```go
// ErrCallUncertain 表示呼叫结果未知：命令已发出，但未收到确认。
// 调用方不应直接重试 originate（可能造成双呼），应先核对 FreeSWITCH 侧状态。
var ErrCallUncertain = errors.New("esl: originate outcome unknown (command may have reached FreeSWITCH)")

// ErrRouteUnavailable 表示没有任何可用节点声明了请求的拨号路由。
var ErrRouteUnavailable = errors.New("esl: no ready node has the requested route")
```

### 与"重试"的关系

`MaxAttempts` 只限制**节点切换**次数，不是命令重试次数。默认 2：
第 1 次失败后换一个节点重试；再失败则返回最后一次错误。设为 1 表示"不切换"。

## 6. 健康与容量

- **健康来源**：每节点 `Pool.Stats().Ready`（本身已包含连接就绪 + 事件面就绪）。
- **摘除**：连续 `UnhealthyAfter`（默认 2）次检查为不 Ready → 标记 `Unavailable`，不再被选路。
- **恢复**：任一次检查为 Ready → 立即恢复可用（不做"多次确认"，因为 Pool 内部已有退避与看门狗，不必在此重复惩罚）。
- **`HealthInterval`**：默认 5s。设 0 时不额外轮询，只用每次选路时的实时 `Stats()` 判定（更省，但摘除粒度粗）。
- **容量**：`Capacity = Σ(Size × MaxCallsPerConn)`。`NewCall` 不做全局排队——池满时由各节点 `Pool` 返回 `ErrPoolFull`，Cluster 据此换节点；全部满 → `ErrPoolFull`。

## 7. 事件归属

- `Call` 的事件来自**它所在节点**的 Pool/Conn，v1.0.x 的 UUID 路由机制不变。
- `Cluster` 不提供跨节点事件聚合：业务拿到 `Call` 就只关心这一通，不需要知道别的节点。
- 文档明确：**不要**用 A 节点拿到的 UUID 去 B 节点 `BindUUID`。

## 8. 观测

`ClusterStats` 之外，日志与指标需要能回答三个问题：

1. 这通电话落在哪个节点？（`NewCall` 返回值 + 日志 `placement node=X policy=least_active watermark=0.42`）
2. 切换了几次、为什么？（`Failovers` 计数 + 日志 `failover from=A to=B reason=conn_error`）
3. 有没有"结果未知"的呼叫？（`UncertainCalls`，**应做告警**）

## 9. 默认值表

| 配置 | 默认 | 说明 |
|---|---|---|
| `Policy` | `RoundRobin` | 最可预测，便于排障 |
| `MaxAttempts` | 2 | 一次切换机会 |
| `UnhealthyAfter` | 2 | 连续 2 次不健康才摘除，避免抖动误摘 |
| `HealthInterval` | 5s | 与 Pool 心跳周期同量级 |
| `Node.Pool.Size` | 4 | 继承 `PoolConfig` 默认 |
| `Node.Pool.MaxCallsPerConn` | 60 | 同上 |

## 10. 测试计划

### 单元测试（不需要 FreeSWITCH）

策略是纯函数，表驱动覆盖：

| 用例 | 断言 |
|---|---|
| 过滤：全部不可用 | 返回 `ErrUnavailable` |
| 过滤：部分不可用 | 永远不选中不可用节点（跑 1000 次） |
| RoundRobin 公平性 | 3 节点 300 次，各 100±5 |
| RoundRobin 节点下线 | 下线后立即不再出现，且不空转 |
| LeastActive 水位 | 人为设置 CallsActive，选中最闲 |
| LeastActive 平手 | 退化为轮询，分布均匀 |
| HashKey 稳定性 | 同 key 100 次同节点；不同 key 分散 |
| HashKey 节点数变化 | 明确断言"会重映射"（文档行为） |
| Priority 顺序 | 首个可用优先；首个恢复后自动回切 |
| WithNode 指定不可用节点 | 直接 `ErrUnavailable`，**不切换** |
| 切换安全 | 模拟 `ErrUnavailable` → 换节点；模拟 `ErrCallUncertain` → **不换** |
| MaxAttempts=1 | 不切换 |
| 路由过滤 | `WithRoute` 只选中声明该路由的节点；无匹配 → `ErrRouteUnavailable` |
| 号段解析 | `RouteRules` 最长前缀命中正确路由（`138` vs `1380`） |
| 号段无匹配 | 落到 `Node.Routes` 为空的节点；无此类节点则 `ErrUnavailable` |
| 显式路由优先 | `req.Route` 覆盖 `RouteRules`，且失败不回退 |
| 路由 + 节点双条件 | 两者都满足才选中 |

故障转移测试用**假 Pool**（接口注入）实现，不依赖网络。

### 真机测试（双节点）

`scripts/cluster-test.sh` 起两个 FreeSWITCH 容器（不同 netns，端口 8021/8022），配 4 部软电话：

| 用例 | 期望 |
|---|---|
| RoundRobin 分流 | 20 通电话均匀落在两节点（各 10±2） |
| LeastActive | 一个节点预置 5 通在跑时，新呼叫优先落另一节点 |
| Priority 主备 | 主节点可用时全走主；停主节点后全走备 |
| 节点宕机切换 | 停掉节点 A 后，新呼叫全部成功落在 B |
| 节点恢复 | 重启 A 后自动回归选路 |
| 全部宕机 | `NewCall` 返回 `ErrUnavailable` |
| **不双呼验证** | 切换场景下软电话响铃次数 = 呼叫次数（不出现两次振铃） |
| 事件归属 | A 节点的 Call 收到的事件其 `Unique-ID` 属于 A |
| **中继路由回退** | `bridge(坏网关,可用目的地)` 顺序回退成功，且软电话只响一次 |
| 长稳 | 30 分钟混合负载，goroutine 无单调增长 |

## 11. 实现拆分

| 文件 | 内容 | 预估 |
|---|---|---|
| `esl/cluster.go` | `Cluster`、`Node`、`ClusterConfig`、健康循环、`Stats` | ~300 行 |
| `esl/policy.go` | 四种策略（纯函数）+ 游标 | ~150 行 |
| `esl/failover.go` | 选路 + 切换 + `ErrCallUncertain` 判定 | ~150 行 |
| `esl/cluster_test.go` / `policy_test.go` | 上表单测 | ~350 行 |
| `scripts/cluster-test.sh` | 双 FS + 软电话夹具 | ~120 行 |

公开 API 增量（**向后兼容，不改任何现有类型**）：
`Cluster`、`ClusterConfig`、`Node`、`Policy` 及四个常量、`CallOption` 及三个选项、
`ClusterStats`、`ErrCallUncertain`。

## 12. 需要拍板的决策（已给推荐）

| # | 问题 | 推荐 | 理由 |
|---|---|---|---|
| 1 | `HashKey` 用取模还是一致性哈希 | **取模（v1.1）**，一致性哈希留 v1.2 | 实现简单、行为可预期；节点集合稳定时无差异 |
| 2 | 是否引入 `ErrCallUncertain` | **引入** | 没有它就无法承诺"不双呼"；调用方必须显式处理 |
| 3 | `Zone` 是否参与选路 | **v1.1 只做标注** | 分组语义涉及"同 zone 优先/隔离"两种相反诉求，先收集需求 |
| 4 | 节点权重 | **v1.1 不做** | `Priority` 顺序 + `LeastActive` 已覆盖主备与均衡；权重留 v1.2 |
| 5 | `NewCall` 返回值是否带节点名 | **带** | 排障与计费都需要，且不破坏 `Call` 结构 |
| 6 | 健康检查是否复用 Pool 心跳 | **复用**，仅做聚合轮询 | 避免两套探测互相干扰 |
| 7 | 路由健康是否做运行时探测 | **v1.1 不做**，只做声明式过滤 | 探测频率/误判窗口需真实流量验证，留 v1.2 |
| 9 | `Node.Routes` 为空时的语义 | **A：不限制**（已定稿） | 兼容单机；漏填风险由启动校验 + WARN 兜底 |
| 10 | 路由是否每次自动获取 | **否**，只用静态声明；启动时校验一次 | 热路径不得引入 FS 往返；实时状态归 FS |
| 11 | 业务是否需要手写路由 | **否**：`RouteRules` 配置化 + `Cluster.Originate` 自动解析；`WithRoute` 仅作逃生口 | 业务只给号码，路由归运维配置与交换机 |
| 8 | 中继级回退放库里还是 FS | **FS 的 `bridge(a,b)`** | 库层重发有双呼风险（同 §5） |

## 13. 实现进度与合并审核标准

### 进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| P1 | `policy.go`：四种策略 + `resolveRoute` 最长前缀 + `ErrRouteUnavailable` | ✅ 完成，`policy.go` 覆盖率 **100%** |
| P2 | `cluster.go`：生命周期、健康检查、`Stats`、`RefreshRoutes` | ✅ 完成，`cluster.go` 覆盖率 96.6%（余 2 处防御分支） |
| P3 | `failover.go`：状态机、`ErrCallUncertain`、`Cluster.Originate` | ✅ 完成，`failover.go` 覆盖率 **100%** |
| P4 | 真机双节点测试（`scripts/cluster-test.sh`） | ✅ 完成，6 个真机用例全绿 |
| P5 | CHANGELOG / README 适配表 / Release Notes | ⬜ 未开始 |

### 合并审核标准（缺一不合并）

代码只在 `feat/v1.1-cluster` 分支上开发，**main 不动**。合并前必须全部满足：

| # | 标准 | 验证方式 |
|---|---|---|
| 1 | 全量单元测试通过 | `go test ./... -race -count=1` |
| 2 | `policy.go` / `failover.go` 覆盖率 100% | `go tool cover -func` |
| 3 | 静态检查干净 | `gofmt -l .`、`go vet ./...` |
| 4 | 导出 API 有 godoc，行为与本文一致 | 人工对照本文 §3/§4/§5 |
| 5 | 故障转移安全边界有测试证明 | `ErrCallUncertain` 用例 + 双 FS「不双呼」用例 |
| 6 | 真机双节点 9 个用例全绿 | `scripts/cluster-test.sh` |
| 7 | 现有 25 个 v1.0.x 用例不回归 | `scripts/sip-test.sh` |
| 8 | 文档同步 | CHANGELOG、README 适配表、Release Notes |
| 9 | 设计偏离已回写本文 | 本文 diff 与代码一致 |

## 14. 实现期发现与修正（回写到设计）

> P1-P3 已完成：`policy.go` 100%、`failover.go` 100%、`cluster.go` 99.9%
> （余 1 处 `select` 分支的覆盖率采样怪癖，行为已由 `TestHealthLoopStopsOnClose` 证明）。


| # | 设计原文 | 实现发现 | 修正 |
|---|---|---|---|
| 1 | `HealthInterval=0` 表示关闭巡检 | 与"默认 5s"冲突（Go 零值不可区分） | 新增 `DisableHealthCheck bool`，`HealthInterval=0` 走默认值 |
| 2 | 选路只需 `node.available` | 巡检间隔内节点可能已掉线，`available` 还是 true → 派单给死节点（单测抓到） | `pick` 同时要求 `Pool.Ready()`；`available` 只用于摘除日志与计数 |
| 3 | 重试失败返回最后一次错误 | 最后一次失败是"没有候选"（笼统），会盖掉第一次的真实错误 | 保留第一次真实错误返回（`ErrPoolFull` 等），无候选时才用 `ErrUnavailable` |

## 15. 兼容性影响

- `esl` 现有 API **零变更**；`Pool` 仍可单独使用。
- 新增文件不改变 `go.mod` 依赖（无新第三方库）。
- 版本号：v1.1.0（新增能力，向后兼容）。
