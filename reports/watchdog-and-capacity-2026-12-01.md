# 看门狗设计与 50 CPS 高并发容量方案

日期：2026-12-01
范围：`esl.Pool` / `esl.Conn` / `transport.TCPTransport`

## 一、连接看门狗（Watchdog）

### 为什么需要

连接池已有两层自愈：

1. `transport` 的重连循环（指数退避）
2. 应用层心跳探活（`api status` 探针，连续失败强制断链）

但这两层都依赖"还能跑"：如果某个 `Conn` 的重连循环卡住、或者心跳与重连互相等待，
池会一直等下去，而业务侧看到的是"池里有一条连接但永远不可用"。

看门狗是**最后一道保险**：不判断"为什么坏"，只看"坏了多久"。

### 设计

```
每 WatchdogInterval（默认 5s）巡检一次：
  slot.conn == nil                → 清零计时（等巡检去拨号）
  slot.conn.Alive()               → 清零计时
  首次发现不可用                   → 记录 unhealthySince = now
  持续不可用 < WatchdogUnhealthy   → 继续观察（给 transport 自愈的机会）
  持续不可用 ≥ WatchdogUnhealthy   → 关掉旧 Conn，槽位置空，让巡检重新拨号
```

参数与默认值：

| 参数 | 默认 | 说明 |
|---|---|---|
| `WatchdogUnhealthy` | 2m | 连续不可用超过该时长就替换；`0` 关闭看门狗 |
| `WatchdogInterval` | 5s | 巡检周期（跟随池的巡检循环） |

### 关键安全点

- **先关旧再换新**：替换时先 `old.Close()`（停掉它的 readLoop / eventLoop / 心跳 /
  重连循环），再把槽位清空。绝不出现"同一槽位两条活着连接"。
- **不会误杀**：两个单测覆盖——健康连接不替换、只坏 10s 的连接不替换。
- **可观测**：`PoolStats.WatchdogReplacements` 单调计数。**持续增长说明 transport
  无法自愈**，应该先查根因而不是调大阈值。
- **与心跳互补**：心跳负责"多快判定卡死"（秒级），看门狗负责"多久放弃自愈"（分钟级）。

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr: addr, Password: pwd, Size: 4,
    WatchdogUnhealthy: 2 * time.Minute, // 0 = 关闭
})
st := pool.Stats()
if st.WatchdogReplacements > 0 { alert("池发生过强制替换") }
```

## 二、50 通/秒：能不能撑住

### 实测（真实软电话 + 真实 FreeSWITCH，每档 10 秒）

| 目标 CPS | 总量 | 成功 | 实际吞吐 | 应答 p50 | p95 | p99 | max | 事件量 |
|---|---|---|---|---|---|---|---|---|
| 50 | 500 | 500 / 0 失败 | **49.9/s** | 24ms | 27ms | 28ms | 30ms | 16.4 条/通 |
| 100 | 1000 | 1000 / 0 失败 | **99.9/s** | 24ms | 27ms | 28ms | 32ms | 14.0 条/通 |
| 200 | 2000 | 2000 / 0 失败 | **199.5/s** | 5ms | 23ms | 25ms | 27ms | 11.4 条/通 |

（4 条连接 × 每连接 100 并发，订阅最小事件集；goroutine 全程 22→23，`CallsActive` 归零）

**结论：50 CPS 在现有实现下不是瓶颈，单机余量到 200 CPS 仍然零失败。**

### 但真正的瓶颈不是 CPS，是这两个乘积

#### 1) 并发度 = 呼叫速率 × 通话时长

50 CPS 只代表"每秒发起 50 通"。业务真实并发取决于通话多长：

| 平均通话时长 | 峰值并发 ≈ 50 × 时长 | 需要池容量 | 建议 Size × MaxCallsPerConn |
|---|---|---|---|
| 30s | 1500 | ≥1500 | 25 × 60 |
| 60s | 3000 | ≥3000 | 30 × 100 |
| 120s | 6000 | ≥6000 | 60 × 100 |

`Pool` 容量 = `Size × MaxCallsPerConn`，超出后 `NewCall` 会等到 `AcquireTimeout`
然后返回 `ErrPoolFull`——这是**背压信号**，不要靠调大超时掩盖。

#### 2) 事件量 = 交换机事件率 × 连接数（这是最容易踩的坑）

FreeSWITCH 的事件订阅是"整台交换机"级别的：**每条连接都会收到全量事件**。
一条连接订阅 `event plain ALL` 时，500 通产生了 **56,936 条事件（113.9 条/通）**，
而交换机实际只发约 25 条/通——差额就是 N 条连接的重复投递（4 条连接 ≈ 4 倍）。

改用最小事件集后：**8,200 条（16.4 条/通），降 6.9 倍**，延迟还略降。

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr: addr, Size: 30,
    // 只订阅业务真正需要的（强烈建议在高 CPS 下显式指定）
    Events: []string{
        "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE",
        "CHANNEL_PROGRESS", "CHANNEL_PROGRESS_MEDIA",
        "CHANNEL_BRIDGE", "CHANNEL_EXECUTE", "CHANNEL_EXECUTE_COMPLETE",
    },
})
```

按上表 30 条连接算：`30 × 16.4 × 50 ≈ 24,600 事件/秒`，仍免不了 30 倍扇出。
**真正的规模解是"控制面/事件面分离"**（见第三节）。

#### 3) 命令量 = CPS × 每通命令数

每通约 3 条 ESL 命令（`create_uuid`、`bgapi originate`、`hangup`）→ 50 CPS ≈ 150 cmd/s，
写入由每连接一把 `writeMu` 串行化，单条往返 ~0.2ms，4 条连接足够；不是瓶颈。

### 已为高并发做的优化（本次）

| 优化 | 原因 |
|---|---|
| 事件订阅可配置（`PoolConfig.Events`） | 消除无谓的 N 倍事件扇出，实测降 6.9 倍 |
| 竞态缓存淘汰改为 FIFO O(1) | 原实现缓存满时每次都排序 O(n log n)，高事件率下会烧 CPU |
| 事件派发一次读锁查三级键 | 每个事件都要走热路径，减少锁往返 |
| `EventsReceived` 计数 | 让扇出问题可量化（`Stats().EventsReceived / 呼通数`） |

## 三、再往上一档的建议（按优先级）

1. **控制面/事件面分离**（收益最大）：用 1 条连接只收事件、M 条连接只发命令。
   事件只收一份，扇出从 N 倍降到 1 倍；`Call` 的事件路由与本连接解耦。
   预计可把 30 连接规模的 2.4 万事件/秒降到 800 事件/秒。
2. **按连接分片订阅**：把呼叫按 `Unique-ID` 哈希到某条连接，配合服务端
   `filter`（若版本支持同头多值 OR），让每条连接只收自己那部分事件。
3. **池容量与自动扩缩**：按 `CallsActive / MaxCalls` 水位自动增减 `Size`
   （需谨慎，连接建立成本与事件扇出都会上升）。
4. **背压与熔断**：`ErrPoolFull` 比例、`p99` 应答延迟作为熔断信号，
   拒绝新呼叫而不是无限排队。

## 四、复现

```bash
# 50 / 100 / 200 CPS（默认最小事件集）
AETHER_MIN_EVENTS=1 AETHER_CPS=50  ./scripts/sip-test.sh TestLive_SustainedCPS
AETHER_MIN_EVENTS=1 AETHER_CPS=200 ./scripts/sip-test.sh TestLive_SustainedCPS

# 对照组：event plain ALL（观察事件扇出差异）
AETHER_CPS=50 ./scripts/sip-test.sh TestLive_SustainedCPS
```

看门狗单测：

```bash
go test ./esl/ -run 'TestPoolWatchdog' -v
```
