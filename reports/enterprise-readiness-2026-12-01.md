# aether 企业级验收：软电话全覆盖 + 连接透明性

日期：2026-12-01
目标是让业务代码只关心通话逻辑，不关心与 FreeSWITCH 的连接。

## 一、结论

- **22 个真机用例连续两轮全绿**（FreeSWITCH 1.11.1 + baresip 1.1.0 真实 SIP 软电话）。
- 核心承诺已达成并由测试守住：**连接断了，业务看不到错误**。
  - 断链瞬间发起呼叫：`NewCall` 静默等待 **64ms** 后成功，调用方拿到的是可用连接，不是 `ErrNotConnected`。
  - 过滤器在重连后自动重放（否则业务会"莫名收不到某些事件"）。
  - 池满时在 `AcquireTimeout` 后返回可识别的 `ErrPoolFull`（803ms），而不是笼统的 ctx 超时。
  - 优雅关停等待在途通话完成，`CallsActive` 归零。

## 二、连接透明化改造（本次库改动）

| 能力 | 之前 | 现在 |
|---|---|---|
| FreeSWITCH 没起时创建池 | `NewPool` 直接失败，进程起不来 | **不失败**，后台持续重连；`WaitReady(ctx)` 可选等待 |
| 断链期间发呼叫 | `NewCall` 拿到死连接 → `Originate` 报连接错误 | **等待**健康连接（受 `AcquireTimeout` 约束），业务无感 |
| 命令无超时 | ctx 没 deadline 就永久阻塞 | `CommandTimeout`（默认 15s）兜底 |
| 服务端 filter | 重连后丢失，事件"莫名变少" | **自动重放** |
| 池状态可观测 | 只有调用数/重连数 | 新增 `Ready`、`ReadyConns`、`LastError` |
| 错误语义 | 连接错误混在 ctx 超时里 | 区分 `ErrUnavailable`（可重试）/ `ErrPoolFull` / `ErrPoolClosed` |
| 健康检查 | 无 | `Pool.Ready()` / `Pool.WaitReady(ctx)` / `Conn.Alive()` |

## 三、软电话实验室（测试基础设施）

`scripts/baresip/lab.sh` 在**一个容器**里起 N 部 baresip，与 FreeSWITCH 共享网络命名空间：

```
aether 测试进程 ──ESL:8021──> FreeSWITCH ──SIP/RTP──> baresip × N
        │  写 FIFO 驱动：/run/baresip-<ext>.in（/accept /hangup /dial）
        └── 读日志断言：/var/log/baresip-<ext>.log
```

软电话按真实使用者行为配置：

| 分机 | 行为 | 用途 |
|---|---|---|
| 1000 | auto（自动接听，可注册） | 正常通话、桥接、录音、DTMF |
| 1001 | manual（不接，等 `/accept`） | 模拟人按键接听、振铃后拒接 |
| 1002 | auto + `call_max_calls=1` | 占线 `USER_BUSY` |
| 1003 | early（只回 180/183） | 回铃音/早期媒体 |

无音频硬件：`auloop` 模块环回，媒体是真实 PCMU/RTP。

## 四、用例矩阵（22/22）

**软电话业务场景**

| 用例 | 验证点 | 实测 |
|---|---|---|
| `SIPAnswer` | 自动接听 + 真实 SIP 会话 | 应答 26ms，`PCMU`，有 `Call-ID` |
| `SIPAcceptOnDemand` | 软电话按人操作接听（`/accept`） | 振铃 → 接听 → 应答 |
| `SIPSoftphoneHangsUp` | **对端先挂断**（BYE 反向） | 收到 `HANGUP_COMPLETE`，`NORMAL_CLEARING` |
| `SIPBusy` | 软电话满载 | `USER_BUSY`，Q850 `sip:486` |
| `SIPNoAnswer` | 软电话不接 | 4.6s 后 `NO_ANSWER`，过程中有 180 振铃 |
| `SIPEarlyMedia` | 只振铃（183） | `CHANNEL_PROGRESS` + `PROGRESS_MEDIA` → `ORIGINATOR_CANCEL` |
| `SIPRegisterAndDialExtension` | 注册后按分机号呼叫 | `sofia_contact` 有真实 Contact，`user/1000` 接通 |
| `SIPBridgeTwoSoftphones` | 两部软电话互拨（`&bridge`） | `CHANNEL_BRIDGE`，两端通话 1s，正常挂断 |
| `CallBridgeApp` | `Call.Bridge()` 桥到即时应答端点 | `CHANNEL_BRIDGE` |
| `SIPRecording` | 通话录音 | `RECORD_START`，`billsec=1s` |
| `SIPDTMF` | DTMF 下发 | `send_dtmf` 执行完成 |
| `SIPConcurrent` | 并发真实 SIP 通话 | 6 通 53ms，应答 p50 26ms |

**连接透明性（企业级核心）**

| 用例 | 验证点 | 实测 |
|---|---|---|
| `TransparentReconnectWhilePlacingCall` | 断链瞬间发呼叫，业务不感知 | `NewCall` 等待 64ms 后成功 |
| `FiltersSurviveReconnect` | 断链重建后 filter 仍生效 | 重连 1 次后事件仍被正确过滤 |
| `PoolFullAndGracefulShutdown` | 容量控制 + 优雅关停 | `ErrPoolFull` 803ms；关停后 `active=0` |

**既有场景回归**

| 用例 | 验证点 |
|---|---|
| `SoftphoneCallLifecycle` | 单通全生命周期 29 条事件 |
| `ConcurrentSoftphoneCalls` | 20 通 / 2 连接 439ms（45.5 通/秒），0 泄漏 |
| `EventIsolation` | 两通并发零串扰 |
| `ReconnectRestoresEvents` | 断链后自动补订阅 |
| `HeartbeatNoFalsePositive` | 空闲 12s 零误判 |
| `RemoteHangup` / `InvalidDestination` | 对端挂断 / 非法拨号串 |

## 五、本次暴露并修掉的库缺陷

| 缺陷 | 影响 | 修复 |
|---|---|---|
| `NewCall` 的信号量等待不受 `AcquireTimeout` 约束 | 池满时业务拿到 ctx 超时而非 `ErrPoolFull` | 容量等待纳入 AcquireTimeout |
| 服务端 filter 重连后丢失 | 业务"莫名收不到事件" | Conn 记录 filter 并在重连时重放 |
| 命令无默认超时 | 丢包场景业务线程永久挂住 | `CommandTimeout`（默认 15s） |
| 池只认"有连接"，不认"连接是否健康" | 重连窗口内派发死连接 | 以 `Alive()` 判定就绪，等待而非报错 |

## 六、长期运行（可长期持有连接池吗）

**可以长期持有。池不重建，连接也不轮换**：一个 `Pool` 内部有固定 `Size` 个槽位，
槽位里的 `Conn` 一经建立便随进程存活；断线由 `Conn` 底层的 `Transport` 自己重连
（指数退避 + 心跳探活），对外仍是同一个 `Conn` 对象。因此 goroutine 数量与槽位数
挂钩，不随通话次数增长。

但本次核查发现并修复了两个长稳隐患：

| 隐患 | 后果 | 修复 |
|---|---|---|
| 事件竞态缓存 `later` 无界 | 连接订阅了 `event plain ALL`，会看到整台交换机的所有事件；每个历史 UUID 都永久驻留一份完整事件 → **长期运行内存持续增长**（万通/日 ≈ 每天数万条） | 加 TTL（默认 5s）+ 容量上限（默认 1024/连接），后台定时清扫 |
| `Close()` 期间完成的拨号无人接管 | 新连接带着 readLoop/eventLoop/心跳/重连 4 个 goroutine 永久泄漏 | 拨号 goroutine 纳入 WaitGroup，且池已关闭时立刻关闭新连接 |

同时补了一个"业务无感"细节：`Originate` 的幂等前置步骤（`api create_uuid`）在
遇到"连接刚断开"时短暂重试，避免刚好赶上重连窗口的呼叫直接失败。

**实测（真机，40 通通话 + 4 次主动断链）：**

```
goroutine: 基线 13 → 结束 13（增长 0）
池统计: ready=true readyConns=2 reconnects=12 cachedEvents=133 active=0
```

新增可观测指标：`PoolStats.CachedEvents`、`ConnStats.CachedEvents`——它是**有界**的
（连接数 × EventCacheSize），若长期单调上涨即说明有 bug，可作为长稳告警依据。

配套测试：
- `TestEventCacheBounded`：投入 5000 个不同 UUID，缓存稳定在 125 条（上限 128）
- `TestEventCacheTTL`：过期后清零
- `TestEventCacheServesSubscribeRace`：限界后竞态保护仍生效
- `TestLive_LongRunChurn`：40 通 + 4 次断链，goroutine 零增长

### 长期运行时仍需业务侧注意

- `Call.Close()` 只是释放本地资源，**不会挂断通道**；忘记 `Hangup` 会占着软电话/交换机通道。
- 需要显式 `Close()` 每个 Call，否则池容量（`sem`）不回收。
- 断链瞬间**已经在途**的通话会收到可重试错误（`DisconnectError`）；这是语义边界——
  "连接不可见"覆盖的是新建连接与后续呼叫，不覆盖已经发出的那条命令。

## 七、尚未覆盖 / 后续

- 软电话**主动拒接（486/603）**：可测（`/hangup` 在振铃态），本次未单独成例；
- DTMF 目前只验证下发执行，未校验软电话侧实际收到；
- 媒体质量（丢包/Jitter/单向音频）、注册过期重注册、24h 长稳未覆盖；
- 2 万通话/日的持续压测、内存增长观测。

## 七、复现

```bash
# 构建软电话镜像（首次）
docker build -t aether-baresip:1 -f scripts/baresip/Dockerfile .

# 全部 22 个真机用例（自动起 FreeSWITCH、软电话实验室、编译并运行）
./scripts/sip-test.sh

# 只跑连接透明性
./scripts/sip-test.sh TestLive_Transparent
./scripts/sip-test.sh TestLive_Filters

# 单元测试（无需 FreeSWITCH）
go test ./... -race
```
