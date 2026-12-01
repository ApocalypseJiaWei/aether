# Aether × FreeSWITCH 集中测试报告

日期：2026-12-01
被测代码：`e7ae8c7 feat: 心跳保活 + 重连正确性` + 本报告同批的真机测试用例

## 一、环境

| 项 | 值 |
|---|---|
| FreeSWITCH | Version 1.11.1-release+git~20260526T204126Z~c2c59645f6~64bit |
| 容器镜像 | `freeswitch-custom:v1.11.1`（含专用 ESL 测试拨号方案） |
| Go | go1.25.12 darwin/arm64 |
| 测试位置 | 交叉编译为 linux/arm64，在**共享 FreeSWITCH 网络命名空间**的旁挂容器内运行 |

### 为什么要在旁挂容器里跑

macOS 宿主到容器 ESL 的通路不可用：宿主 `127.0.0.1:8021` 被进程外的遗留监听占用（连接立即 EOF），
而容器内 ESL 的 `apply-inbound-acl=domains` 只放行容器网段。
用 `docker run --network container:freeswitch` 起一个旁挂容器，测试进程与 FreeSWITCH 处于同一网络命名空间，
`127.0.0.1:8021` 直接命中 ESL；同时宿主执行 `docker pause` 冻结 FreeSWITCH 时，测试进程不会被一起冻结——
这正是验证「心跳检测 → 重连 → 恢复」所必需的条件。

## 二、软电话对端怎么模拟

镜像内没有 SIP 客户端（无 pjsua / sipp / linphone），因此「软电话」侧用两种等价手段：

| 手段 | 覆盖的软电话行为 |
|---|---|
| `originate null/ &park` | 摘机、立即应答（实测 3~23ms）、由 ESL 全权控制（放音/录音/变量/挂断） |
| `originate null/ &playback(<wav>)` | 对端先挂机（应用跑完由交换机侧挂断） |

> 不用 `loopback/9196`：该扩展只跑 `echo`、不主动 `answer`，A 腿要等约 **10.8s** 才收到
> `CHANNEL_ANSWER`（这是交换机侧行为，不是库的问题）。`loopback/9180`/`5000` 在本镜像里同样不产生可用的应答。
> 另外 `AsyncOriginate=false`（零值）走同步 `api originate`，会把连接写锁占用到整通电话结束；
> 本测试全部使用异步模式，这也是软电话应有的语义。

## 三、用例与结果（8/8 通过）

| # | 用例 | 结果 |
|---|---|---|
| 1 | `TestLive_SoftphoneCallLifecycle` 单通完整通话：摘机→应答→设变量→回读→放音→挂断 | 应答 4~23ms，挂断 23~26ms，**29 条事件**，原因 `NORMAL_CLEARING` |
| 2 | `TestLive_ConcurrentSoftphoneCalls` 并发通话 | 20 通/2 连接：452ms，p50 34ms / p95 64ms / max 73ms；100 通/4 连接：672ms，p50 153ms / p95 215ms / max 235ms |
| 3 | `TestLive_EventIsolation` 两通并发互不串扰 | 无任何跨通话事件（按 Unique-ID / Caller-Unique-ID 双重校验） |
| 4 | `TestLive_ReconnectRestoresEvents` 交换机主动断链 | 重连 1 次，`ResubscribeFailures=0`，重连后通话正常 |
| 5 | `TestLive_HeartbeatNoFalsePositive` 空闲 12s（心跳阈值压到 1.5s） | 误判重连 0 次 |
| 6 | `TestLive_RemoteHangup` 对端先挂断 | 收到 `CHANNEL_HANGUP_COMPLETE`，原因 `NORMAL_CLEARING`，billsec 3s |
| 7 | `TestLive_InvalidDestination` 非法拨号串 | 正确返回错误（`-USAGE`），不再被当成成功吞掉 |
| 8 | `TestLive_FreezeDuringLoad` 运行中冻结 FreeSWITCH | 见下节 |

关键事件序列（单通，29 条）：
`CHANNEL_CREATE → CHANNEL_ORIGINATE → CHANNEL_OUTGOING → CHANNEL_ANSWER → CHANNEL_PARK →
CHANNEL_EXECUTE/EXECUTE_COMPLETE ×3 → PLAYBACK_START → CHANNEL_HANGUP → PLAYBACK_STOP →
CHANNEL_UNPARK → CHANNEL_HANGUP_COMPLETE`（另有 `CHANNEL_STATE`×6、`CALL_UPDATE`、`CHANNEL_CALLSTATE`×2、`PRIVATE_COMMAND`×3）

## 四、压测数据

| 规模 | 连接数 | 总耗时 | 吞吐 | 应答延迟 p50 / p95 / max | 事件总数 | 平均事件/通 | 结束状态 |
|---|---|---|---|---|---|---|---|
| 20 通 | 2 | 452ms | 44.3 通/秒 | 34 / 64 / 73 ms | 505 | 25.2 | `CallsActive=0`，0 泄漏 |
| 100 通 | 4 | 672ms | 148.9 通/秒 | 153 / 215 / 235 ms | 2525 | 25.2 | `CallsActive=0`，0 泄漏 |

`CallsCreated` 增量与发起数完全一致；`Reconnects=0`、`ResubscribeFailures=0`。

## 五、冻结-恢复（心跳 + 重连的核心验证）

做法：测试持续每秒发起 5 通通话，宿主在中途 `docker pause freeswitch` 7 秒后 `docker unpause`。
心跳参数压到 `Idle=2s / Timeout=1s / MaxFailures=2`。

```
 1s  ok=5  fail=0   重连=0  █████
 2s  ok=5  fail=0   重连=0  █████
 ...
 9s  ok=5  fail=0   重连=0  █████
10s  ok=0  fail=5   重连=0  ·····      ← 冻结生效，在途命令全部失败
11s  ok=0  fail=5   重连=0  ·····
12s  ok=5  fail=0   重连=2  █████      ← 解冻后两条连接各重连一次，立即恢复
13s  ok=5  fail=0   重连=2  █████
 ...
35s  ok=5  fail=0   重连=2  █████
```

最终：累计 175 通，`Reconnects=2`，`ResubscribeFailures=0`，`CallsActive=0`（无槽位泄漏）。

结论：TCP 层健康、应用层卡死时，只能靠应用层探活发现；本实现能检测到、能重连、能恢复事件订阅，
且恢复后不再反复抖动。冻结窗口内**在途命令按预期失败**（ESL 无请求 ID，无法跨连接续做，属已知限制）。

## 六、本次测试顺带修掉的库缺陷

| 缺陷 | 影响 | 修复 |
|---|---|---|
| `OriginateRequest.Timeout` 只赋默认值，从没写进命令 | 无应答超时形同虚设 | 写入 `originate_timeout=N` |
| 异步 originate 的错误在 `Reply-Text`，代码只查 `Body` | 拨号失败被当成成功 | 同时检查 `Reply-Text` |
| 只认 `-ERR` 前缀 | `-USAGE`（参数非法）等被漏判 | 统一按 `-` 前缀判定 |

## 七、仍未覆盖 / 已知限制

- **无真实 SIP 信令**：镜像无 SIP UA，未验证 REGISTER/INVITE/RTP。RTP 只到交换机内部（null 端点无真实媒体口），
  媒体能力通过 `PLAYBACK_START/STOP` 事件与 `playback` 应用执行间接验证。
- **异步失败的事件关联**：`bgapi` 失败时 FreeSWITCH 只发 `BACKGROUND_JOB`，其 `Job-UUID` 目前没有被
  `Call` 跟踪，调用方无法从事件上得知「这通电话为什么没接通」——建议后续把 Job-UUID 纳入路由（P1）。
- **冻结窗口内的在途命令**：会以 `ctx` 超时失败，需要调用方重试（P1：按连接代次做响应路由可缓解）。
- 未做 24h 长稳/内存增长观测（`c.later` 无界增长问题仍在，P1）。

## 八、复现

```bash
docker start freeswitch                      # 启动测试用 FreeSWITCH

# 全部真机用例
./scripts/live-test.sh

# 压测 100 通 / 4 连接
AETHER_LIVE_CALLS=100 AETHER_LIVE_CONNS=4 ./scripts/live-test.sh TestLive_Concurrent

# 冻结-恢复（另开终端配合）
AETHER_FREEZE_TEST=1 ./scripts/live-test.sh TestLive_FreezeDuringLoad
docker pause freeswitch; sleep 7; docker unpause freeswitch
```

单测/回归（无需 FreeSWITCH）：

```bash
go test ./... -count=1 -race
```
