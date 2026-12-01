# aether 上线前容量评估清单

版本：基于 `a4682b0`（心跳/重连/看门狗/双平面/长稳加固）
适用：FreeSWITCH ESL 长连接 + 业务方长驻的 Go 服务
用法：逐项打勾，全部通过才允许上线；未通过项必须写明原因与补偿措施。

---

## 0. 一页速览

| 维度 | 本次实测结论 | 上线要求 |
|---|---|---|
| 吞吐 | 50 / 100 / 200 CPS 全部零失败（4 连接 × 100 并发） | 压测达到 **目标峰值 × 1.5 倍** 仍零失败 |
| 应答延迟 | p50 19~25ms，p99 25~32ms | p99 ≤ 200ms 或 ≤ 业务 SLA |
| 容量 | `Size × MaxCallsPerConn` | 覆盖 `峰值并发 = CPS × 平均通话时长 × 1.2` |
| 事件量 | 拆分平面 + 最小事件集：4.1 条/通（基线 113.9） | 必须开启 `EventSize ≥ 1` |
| 长稳 | 40 通 + 4 次断链，goroutine 13→13 | 连续跑 ≥ 2 小时，goroutine/RSS 无单调上涨 |
| 自愈 | 心跳（秒级）→ 重连（指数退避）→ 看门狗（默认 2 分钟） | 三类故障演练全部自动恢复 |

---

## 1. 容量估算（先算，再配）

### 1.1 公式

```
峰值并发  C = 目标 CPS × 平均通话时长(秒) × 峰值系数(建议 1.2~1.5)
池容量    = Size × MaxCallsPerConn ≥ C × 1.3（留 30% 余量）
事件速率  ≈ CPS × 每通事件数 × 事件连接数
命令速率  ≈ CPS × 3（create_uuid / originate / hangup）
goroutine ≈ 基线(约 20) + 峰值并发 × 1（每个 Call 一个转发 goroutine）
```

### 1.2 对照表（每通事件数按最小事件集 ≈ 4~10 计）

| 目标 CPS | 平均通话 | 峰值并发 C | 建议 Size × MaxCalls | 事件/秒（拆分+最小集） | 命令/秒 |
|---|---|---|---|---|---|
| 10 | 60s | 720 | 10 × 100 | ≈ 60 | 30 |
| 50 | 60s | 3600 | 30 × 150 | ≈ 300 | 150 |
| 50 | 120s | 7200 | 60 × 150 | ≈ 300 | 150 |
| 200 | 30s | 7200 | 60 × 150 | ≈ 1,200 | 600 |
| 200 | 120s | 28,800 | 200 × 150 | ≈ 1,200 | 600 |

> 注意：**CPS 不是瓶颈，`CPS × 通话时长` 才是**。50 CPS 配 30s 通话只要 1500 并发，
> 但配 120s 通话就要 7200。

### 1.3 填写模板

```
目标峰值 CPS：______    平均通话时长：______ 秒    峰值系数：______
→ 峰值并发 C = ______
→ 池容量（Size × MaxCallsPerConn）= ______ ≥ C × 1.3
→ 预留扩容空间（FreeSWITCH 侧 sip-profile 并发上限、端口、FD）：______
```

---

## 2. 配置基线（照抄即可，逐项确认）

```go
pool, err := esl.NewPool(ctx, esl.PoolConfig{
    Addr:     "10.0.0.10:8021",
    Password: os.Getenv("FS_ESL_PASSWORD"), // 不入库

    Size:            30,  // = 峰值并发 / MaxCallsPerConn（见第 1 节）
    MaxCallsPerConn: 150, // 单连接承载上限；过高会让单连接故障影响面变大
    EventSize:       1,   // ★ 必开：把事件面拆出去，事件量降 N 倍

    // ★ 高 CPS 必配：只订阅业务真正用到的事件
    Events: []string{
        "CHANNEL_CREATE", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE",
        "CHANNEL_PROGRESS", "CHANNEL_PROGRESS_MEDIA", "CHANNEL_BRIDGE",
        "CHANNEL_EXECUTE_COMPLETE",
    },

    AcquireTimeout: 5 * time.Second,  // 背压：容量不足时快速失败，不无限排队
    CommandTimeout: 10 * time.Second, // 单条命令兜底，避免业务线程挂死
    ConnectTimeout: 5 * time.Second,

    WatchdogUnhealthy: 2 * time.Minute, // 自愈失效时兜底
    WatchdogInterval:  5 * time.Second,

    Reconnect: &esl.ReconnectConfig{InitialDelay: 200 * time.Millisecond, MaxDelay: 5 * time.Second},
    TCP: &esl.TCPConfig{
        DialTimeout: 3 * time.Second,
        Heartbeat:   esl.HeartbeatConfig{Idle: 45 * time.Second, Timeout: 5 * time.Second, MaxFailures: 3},
    },
    Logger: logger,
})
```

| 参数 | 为什么这么配 | 配错会怎样 |
|---|---|---|
| `EventSize: 1` | 事件按连接投递，N 条连接 = N 倍事件量 | CPU/带宽随连接数线性放大 |
| `Events` 白名单 | 同上，去掉不关心的事件 | `ALL` 下每通 113.9 条 vs 4.1 条 |
| `Size × MaxCallsPerConn` | 覆盖峰值并发 | 不足 → `ErrPoolFull` 比例飙升 |
| `AcquireTimeout` | 把"排队"变成可观测的失败 | 0（默认）会无限阻塞，雪崩时拖死调用方 |
| `CommandTimeout` | 防单条命令挂死业务协程 | 不配则依赖调用方传 deadline |
| `WatchdogUnhealthy` | 兜住 transport 自愈失效 | 不配则可能永久卡在坏连接上 |
| `MaxCallsPerConn` | 单连接故障影响面 | 太大 → 一条连接断，几十通电话同时受影响 |

---

## 3. 上线前验证清单

### A. 静态与单测（10 分钟）

- [ ] `go test ./... -race` 全绿
- [ ] `go vet ./...` 无输出
- [ ] `go test ./esl/ -run 'TestPoolWatchdog|TestEventCache|TestPoolAcquire' -race` 全绿
- [ ] 业务代码里 **每个 `NewCall` 都有配对的 `Close()`**（`Close` 不挂断也不自动回收）
- [ ] 业务代码里 **每个已接通的通话都有 `Hangup`**（`Close` 只释放本地资源）
- [ ] `err` 分支正确处理 `ErrPoolFull`（背压）与 `ErrUnavailable`（可重试）

### B. 真机功能回归（30 分钟）

- [ ] `docker build -t aether-baresip:1 -f scripts/baresip/Dockerfile .`
- [ ] `./scripts/sip-test.sh` → **24 例全通过**
- [ ] 用**你们自己的**测试环境重复一次：`FS_ADDR=<你们的地址> go test ./esl/ -run 'TestLive_SIPAnswer' -v`

### C. 容量压测（1 小时，必须做）

- [ ] 按第 1 节算出目标 CPS，先跑 **1.0 倍**：

```bash
AETHER_EVENT_CONNS=1 AETHER_MIN_EVENTS=1 AETHER_CPS=<目标> AETHER_CPS_DURATION=10 \
  ./scripts/sip-test.sh TestLive_SustainedCPS
```

- [ ] 再跑 **1.5 倍**（应对大促/重试风暴）
- [ ] 通过标准（三项同时满足）：

| 指标 | 标准 |
|---|---|
| 失败率 | 0（或 < 0.1% 且全部为可控错误） |
| 实际吞吐 | ≥ 目标 CPS 的 95% |
| 应答 p99 | ≤ 200ms 或满足业务 SLA |

- [ ] 压测期间观察 FreeSWITCH 侧：CPU、`show channels count`、ESL 连接数、RTP 端口占用
- [ ] 压测结束 `CallsActive == 0`（无槽位泄漏）

### D. 故障演练（30 分钟，逐项）

| 演练 | 操作 | 期望 | 通过标准 |
|---|---|---|---|
| D1 单条连接断开 | `fs_cli -x "sofia profile internal restart"` 或直接断 TCP | 重连成功，新呼叫正常 | `Reconnects` +1，`ResubscribeFailures` 不增 |
| D2 FreeSWITCH 重启 | `docker restart <fs>` | 期间呼叫失败，恢复后自动可用 | 恢复后 30s 内 `Ready=true` |
| D3 交换机卡死 | `docker pause <fs>` 10s 后 unpause | 心跳判死 → 重连 → 恢复 | 15s 内恢复；看门狗替换 ≤ 1 次 |
| D4 池满 | 人为把并发压到容量上限 | 返回 `ErrPoolFull`，不挂死 | 返回耗时 ≈ `AcquireTimeout` |
| D5 事件面单独断 | 断开事件连接所在 TCP | 事件订阅自动恢复 | 后续呼叫仍能收到事件 |

> D3/D5 需要能操作容器或 iptables；无权限时至少完成 D1/D2/D4。

### E. 长稳（≥ 2 小时，可在预发跑）

- [ ] 30% 目标压力持续跑 2 小时
- [ ] 通过标准（对比起点）：

| 指标 | 标准 |
|---|---|
| goroutine 数 | 波动 ≤ ±20%，无单调上涨 |
| RSS / 堆内存 | 无单调上涨（`CachedEvents` 有界） |
| `ErrPoolFull` 比例 | < 1% |
| `p99` 应答延迟 | 无随时间恶化 |
| `WatchdogReplacements` | 0 |

---

## 4. 运行时监控（上线后必须接）

### 4.1 指标与告警

采集：每 10~15 秒调一次 `pool.Stats()` 上报 Prometheus（示例见 4.3）。

| 指标 | 来源 | 告警阈值 | 处置 |
|---|---|---|---|
| `esl_pool_ready` | `Stats().Ready` | 连续 10s = 0 | **P1**：查 FS 可达性/ACL/密码 |
| `esl_ready_conns` | `Stats().ReadyConns` | < `Size` 的 50% 持续 1min | P2：单机网络或 FS 过载 |
| `esl_ready_event_conns` | `Stats().ReadyEventConns` | = 0 持续 5s | **P1**：事件面不可用（呼叫收不到事件） |
| `esl_calls_active` | `Stats().CallsActive` | > 容量 80% 持续 5min | P2：准备扩容 |
| `esl_pool_full_ratio` | 业务侧统计 `ErrPoolFull` | > 1% 持续 5min | P2：扩容或限流 |
| `esl_unavailable_ratio` | `ErrUnavailable` 比例 | > 0.1% | P1：连接不可用 |
| `esl_answer_p99` | 业务埋点（originate→answer） | > 500ms 或 > 基线 5 倍 | P2：FS 或链路劣化 |
| `esl_reconnects_total` | `Stats().Reconnects` | 5 分钟增量 > 5 | P2：网络抖动/FS 重启 |
| `esl_resubscribe_failures_total` | `Stats().ResubscribeFailures` | 增量 > 0 | **P1**：连接在但收不到事件 |
| `esl_watchdog_replacements_total` | `Stats().WatchdogReplacements` | 增量 > 0 | P2：transport 自愈失效，查根因 |
| `esl_cached_events` | `Stats().CachedEvents` | 持续上涨不回落 | P2：疑似 bug（应有界） |
| `esl_events_per_call` | `ΔEventsReceived / 呼通数` | > 50 | P3：事件订阅太宽 |
| `process_goroutines` | `runtime.NumGoroutine()` | 较基线 +50% 持续 10min | P2：疑似泄漏 |
| `process_rss` | 进程 RSS | 单调上涨 20% | P2：疑似泄漏 |

### 4.2 Go 健康检查端点（可直接抄）

```go
func (s *Service) healthz(w http.ResponseWriter, r *http.Request) {
    st := s.pool.Stats()
    ok := st.Ready && st.ReadyEventConns > 0
    code := http.StatusOK
    if !ok {
        code = http.StatusServiceUnavailable
    }
    w.WriteHeader(code)
    _ = json.NewEncoder(w).Encode(st)
}
```

> 注意：`Ready=false` 时**不要**让进程退出（库会自愈），健康检查失败让负载均衡摘流量即可。

### 4.3 业务侧最小埋点（建议）

```go
t0 := time.Now()
call, err := pool.NewCall(ctx)
if err != nil {
    metrics.Errors.WithLabelValues(classify(err)).Inc() // ErrPoolFull / ErrUnavailable / other
    return err
}
defer call.Close()
...
answerLatency.Observe(time.Since(t0).Seconds())
```

---

## 5. 故障处置手册

| 现象 | 最可能原因 | 处置 |
|---|---|---|
| `Ready=false` 持续 | FS 挂了 / ACL / 密码错 / 端口不通 | 查 `LastError`；从容器内 `fs_cli -x status` |
| `ErrPoolFull` 飙升 | 容量不足（并发随通话时长涨） | 扩容 `Size`；或缩短通话；或限流 |
| 有连接但收不到事件 | `ResubscribeFailures` 增长 | 查事件订阅是否被 FS 拒绝；看 `ReadyEventConns` |
| 延迟突增但无错误 | FS 过载 / 事件洪峰 | 查 `EventsReceived/通` 是否异常放大、FS CPU |
| 内存缓慢上涨 | 缓存/订阅泄漏 | 查 `CachedEvents`、goroutine、`subscribers` 数量 |
| 只有部分呼叫异常 | 单条连接劣化 | 查 `ReadyConns < Size`；看门狗会在 2min 后替换 |

---

## 6. Go / No-Go 决策表

| # | 门禁项 | 通过条件 | 结果 |
|---|---|---|---|
| 1 | 单元测试 | `go test ./... -race` 全绿 | ☐ |
| 2 | 真机回归 | 24 例全通过 | ☐ |
| 3 | 1.0× 压测 | 失败率 0，吞吐 ≥95% | ☐ |
| 4 | 1.5× 压测 | 失败率 < 0.1% | ☐ |
| 5 | 故障演练 | D1/D2/D4 必过，D3/D5 尽力 | ☐ |
| 6 | 长稳 2h | goroutine/RSS 无单调上涨 | ☐ |
| 7 | 监控 | 4.1 中 P1/P2 指标全部接入并配告警 | ☐ |
| 8 | 资源核对 | FD、RTP 端口、FS profile 并发上限均有余量 | ☐ |
| 9 | 凭据 | ESL 密码走环境变量/密钥管理，不入库 | ☐ |
| 10 | 回滚预案 | 可降级为直连 `esl.Dial` 或重启进程 | ☐ |

**任一项 ☐ 未勾选 → No-Go。**

---

## 7. 已知边界（不要指望库替你做的事）

1. **`Call.Close()` 不挂断通道**：必须显式 `Hangup`，否则通道留在交换机上。
2. **断链瞬间在途的命令会失败**：返回 `DisconnectError`/`ErrUnavailable`，属可重试；库只保证"新建连接与后续呼叫无感"。
3. **断链期间的事件会丢**：ESL 不补发；需要状态对齐的业务（如分机占用）应在重连后自行对账（`show channels as json`）。
4. **`ErrPoolFull` 是背压不是 bug**：不要靠调大 `AcquireTimeout` 掩盖容量不足。
5. **事件面单连接是单点**：它自带心跳/重连/看门狗，但断线期间事件中断；>500 CPS 时再考虑按 UUID 分片。
6. **未覆盖**：SIP 层 QoS（丢包/抖动）、FS 集群多活、跨机房容灾。

---

## 8. 附录：本次实测数据（可直接引用）

环境：FreeSWITCH 1.11.1 + baresip 1.1.0（真实 SIP/RTP）+ Go 1.25，单机容器。

| 场景 | 结果 |
|---|---|
| 50 CPS × 10s（4 连接，最小事件集） | 500 通 0 失败，49.9/s，p50 24ms，p99 28ms |
| 100 CPS × 10s | 1000 通 0 失败，99.9/s，p99 28ms |
| 200 CPS × 10s | 2000 通 0 失败，199.5/s，p99 25ms |
| 事件量（4 连接 + ALL） | 113.9 条/通 |
| 事件量（4 连接 + 最小集） | 16.4 条/通 |
| 事件量（1 事件连接 + ALL） | 27.5 条/通 |
| 事件量（**1 事件连接 + 最小集**） | **4.1 条/通** |
| 长跑（40 通 + 4 次断链） | goroutine 13→13，重连 12 次，`CachedEvents` 133 |
| 冻结 7s 恢复 | 冻结窗口内失败，解冻后 2 条连接各重连 1 次，`ResubscribeFailures=0` |
| 断链瞬间发呼叫 | `NewCall` 静默等待 64ms 后成功 |

复现命令见 `reports/watchdog-and-capacity-2026-12-01.md` 与 `reports/enterprise-readiness-2026-12-01.md`。
