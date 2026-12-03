# v1.2.1 设计（inbound 加固 + 版本归属取舍）

> 日期：2026-12-03　基线：v1.2.0
> 本文回答两个问题：**v1.2.1 该装什么**，以及**TLS 放哪个版本**。

## 一、先解决一个版本归属问题

原讨论是「v1.2.1 加 TLS」。按语义化版本这是错的：

| 变更 | 类型 | 允许的版本位 |
|---|---|---|
| `Config.TLS *tls.Config` 新字段 | **新增公开 API** | minor（1.3.0） |
| 覆盖率、压测、错误信息、文档 | 无 API 变更 | patch（1.2.1） |

**结论：TLS 归 v1.3.0，v1.2.1 只做不改 API 的加固。**
如果你更希望尽早上 TLS，那就直接把版本定为 1.3.0——不要用 patch 号装 feature，
否则使用者按 semver 判断「升级无风险」就会踩到新配置项。

## 二、v1.2.1 范围（patch，无 API 变更）

### 2.1 必须先做的（来自 v1.2.0 的已知边界）

| # | 项 | 现状 | 目标 |
|---|---|---|---|
| 1 | 100+ 并发验证 | 只测到 50 | 100 与 200 并发各跑一轮，记录 goroutine/堆/丢弃 |
| 2 | 30 分钟长稳 | v1.1.0 起就欠着 | 30 分钟混合负载，goroutine 与 RSS 无单调上涨 |
| 3 | `inbound` 覆盖率 | 86% | ≥ 90%，重点补错误分支 |
| 4 | 错误信息可读性 | `inbound: command rejected: -ERR ...` 已含原因 | 补「哪个命令失败」的上下文 |

### 2.2 顺带清理

- `scripts/inbound-load.sh` 增加 `CALLS=100/200` 档位与结果落盘；
- `scripts/inbound-live.sh` 增加「无效路由/拒绝」负向断言；
- README 的 Inbound 章节补一段「容量算法」（一通一连接，按 fd 规划）。

## 三、v1.3.0 设计草案：TLS

### 3.1 为什么要

inbound 监听端口**能控制通话**：谁连上来，谁就能对那条通道 answer/playback/bridge/hangup。
跨网段、跨 VPC、甚至公网中继场景下，明文 TCP 等于把电话控制权敞开。

### 3.2 API（拟）

```go
type Config struct {
    // ... 现有字段 ...
    TLS *tls.Config // 非空即启用 TLS 监听
}
```

- 只加一个字段，`nil` 表示明文（向后兼容）；
- 证书加载交给调用方（`tls.Config` 里放 `Certificates` 或 `GetCertificate`）；
- 不在库内做 ACME / 证书热加载。

### 3.3 与 FreeSWITCH 侧的配合

`socket` 应用本身**不支持 TLS**（`mod_event_socket` 的 socket app 只做明文 TCP）。
所以 TLS 必须由中间层提供：

| 方案 | 做法 | 取舍 |
|---|---|---|
| **A. stunnel/socat 代理**（推荐） | FS → 本机 stunnel(明文) → stunnel(TLS) → 我们的服务端 | 零改造、运维熟悉；多一跳进程 |
| B. 库内 TLS + FS 侧不加密 | 无意义（FS 到 TLS 边界仍是明文） | ❌ |
| C. 换用 SIP over TLS + 库内 TLS | 与 socket app 无关，解决的是信令层 | 另行评估 |

**结论：库支持 TLS 监听，但网关侧的加密边界要由 stunnel/代理承担**；
文档必须讲清楚这一点，否则使用者会误以为「开了 TLS 就端到端加密」。

### 3.4 验收

- `Config.TLS` 非空时用 `tls.Listen`，握手失败计入 `Stats().TLSFailures`；
- 真机：FS → stunnel → 库(TLS) 全链路接起 + 挂断通过；
- 明文模式行为零变化（回归 `scripts/inbound-live.sh`）。

## 四、v1.3.0 另一项：指标导出

| 指标 | 类型 | 来源 |
|---|---|---|
| `aether_inbound_active` | Gauge | `Server.Stats().Active` |
| `aether_inbound_accepted_total` | Counter | `Accepted` |
| `aether_inbound_rejected_total` | Counter | `Rejected` |
| `aether_inbound_dropped_events_total` | Counter | `DroppedEvt` |
| `aether_cluster_uncertain_total` | Counter | `ClusterStats.UncertainCalls`（应恒 0 并告警） |

不引入第三方依赖：提供一个 `Metrics()` 返回纯值结构，由调用方桥接 Prometheus/OTel。
这与 v1.1 的「不做 exporter、只暴露数字」保持一致。

## 五、排期

| 版本 | 内容 | 目标日期 |
|---|---|---|
| **v1.2.1** | 本节 §2（压测/长稳/覆盖率/错误信息），patch | 2026-12-04 |
| **v1.3.0** | TLS 监听（§3）+ 指标导出（§4） | 2026-12-05 ~ 12-08 |

## 六、未决问题（需要决策）

| # | 问题 | 建议 |
|---|---|---|
| 1 | TLS 是否值得进 v1.3.0 | **值得**，但必须同时给 stunnel 参考配置；否则只加密了半截 |
| 2 | 是否提供 `Server.Metrics()` 纯值接口 | **提供**，零依赖，与现有 `Stats()` 风格一致 |
| 3 | 长稳是否放宽到 2 小时 | 先用 30 分钟过门禁，2 小时放 v1.3 发布前 |
