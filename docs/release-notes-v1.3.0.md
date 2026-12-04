# Release Notes — v1.3.0（TLS 监听 + Metrics）

> 两项都是新增公开 API，按 semver 属 minor。
> 设计：[docs/design/inbound-v1.3.0.md](design/inbound-v1.3.0.md)

## 一、TLS 监听

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr:                ":8443",
    TLS:                 &tls.Config{Certificates: []tls.Certificate{cert}},
    TLSHandshakeTimeout: 10 * time.Second,
    Handler:             handler,
})
```

- 证书从 `tls.Config` 传入，**库不碰磁盘**；需要热加载就用 `GetCertificate`；
- 握手有独立超时：一个不说话的客户端不会一直占着会话额度；
- 明文客户端打 TLS 端口 → 拒绝并计入 `Stats().TLSFailures`。

### 加密边界（必须理解）

FreeSWITCH 的 `socket` 应用**只说明文 TCP**，库改不了这一点。所以真实拓扑几乎总是：

```
FS ──明文──> stunnel ──TLS──> aether inbound
```

| 拓扑 | 配置 |
|---|---|
| stunnel 终结 TLS（最常见） | `TLS: nil`，aether 只监听 `127.0.0.1:18084`，由 stunnel 对外 |
| aether 自己终结 TLS | `TLS: &tls.Config{...}`，前面需要有东西把明文转成 TLS |

**不要以为设了 `Config.TLS` 就是端到端加密**——FS 到 TLS 终结者那一段永远是明文，
只能靠同机部署或内网隔离来保护。

## 二、Metrics

```go
m := srv.Metrics()
// Active / Accepted / Completed / Rejected / Handshake / DroppedEvt / TLSFailures
```

纯值结构，零依赖——桥接 Prometheus/OTel 由调用方做，与 v1.1 的 `ClusterStats` 取舍一致。

建议告警两条：

| 指标 | 含义 |
|---|---|
| `Rejected` 持续增长 | 背压生效 = 容量不足，FreeSWITCH 的呼叫被拒 |
| `TLSFailures` 增长 | 有人在用明文打 TLS 端口（代理配错，或扫描） |

## 三、验证

| 项目 | 结果 |
|---|---|
| TLS 单元测试 | 自签证书内存生成：完整协议跑通、明文被拒、`TLSFailures` 计数、明文模式零变化 |
| TLS 真机 | `scripts/inbound-tls-live.sh`：真实 FS 呼叫经 `明文 → 代理 → TLS → aether`，5 项正向断言 + 1 项负向 |
| 覆盖率 | `inbound` 90.9% |
| 回归 | 全量 `-race`、v1.0.x 25 例、v1.2.x inbound 真机 8 项、30 分钟长稳 |

## 四、升级指引

纯新增，无破坏性变更：

```bash
go get github.com/ApocalypseJiaWei/aether@v1.3.0
```

不设 `Config.TLS` 时行为与 v1.2.1 完全一致。

## 五、已知边界

- 不做 ACME/证书自动续期；
- 不做 mTLS 策略封装（`tls.Config` 已支持，自行配置）；
- 事件通道满时仍丢最旧（v1.3.1 计划加过滤/优先级）；
- FreeSWITCH 侧无法使用 TLS（socket 应用限制）。
