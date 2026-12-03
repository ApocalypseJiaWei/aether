# v1.3.0 设计定稿：TLS 监听 + 指标导出

> 基线：v1.2.1。两项都是**新增公开 API**，按 semver 属 minor。

## 一、TLS 监听

### 1.1 它解决什么、不解决什么

**解决**：aether 与「TLS 终结者」之间那一段的加密。
**不解决**：FreeSWITCH 到 TLS 终结者那一段——`mod_event_socket` 的 `socket` 应用
**只做明文 TCP**，库无法改变这一点。

```
FS ──明文(TCP)──> stunnel(同机) ──TLS──> aether inbound
   ↑ 无法加密          ↑ 加密从这里开始
```

所以文档必须把「加密边界」画出来，否则使用者会误以为开了 `Config.TLS` 就端到端加密。

### 1.2 API

```go
type Config struct {
    // ... 现有字段 ...

    // TLS, when non-nil, makes the server listen with TLS. Certificates come
    // from this config (Certificates or GetCertificate); the library never
    // touches disk.
    TLS *tls.Config

    // TLSHandshakeTimeout bounds one TLS handshake. Default 10s.
    TLSHandshakeTimeout time.Duration
}
```

- `nil` = 明文，行为与 v1.2.x 完全一致；
- 证书加载、轮换由调用方负责（`GetCertificate` 支持热加载）；
- 不在库内做 ACME / 证书发现。

### 1.3 实现要点

| 点 | 做法 |
|---|---|
| 监听 | `TLS != nil` 时用 `tls.NewListener(s.ln, cfg.TLS.Clone())` |
| 超时 | 握手前 `conn.SetDeadline(now+TLSHandshakeTimeout)`，完成后清空 |
| 失败计数 | `Stats().TLSFailures`，失败连接不计入 `Accepted` |
| 证书 | 只读 `cfg.TLS`，`Clone()` 避免并发修改 |
| 关闭 | 与明文路径共用 `Shutdown`，不额外引入 goroutine |

### 1.4 参考拓扑（stunnel 配置，随文档提供）

```ini
# /etc/stunnel/aether.conf
[aether-inbound]
accept  = 0.0.0.0:8084          ; aether 监听这里（TLS）
connect = 127.0.0.1:18084       ; aether 的明文端口（仅本机）
cert    = /etc/stunnel/aether.pem
```

```go
// aether 只监听本机明文端口，TLS 由 stunnel 终结
inbound.NewServer(inbound.Config{Addr: "127.0.0.1:18084", ...})
```

> 注意：这是「TLS 由 stunnel 终结」的用法，此时 **不需要** `Config.TLS`。
> `Config.TLS` 用于「aether 自己终结 TLS」的拓扑（例如 aether 直接对外）。

### 1.5 验收

- `TLS != nil` 时无法用明文客户端连上（握手失败）；
- 自签证书 + `InsecureSkipVerify` 的测试客户端能完成 connect/answer/hangup；
- 明文模式回归：`scripts/inbound-live.sh` 全过；
- `Stats().TLSFailures` 在明文客户端打 TLS 端口时 +1。

## 二、指标导出

### 2.1 只给数字，不做 exporter

```go
type Metrics struct {
    Active        int64
    Accepted      int64
    Completed     int64
    Rejected      int64
    HandshakeFailed int64
    TLSFailures   int64
    DroppedEvents int64
}

func (s *Server) Metrics() Metrics
```

调用方桥接 Prometheus/OTel，库保持零依赖——与 `ClusterStats` 的取舍一致。

### 2.2 需要告警的两条

| 指标 | 阈值建议 | 含义 |
|---|---|---|
| `Rejected` 增长 | > 0 持续 5 分钟 | FreeSWITCH 被背压拒绝，容量不足 |
| `TLSFailures` 增长 | > 0 | 有人在打 TLS 端口但握手失败（攻击或配置错） |

## 三、范围与排期

| 版本 | 内容 |
|---|---|
| **v1.3.0** | `Config.TLS` + `TLSHandshakeTimeout` + `Stats().TLSFailures` + `Server.Metrics()` + stunnel 参考配置 |
| v1.3.1（按需） | TLS 证书热加载示例、`Metrics` 的 Prometheus 桥接示例 |

## 四、不做

- 不做 ACME/自动证书；
- 不做 mTLS 的客户端证书校验策略（`tls.Config` 已支持，调用方自行配置）；
- 不改 FreeSWITCH 侧（socket 应用不支持 TLS，改不了）。
