# FreeSWITCH 兼容性矩阵

本文件说明 Aether 与 FreeSWITCH / Go / 操作系统的兼容范围，**哪些是实测验证的、
哪些只是预期**，以及如何在你自己的交换机上复验。

> 结论先行：**Aether v1.0.0 在 FreeSWITCH 1.11.1 上完成实测验证**（24 个真机用例 +
> 兼容性自检全部通过）。1.10.x 及更早版本预期可用但**未在本版本实测**——请用
> 第 4 节的自检命令确认后再上线。

## 接入一个新的 FreeSWITCH 构建

升级交换机前先跑体检，**不要靠读版本文档猜行为**：

```bash
FS_CONTAINER=your-new-fs scripts/fs-compat.sh
```

它会依次做完并给出结论：

| 步骤 | 内容 |
|---|---|
| 0 | 打印 `api version`，取出短版本号（写进 README 适配表用） |
| 1 | ESL 协议自检 9 项（`api`、`create_uuid`、`bgapi Job-UUID`、`event plain`、`show channels as json`、`-ERR`、头大小写…） |
| 2 | 呼入真机 8 项（`connect` 首帧、`async full` 标志、事件流、DTMF、挂断尾事件） |

任何一步失败都会打印完整日志并以非 0 退出。常见差异点已经写在脚本的结论里：
`connect` 首帧字段、事件头位置（`text/event-plain` 的正文）、`async/full` 是否生效、
挂断尾事件是否可达。

## 滚动升级（集群内新旧版本并存）

升级期间集群里会同时存在新旧构建，aether 提供三件工具：

| 能力 | 用途 |
|---|---|
| `Cluster.Drain(name, true)` | 把节点移出派单，但保持连接与健康检查；在途通话正常结束 |
| `Cluster.NodesInfo()` | 每节点 `FSVersion` / `Ready` / `Draining` / `Active`，用来确认升级是否完成 |
| `WithMinFSVersion("1.12")` | 只把呼叫派给 >= 该版本的节点；没有满足条件的节点时返回 `ErrVersionUnavailable` |

标准流程：

```go
// 1) 先排水，等在途通话结束
_ = cluster.Drain("fs-a", true)

// 2) 升级交换机，重启后等它重新健康
//    （Drain 不影响健康检查，节点恢复后仍是 draining 状态）

// 3) 确认版本已经变了再放回
for _, n := range cluster.NodesInfo() {
    if n.Name == "fs-a" && compareVersion(n.FSVersion, "1.12") >= 0 {
        _ = cluster.Drain("fs-a", false)
    }
}

// 4) 某个依赖新行为的呼叫可以提前只走新节点
call, node, err := cluster.Originate(ctx, req, esl.WithMinFSVersion("1.12"))
```

注意：`WithMinFSVersion` 会**排除版本未知的节点**（探测失败的节点）。这是刻意的——
宁可少一个候选，也不要把依赖新能力的呼叫派给一个版本不明的交换机。

## 1. 版本矩阵

### Aether × FreeSWITCH

| FreeSWITCH 版本 | 状态 | 依据 |
|---|---|---|
| **1.11.1** | ✅ **已实测** | 24 个真机用例（通话/桥接/录音/DTMF/拒接/无应答/断链恢复）+ 兼容性自检 9/9 PASS；压测 50/100/200 CPS 零失败 |
| 1.11.x（其他补丁） | 🟡 预期可用 | 同一 minor，协议无变更；建议跑一次自检确认 |
| 1.10.x | 🟡 预期可用，**未实测** | 本库依赖的 ESL 命令在 1.10 已稳定；差异处理见第 3 节 |
| 1.8 / 1.9 | 🟠 未验证 | 核心命令存在，但事件头/JSON API 细节可能有差异，必须自检 |
| ≥ 1.12 / master | 🟠 未验证 | 新版可能改变事件头或返回格式，必须自检 |
| < 1.8 | ❌ 不支持 | 缺少本库依赖的部分 事件/JSON 行为，未做兼容 |

状态含义：

- ✅ **已实测**：有可复现的真机测试记录，见 `reports/`。
- 🟡 **预期可用**：协议层面无已知差异，但没有本版本的实测记录。
- 🟠 **未验证**：可以用自检命令确认，不要默认能跑。
- ❌ **不支持**。

### Aether × Go

| Go 版本 | 状态 |
|---|---|
| 1.23 | ✅ CI 实测（`go.mod` 最低要求） |
| 1.24 | ✅ CI 实测 |
| 1.25 | ✅ CI 实测（本地真机测试也在此版本） |
| < 1.23 | ❌ 不支持（使用了 `sync.Mutex.TryLock`、`atomic.Int64` 等） |

### Aether × 操作系统

| 平台 | 状态 |
|---|---|
| Linux（容器内实测） | ✅ 真机测试与压测均在此平台 |
| macOS（开发机） | ✅ 单测 + 真机测试通过 |
| Windows | 🟠 未验证（代码未使用平台相关特性，预期可用） |

## 2. 运行时会告诉你版本

连接建立时会尽力执行一次 `api version`，结果可通过以下接口读取：

```go
st := pool.Stats()
log.Printf("FreeSWITCH %s", st.FSVersion)   // 池级（取第一个可用节点）

v := call.Conn().FSVersion()                // 连接级原始串
short := call.Conn().FSVersionShort()       // "1.11.1"
```

建议：**把 `FSVersion` 打进启动日志**，并在监控里对"未在矩阵内的版本"告警。
探测失败（老版本权限限制等）不会影响连接，只是该字段为空。

## 3. 已知的版本差异与本库的处理

| 差异点 | 现象 | 处理方式 |
|---|---|---|
| 事件头大小写 | 1.11.1 实际发送 **`Unique-Id`**（小写 d），早期版本有 `Job-UUID` / `Job-Uuid` 两种 | `HeaderCI` 大小写不敏感查找（`esl/transport.go`） |
| 异步命令错误位置 | `bgapi` 的失败在 `Reply-Text`，`api` 的在 body | 两处都检查（`esl/call.go`） |
| 失败前缀 | 除 `-ERR` 外，参数错误返回 `-USAGE` | 统一按 `-` 前缀判定失败 |
| 事件格式 | `text/event-plain`（需 URL 解码）与 `text/event-json` | 两种都解析，plain 自动解码 |
| 消息分帧 | 部分响应带 `Content-Length`，部分不带 | 两种都支持 |
| JSON API | `show channels as json` 需 1.6+ | 兼容性自检会验证它是否可用 |

## 4. 在你自己的交换机上复验

```bash
# 方式一：直接在能访问 ESL 的机器上跑
FS_ADDR=10.0.0.11:8021 FS_PASSWORD=<密码> \
  go test ./esl/ -run TestFSCompatibility -v

# 方式二：用软电话实验室（容器内跑，顺便验证 SIP 链路）
./scripts/sip-test.sh TestFSCompatibility
```

输出示例（FreeSWITCH 1.11.1 实测）：

```
FreeSWITCH 版本: 1.11.1-release+git~20260526T204126Z~c2c59645f6~64bit   (短版本 1.11.1)
检查项                      结果     说明
------------------------------------------------------------------------------
api version              PASS   1.11.1-release+git~...
api status               PASS   UP 0 years, ...
api create_uuid          PASS   74c89c06-eeb1-416f-8e93-440988a605b3
bgapi Job-UUID           PASS   881ddfa5-294b-4a8a-a723-0c21d9238b4a
event plain ALL          PASS
event plain <list>       PASS
show channels as json    PASS   JSON OK
error reply (-ERR)       PASS   -ERR ... Command not found!
event header casing      PASS   keys=Unique-Id
```

判读：

- **核心项全 PASS** → 该版本可上线（核心项：version / status / create_uuid /
  bgapi Job-UUID / event 订阅 / 错误语义）。
- 出现在矩阵外的版本会打印提示，请以检查结果为准。
- `show channels as json` 为可选项（未来状态对齐会用）。

## 5. 升级 FreeSWITCH 的推荐流程

1. 在预发环境部署新版本交换机；
2. 跑第 4 节自检，确认核心项全 PASS；
3. 跑 `./scripts/sip-test.sh`（24 个真机用例）；
4. 跑一次 1.5 倍目标 CPS 的压测（见 `reports/pre-launch-capacity-checklist.md`）；
5. 灰度上线，观察 `Reconnects`、`ResubscribeFailures`、`ReadyEventConns`、
   `FSVersion` 与 p99 应答延迟。

## 6. 不在兼容性承诺内的部分

- **SIP 媒体质量**（丢包、抖动、单向音频）：由 FreeSWITCH / RTCP 负责，本库只发 ESL 命令。
- **FreeSWITCH 自身配置**：`event_socket.conf.xml`（监听地址、ACL、密码）、
  `apply-inbound-acl`、SIP profile 参数都需要你按环境配置。
- **跨节点集群**：v1.0.0 一个 `Pool` 对应一台交换机；多节点见
  [ROADMAP](ROADMAP.md) 的 `esl.Cluster`（v1.1）。
