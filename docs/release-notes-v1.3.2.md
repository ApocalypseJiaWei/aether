# Release Notes — v1.3.2（滚动升级 + 新构建体检）

> 背景：FreeSWITCH 侧要换构建，而集群不能停机。本版让 aether 支持
> **新旧版本并存的滚动升级**，并提供一条命令判定新构建是否可用。

## 一、滚动升级

升级期间集群里新旧 FreeSWITCH 同时在线，aether 提供三件工具：

### 1. 排水：`Cluster.Drain`

```go
_ = cluster.Drain("fs-a", true)   // 不再派新呼叫；连接与健康检查照常
// 升级 fs-a，等它重新健康
_ = cluster.Drain("fs-a", false)  // 放回轮转
```

排水中的节点仍算健康（`Ready()` 不受影响），在途通话正常结束——这正是滚动
升级需要的语义：**不中断服务，也不假装节点已死**。

### 2. 版本可见性：`Cluster.NodesInfo()`

```go
for _, n := range cluster.NodesInfo() {
    log.Printf("%s %s ready=%v draining=%v active=%d",
        n.Name, n.FSVersion, n.Ready, n.Draining, n.Active)
}
```

`FSVersion` 是短版本号（`1.12.0`），来自节点的 `api version`。
**升级是否真的落地，看这个字段，不要看进程起没起来。**

### 3. 版本约束：`WithMinFSVersion`

```go
call, node, err := cluster.Originate(ctx, req, esl.WithMinFSVersion("1.12"))
```

- 只派给 >= 1.12 的节点；
- 版本探测失败的节点**一律排除**（宁可少一个候选，也不赌它支持新行为）；
- 没有满足条件的节点时返回 `ErrVersionUnavailable`，不会静默落到旧节点。

三种失败语义可区分：

| 错误 | 含义 |
|---|---|
| `ErrRouteUnavailable (no node declares it)` | 配置错误：没有节点声明这条路由 |
| `ErrRouteUnavailable (nodes with it are unavailable)` | 故障：节点在，但都不可用 |
| `ErrVersionUnavailable (need >= 1.12)` | 滚动升级未完成：节点在，但版本不够 |

## 二、新构建体检：`scripts/fs-compat.sh`

```bash
FS_CONTAINER=your-new-fs scripts/fs-compat.sh
```

三步走，最后给结论：

1. 打印 `api version` 并取出短版本号；
2. ESL 协议自检 9 项；
3. 呼入真机 8 项（`connect` 首帧、`async full`、事件流、DTMF、挂断尾事件）。

失败会打印完整日志并以非 0 退出，可直接放进发布门禁。

## 三、测试补强

`esl` 包的薄封装（`Answer`/`Playback`/`Bridge`/`Set`/`RecordSession`/`Hangup`）
与全部会议命令构造器现在有**线级断言**，不依赖真实交换机。包覆盖率 70.5% → 81.0%。

> 写测试时发现文档/我的假设与实现有三处不一致（`ConferenceOriginate` 走 `bgapi`、
> `Connect` 是空格分隔、`SendMsg` 构造器不自带结束空行——空行由传输层补），
> 已按实现修正并把最后一条固化成独立用例。

## 四、验证

| 项目 | 结果 |
|---|---|
| 全量 `-race` | ✅ 三个包 |
| `esl` 覆盖率 | 81.0% |
| `inbound` 覆盖率 | 91.5% |
| 新 API 覆盖 | `Drain` / `NodesInfo` / `choosePlacementVersion` / 版本比较 100% |
| 体检脚本 | 对 1.11.1 跑通（版本 → 9 项 → 8 项 → 结论） |
| 文档一致性 | `scripts/docs-check.sh` 通过 |

## 五、升级指引

纯新增，无破坏性变更：

```bash
go get github.com/ApocalypseJiaWei/aether@v1.3.2
```

## 六、已知边界

- `WithMinFSVersion` 只做"最低版本"约束，不做能力矩阵（同版本不同构建的差异仍需体检脚本确认）；
- `Drain` 不主动迁移在途通话（由交换机侧决定）；
- 版本比较按 `major.minor.patch` 数字序，不处理预发布标记（`-rc1` 视作同版本）。
