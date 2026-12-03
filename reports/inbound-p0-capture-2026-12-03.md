# Inbound P0 协议抓包报告（v1.2.0）

> 日期：2026-12-03　环境：FreeSWITCH 1.11.1（容器）+ 抓包器（共享其网络命名空间）
> 结论：**B 路线（socket server）在该 FreeSWITCH 构建上不成立**——两轮实验（含真实 SIP 通话）
> 均未收到任何 channel-data。建议 v1.2 退回 A 路线（事件 tap + `BindUUID`）。

## 一、抓包工具

`scripts/inbound-capture/`：连接后原样打印**字节级帧**（带时间戳、quoted、hex），
支持 `-probe <cmd>`（补 `\n\n`）与 `-raw <bytes>`（原样发送）两种探测方式。
`scripts/inbound-capture/run.sh` 一键启动容器、触发 `socket` 应用、导出结果。

## 二、实测事实（每条有原始字节或 FS 日志支撑）

### 1. FreeSWITCH 确实连接了监听器

```
[NOTICE] mod_event_socket.c:449 Trying host: 127.0.0.1:8084
抓包器: === CONNECTED from 127.0.0.1:49574
```

### 2. 连接后 **20~25 秒内收不到任何字节**

| 模式 | 抓包窗口 | 收到字节 |
|---|---|---|
| `socket(... async full)` | 6s / 8s / 20s | 0 |
| `socket(...)`（sync） | 6s | 0 |
| `socket(... full)` | 6s | 0 |
| `loopback/9196` 作 A 腿 + `async full` | 8s | 0 |

### 3. 通道结束时才收到一帧：disconnect-notice

窗口拉到 30s 后抓到 218 字节：

```
Content-Type: text/disconnect-notice
Controlled-Session-UUID: dd3c6830-31c1-4316-82e4-4e7d0176c94f
Content-Disposition: disconnect
Content-Length: 67

Disconnected, goodbye.
See you at ClueCon! http://www.cluecon.com/
```

**这一帧证明连接确实是该通道的 socket 会话**（`Controlled-Session-UUID` 指向我们的呼叫），
但它出现在通道销毁时，不是建立时。

### 4. 服务器先说话**没有**换来回应

| 服务器首帧 | 结果 |
|---|---|
| `api status\n\n` | 无回应（6s） |
| `answer\n\n` | 无回应（5s） |
| `+OK\n\n` | 无回应（25s） |
| `\n` / `\n\n` | 无回应 |

## 三、与设计假设的冲突

设计文档 §"两条技术路线"写的是：

> FreeSWITCH 的 `socket` 应用会主动连接，并**推送通道数据**（channel-data），
> 服务端据此拿到 UUID/ANI/DNIS。

实测**没有观察到这个推送**。所有模式、所有 A 腿（`null/`、`loopback`）、所有首帧组合，
都没有触发 channel-data。

## 四、可能原因（按可能性排序，待验证）

1. **A 腿端点问题**：`null/` 与 `loopback/9196` 都不是真实 SIP 通话，
   socket 应用可能在没有真实媒体/未接通的通道上不发送通道数据。
   —— 之前尝试用真实软电话验证，但软电话注册到了错误的 SIP 地址，未完成。
2. **需要应答后才发送**：socket 应用可能先阻塞等待服务器 `+OK` 之外的东西
   （例如先等一个空行握手，再在**通道 answer 之后**推送）。
3. **该构建/配置差异**：这个 FreeSWITCH 1.11.1 定制镜像的 `mod_event_socket`
   行为与常见文档不同（此前已在该镜像上发现 `public` 上下文缺失等问题）。

## 四之二、第二轮实验（2026-12-03，排除 A 腿因素）

| 实验 | 设置 | 结果 |
|---|---|---|
| 真实注册软电话作 A 腿 | ext 1010 注册到 FS 容器 IP，`auto` 接听 | 连接后 20s 仍 **0 字节** |
| 多连接抓包（排除 backlog 误判） | 并发 accept，标注连接序号 | 只有 **1 条**连接，仍 0 字节 |
| 服务器先发 `auth ClueCon` | 怀疑 socket 应用复用服务端握手 | 无回应 |
| socket 应用连 FS 自己的 8021 | 观察客户端是否先说话 | 同样静默，FS 的 ESL 服务端也在等 `auth` |
| 调试日志 | `console loglevel debug` | 只有 `Trying host`，无发送记录 |

**结论：不是 A 腿的问题，也不是抓包器的问题。**
该构建的 `socket` 应用建立连接后不发送 channel-data，只在通道销毁时发
`text/disconnect-notice`。服务器侧无论发什么（`\n`、`\n\n`、`api status`、`answer`、
`+OK`、`auth ClueCon`）都得不到回应。

## 五、下一步（P0 未完成的明确动作）

1. 用**真实注册软电话**作 A 腿（`SIP_SERVER` 必须用容器 IP，不是 127.0.0.1），
   通道接通后再看是否有 channel-data；
2. 抓 `socket(... )` 在**未接听**通道上的行为（`&park` 前挂 socket）；
3. 对照该版本 `mod_event_socket.c` 的 `socket_app_function` 实际实现
   （镜像内若无源码，用 `fs_cli -x "help socket"` + 官方源码 tag 比对）；
4. ~~若确认真机不推送 channel-data，则 B 路线不可行~~ → **已确认不可行**（本轮实验）。
   v1.2 应退回 A 路线（事件 tap + `BindUUID`），设计文档 §Inbound 需重写。

## 六、当前状态与建议

- 抓包工具已落地并可用（`scripts/inbound-capture/`），**已成为 v1.2 的资产**：
  换 FreeSWITCH 版本/配置时可一键复验；
- P0 判据「把 channel-data 头块格式钉死」**判定为不可达成**（该构建）；
- **不进入 P1（Server 实现）**；
- **建议**：v1.2 改为 A 路线（事件 tap + `InboundCall`），约 300 行、复用现有 Pool、
  真机约 1 天可验完；同时把「socket server」标记为"依赖特定 FS 构建行为，待验证"，
  不再作为 v1.2 的交付内容。
