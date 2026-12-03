# Inbound P0 协议抓包报告（v1.2.0）

> 日期：2026-12-03　环境：FreeSWITCH 1.11.1（容器）+ 抓包器（共享其网络命名空间）
> 结论：**未完成**。发现一个与设计假设冲突的事实，需要先解决才能写服务端。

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

## 五、下一步（P0 未完成的明确动作）

1. 用**真实注册软电话**作 A 腿（`SIP_SERVER` 必须用容器 IP，不是 127.0.0.1），
   通道接通后再看是否有 channel-data；
2. 抓 `socket(... )` 在**未接听**通道上的行为（`&park` 前挂 socket）；
3. 对照该版本 `mod_event_socket.c` 的 `socket_app_function` 实际实现
   （镜像内若无源码，用 `fs_cli -x "help socket"` + 官方源码 tag 比对）；
4. 若确认真机不推送 channel-data，则 **B 路线（socket server）不可行**，
   v1.2 需退回 A 路线（事件 tap + `BindUUID`），设计文档 §Inbound 要重写。

## 六、当前状态

- 抓包工具已落地并可用（`scripts/inbound-capture/`）；
- P0 判据「把 channel-data 头块格式钉死」**未达成**；
- **不进入 P1（Server 实现）**，避免在未验证的协议上写代码。
