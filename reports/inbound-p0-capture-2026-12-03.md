# Inbound P0 协议抓包报告（v1.2.0）

> 日期：2026-12-03　环境：FreeSWITCH 1.11.1（容器）+ 抓包器（共享其网络命名空间）
> **结论（已修正）：B 路线可行，协议已钉死。**
> 前两轮实验的"不推送"是因为我们**漏了第一条命令 `connect`**：outbound socket 是
> **服务端先说话**，且第一条必须是 `connect`，FreeSWITCH 才会回 `CHANNEL_DATA`。
> 依据：[FreeSWITCH 官方手册第 47 章 Outbound Event Socket](https://developer.signalwire.com/freeswitch/programming/esl-outbound/)。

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

## 四之三、第三轮：查阅官方文档后补上 `connect`，协议当场拿到

官方手册（第 47 章）明确写：

> Your first command is `connect`. In response, FreeSWITCH builds a `CHANNEL_DATA`
> event populated with the channel's caller profile and all its variables, and
> serializes it back to you.

实测（`-probe connect`，真实软电话 1010）：

```
=== SEND "connect"
=== RECV 8192 bytes + 941 bytes（帧共 9133 字节）
Event-Name: CHANNEL_DATA
...
Channel-Unique-ID: 8780a6b6-7b1a-4a53-8a99-73ef61b82997
Caller-Unique-ID: 8780a6b6-7b1a-4a53-8a99-73ef61b82997
Channel-Destination-Number: 1010-0xaaaadc39e5e0
Channel-Caller-ID-Number: 1010-0xaaaadc39e5e0
Channel-Context: default
Channel-Name: sofia/internal/1010-...%40192.168.215.2%3A5090
Channel-State: CS_EXECUTE / Channel-Call-State: ACTIVE / Answer-State: answered
...
Content-Type: command/reply
Reply-Text: %2BOK%0A
Socket-Mode: static
Control: single-channel
```

### 协议要点（P1 实现依据）

1. **服务端先说话**，第一条命令必须是 `connect`（不带参数）；
2. 回复是**一个帧**：`Key: Value` 逐行，值做 URL 编码（`%3A`=冒号、`%2B`=`+`），
   以 `Content-Type: command/reply` 开头的那一小段结尾 + 空行；
3. 帧里直接给出 `Channel-Unique-ID` / `Caller-Unique-ID`（= 通道 UUID）、
   主被叫号码、context、通道名、状态与全部 `variable_*`；
4. `Socket-Mode` / `Control` 回报拨号串里的 `async` / `full` 标志；
5. 后续控制：`myevents`（订阅本通道事件）、`sendmsg`（`call-command: execute` +
   `execute-app-name` / `execute-app-arg`）、`getvar`、`linger` / `nolinger`。

### 一个待确认的细节

本轮用 `originate user/1010 &socket(127.0.0.1:8084 async full)` 调用，
但回复里是 `Socket-Mode: static` + `Control: single-channel`——说明 `async/full`
标志在 `&socket(...)` 这种 originate 写法里被丢了。真实部署应走 dialplan
`<action application="socket" data="host:port async full"/>`，P1 需要分别验证两种调用方式。

## 五、下一步（P0 未完成的明确动作）

1. 用**真实注册软电话**作 A 腿（`SIP_SERVER` 必须用容器 IP，不是 127.0.0.1），
   通道接通后再看是否有 channel-data；
2. 抓 `socket(... )` 在**未接听**通道上的行为（`&park` 前挂 socket）；
3. 对照该版本 `mod_event_socket.c` 的 `socket_app_function` 实际实现
   （镜像内若无源码，用 `fs_cli -x "help socket"` + 官方源码 tag 比对）；
4. ~~若确认真机不推送 channel-data，则 B 路线不可行~~ → **已推翻**：B 路线可行（见四之三）。
   原判断错误源于漏发 `connect`，已修正。

## 六、当前状态与结论

- P0 判据「把 channel-data 头块格式钉死」：**达成**（协议见四之三，含官方文档依据）；
- 抓包工具 `scripts/inbound-capture/` 保留为 v1.2 资产，换 FS 版本可一键复验；
- **结论：v1.2 采用 FS 的 socket-app 协议（B 路线）**，P1 可直接开工；
- 遗留待确认：`async`/`full` 标志在 dialplan 写法下是否生效（P1 第一步验）。
