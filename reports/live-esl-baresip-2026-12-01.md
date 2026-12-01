# 闭环测试：aether × FreeSWITCH × baresip（真实 SIP 软电话）

日期：2026-12-01
被测代码：`e7ae8c7`（心跳保活 + 重连正确性）、`e1e3cdc`（originate 失败判定）

## 一、结论

用容器内的 baresip 作为真实 SIP 软电话，可以完整闭环：
**aether 通过 ESL 发起呼叫 → FreeSWITCH 用 SIP 拨 softphone → softphone 接听/不接/振铃 →
SIP 事件回到 FreeSWITCH → aether 收到 CHANNEL_* 事件并完成挂断、取到挂断原因。**

5 个用例全部通过，无需人工干预，`scripts/sip-test.sh` 一条命令可复现。

## 二、拓扑

```
 aether 测试进程 ──ESL 8021──> FreeSWITCH ──SIP/RTP──> baresip(auto)   1000:5080  注册为分机
 (Go, 旁挂容器)                     │                   baresip(manual) 1001:5081  不接听
                                    │                   baresip(early)  1002:5082  只回 180/183
                                    └── CHANNEL_* 事件 ──> aether
```

三者**共用 FreeSWITCH 的网络命名空间**（`--network container:freeswitch`）：

- ESL、SIP、RTP 全部走 `127.0.0.1` / 容器自身 IP，不依赖宿主的端口映射；
- 宿主 `docker pause` 冻结 FreeSWITCH 时，测试进程不会被一起冻结（心跳/重连场景需要）。

## 三、环境

| 项 | 值 |
|---|---|
| FreeSWITCH | 1.11.1-release (git c2c5964) |
| baresip | 1.1.0-3（Debian trixie，`baresip-core` + `baresip-ffmpeg`） |
| 测试镜像 | `aether-baresip:1`（基于同一 FreeSWITCH 镜像加装 baresip，见 `scripts/baresip/Dockerfile`） |
| 音频 | 无硬件：`auloop` 模块环回，真实 RTP + PCMU，不依赖 ALSA/声卡 |
| Go | 1.25.12，测试二进制交叉编译为 linux/arm64 |

## 四、用例与结果（5/5 通过）

| # | 用例 | 软电话行为 | 结果 |
|---|---|---|---|
| 1 | `TestLive_SIPAnswer` | 自动接听 | 应答 **23~27ms**，`read_codec=PCMU`，`sip_call_id` 为真实 SIP 会话，挂断 `NORMAL_CLEARING` |
| 2 | `TestLive_SIPNoAnswer` | 不接听 | **4.2~4.9s** 后主叫超时，原因 `NO_ANSWER`；事件里能看到 **CHANNEL_PROGRESS**（180 振铃确实到达主叫） |
| 3 | `TestLive_SIPEarlyMedia` | 只回 180/183 | 主叫先收到 `CHANNEL_PROGRESS` + `CHANNEL_PROGRESS_MEDIA`（早期媒体/彩铃），主叫挂断后 `ORIGINATOR_CANCEL` |
| 4 | `TestLive_SIPConcurrent` | 并发打到同一部软电话 | **6 通并发 46~58ms**，应答 p50 **18~27ms**、max 57ms |
| 5 | `TestLive_SIPRegisterAndDialExtension` | 注册为分机 1000 | `sofia_contact 1000` 返回真实 Contact（`sip:1000-0x…@192.168.215.2:5080`），`user/1000` 直呼成功、PCMU、`NORMAL_CLEARING` |

稳定性：完整 SIP 套件连跑 3 轮，全部通过，无抖动。

## 五、踩过的坑（都是 baresip/FreeSWITCH 配置层面，非 aether 缺陷）

| 现象 | 根因 | 处理 |
|---|---|---|
| `account: No SIP accounts found` / 注册不触发 | `accounts` 文件由 **`account.so`** 模块解析，未加载该模块则完全不生效 | 配置里加 `module account.so` |
| `ua: decode failed: '5080'` / `ua: init failed` | `sip_listen` 必须是完整地址 `0.0.0.0:5080`，裸端口不合法 | 改为 `0.0.0.0:<port>` |
| 收到 INVITE、回了 200 OK，但 FreeSWITCH 一直 `NO_ANSWER` | 双问题：① FreeSWITCH 的 `ext-sip-ip/ext-rtp-ip` 来自 STUN 公网 IP，软电话把响应/RTP 发到公网；② `ausine` 模块抢占音频源且只支持 48kHz，接听阶段音频启动失败导致会话被拆 | ① 把 internal profile 的 `ext-sip-ip/ext-rtp-ip` 改为容器 IP（`sip-test.sh` 自动检测并修正）；② 移除 `ausine`，只用 `auloop` |
| `ctrl_tcp` 发命令没响应 | 该模块用 **netstring 包裹 JSON**，且命令集来自模块注册（未加载对应模块时一律 `command not found`） | 本套测试改用「账号级接听策略」而非运行时控制，避免依赖命令注册 |

## 六、覆盖了什么 / 没覆盖什么

**新增覆盖（相对 `null/` 端点方案）：**

- 真实 SIP 信令：REGISTER（digest 认证）、INVITE、180/183、200/ACK、BYE
- 真实媒体协商：PCMU 双向 RTP（`auloop` 无硬件环回）
- 三种真实软电话行为：接听 / 不接（主叫超时）/ 只振铃（早期媒体）
- 按分机号呼叫（注册后 `user/1000`），而不是硬编码 IP:端口
- 失败原因码：`NO_ANSWER`、`ORIGINATOR_CANCEL`（此前只能测到 `NORMAL_CLEARING`）
- 并发多通真实 SIP 通话

**仍未覆盖：**

- 软电话**主动挂断**（挂断方向反向）：`ctrl_tcp` 命令集未打通，目前只能由 aether/FreeSWITCH 侧挂断；
- 软电话**拒接**（486/603）：需要 `answermode` 之外的运行时控制；
- DTMF（RFC2833）收发校验；
- 媒体质量（丢包/Jitter/单向音频检测），当前只验证编解码协商与媒体管道建立；
- 长时间稳定性与注册过期重注册。

## 七、复现

```bash
# 首次：构建软电话镜像（基于项目同一个 FreeSWITCH 镜像）
docker build -t aether-baresip:1 -f scripts/baresip/Dockerfile .

# 一条命令跑完整闭环（自动起 FreeSWITCH、3 个软电话实例、编译并运行测试）
./scripts/sip-test.sh

# 只跑某个场景
./scripts/sip-test.sh TestLive_SIPAnswer
./scripts/sip-test.sh TestLive_SIPRegisterAndDialExtension
```

脚本会自动：启动 FreeSWITCH → 校正 internal profile 对外地址（有备份 `internal.xml.bak`）→
起 baresip(auto/manual/early) → 等分机 1000 注册 → 交叉编译测试 → 运行 → 清理软电话容器。
