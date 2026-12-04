# Release Notes — v1.3.1（事件优先级：高负载下不丢 DTMF）

## 问题

v1.3.0 之前所有事件共用一个 64 槽队列，满了就丢最旧的。问题是**事件不等价**：

- 丢一条 `CHANNEL_STATE` 无所谓；
- 丢一条 `DTMF` 意味着业务永远收不到用户按的键；
- 丢 `CHANNEL_HANGUP_COMPLETE` 意味着账单/通话记录缺尾巴。

handler 稍慢一点（查库、调外部接口），排队就会被 `CHANNEL_STATE`/`CHANNEL_EXECUTE`
这类噪音事件灌满。

## 方案：两级队列

| 类别 | 预算 | 溢出行为 |
|---|---|---|
| 临界：`DTMF`、`CHANNEL_ANSWER`、`CHANNEL_BRIDGE`、`CHANNEL_HANGUP`、`CHANNEL_HANGUP_COMPLETE` | 256 | 丢最旧的临界事件，计入 `DroppedCritical()` |
| 普通：其余全部 | 64 | 丢最旧，计入 `Dropped()` |

- 读循环**永不阻塞**（阻塞就等于整通电话卡住），两条入队路径都是非阻塞的；
- 临界事件先出队，因此延迟更低；
- `Config.CriticalEvents` 可以把业务自定义事件加入临界集合。

## 顺带修掉的一个真 bug

改造后真机回归立刻发现 `CHANNEL_HANGUP_COMPLETE` 没了。根因不是优先级，而是关闭时
**已经把事件从队列 pop 出来、正在发送的那一条被丢弃**——而关闭瞬间手上这条往往正好
就是挂断事件。

现在关闭时：先把手上这条送出去（限 300ms），再清空剩余队列。若接收方已停读，
到点放弃，不会拖住关闭流程。

> 这个 bug 单测没抓到、真机一跑就露出来，已补回归用例
> `TestCloseDeliversPendingEvent`。

## 验证

| 项目 | 结果 |
|---|---|
| 灌 500 条普通事件后 DTMF | ✅ 仍然送达（旧实现会丢） |
| 临界溢出计数 | ✅ 只丢临界、只计临界 |
| 自定义临界事件积压存活 | ✅ |
| 关闭时 pending 事件 | ✅ 回归用例覆盖 |
| 真机 8 项断言（含挂断尾事件） | ✅ 全过 |
| 覆盖率 | 90.9% → 91.5% |

## 升级指引

无破坏性变更。新增 `Config.CriticalEvents` 与 `Call.DroppedCritical()`。

## 监控建议

`DroppedCritical() > 0` 是**红色告警**：说明 handler 在关键时刻停止读取，
业务可能漏掉按键或挂断。`Dropped()` 正常波动可接受。
