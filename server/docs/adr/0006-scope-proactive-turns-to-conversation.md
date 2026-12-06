---
status: accepted
---

# 按 Conversation 保存主动话轮的待播结果

完成的 Report 和 `announce` 类型 Scheduled Execution 按 `ConversationId` 和稳定结果标识进入进程内的 Proactive turn outbox。当前持有该 Conversation 的活跃设备连接可以在发言权空闲时认领结果，相关结果也可以进入当前 User turn。连接更换只改变播报出口，定时任务及委派结果的归属随 Conversation 保持。待播资格由话轮状态和现有关联性规则决定，空转写或 ASR 失败结束后即可恢复空闲投递。

定时提醒沿用 `SourceRef` 内的 `ConversationId`。升级使用同一个反序列化器读取已有记录，多余的旧连接字段被忽略。新的记录省略该字段，定时规则、下一次执行时间和历史结果继续可用。

## 播放结算

- 一条结果同一时刻只允许一个播报租约。收到有效 Playback acknowledgment 或正数 Playout cursor 后，结算由 Conversation 接管。有文字要写时，结果进入待写回状态，以稳定结果标识幂等提交全文或截断前缀，写入成功后消费结果。正数游标没有可对齐字词时直接消费并省略文本。完整结果仍可用 `task_status` 或 `manage_scheduled_tasks` 查询。 [播报同步提交](0004-full-streaming-single-spoken-segment.md)
- 写回失败时保留已确认的结算并退避重试。进程内重连后待写回的结果不可重新认领，接管前已登记的结算仍可完成，接管后才抵达的旧连接事件失效。历史删除规则继续约束 Message History 的写入和可见性。
- 确认未发送 PCM 或设备报告零游标时释放租约。PCM 已发送且在合成失败、确认超时或断线时缺少有效播放证据，按未知进度释放租约，本次省略该段文本。两种情况均在具备空闲资格后按退避重试；未知进度的播报可能在同一连接或重连后重复开头。
- 进程重启从空的待播和待写回队列开始，已持久化的历史、Report 和 Scheduled Execution 继续可查。
