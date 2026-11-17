# Mastra 三层记忆对照样本

状态：M00 已固定合成输入，目标行为按实施任务逐项接入；样本存在不表示相应功能已实现。

## 固定来源

参考提交：[`22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc`](https://github.com/mastra-ai/mastra/tree/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc)。采用默认 Markdown Working Memory、thread-scoped OM 和 Message History，未启用向量检索、Observer 托管或 state signals。

输入文件：[mastra-memory.json](../../server/tests/fixtures/mastra-memory.json)。全部人物、文字、消息和工具结果都是合成数据；没有模型凭据，也不读取生产目录。

| Case id | 可验证结果 | 首次接入任务 |
| --- | --- | --- |
| `agent-and-user-identity` | Agent 名字在 instructions，用户姓名在资料；二者不混淆，人格不变成历史消息 | M01 |
| `stable-message-id` | 同 ID 幂等，同文本不同 ID 保留并有稳定顺序 | M02 |
| `tool-result-not-yet-spoken` | 工具结果进入正式消息/观察，但未播报状态明确；重启不重放调用 | M05–M06、M16 |
| `interrupted-confirmed-prefix` | 仅确认片段属于已听原话，未播完故事内容不冒充用户已经听到 | M02、M08 |
| `dated-correction-negation-number` | 红色更正蓝色，07:40 与否定保留，原始来源不删除 | M10–M16、M27 |
| `buffered-window-retention` | 多个准备块连续覆盖，默认激活后保留目标窗口 | M18–M19 |
| `working-memory-write-before-playback` | 主 Agent 工具写入与播报独立，旧观察不能覆盖新工作记忆 | M13–M15 |
| `forget-invalidates-derived-state` | 遗忘后的旧代次结果不能激活，未删资料不清空 | M03、M12、M24 |

这些结果分别来自规格中的对应契约。语音的“已见输出”映射为已确认播完，这是 Ursa 的明确适配；不能声称 Mastra 本身实现了 Ursa 的语音确认协议。

## 阶段 B 的实际行为证据

直接工具分支对应 `tool-result-not-yet-spoken`：

- [持有者回归](../../server/src/direct_calls/tests.rs) 验证请求可靠保存先于 body、请求保存失败时 body 未 poll、结果保存失败仍保留真实 typed output、成功/错误输出分页、旧应答等待丢弃后的完成、取消终态、关闭与遗忘、重启只读数据。这里的外部效果都是合成 counter/结果，没有真实工具凭据。
- [真实请求集成](../../server/src/cloud/tests/background.rs) 的 `direct_tool_message_history_restarts_as_data_without_replaying_work_or_audio` 和 `direct_tool_message_history_save_failure_preserves_the_actual_external_result` 通过生产 owned-tool 路径及本地模型服务验证：`CA1234` 已取得但未播报、稳定配对可回读、进程内执行状态不从历史恢复、保存失败不改称“未执行”，调用计数保持 1。既有 cloud 夹具刻意使用旧 JSON，这两例只在空合成目录中建立新 SQLite authority。
- [句柄回归](../../server/src/memory/history/tests/handles.rs) 验证模型资料不能冒充 scope，旧句柄在遗忘、其他存储更新代次后拒绝读写；[原话/工具存储回归](../../server/src/memory/history/tests.rs) 验证完整配对、顺序、冲突、事务和可靠性失败、原文保留。

这些是 M03–M05 的持久化与执行边界证据，保留原阶段事实。M06–M08 的后续证据见下节；M16 观察器消费仍未完成。阶段 B 原始命令、数量、独立审查及已获批准的人工门见 Checkpoint B。

## 阶段 C 的实际行为证据

- [后台真实请求](../../server/src/cloud/tests/background.rs) 新增 7 项工具历史用例，经过生产 `owned_tool` 和本地 provider：Job、定时、builtin/MCP、同运行复用 Call ID、`ask_user` 在停止前保存、请求写失败不执行 body、终态写失败仍是真实结果、取消只保留 pending。完整后台 135 项通过；语音外部工具仍由 M05 持有者采集，不重复计数。
- [宿主来源与遗忘](../../server/src/memory/history/tests/handles.rs) 验证独立空执行来源、父关系及无关树保留；另一 owner 在来源展开后插入子来源会使意图事务在删除前失败，重启后原始选择重试纳入新子来源。没有把 Job 目标变成 User 听写，接受来源也不要求应答先播完。
- [窗口与实际存储范围](../../server/src/memory/history/window.rs) 验证 10 条正式投影候选、孤立半对过滤、OM 不额外取 10 条、旧请求晚完成、同 ID 追加、无关提交、恢复 gate、EOF 续读和范围回组。额外 A 已读/B 未读或部分已读时追加 C 的实际 SQLite 回归保留完整 B/C。
- [纯范围](../../server/src/memory/history/range.rs) 以 literal text 或确定 JSON payload 分片，Unicode offset 无缺口；页 token 数等于冻结 input 的 tokenizer 结果。旧生成前缀不会进入模型元数据。按 ID 回读不受 Recent 窗口限制，单消息游标不能激活全局覆盖。
- [实际 provider 序列化](../../server/src/cloud/tests/real_rig.rs) 完整 44 项通过，断言原生角色、typed output、稳定配对 ID、不重复当前输入、不执行归档工具、partial JSON 明确是文本片段。普通超预算用例目标 provider 请求 0、Summarize 0；完整旧调用依赖 120,004 tokens 时，8,214-token 结果尾部本身可容纳，但仍超过 32,768-token 实际预算而拒绝。观察页仅 8,000 tokens，不能据此漏计 native 依赖。

[输入契约](../specs/message-history-input.md) 明确候选覆盖与消费进度、native 完整旧 call 例外和剩余内存界限。全量命令、最终数量及独立审阅见 Checkpoint C。这些本地结果不证明真实模型理解片段；新 OM、Working Memory、格式升级和 ready 切换继续按后续任务执行。

## token 口径

- 默认阈值与调度轨迹来自固定 Mastra 文档/源码。
- `synthetic_token_weights` 是人为指定的整数权重，只测试边界逻辑，不是对 fixture 文字的 tokenizer 测量。
- 实际 Ursa 请求使用当前配置的 tokenizer 和完整请求测量；Mastra 使用 tokenx。不同计数器可能在不同文本位置达到相同阈值。
- provider usage、真实压缩率、语言理解和缓存收益只能由隔离真实模型运行获得，不由这份 JSON 证明。

## 使用要求

实施切片把相应用例接入实际存储、序列化请求或状态机测试，断言结果与真实效果，不写一个只重复读取 JSON 常量的测试来冒充行为覆盖。

M00 的静态检查只验证 JSON 可解析、case ID 唯一和合成数据标识。M01 起记录每项命名测试实际执行数量及 RED/GREEN 结果；后续 在线评估 独立报告模型结果。

当前代码的实施前测试与构建、现有旧 OM 隔离测量另见 [记忆基线](../memory-baseline.md)。旧程序排除原始工具结果等行为仍是基线事实，不将它重写成新方案已经通过的结果。
