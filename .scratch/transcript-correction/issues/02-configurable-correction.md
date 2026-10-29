# 02: 完成可配置的听写纠错闭环

**What to build:** 部署者可在服务端开启独立云端轻量模型纠错，以当前听写和手工专名词表修正明显识别错误；等待有毫秒上限，失败保留原文，打断及时取消，最终文本一致用于应答与记忆。本工单由一个子 agent 完成配置到实际会话行为的完整交付，不能只交付模型调用或接线。

**Blocked by:** None (can start immediately).

**Status:** done

- [x] 纠错默认关闭；独立配置兼容 OpenAI 的接口、密钥和模型。开启时逐次非空听写尝试一次纠错，不新增重试；空听写和听写失败不调用纠错。
- [x] 等待上限按正整数毫秒配置，默认 500 ms，覆盖请求和输出接收。开启时缺失必填配置、无效等待值、不可读或非 UTF-8 的指定词表明确启动失败；关闭时不要求或访问这些纠错依赖。
- [x] 启动读取可为空的手工 UTF-8 正确专名词表，一行一个专名，忽略空行和首尾空白；不自动提取历史、同步供应商词表或新增规则语言。
- [x] 纠错只接收本句、明确词表和固定指令，无历史、档案、检索或工具权限；以严格 JSON 包装的单行文本字段拒绝额外解释、推理过程与工具调用；不声称格式校验证明无润色。
- [x] 按规格保守检查阿拉伯数字、全角数字、小数／符号连接表达、中文数字和明确否定标记；序列变化就整句用原文，不声称检查通过即证明语义不变。
- [x] 超时、接口失败、空结果、不合约输出或保护检查拒绝时，用原文作为最终听写继续；迟到结果不得更新记忆或启动旧应答。
- [x] 纠错期间打断或断线，取消并丢弃该句，不保存原文、不后台处理；结果与取消同时就绪时优先取消，在原子重命名提交点用轮次读锁与取消线性化。
- [x] 有效最终文本只保存一份，成功保存后才应答；记忆、检索、当轮应答和合成上下文共用该文本。持久化失败明确失败，已提交听写及已确认片段不因后续打断丢失。
- [x] 保持 Thinking 业务态与现有客户端协议，不新增字幕、运行时客户端开关或双文本存储 schema。
- [x] 复用真实会话连接及本地模型接口夹具覆盖正常、失败、预算、保护、取消、断线、迟到结果与重启回查；用持有模型响应的屏障定位取消窗口，不用仅返回期望值的纠错替身证明生产调用正确。
- [x] 同步配置说明、既有记忆和取消文档，使其符合 ADR-0021；保留并扩展已提交听写留存的行为回归，完成适用检查和实际服务端烟测后交付证据。

**Agent contract:** 一个子 agent 独占纠错配置、调用、整句处理接入与对应端到端验证，不拆成多个共享编辑子任务。接口变量和数字／否定保护范围遵循已确认规格。与同组 01 独立；供应商硬替换清理由 01 负责，本工单不以其完成为前提。与声纹采样涉及同一整句入口时使用隔离工作区，由集成负责人合并并执行最终回归。

实现位置：`server/src/correction.rs`、`config.rs`、`processors.rs`、`lib.rs`、`main.rs`；`SessionDoubles` 布局不变，显式 `SessionOptions` 启用纠错和采样。修复真实回归发现的首句合成缺失听写上下文：在应答流开始前转发已有 `HeardText`，由合成处理器先装载最终文本。

配置、接口 JSON 合同、边界和可执行检查／烟测步骤见 [运行说明](../../../docs/transcript-correction.md)。新增行为测试：

- `correction_configuration_is_independent_and_disabled_dependencies_are_untouched`
- `correction_final_text_reaches_reply_synthesis_and_restart_recall_once`
- `correction_rejects_numeric_negation_and_non_transcript_outputs`
- `correction_http_failure_and_empty_transcription_leave_the_session_usable`
- `correction_timeout_falls_back_and_late_results_never_enter_memory`
- `correction_interruption_and_disconnect_discard_uncommitted_input_after_restart`
- `correction_committed_final_input_survives_interruption_before_answer`
- `voice_samples_capture_button_and_realtime_before_correction_and_stop_with_server`

## Comments

2026-10-29，集成负责人执行并报告：`cargo build` 通过；完整 `cargo test` 362 项通过（28 个 suite）；`cargo clippy` 退出码 0，保留现有 warnings，未加 `-D warnings`。纠错／配置 7 项回归及独立采样双模式连接回归通过；此前首句合成上下文回归实际失败后已修复并通过。

实际 server binary 烟测已成功：使用隔离 data 目录、本地外部 HTTP 模型接口与真实 WebSocket PCM，走通听写 → 纠错 → 最终文本持久化 → 应答／合成 PCM；确认原始样本在纠错前保存。该证据验证生产接线与受控行为，不是供应商真实云端效果或家庭样本测量。C03 真实模型修复率和时延仍未评估。

本 agent 未自行运行 build／test／lint／formatter，未提交；上述执行证据来自集成负责人。工单全部工程验收项完成。
