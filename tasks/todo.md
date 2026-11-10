# 当前任务：设备动画与界面

状态：实现、独立复审、整合及主机/固件检查已完成，实现提交为 `b5dffae`；用户随后授权刷入默认固件，已完成烧录与真实启动检查。板上交互和性能验收仍待执行。下方记忆 OM 的未完成状态完整保留。依据见 [plan.md](plan.md)、[能力地图](../CAPABILITY-MAP-device-ui.md)、[动画规格](../SPEC-bear-animation.md) 与 [设置规格](../SPEC-device-settings.md)。

## UI-0：准备隔离与共同边界

- [x] 确认动画与设置模块边界、主屏点击预留和共同 `Theme` 配色。
- [x] 建立两个隔离 worktree 和统一 Cargo 构建锁，使用原生 Pi 子 agent 工作流。

## UI-1：恢复白熊与丰富动画

- [x] 恢复深色背景、白色身体和深色眼睛，保持软件合成、圆屏边界与轮廓连续。
- [x] 完成六类安静动作、七态组合、停顿、确定性轮换；短暂打断后保留舒展时钟并重新安定停留。
- [x] 保留短业务态、大角度转头、过渡中断、隐藏恢复和原有降档保证，新增极端姿态轮廓检查。

证据：`protocol/src/face{.rs,/clips.rs,/tests.rs}`、`client/src/face_ui.rs`、共用 Slint 与 `ui_redesign.rs`。根协议 65 passed；两种完整客户端测试各含 26 个动画/渲染检查。用户对动作与实屏观感的审阅仍待执行。

## UI-2：改善独立设置页与导航

- [x] 补齐 `SPEC-device-settings.md` 的 Theme、结构、风格、命令、测试、行为边界与 S1–S13 验收要求。
- [x] 音量、亮度优先、方便加减且端点不循环；保留电池、配网、对讲模式与时钟。
- [x] 页面跟手、距离/方向速度提交与可靠取消，主屏点击预留，控件拖动不导航；四个不可用端点拖动新增先红后绿回归；次级入口显式 44px，底边半开命中区与端点背景变暗均有真实窗口回归。
- [x] 检查主机/固件当前值和回调；音量默认 100、亮度 80；硬件成功回填与活动计时保留，Wi-Fi 打开关闭及嵌套返回有公共窗口回归。
- [x] 三层半径 178 与十个控件命中区检查；二维码四边留白 ≥4 模块并逐像素为浅色；嵌入字体补齐设置所需 10 字。

证据：`client/tests/ui_device_settings.rs` 23 passed，`ui_settings.rs` 的档位测试与 `ui.rs` 的真实活动计时回调测试；两种完整客户端测试各 75 passed。实际设备扫码与触摸仍待板上验证。

## UI-3：独立审查与整合

- [x] 两条工作线各经独立 reviewer 审查，原 worker 修正必要问题。
- [x] 整合 Slint、主机回调及测试，保留动画几何、透明合成、短态、极端姿态、隐藏/恢复与复用帧缓冲断言；旧布局断言改为新布局的完整宽度、间隔和安全圆检查。
- [x] 根 `cargo test -p protocol` 65 passed；`cargo test -p client --features ui` 和 `--features ui,face-30fps` 各 75 passed；根 `cargo test` 771 passed / 5 既有 ignored / 0 failed。
- [x] 电脑界面构建、`cargo clippy`、根与固件格式检查退出 0；固件普通、`face-debug`、`face-debug,face-30fps` 三种配置均编译通过。
- [x] 离线生成三种应用镜像，均可容纳现有 6 MiB 分区（最大 4,723,424 B，75.08%）；集成阶段只做离线验证，后续默认固件刷入见 UI-5。
- [x] 观察主屏、控件、More、Wi-Fi 占位卡和充电文案；生成七态/停顿/舒展关键帧，以及普通/降档各 25 秒 Listening 与 18 秒七态切换片段；更新根规格和文档入口。
- [x] 父会话对最终整合 diff 独立复核：检查调度/过渡、手势仲裁、共享档位和固件回调，独立核对实际测试日志、字体 name/cmap、镜像大小和主屏/设置/配网渲染；未发现新的必要修正。
- [x] 父会话已清理本次两个 worktree 和临时分支；清理前逐字节确认原始最终 diff 与归档补丁一致，没有未知未跟踪文件。主工作区与实际渲染产物保留。

集成复审跟进：动画 P1 在 259 组回放（覆盖全部 16 个停顿区间）、确定性 2/4/6 秒临界点及跨中断回放下不成立；现有条件等待停顿实际结束后才记录可见起点。建议改为 `quiet >= 12` 的临时变异在种子 5 产生 26.314414 秒间隔而失败，已还原并经父会话确认保留原调度。设置 P2 的松手后退出回归已补齐，100px 完成翻页后 `PointerExited` 不取消、不派发控件回调；原取消回归保留。

日志与渲染产物：本机临时目录 `/tmp/ursa-device-ui-final/`，复审后最终主机日志在 `review-followup/{protocol-final,client-ui,client-reduced,workspace,root-fmt}.log`；此前电脑构建、Clippy 与固件 `logs/firmware-final2-{default,debug,reduced}.log` 的证据仍有效。此次只扩展测试并澄清注释，生产调度和 Slint 均未改变，未重复构建或生成相同截图。截图与 MP4 是真实软件渲染，离线速度不代表板端 FPS。初轮布局/二维码测试与不可用端点拖动的失败日志保留，最终均修正通过。

## UI-4：板上验收

- [ ] 实际验证圆屏观感、设置触摸、二维码扫码、熄屏唤醒和语音并行表现。
- [ ] 普通与降档场景采集真实 FPS、绘制/传输 p95、自动降档观感和峰值内存，对照规格门槛。

默认固件已按用户授权刷入并通过基本启动检查，详见 UI-5；上述实际交互、扫码、音频和性能测试仍未执行，未宣称 BA-07 全部通过。

## UI-5：提交、刷入与启动检查（2026-11-10）

- [x] 提交实现与验证文档：`b5dffae`（`feat: enrich bear animation and improve device settings`），未推送。
- [x] 在 `firmware/` 使用独立 `esp` 工具链执行 `cargo build`，构建默认配置；通过 USB JTAG `/dev/ttyACM0` 刷入并校验成功，镜像使用现有 16 MiB Flash 与 6 MiB factory 分区。
- [x] 发现 ESP-IDF 版本标签沿用缓存后，按固件构建缓存流程使 `esp-idf-sys` 构建脚本重新执行并重建；再次刷入后的真实日志显示 `App version: b5dffae`，ELF SHA256 前缀 `b0a8473ee` 与本机待刷镜像一致。
- [x] 约 26 秒串口观察期内进入 `app_main`，设备管理服务与喇叭初始化成功，只有一个启动周期，没有 panic、看门狗或回溯标记；监视结束后释放串口。

烧录命令在 `firmware/` 执行：

```sh
espflash flash --port /dev/ttyACM0 --chip esp32s3 --before usb-reset --flash-size 16mb --partition-table partitions.csv --target-app-partition factory --non-interactive target/xtensa-esp32s3-espidf/debug/ursa-firmware
```

设备已取得网络地址，但配置的语音服务端端口未监听，未能建立语音连接。未更改设备保存的网络或服务端配置。构建、烧录及启动证据保存在本机 `/tmp/ursa-firmware-flash-b5dffae/`；原始串口中的网络标识在保留日志时脱敏，不写入仓库。

---

# 记忆 OM 改进实施清单

状态：全部待实施；本清单对应 [memory-om-plan.md](memory-om-plan.md)。现有 [plan.md](plan.md) 的结构梳理工作保留，不属于本清单。每项行为改动在本项内补回归测试，不把测试集中推迟到最后。

已确定的前提：模型窗口默认 256k，用户可覆盖；压缩不删除原话；记忆以最终听写和播放确认为准。

## T0：固定样本与现状基线

- [x] 用隔离数据固定短轮次、长故事、超长单条、工具结果和跨天更正样本，避免使用生产记忆。
- [x] 记录维护调用量和前台等待；按数据规模记录 JSON 文件大小、追加与分页查询耗时，区分本地测试与真实模型结果。
- [x] 保存测量命令、缓存条件和实际失败，后续切片使用相同数据作比较。

验证：基线采集脚本可重复运行，样本有行为断言；执行现有相关测试作为正确性基线。
证据：`server/src/memory/baseline.rs`、`tools/memory-baseline.sh`、`docs/memory-baseline.md`；日志写到仓库外，记录 `real_model: false`、`model_calls: 0` 和超长来源的本地合成失败。
依赖：无。预计范围：S；隔离样本及运行说明。

## T1：恢复超长来源后的正常聊天

- [x] 超限当前输入保存后，下一句短输入和重启后的短输入都可正常处理。
- [x] 超长来源可按真实观察请求预算分块，保存稳定来源、版本及覆盖范围，不谎报为已观察。
- [x] 无法处理的原话仍可分页召回，常规请求有明确且有界的待处理提示。

验证：新增真实请求适配器回归测试，复现“超限输入→短输入→重启→短输入”；`cargo test -p server`。
证据：`server/src/memory/chunk.rs`、`server/src/memory/tests.rs` 的分块/追加/重启/遗忘/待处理索引测试、`server/src/prompt_view.rs` 的有界待处理视图测试、`server/src/cloud/tests/real_rig.rs::oversized_input_keeps_the_next_and_restarted_turn_working`；`memory.json` 升级到 schema 4 并保留 schema 3 读取。观察片段上限由适配器用同一 preamble、序列化器和预算校验（`cloud/text.rs` 的 `maintenance_fits`、`real_rig.rs::a_long_maintenance_preamble_bounds_each_observation_request`）；已确认应答在观察、结束后与重启后仍未被算作已覆盖（`memory/tests.rs::a_reply_confirmed_after_observation_before_finish_is_still_observed` 等三例）；待处理索引不越过常规视图预算（`memory/tests.rs::the_pending_index_never_grows_past_the_recent_budget`）。超长来源的分块观察推进到"只剩低于激活预算的尾部"为止：最后一个准备批次等待激活，来源保持未观察，常规视图用尾部预览和待处理提示呈现，下一句短输入与重启后的短输入仍可正常处理（`cloud/tests/real_rig.rs::oversized_input_keeps_the_next_and_restarted_turn_working` 固定该预算并断言这一点）。
依赖：T0。预计范围：M；`server/src/memory.rs`、新分块模块、`server/src/prompt_view.rs`、`server/src/cloud/tests/real_rig.rs`。

## T2：修正召回裁剪顺序

- [x] 预算不足时先丢弃低相关召回结果，保留最高相关结果。
- [x] 裁剪不修改存储，原文仍可 recall。

验证：新增排序与预算压力回归测试；`cargo test -p server prompt_view`。
证据：`server/src/prompt_view.rs::fitting_drops_the_least_relevant_recall_before_the_strongest`、`server/src/memory/tests.rs::fitting_recalled_context_keeps_the_strongest_match_recallable`。
依赖：无。预计范围：S；`server/src/prompt_view.rs`。

## T3：定义独立的记忆预算

- [x] 定义并校验 30k 消息、40k 观察、6k 基础预生成间隔、6k 原话保留和 10k 观察批次等参数。
- [x] 累计观察条数不再驱动反思；单次提炼的结构与数量校验具有独立名称和用途。
- [x] 统一反思正文的计量单位，并在配置模板中说明默认值和用户覆盖方式。

验证：新增默认、覆盖、非法值和预算不相容测试；`cargo test -p server`。
证据：`server/src/memory/budget.rs`（`MemoryBudget` 与 `URSA_MEMORY_*` 覆盖，测试 `the_default_thresholds_are_the_planned_values`、`an_override_replaces_only_its_own_threshold`、`an_override_that_is_not_a_positive_integer_names_its_setting`、`a_reflection_target_at_or_above_activation_is_rejected`、`precompute_must_start_before_activation`）；`memory.rs` 的 `MAX_EXTRACTED_OBSERVATIONS` 只约束单次提炼回复，`needs_reflection` 改为按活跃观察 token 达到 `reflection_activation_tokens`（测试 `accumulated_observations_do_not_start_a_reflection_before_their_activation_budget`、`one_extraction_keeps_its_own_observation_count_bound`）；反思正文按 token 计量（`parse_extraction` 与提示词都用 `reflection_token_budget`，测试 `a_reflection_body_is_measured_in_tokens_not_bytes`、`cloud/tests.rs::the_reflection_prompt_limits_its_body_in_tokens`）；`.env.example` 列出各阈值默认值与覆盖变量。`server/tests/retrieve.rs` 的反思测试改为用显式 `MemoryBudget` 通过 `SessionOptions` 注入小阈值，触发条件仍是 token。
依赖：T1。预计范围：M；新记忆预算模块、`server/src/context.rs`、`server/src/memory.rs`、`server/prompts/default.md`、`.env.example`。

## T4：接入统一配置与维护输出预算

- [x] 从启动入口向模型和记忆传递同一份已解析预算，覆盖普通启动与测试/嵌入启动路径。
- [x] 维护输出预算与业务应答输出分开；完整请求继续包含规则、工具、当前输入和输出预留的校验。
- [x] 应用输入建议默认 128k；已有显式覆盖不被静默改写，配置不足时明确指出需要调整的项目。

验证：配置和隔离启动测试；`cargo test -p server`；构建服务端。
证据：`config::load` 用 `ContextBudget::resolve`/`MemoryBudget::resolve` 各解析一次，`main` 把同一份 `config.memory_budget` 经 `SessionOptions` 交给 `MemoryStore::open_with_budget`（测试 `memory/tests.rs::memory_uses_the_budget_it_was_opened_with`），模型侧仍只从 `config.context_budget` 取（`cloud/tests/real_rig.rs::maintenance_requests_use_the_maintenance_output_reserve` 断言业务应答用 4096、观察/反思用 12000）。`ContextBudget` 新增 `maintenance_output_tokens`（默认 32768）并按 `max(URSA_OUTPUT_TOKENS, URSA_MAINTENANCE_OUTPUT_TOKENS)` 校验模型窗口；`text.rs` 的 `maintenance_fits` 与 `collect_summary` 用维护预留。应用输入默认改为 131072（`context/tests::the_default_input_budget_is_128k_and_keeps_room_for_the_output_reserves`）；显式覆盖保留原名原值并列出要调整的变量（`context/tests::an_explicit_override_is_kept_and_checked_against_the_window`、`memory/budget/tests::a_threshold_that_cannot_fit_the_complete_input_budget_names_both_settings`）。维护生成因长度停止时报 `URSA_MAINTENANCE_OUTPUT_TOKENS`，不再指向只约束业务应答的 `URSA_OUTPUT_TOKENS`（`cloud/budget.rs` 的 `OutputReserve`，测试 `cloud/tests/real_rig.rs::a_stop_for_length_names_the_output_reserve_that_capped_the_run` 同时锁定两条路径）。`server/AGENTS.md`、`.env.example`、`docs/memory-baseline.md` 同步默认值；原按 32768 设定的超限/工具预算测试改为显式固定该边界，默认值本身由 `context` 测试覆盖。
依赖：T3。预计范围：M；`server/src/config.rs`、`server/src/pipeline.rs`、`server/src/lib.rs`、`server/src/cloud/session.rs`、`server/src/cloud/text.rs`。

## T4a：约束工具执行历史

- [x] 每次模型请求的预算包含实际发送的工具/MCP 定义、调用参数和结果，不能只检查当前听写或长期记忆。
- [x] 大工具结果可按引用分页读取；整理已完成调用时保持来源和必要的调用/结果配对，不重放外部效果；引用失效时明确报告。
- [x] 工具/MCP 的原始定义、调用参数和返回结果不作为观察或反思输入，不计入记忆压缩阈值；只有最终听写及已确认播完的应答进入原话记忆。

验证：真实请求适配器覆盖“大 MCP 结果→引用/分页→后续模型请求”和超限恢复；确认未说出的工具日志既不进入观察/反思请求，也不影响记忆阈值，确认播完的工具事实应答按普通记忆处理；`cargo test -p server`。
证据：`server/src/direct_calls.rs` 的 `RESULT_PAGE_TOKENS`、`Call::model_json`、`result_page`、`reference_notice` 与 `DirectCallAction::Get.page_offset`（测试 `a_result_within_one_page_stays_exactly_as_the_tool_returned_it`、`a_large_result_is_reconstructed_from_pages_of_its_retained_body`、`a_page_offset_outside_the_retained_body_is_reported_not_invented`）；`cloud/session.rs` 的 `owned_tool` 经 `DirectRun::publish_result` 发布结果，调用与结果保持配对且不重放；`cloud/tests/real_rig.rs` 的 `an_oversized_direct_result_reaches_the_model_as_a_reference_page`、`an_oversized_tool_argument_is_budgeted_before_the_next_request`、`raw_tool_history_never_becomes_observation_input` 覆盖引用/分页、参数预算与观察边界。
依赖：T4。预计范围：M；`server/src/cloud/budget.rs`、`server/src/cloud/session.rs`、`server/src/cloud/tools.rs`、直接调用的结果保留模块、`server/src/cloud/tests/real_rig.rs`。

## 检查点 A：恢复与预算

- [x] T1–T4 和 T4a 验收通过，用户确认的 256k 默认窗口仍生效。
- [x] `cargo test`、格式检查和 Clippy 通过；现有播放确认与遗忘测试保持通过。

证据：`cargo test`（workspace 全部 target 通过）、`cargo fmt --all -- --check`、`cargo clippy` 通过；`ContextBudget` 默认模型窗口仍为 262144（`context/tests::the_default_input_budget_is_128k_and_keeps_room_for_the_output_reserves`），显式覆盖仍按原名原值校验（`context/tests::an_explicit_override_is_kept_and_checked_against_the_window`）；播放确认、打断、恢复、遗忘与 Job 失效的既有测试全部通过；反思只在活跃观察达到激活预算时启动，且结果必须同时减少条目与 token（`memory/tests.rs::a_reflection_with_fewer_entries_but_a_larger_log_is_rejected`）。

## T5：建立覆盖范围与激活提交协议

- [x] 持久化观察批次的来源范围、来源版本、遗忘代次及准备状态；生成完成不提前标记激活。
- [x] 只推进连续覆盖前缀；观察追加、游标推进和准备状态变更在同一次持久化提交中完成。
- [x] 重启、保存失败或遗忘竞争后，准备结果可恢复或被正确拒绝，不能漏掉未覆盖原话。

验证：范围、版本与故障注入回归；`cargo test -p server`。
证据：`server/src/memory/batch.rs` 的 `PreparedBatch`（`epoch`、每源 `before`/`after` 覆盖与 `revision`、观察正文、`profile` 的生成基线）、`prepare`、`activate`、`validate`；`memory.json` 升级到 schema 5，仍读 schema 2/3/4。`MemoryStore::maintain` 先激活或丢弃遗留候选再生成，重复最多一次；观察条目校验与追加抽到 `check_entries`/`apply_entries`，反思仍单次提交（其候选快照属 T7）。测试：`memory/tests.rs` 的 `a_prepared_batch_persists_its_ranges_without_activating_them`、`a_restart_activates_a_prepared_batch_without_another_request`、`a_restart_discards_a_batch_prepared_before_its_source_ended`、`an_append_during_generation_leaves_that_text_for_the_next_batch`、`a_failed_preparation_save_claims_no_coverage`、`a_failed_activation_save_keeps_the_batch_for_the_next_start`、`forget_discards_a_prepared_batch`；重启打开只把状态改为 Restarted，保留已提交的覆盖前缀与 观察 标记而不重建覆盖（`a_restart_keeps_an_observed_open_source_covered_and_unsent`、`a_restart_sends_the_confirmed_append_an_observation_predates`、`a_stored_prefix_beside_an_observed_mark_is_refused_on_open`）；`memory/forget.rs` 的删除同时清除准备批次。
依赖：T1、T4。预计范围：M；`server/src/memory.rs`、`server/src/memory/batch.rs`、`server/src/memory/forget.rs`、`server/src/memory/tests.rs`。

## T6：实现后台观察和延迟激活

- [x] 按约 6k 的基础间隔预生成，约 30k 时激活；常规情况下保留约 6k 原话，边界按完整来源片段处理。
- [x] 来源未激活前仍有正确的原话视图；活跃数据与待处理数据不重复计入或跳过。
- [x] 后台落后时只进行必要、有界的前台处理；观察失败不让单条来源永久卡住会话。

验证：后台滞后、短轮次、打断与预算压力集成测试；`cargo test -p server`。
证据：`MemoryStore::maintain` 只在未观察原话达到 `URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS`（默认 6000）时生成一个批次，`batch::activate` 只在 `pending_raw_tokens` 达到 `URSA_MEMORY_RAW_ACTIVATION_TOKENS`（默认 30000）或前台承压时激活；候选等待期间原话保持可见，`work_pending` 让短轮次不留后台任务。观察阈值只计 `MemorySource::raw_tokens`（最终听写与已确认应答），工具/MCP 原始数据从不成为来源。常规视图改用 `URSA_MEMORY_RETAINED_RAW_TOKENS`（默认 6000）并整条来源取舍；单个观察请求原话预算封顶 `URSA_MEMORY_OBSERVATION_BATCH_TOKENS`（默认 10000）。前台 `compact` 最多两轮、每轮一个批次；`PromptView::fit` 容忍压缩失败并收缩待处理预览，失败不使该轮请求失败。测试：`memory/tests.rs` 的 `a_short_turn_does_not_spend_a_model_call_on_observation`、`the_interval_prepares_a_batch_that_waits_for_the_activation_budget`、`later_original_text_waits_for_its_own_batch_instead_of_being_skipped`、`an_interrupted_source_stays_raw_until_its_observation_is_funded`、`the_ordinary_view_keeps_the_retained_budget_in_whole_sources`、`a_failing_observation_never_blocks_the_next_turn`、`a_failed_preparation_save_leaves_the_original_text_pending`、`a_restart_keeps_a_prepared_batch_waiting_for_its_activation_budget`、`a_forgotten_pending_source_never_reaches_an_observation`；`server/tests/retrieve.rs` 的 `short_turns_wait_for_the_observation_interval_instead_of_calling_per_turn`；`memory/baseline.rs` 的短轮次、长故事、超长来源、工具结果边界与跨天更正样本按新节奏更新并通过。常规视图预算只归已观察原话：`chunk::select_recent` 先按 `retained_raw_tokens` 取整条已观察来源，再用剩余空间取待处理预览，索引按请求真正渲染的身份计费（`MemorySource::index_tokens`），不再让待处理积压挤掉已观察原话；观察间隔与激活阈值只数尚未覆盖的原话（`uncovered_raw_tokens`），预览从 `coverage` 之后取尾部，已覆盖文本不再被重复计入或重复展示。测试：`memory/tests.rs` 的 `pending_sources_never_crowd_observed_raw_out_of_the_view`、`a_partially_observed_source_shows_its_uncovered_tail`、`a_partially_covered_source_waits_for_its_uncovered_text_before_activation`。
依赖：T5。预计范围：M；`server/src/memory.rs`、`server/src/memory/batch.rs`、`server/src/memory/baseline.rs`、`server/src/prompt_view.rs`、`server/tests/retrieve.rs`。

## T7：实现后台反思和尾部保留

- [x] 约 20k 观察时预生成，约 40k 时激活；保留快照之后新增的观察。
- [x] 活跃日志、归档观察与来源关系分开，归档仍能追溯和遗忘，不要求活跃日志携带全部历史 ID。
- [x] 压缩尝试有上限；候选不达目标或失败时保留有效旧状态，不发生同一快照无限反思。

验证：并发追加、来源覆盖、遗忘和压缩失败回归；`cargo test -p server`。
证据：`server/src/memory/reflect.rs` 的 `PreparedReflection`（`epoch`、覆盖的活跃观察身份、替换日志与反思正文）、`Attempt`/`MAX_ATTEMPTS`、`prepare`、`activate`（只替换其覆盖前缀并保留之后追加的尾部）、`attempts_left`、`validate`。`memory.rs` 的 `maintain` 先用无模型调用的 `reflect::activate` 应用候选，再在 `URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS` 预生成；候选只在 `URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS` 到达时替换，失败按快照计次，达到上限后同一快照不再请求。`memory.json` 升级到 schema 6（仍读 2/3/4/5）：`archived` 保存被反思替换的观察及来源关系，`prepared_reflection` 保存候选，`reflection_attempt` 保存有界重试计数；归档不进入模型请求、不参与阈值计量。`recall` 合并活跃与归档观察，`forget` 同时删除含被遗忘来源的归档观察并清除候选。测试：`memory/tests.rs` 的 `a_prepared_reflection_keeps_the_appended_tail_and_archives_its_snapshot`（并发尾部、只命名部分来源的替换仍可激活、归档可召回并按来源遗忘）、`a_reflection_prepared_under_an_older_forget_epoch_is_discarded`（旧遗忘代次候选被丢弃且不复活）、`an_uncompressible_reflection_stops_after_a_bounded_number_of_attempts`（同一快照 3 次后停止，新观察重新开放预算）；`server/tests/retrieve.rs` 的 `reflection_runs_only_at_log_threshold_and_replaces_without_losing_named_facts`（候选先持久化、达到激活阈值后才替换且保留尾部）、`reflection_failure_keeps_the_old_log_and_all_raw_sources`（provider 失败、未压缩、丢弃全部观察都保留旧日志）、`forgetting_during_forced_reflection_cannot_restore_deleted_facts`（生成期间遗忘，结果按代次丢弃）。
依赖：T6。预计范围：M；新反思/来源关系模块、`server/src/memory.rs`、`server/src/memory/forget.rs`、`server/tests/retrieve.rs`。

## 检查点 B：异步记忆

- [x] T5–T7 验收通过；没有只移除原话却未激活观察的可见性空窗。
- [x] 后台生成、激活与遗忘的交错故障测试通过；所有 workspace 测试通过。

证据：T5–T7 各自证据；观察候选在激活前不推进覆盖，反思候选在激活前不替换日志，两者失败都保留原话与旧活跃日志（`memory/tests.rs` 的 `a_restart_keeps_a_prepared_batch_waiting_for_its_activation_budget`、`a_failed_preparation_save`、`a_prepared_reflection_keeps_the_appended_tail_and_archives_its_snapshot`、`an_uncompressible_reflection_stops_after_a_bounded_number_of_attempts`）；生成与遗忘交错（`server/tests/retrieve.rs` 的 `forgetting_during_forced_reflection_cannot_restore_deleted_facts`、`memory/tests.rs` 的 `a_reflection_prepared_under_an_older_forget_epoch_is_discarded`、`forget_discards_a_prepared_batch`）；重启打开不推进覆盖：已观察的打开来源保留 观察 标记且不写覆盖条目，观察后确认的追加在重启后从原前缀继续（`memory/tests.rs` 的 `a_restart_keeps_an_observed_open_source_covered_and_unsent`、`a_restart_sends_the_confirmed_append_an_observation_predates`、`a_stored_prefix_beside_an_observed_mark_is_refused_on_open`）；根 `cargo test`、`cargo fmt --all -- --check`、`cargo clippy` 通过，模型窗口默认仍为 262144 且显式覆盖不改写。

## T8：实现记忆 SQLite 存储适配

- [x] 使用现有 rusqlite，保存原话、观察来源关系、准备批次和活跃代次；按实际查询设计表与索引。
- [x] 激活与来源关系更新可事务提交；追加和分页查询不依赖重写全部历史。
- [x] 存储契约覆盖重复提交、故障恢复和明确遗忘；新建存储可使用 SQLite，含旧 JSON 的目录继续使用原后端，不自动导入或清理旧数据。

验证：独立存储契约测试、临时数据库故障测试；`cargo test -p server`。
证据：`server/src/memory/store.rs`（按目录选择后端；`sources`/`segments`/`observations`/`observation_sources`/`observed`/`coverage`/`profile_sources`/`meta`/`texts` 表与索引；每次提交在一个事务里只写变化的行；打开时按 256 行分页读取；`retry` 用 `commit_seq` 核对可见提交）、`server/src/memory/store/tests.rs`（追加不重写 `heard` 历史、重复提交、事务回滚、可见未同步与 `retry`、拒绝的提交点、重启读回片段/来源关系/准备批次与反思候选、遗忘清理来源与观察边、分页、损坏库、缺格式标记、异格式、自相矛盾文档和双库目录的拒绝、同一串记忆变更后两个后端持有同一份文档）、`server/src/memory/tests.rs` 的 SQLite 后端行为与既有 JSON 故障注入测试、`server/tests/session_memory.rs::a_new_session_store_is_sqlite_and_a_restart_keeps_the_confirmed_turn`（真实 WebSocket 会话：新目录建 SQLite、重启后读回已确认应答、显式遗忘后无残留）、`server/tests/{button_finish,button_interrupt,turn_lifecycle,retrieve}.rs` 经 `server/tests/support/mod.rs` 读取所选后端。`docs/memory-baseline.md` 记录同条件 JSON/SQLite 对比，并明确仍保留全量内存驻留。
依赖：T0、T7。预计范围：M；新记忆存储模块及其测试、`server/src/memory.rs`。

## T9：导入旧记忆并切换存储（自动导入暂缓，本机已清空切换）

通用的旧 JSON 校验、事务导入与中断恢复仍未实施，不标记完成，也不作为验收阻塞项。用户随后明确授权清理本机旧记忆：正常停服务后删除 `data/memory.json`，不导入、不保留旧记忆副本，由现有程序新建 `memory.sqlite3`；档案、定时任务和独立任务文件保留。SQLite 完整性检查通过，来源和观察为空，新服务在当前 Herdr 标签页下方 t46 监听 8080，客户端已接入。现有新目录 SQLite 回归 1 项通过。以下自动迁移验收保留供其他旧数据目录需要时使用。

- [ ] 校验并事务导入现有 JSON；导入与旧文件清理都有可恢复状态，不产生两套权威数据。
- [ ] 旧 JSON 清理完成前不开放新会话；迁移中断重启不会重复导入、丢数据或遗忘后复活。
- [ ] 继续执行现有 Job 失效和档案写入恢复协议；遗忘同时清理历史代次和准备结果。

验证：现有数据迁移、崩溃恢复与遗忘回归；`cargo test -p server`，再执行 `cargo test`。
依赖：T8。预计范围：M；新迁移模块、记忆存储入口、`server/src/memory/forget.rs`、`server/tests/recovery.rs`、`server/tests/retrieve.rs`。

## 检查点 C：SQLite 适配

- [x] T8 验收通过；新建 SQLite 存储和现有 JSON 后端的原话、来源关系与遗忘行为分别验证。T9 暂缓。
- [x] 全部 workspace 检查通过；未在日志或样本中输出用户数据、配置密钥。

证据：T8 证据；SQLite 契约测试与真实会话夹具分别覆盖事务、重复提交、可见未同步、重启、已确认片段、遗忘和准备代次；带 `memory.json` 的目录继续走 JSON 后端并有既有故障注入测试（`memory/tests.rs` 的 `open_pair_json`/`open_chunked_*_json`、`playback/tests.rs`、`cloud/tests` 的 `DataDir`）。双库目录明确报错且两边文件均不修改；两个后端在同一串变更后读回同一份文档（`memory::store::tests::both_backends_keep_the_same_document_through_a_session`），自相矛盾的 SQLite 文档在打开时被拒绝且保留原行（`memory::store::tests::a_stored_document_that_contradicts_itself_is_refused_on_load`）。`cargo test`、`cargo test -p server`、`cargo fmt --all -- --check`、`cargo clippy` 通过；基线日志只记录大小、次数和耗时。T9 仍未开始、未勾选，不作为本轮阻塞。
## T10：评估并校准参数

- [x] 用同一组隔离样本覆盖事实、否定、数字、故事续接、跨天更正、打断和遗忘（本地记忆层，确定性维护 double；打断来源结束为 `Interrupted`，遗忘后逐项核对保留来源 ID；不经语音、不联系真实模型）。
- [x] 记录维护调用量、前台等待、准备与激活 token 数、压缩比（观察/原话 token 比）、失败次数；实际 provider usage 在本地明确记为不可用，用户原话不入诊断日志。
- [x] 把 30k/40k 基线与较小预算对照，报告本地质量与延迟结果；未启用空闲触发，也不据此调整默认预算。
- [ ] 用同一组样本在隔离 provider 上记录真实 usage、延迟和语言理解质量：本轮没有可用的隔离 provider 凭据，未执行，也不以本地数字代替。

验证：本地回归与真实模型样本分别报告；真实模型运行遵守 `server/AGENTS.md` 的隔离数据要求。最终执行 `cargo test`、`cargo fmt --all -- --check`、`cargo clippy`。
证据：`server/src/memory/baseline.rs` 的 `scenario_quality_samples`、`scenario_budget_comparison`、`memory_sizes`、`small_profile`、`story_profile`，以及常规测试 `baseline_quality_samples_reach_the_maintenance_request`；`tools/memory-baseline.sh` 现在同时清掉 `URSA_MAINTENANCE_OUTPUT_TOKENS` 与 `URSA_MEMORY_*` 外部覆盖，使样本确实跑在默认预算上。一次默认预算的本地结果（JSON / SQLite 相同）：30 轮故事 9690 原话 token，默认 30k/40k 下 1 次维护调用、0 个已激活来源、1 个准备批次、前台均值 43.7 ms、维护等待均值 44.1 ms；1k/2k 小预算下 7 次调用、24 个已激活来源、活跃观察 841 token（观察/原话 0.087）、前台均值 32.0 ms、维护等待均值 23.0 ms；两种预算下所有来源都保留并可召回、默认视图都装进应用输入预算、维护失败均为 0。日志记录 `real_model: false`、`model_calls: 0`、`t10.provider_usage: null`，并写明语言理解未测量。完整条件、口径与限制见 [docs/memory-baseline.md](../docs/memory-baseline.md)。真实模型一项仍未勾选。
依赖：T4a、T7、T8；T9 暂缓，不阻塞本轮评估。预计范围：M；观察/反思模块的日志接缝、`server/tests/retrieve.rs`、既有在线样本入口和运行说明。

# 语音响应与工具上下文改进（V0–V4，待实施）

方案见 [voice-response-plan.md](voice-response-plan.md)。上面的 T9 暂缓和 T10 真实模型待办原样保留；以下条目不代表代码已经更改。

## V0：固定延迟分项与对照样本

- [x] 关联听写、模型首字、首句、合成、开播和播完；说明服务端与客户端观测的边界。
- [x] 记录工具 Schema tokens、完整请求、实际 usage 及可用的缓存/推理分项；日志只含大小和耗时，未知字段不计为零。
- [x] 用合成样本建立可重复基线，不把这次真实用户原话写入测试或提交。

进展：已接入 `voice_milestone`、`model_dispatch`、`model_first_text`、`model_usage` 和 `prompt_parts`；耗时字段为数值，缺失 usage 保持未知。听写完成后的纠错与持久化仍计入首包等待；`first_audio_sent` 是服务端发送首包，非硬件开声。合成接口返回整句 PCM，只记录合成完成。复跑脚本、200 个隔离样本和失败记录见[评估报告](../docs/voice-response-evaluation.md)。

验证：日志归属、取消与缺失 usage 的本地测试；基线命令可重跑。依赖：无。预计范围：M，模型 usage 日志、应答/合成观测接缝与测试，不改变会话协议。

## V1：按通道设置思考策略

- [x] 语音支持轻量思考与关闭思考对照，独立任务/定时执行及维护的策略独立配置。
- [x] 复用 per-run 请求参数；旧全局关闭仍优先，provider 不支持的档位有明确处理。
- [x] 验证真实请求体、隐藏推理不进入语音、工具授权与记忆来源保持正确。

进展：`URSA_VOICE_REASONING`、`URSA_BACKGROUND_REASONING`、`URSA_MAINTENANCE_REASONING` 独立配置；已适配 DeepSeek 型号的语音默认 low，后台/维护默认 provider 原值。none 仅切换 thinking，不向 DeepSeek 的 low/high/max effort 字段发送 none；旧全局关闭保留其兼容请求。未知型号默认不添加参数、显式不支持的档位启动报错。真实请求跨语音/后台/维护及全局关闭回归、workspace 707 项测试与服务端 Clippy 通过。当前项目 Ark 型号的三种设置均通过隔离 HTTP 烟测；性能与语言质量以 V4 多样本对照为准。

验证：配置、请求适配器与独立任务回归；`cargo test -p server`。依赖：V0。预计范围：M，`config.rs`、`cloud/session.rs`、`cloud/text.rs`、真实请求测试、`.env.example`。

## V2：按请求加载相关工具定义

- [x] 复用 Rig 工具检索与目录，常见时间/搜索首次即可调用，大工具组按需发现；不使用关键词分支决定业务行为。
- [x] 动态刷新、断开、旧代次租约与后续调用一致；预算计数和实际发送使用同一工具目录。
- [x] 问时间/天气不再携带无关家居和通知的完整 Schema，相关能力仍能被发现；原始工具内容不进入记忆压缩。

进展：新增 `server/src/cloud/catalog.rs`。所有 MCP 工具仍经原有 `OwnedTools` 的 canonical `add_managed_tools`/`reconcile_managed_tools` 安装，并全部先过原有 `owned_tool` 包装，因此直接调用的保留/分页、liveness、代次租约和同名更新的所有权判断都回到 Rig 原路径；精简组（定义成本 ≤ 1500 token，实测 time 551、搜索/抓取 1035）每次请求都可见，较大的组（通知 3059、Home Assistant 11009）让模型用 `discover_tools` 按组加载。每次运行独立的 `ToolSelection` 只通过 `RequestPatch::active_tools` 缩小本轮模型可见/可调用的工具集；登记、执行、保留和租约都不复制。准入估算 `prepare_completion` 使用同一份初始过滤后的定义。目录清单是独立且标记不可信的 user 资料；分组按 offset 分页（每页 8 组，`next_offset` 继续），有效 ID 原样保留，说明和回显有界。`server/src/cloud/tests/selective.rs` 与 `background.rs` 覆盖发现后调用、跨运行不泄漏、未知分组、跨组授权、热更新、同名替换的旧代次执行、断开退役、选择后预算拦截、紧凑组首轮可调用、清单长度/分页上界、精简 MCP 工具在打断后的直接调用保留与分页，以及过期 refresh 在“移除/更新”两种情况下保留更新的同名登记。目录摘要与精简分组在 canonical sink 接受或拒绝一次刷新后从 live 注册重新读取，因此被拒绝的过期刷新不会让更新的同名登记继承旧摘要或错误暴露；发现一个已可见分组时先释放记录锁再查 live 工具，不会自锁。新增的 MCP 名字在任何注册表写入之前先以“已管理”身份发布（只有名字，不建 token 或第二套所有权状态），写入后的 live snapshot 再保留幸存者并重算可发现/精简分类；因此注册表写入与分类之间的并发 allow-list 只会看到“隐藏”，不会把新的大工具当成本地工具。目录标签现在是单独的 user 数据消息（`untrusted_catalog`，明示不是指令），不再拼进开发者提示；分组/工具 ID 按 OpenAI 兼容的 64 字符 `[A-Za-z0-9_-]` 校验，不可精确表示的名字不广告并记录警告；数据块、列表页和回显都有界，首条记录也受总界约束；定义无法序列化时保持按需加载而不是误判为精简组。本工作区 19 项选择性测试、后台保留回归与 `cargo test -p server` 通过；真实网关只读目录核对 23 个名称均兼容，在线执行使用隔离合成工具。合成输入量已显著下降，部署网关加真实记忆的 12–14k 目标仍未直接测量。V4 可用 `AgentSession::mcp_sink()` 按生产 `ManagedToolSink` 路径注册合成 MCP 工具（仍经 `owned_tool` 包装和同一分组规则），无需新增可见性或第二套注册表。

验证：真实请求、MCP 热更新、无匹配、工具发现后的写操作授权、断线/打断回归；`cargo test -p server`。依赖：V1。预计范围：M，聚焦的工具选择模块、`cloud/session.rs`、`cloud/text.rs`、`cloud/budget.rs`、真实请求测试。

## V3：缩短查询链与阶段话术

- [x] 查询有目标日期、来源和停止条件；冲突证据不足时说明未核实，不推测用户看错。
- [x] 只有新事实才说进展，不重复等待语；用户结束后不追加提醒建议。
- [x] 软调用/时间预算不替代正确性，不硬截断否定/数字，也不自动重放、取消或另派外部工作。

进展：开发者提示词的 rules 段加入查询证据与停止规则（核对目标地点/相对日期/时区、工具结果的来源日期、够用即停、冲突时分别核对来源与口径、不用关键词表分派）；spoken 段加入进展话术、简短结论与自然收尾约束；job 段要求查询类结果写清目标日期和可核对来源。随后按真实 V4 证据收紧收尾：用户只说结束就只回一句自然收尾，不挽留、邀请、提醒或另提建议；事实/操作完成后不主动追问下一步或另起请求，除非用户要求或缺少必要澄清；冲突核对到能说清差异或确认不足即停。未改会话、工具目录、预算配置或记忆实现。

验证：模板分段与占位符校验、提示词加载回归及全量测试通过。在线失败样本驱动了收尾、网址表达与日期/来源原名的修订；最终统一时钟的 20 个样本中，3 次结束均无新邀约，所需效果和基本日期/数字/来源要素检查均通过。语义人工复核和剩余表达限制见[报告](../docs/voice-response-evaluation.md)，不把协议成功视为全部语言要求自动达标。依赖：V2。预计范围：S/M，`server/prompts/default.md`、现有在线样本与请求测试。

## V4：对照评估并完成验收

- [x] 同一批合成样本至少各 20 次，交替基线和改进，记录 p50/p95、错误率、缓存与工具轮次。
- [x] 目标：简单语音听写完成到首播 p50 ≤ 3 秒、p95 ≤ 5 秒；常见请求完整输入约 12–14k。报告是否达到，不能通过隐藏延迟或降低正确性达标。

结果：最终简单场景 n=9，首包 p50=3.195 秒、p95=6.173 秒，目标未全部达到；合成 Schema 的输入量约降八成，不能据此声称生产真实记忆请求达到 12–14k。缓存命中较高时大目录的延迟差异缩小，家居/通知发现多一轮模型请求。详见[评估报告](../docs/voice-response-evaluation.md)。
- [x] 本地与真实模型结果分别记录，在线只使用隔离读工具或 mock 写工具；全量测试、格式、Clippy 和服务端构建通过后再安排服务重启。

完成：实际主工作区 `cargo test` 731 passed / 4 ignored，格式、Clippy 和服务端构建均退出 0。独立代码与语义复核允许本地集成，并明确保留复杂冲突末尾额外归因的 P2 限制。旧 t44 正常退出，新服务在当前标签页下方的 t45 监听 8080，MCP 与客户端已接入，启动无 WARN/ERROR。用户原有变更、删除、显式配置与 T9 暂缓均保留，未推送。

验证：`cargo test`、`cargo fmt --all -- --check`、`cargo clippy`、服务端构建与隔离在线报告。依赖：V0–V3。预计范围：M，样本、运行脚本和评估说明。

## S0：逐片 PCM 下发与完整句确认

- [x] 用尾段阻塞夹具先复现首片被整句等待拦住，再接入可选流式合成与单一播放路径。
- [x] 分片间不填零、句末仅一次确认；部分失败不重放，未完成/未确认整句不写记忆；覆盖打断和旧尾段隔离。

完成：新增 `SynthesisStream`、`StreamingSynthesize` 与 `SessionOptions.synthesize_streaming`；缓冲 `Synthesize` 经单段流适配，仍走唯一的 `SpeakSentences`/`Downlink`/socket/`played` 路径，`Synthesize` 与全部夹具字面量保留。`PlaybackAudio` 拆为 `PlaybackChunk`（每片立即下发，不补尾、不标记句末）和 `PlaybackSentenceEnd`（正常 EOF 后才补尾并发既有 `segment_end`）。首片记 `Stage::AudioChunk`（`first_audio_chunk`），既有 `Stage::Audio`（`first_synthesis_complete`）仍是整句完成，未改指标含义。仅在任何非空 PCM 下发前保留瞬时重试；空流按空结果失败；旧分片与取消的流被丢弃。尾段阻塞夹具先红（2 秒内收不到首片）后绿；部分失败不重放、已确认前句保留。协议、固件、界面与生产 TTS 适配未改。
验证：`cargo test -p server`、根 `cargo test`、`cargo fmt --all -- --check`、`cargo clippy` 均通过。S1 真实火山流式适配与 S2 评估未实施。

## S1：真实 TTS 流式适配

- [x] 复用实际火山 HTTP 单向路由，逐行请求并解析 16kHz PCM；处理完成码、截断、奇数字节、错误、资源上限和取消。WS `/stream` 路线仍走既有整句回退，未做逐帧 PCM。
- [x] 生产入口接入，分开记录首段 PCM 与整句完成；未知兼容 provider 与 WS 路线维持明确的单段缓冲适配。

完成：新增 `server::volcengine::tts::synthesize_volc_http_streaming`：请求 `format:pcm`、`sample_rate:16000`，增量读取 `text/plain` JSON 行，`code:0,data:<base64>` 为音频，`code:0,data:null` 为句元数据，显式 `code:20000000,data:null` 才正常结束；终止行携带 data 时先产出音频再 EOF。新增 `cloud::speech::synthesize_streaming` 与生产入口 `cloud::synthesize_streaming`，`main.rs` 设置 `SessionOptions.synthesize_streaming`；仍走唯一 `SpeakSentences`/`Downlink`/`played` 路径。失败提示、非火山 provider 与 WS `/stream` 继续用既有缓冲单段回退。上限：单行 256KiB、响应体 8MiB、单句解码音频 8MiB；每句只做一次 20ms 淡入；无额外常驻任务，drop 流即取消。
验证：新增 16 个适配与集成测试（终止行被持有前的首片到达真实会话客户端、任意网络分片与 UTF-8、句元数据、终止 null/data、malformed/类型/base64/奇数字节/非零码/截断/限长、首个音频前瞬时重试、已有音频后不重放、drop 关闭 provider 响应）；`cargo test -p server`、根 `cargo test`、格式、Clippy、构建均通过。S2 未做。

## S2：评估与本地切换

- [x] 至少 20 个隔离合成样本交替比较缓冲和流式，报告首音频/完整完成耗时与验证范围。
- [x] 相关回归、workspace 测试、格式、Clippy、服务端构建与独立复核通过；保留用户改动后再切换当前标签页服务。
- [x] 给出 WebRTC 在 ESP32-S3 与当前网络环境中的收益、代价和采用条件，不在本次替换设备协议。

实测：旧MP3整句、PCM整句、PCM逐片三组各20次，60条全部通过请求、PCM帧总数与最终played落库确认。TTS请求至客户端首音频p50依次932/1083/593.5ms，p95依次1893/2512/648ms；整轮下发完成p50依次975/1126.5/1092ms。收益是提前下发，并非整句计算或播放普遍变快。实际主工作区761项测试、格式、Clippy与构建通过；流式播放、供应商解析和测量独立复核通过，已合入本地skill。原t46正常退出0，新服务在当前标签页下方t48监听8080，MCP与客户端已接入，启动0WARN/ERROR。配置、档案、任务指纹和SQLite完整性保持，原用户改动与删除保留；未改设备协议或固件，未推送。详见[流式TTS报告](../docs/tts-streaming.md)与[WebRTC评估](../docs/webrtc-evaluation.md)。

计划：[streaming-tts-plan.md](streaming-tts-plan.md)。
