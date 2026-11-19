# 隔离真实模型记忆评估（M26）

隔离在线评估复用生产 `complete` / `summarize` 适配器、会话管线和工具分发。测试使用临时 SQLite，以合成输入模拟听写、播放确认和外部工具效果。在线用例需要显式运行。

评估显式选择当前 **text observation** 路径（`SessionOptions.text_observation = true`），断言 `observation_text_blocks` / `observation_text_ranges` / `observation_text_queue` / `observation_text_reflection` 的真实行与范围，不使用 legacy JSON `observations` 表做空集合断言。主线若把文本观察变成唯一路径并删除开关，只需删掉 `session_options()` 里的 `text_observation` 一行。

## 文件

| 文件 | 作用 |
| --- | --- |
| `server/tests/fixtures/mastra-memory-live.json` | 8 个固定样本：步骤、可断言的存储/执行效果、3×8 条待验语义项 |
| `server/src/cloud/tests/memory_live.rs` | Rust harness：真实适配器 + 合成听写/合成/工具 + 临时存储断言 + 逐 attempt 预算 |
| 本文件 | 口径、命令、失败保留和不能证明的事 |

## 离线验证

```sh
cargo test -p server --bin server cloud::tests::memory_live -- --test-threads=1
```

`validate_cases` 校验固定样本。其余离线回归覆盖调用预算、归因、临时目录生命周期、场景时钟、就绪状态和脱敏。

## 在线运行

在仓库根目录运行。先将隔离测试 provider 的配置导出为 `URSA_MEMORY_EVAL_BASE_URL`、`URSA_MEMORY_EVAL_MODEL` 和 `URSA_MEMORY_EVAL_API_KEY`。

```sh
memory_eval_dir="$(mktemp -d)"
URSA_MEMORY_EVAL_CASES="$PWD/server/tests/fixtures/mastra-memory-live.json" \
    URSA_MEMORY_EVAL_OUTPUT="$memory_eval_dir/records.jsonl" \
    cargo test -p server --bin server cloud::tests::memory_live::run_cases \
    -- --ignored --exact --nocapture --test-threads=1
```

测试从 `URSA_MEMORY_EVAL_*` 读取 provider 配置。可选设置包括 `URSA_MEMORY_EVAL_PROVIDER`（默认 `openai`）、`URSA_MEMORY_EVAL_HTTP_TIMEOUT_SECS`、`URSA_MEMORY_EVAL_MAX_RETRIES` 和 `URSA_MEMORY_EVAL_CASE`。测试将每个用例写入新建的 JSONL 文件。用 `protocol_ok`、`errors` 和 `checks` 判读协议结果。

## 调用上限与归因口径

上限按 **provider attempt** 计，并在每次真正发送前由 Rust 的传输层预留一个全局许可：

- 主 Agent 的每次 `complete` 请求，包括 Rig 在一次应答内的多轮工具续写；
- 维护模型的每次 `summarize` 请求，包括 Observer、Reflector 和反射压缩阶梯的每一级；
- provider 重试（同一 dispatch 的再次发送）。

全局上限由 `URSA_MEMORY_EVAL_MAX_MODEL_CALLS` 设置，默认和最大值均为 120。单用例上限由 `URSA_MEMORY_EVAL_CASE_CAP` 设置，默认 30，须在全局上限以内。样本里的 `static_plan` 估算请求量，超过预算时测试会打印警告。传输层在发送前强制执行上限。每条 JSONL 记录包含拒绝计数 `calls.refused`、本用例的 `total_provider_attempts` 和累计值 `cumulative_provider_attempts`。

每次 attempt 的 label 由宿主传输层决定（主模型固定 `main`，维护模型固定 `maintenance`），phase 与压缩级只从维护请求自己的宿主信封（`previous_and_sources.phase` / `compression_level`）解析；用户原话、助手文本或工具结果里出现类似 JSON 不会把 main 改归 maintenance。

- `calls.main_*` / `calls.by_phase`：dispatch、attempt、retry、打开延迟、实测请求 token；
- `calls.reflection_attempts_by_level` 与 `compression_levels`：真实出现的压缩级（0..=4），不是硬编码；
- `calls.main_retries` / `by_phase.retries`：只有 `attempts >= dispatches` 时才给出数字；不一致时输出 `null` 并附 `dispatch_attempt_mismatch` / `unattributed_dispatches`，不把未发请求写成 provider attempt；
- `calls.refused` 与 `refused_main` / `refused_unclassified` / `refused_by_phase`：cap 拒绝的预留，和实际 attempt 分开；
- `model.max_retries` 分别记录 `main`（配置值）与 `maintenance`（`session::MAINTENANCE_RETRIES = 8`）。

## 样本与真实语义的对应

| 样本步骤 / 断言 | 实际驱动或读取 |
| --- | --- |
| `final_input` / `reply` | 合成听写入队、`say` 发送音频；按 `confirm` 对真实 `segment_end` / `audio_end` 回 `played` |
| `interrupted` | 发送真实打断文本；源状态应为 `interrupted` |
| `restart` | `shutdown` 后在同一临时目录重新 `bind`；重连后 750 ms 内不得有音频或工具重放 |
| `wait_maintenance` | 等待该 phase 的真实请求完成；断言存在对应 dispatch。观察等待若声明 `consumer_input`，先等到该 case 每个原始来源都有持久 prepared 或 active 范围（队列里的 prepared 范围只算就绪，不算 active），再通过真实 websocket 驱动一次 consumer 轮，最后要求这些原始来源全部 active 才保存快照；没有 `consumer_input` 时保持原来的新增文本块/反思摘要等待。失败信息附带最后一次 maintenance 错误 |
| `consumer_input` | 真实后续用户轮：合成听写→真实模型→确认播放；文本不引入新事实，禁止改记忆、调工具、复述名字，只要求回“好”。它只提供激活已 prepared 页面的原话，单独记入 `timing.consumer_turns` / `consumer_probes`，不进入 `timing.turns` 或来源标签映射 |
| `snapshot_working_memory` | 通过真实 `memory` 工具读取完整 Markdown 与版本 |
| `forget` | 用真实 `memory` forget 动作；`expected_markdown`、版本、代次、resource 在调用前从存储读取，样本不手填代次；再用旧代次重试一次，必须被拒 |
| `working_memory.*` | 读临时 SQLite `texts('working_memory')` 的 Markdown 与版本 |
| `sources.*` / `segments.*` | 读 `sources`、`segments`；未确认播完的文本按设计不落库，检查断言“未听文本不在 segments”，实际说出的句子来自合成 seam；来源 id 缺失时相关检查明确失败 |
| `observations_snapshot_*` | 读 `wait_maintenance` 时刻的 `observation_text_blocks` 文本与 `observation_text_ranges` 来源范围；`prepared_ranges` 只作证据，检查只用 active 范围 |
| `observations_active_nonempty` / `observations_cover_source` / `observations_exclude_source` / `observations_queue_empty` | 读最终文本观察块、范围与队列；来源 id 缺失时检查明确失败，不 vacuous pass |
| `reflection_observed` / `reflection_recorded` / `reflection_slots_cleared` | 真实 `reflection_text` dispatch + 实际压缩级；`after-reflection` 快照里的候选/完成摘要；forget 后最终槽必须被清空 |
| `tools.*` | 合成 `test_weather` 的进程内计数 + `history_tools` 的 `outcome.status`（`succeeded`/`failed`/`cancelled`）；`tool-completed-not-announced` 在重启后追加一个真实状态轮（问是否完成，禁止重新查询和念出天气），用来实际检验“已经说过/不重复播报/不重查” |
| `epoch.*` | 读 `meta('generation')`，与首个请求的 `memory_epoch` 比较 |

与早期草案不同、按实际实现修正的点：工具完成状态是 `succeeded` 而不是 `completed`；未播报文本不持久化；代次与工作记忆版本由产品在运行时拥有；观察是文本块 + 宿主范围，不是带 kind 的 JSON 观察；反思是真实的 0..=4 压缩阶梯，不是“JSON 单次反思”；forget 会删除依赖的文本观察尾部并清空队列/候选，因此候选检查引用 forget 前的快照、槽清空检查引用 forget 后的最终状态。

## 时间、错误与关闭

- 样本固定 `scenario_time`（`2026-11-12T10:00:00+08:00`）。harness 通过现有 `bind_with_options_and_clock` 把它注入 `MemoryStore` 的时钟，并把同一字面量写进每个 case 的临时 developer prompt 副本（只替换 `{{local_time}}`，其余指令逐字保留）。`model.prompt_blake3` 是 canonical 文件哈希，`model.prompt_case_blake3` 是实际使用的副本哈希，`clock` 记录 epoch、字面量和两个哈希。
- maintenance 回调返回 `Err` 时写入 `maintenance_errors`；`maintain` 的 deferred warning 也被 `Measurements` 保留。`maintenance_completed` / `observation_completed` 只是“回调返回”的计数，不是成功证据；等待失败时错误信息附带 `last_maintenance_error`。所有错误在写入记录前用 `URSA_MEMORY_EVAL_API_KEY` 脱敏。
- `restart` 和 `finish` 在 `shutdown` 前等待在途 maintenance 回调（30 s 上限、500 ms 静默）；未排空时记录 `maintenance_drain.drained=false` 并作为协议错误，不会静默通过。`quiesce` 自身只有 2 s，排空由 harness 负责。

## 失败保留与语义审查

- 协议断言失败、运行错误或 panic 的 case 会保留临时目录（含 SQLite effects）；记录写入 `temp_dir`、真实 `calls`/`usage`/`errors`、`maintenance_errors`/`maintenance_drain` 和完整 `checks`（未通过的协议与 semantic 项都在）。只有协议通过的 case 才显式删除临时目录；panic 的 `temp_dir` 在 `catch_unwind` 之前捕获并写入记录。
- `semantic` 检查输出 `status: "pending_review"`、`ok: null`，关键词/子串只放在 `evidence`，不冒充理解；`semantic_pending` 原样来自样本。真实输出需要人工或单独的在线评审逐条阅读，结论与协议断言分开记录。
- 未编译/未运行、已编译/已运行和在线运行的结论分别报告，不能互相顶替。
