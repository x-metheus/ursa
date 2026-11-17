# 隔离真实模型记忆评估（M26）

本目录的样本与 [tools/memory-live-eval.py](../../tools/memory-live-eval.py) 一起，构成 M26 的隔离在线评估入口。它复用生产 `complete` / `summarize` 适配器、真实会话管线、真实工具分发和临时 SQLite，只把听写、播放确认和外部工具效果换成合成输入。默认模式完全离线；只有显式 `--run` 才会联系 provider。

评估显式选择当前 **text observation** 路径（`SessionOptions.text_observation = true`），断言 `observation_text_blocks` / `observation_text_ranges` / `observation_text_queue` / `observation_text_reflection` 的真实行与范围，不使用 legacy JSON `observations` 表做空集合断言。主线若把文本观察变成唯一路径并删除开关，只需删掉 `session_options()` 里的 `text_observation` 一行。

## 文件

| 文件 | 作用 |
| --- | --- |
| `server/tests/fixtures/mastra-memory-live.json` | 8 个固定样本：步骤、可断言的存储/执行效果、3×8 条待验语义项 |
| `tools/memory-live-eval.py` | 离线校验器、`--run` 驱动、`--self-check`、`--self-test` |
| `server/src/cloud/tests/memory_live.rs` | Rust harness：真实适配器 + 合成听写/合成/工具 + 临时存储断言 + 逐 attempt 预算 |
| 本文件 | 口径、命令、失败保留和不能证明的事 |

## 离线验证（默认，无网络）

```text
python3 tools/memory-live-eval.py --validate-only --cases server/tests/fixtures/mastra-memory-live.json
python3 tools/memory-live-eval.py --self-check
python3 tools/memory-live-eval.py --self-test
cargo test -p server --bin server cloud::tests::memory_live -- --test-threads=1
```

`--validate-only` 只读取样本并检查结构、跨步骤引用（含 `wait_maintenance` 快照标签）、生产 `MemoryBudget::validate` 约束和安全边界；它不导入网络模块、不启动子进程、不读 `.env` 或 `data/`。`--self-check` 用 AST 列出脚本导入（只允许 `urllib.parse` 这类纯解析器）；`--self-test` 用变异样本和桩 `cargo` 验证校验器、驱动、cap 边界、输出守卫和错误路径，不编译、不联网。

Rust 模块有 17 个单元回归（预算归因、CAS/cap、拒绝先于 inner transport、label 归因、临时目录生命周期、场景时钟与 prompt 副本、maintenance 错误与密钥脱敏、prepared/active 就绪、consumer 输入长度、wm_field 多行值、脱敏、丢失通知的 100 ms 重检）+ `validate_cases`，共 18 个非 ignored 测试；`run_cases` 保持 `#[ignore]`，只由显式 `--run` 驱动。共享 `target/` 的 server 测试产物可能来自其他 lane；本 lane 的一次性验证在必要时只清理 server package 产物（`cargo clean -p server`），驱动不触碰源码或 target。

离线通过只证明样本形状、驱动逻辑、预算/归因/守卫单元和存储断言代码，不证明模型理解，也不证明真实存储效果。样本声明的 `static_plan` 是按请求数乘适配器重试上限的**估算**（当前 189，含 5 个 consumer 轮和 1 个重启后状态轮），不是运行时上界，也不等于强制上限：强制上限始终是 120。因此默认的 `--validate-only`（cap 120）会以退出码 1 拒绝本样本，这是预期且正确的严格结果；`--run` 只把它当警告，逐次发送前仍按 120 拒绝超限尝试。

## 在线运行（显式、隔离）

```text
export URSA_MEMORY_EVAL_BASE_URL=...      # 隔离测试 provider
export URSA_MEMORY_EVAL_MODEL=...
export URSA_MEMORY_EVAL_API_KEY=...
# 可选：URSA_MEMORY_EVAL_PROVIDER（默认 openai）、_HTTP_TIMEOUT_SECS、_MAX_RETRIES、_CASE
python3 tools/memory-live-eval.py --run --cases server/tests/fixtures/mastra-memory-live.json \
    --max-model-calls 120 --out /tmp/ursa-mastra-memory-eval
```

- 只从 `URSA_MEMORY_EVAL_*` 读取 provider，值先 trim；纯空白视为缺失。普通 `URSA_TEXT_*` / `URSA_PROVIDER_*`、`.env`、`data/`、agent 会话凭据都不会被转发或当作回退；缺少隔离配置时 `--run` 以退出码 3 拒绝。
- 子进程环境按允许列表构造（基础系统变量、`CARGO_TARGET_DIR`、清洗后的 `URSA_MEMORY_EVAL_*`），不继承其他 `URSA_*` 或供应商密钥变量。
- `--out` 必须是**本 WT 与主 worktree 之外的新目录**；`data/`、`.env` 路径分量、仓库源码树、已有证据目录和普通文件都会被拒绝，`resolve()` 后的 symlink 目标同样检查。`--validate-only --out` 复用同一守卫，只允许写仓库外的报告文件。记录写入 `records.jsonl`，汇总写入 `summary.json`，子进程输出写入 `execution.log`；已存在的证据不会被覆盖。
- 单 case 上限取 `min(fixture.case_max_provider_attempts, --max-model-calls)`，因此 `--max-model-calls 1..29` 仍是合法运行，Rust 端也会显式校验 `case_max <= max_attempts`。
- 共享 Cargo 目标目录默认由 `git rev-parse --git-common-dir` 推出（主工作区 `target/`）。该缓存由主写入 lane 独占时不要并行编译；运行前取得内部时隙。

## 调用上限与归因口径

上限按 **provider attempt** 计，并在每次真正发送前由 Rust 的传输层预留一个全局许可：

- 主 Agent 的每次 `complete` 请求，包括 Rig 在一次应答内的多轮工具续写；
- 维护模型的每次 `summarize` 请求，包括 Observer、Reflector 和反射压缩阶梯的每一级；
- provider 重试（同一 dispatch 的再次发送）。

全局上限固定 120（`--max-model-calls`，最大 120），单 case 上限默认 30。超限的尝试被拒绝、不会到达 provider；`summary.json` 的 `calls.cap_exceeded` 和 `records.jsonl` 的 `calls.refused` / `refused_main` / `refused_unclassified` / `refused_by_phase` 记录实际结果。驱动边读 `records.jsonl` 边累加，超限立即终止子进程并保留已完成项。每条记录同时给出本 case 增量 `total_provider_attempts` 和全局预算的累计快照 `cumulative_provider_attempts`（`Budget.used`，不重置），便于跨 case 边界核对实际总量。估算 189 高于强制 120 时：`--run` 打印警告并继续（按 120 逐次拒绝），`--validate-only` 严格拒绝（退出码 1）；两者都不改变 120 这个上限。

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
