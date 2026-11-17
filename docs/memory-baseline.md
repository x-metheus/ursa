# 记忆基线采集（T0）

这是记忆基线的历史与当前采集说明。历史 T0/T8/T10 段使用旧 document 路径；M25 段使用当前 MessageHistory + Working Memory + thread OM（SQLite）。两者都只打开临时目录，不读取 `URSA_DATA_DIR`，不访问生产记忆，也不调用任何真实模型。

## Mastra 三层对齐实施前基线（M00，2026-11-12）

本节是新改造开始前的实际运行结果；下方 T0/T8/T10 保留历史口径，没有重写旧结论。

| 命令 | 当前结果 |
| --- | --- |
| `cargo test -p server` | exit 0；合计 522 passed、0 failed、5 ignored（19 个测试结果块，含 doc-tests） |
| `cargo build -p server` | exit 0 |
| `tools/memory-baseline.sh` | exit 0；1 个隔离测量测试通过，199 filtered out；没有真实模型调用 |

命令顺序执行，测试/构建日志和摘要保存在 `/tmp/ursa-mastra-checkpoint-a/baseline-{server-test,server-build,memory}.log` 与 `baseline-results.json`。本次测量 JSON 为 `/home/colin/.cache/ursa/memory-baseline/20261112T154338Z.json`，包含现有 JSON/SQLite 两后端结果；这是当前旧 OM 的本地基线，不是新三层实现的验收。

新合成样本与语义映射见 [Mastra 对照样本](research/mastra-memory-fixtures.md)。目标行为将随 M01 起各任务 接入实际请求、消息存储和状态机测试；样本文件存在不代表相应功能已实现。

## M25：当前组合的本地基线（2026-11-14）

本段是 M23 默认入口修正后的实际本地测量：`SessionOptions::default()` 选择 MessageHistory + 九字段 Markdown Working Memory + thread OM，存储为 SQLite。维护 double 返回固定合成 `<observations>` 文本，不联系 provider。

| 命令 | 结果 |
| --- | --- |
| `tools/memory-baseline.sh`（`URSA_CARGO_LOCK` 指向共享锁） | exit 0；历史 document 报告与当前 text 报告各 1 个 ignored 测量测试通过 |
| `cargo test -p server --lib memory::baseline` | 通过（含短测试 `baseline_text_combination_is_current`） |
| `cargo build -p server` | exit 0 |

本次 text 报告：`/tmp/ursa-mastra-completion/herdr-parallel/m25b-text.json`；M25 运行时脚本还同时跑了历史 document 报告，M28 退役旧 OM 后脚本只写 `URSA_MEMORY_BASELINE_TEXT_OUT`。脚本同时记录实际 `cargo_lock` 与 `context_budget`；两项 `*_BLOCK_AFTER_TOKENS` 也会被 unset，避免外部覆盖改变测量。

| 指标 | 本次本地结果 |
| --- | ---: |
| 短轮次 | 4（否定/数字/更正/故事各一轮） |
| 短轮次期间维护调用 | 0（默认 6k 观察间隔，未到阈值） |
| 显式观察调用 | 13（4 轮 + 打断 + 工具对 + 其他待处理消息，每次一个 bounded page） |
| 维护失败 | 0 |
| 已激活观察块 | 4 |
| 长来源准备 chunk | 10 |
| 长来源维护调用 | 5 |
| 激活后队列块 | 0 |
| 活跃观察 token | 98 |
| 剩余未观察原话 token | 39 |
| 存储文件字节 | 147456（SQLite 页分配） |
| 前台均值 / 最大 | 23.346 ms / 35.368 ms |
| 视图均值 / 最大 | 22.295 ms / 34.462 ms |
| 输入追加均值 | 0.258 ms |
| 应答追加均值 | 0.223 ms |
| finish 均值 | 0.175 ms |
| fit 均值 | 0.388 ms |
| 维护等待均值 / 最大 | 91.389 ms / 151.849 ms |

样本断言：否定原话、数字原话、故事原话、打断原话均保留；跨天更正来源被遗忘后从历史、Working Memory 和活跃观察范围移除，无关 Interests 保留；工具结果进入观察但标记为 not spoken；长来源跨多个准备 chunk，激活消费至少一个 chunk。`json_backend` 明确记录为 `unsupported: the current text format requires SQLite`。

限制：这是 debug 构建、单次运行、共享机器上的本地数字；维护 double 只返回合成文本，token 数由本地 `estimate_tokens` 计算，不是 provider usage、真实压缩质量或网络延迟。T0/T8/T10 的数字保留为旧 document 路径历史，不能与上表直接比较。

## 运行

```text
tools/memory-baseline.sh
```

脚本做的事：

- 用 `flock` 串行化共享 Cargo 缓存构建；默认锁在 `$CARGO_TARGET_DIR/.om-cargo.lock`，可用 `URSA_CARGO_LOCK` 指向共享锁；
- 清掉 `URSA_APP_INPUT_TOKENS`、`URSA_MODEL_CONTEXT_TOKENS`、`URSA_OUTPUT_TOKENS`、`URSA_MAINTENANCE_OUTPUT_TOKENS`、`URSA_MEMORY_*` 和 `URSA_TOKENIZER_FILE` 的外部覆盖，固定使用默认预算（T4 起：应用输入 131072，模型窗口 262144，业务输出预留 4096，维护输出预留 32768）；T0–T3 的旧日志记录的是当时的应用输入 32768，前后不能直接比较；
- 只跑当前 text 组合报告（MessageHistory + Working Memory + thread OM）；历史 document 报告入口已随旧 OM 退役删除，T0/T8/T10 数字只作为历史 artifact 保留；
- 运行 `cargo test -p server --lib memory::baseline::reports_text_combination_baseline`；
- 把 JSON 日志写到仓库外：`URSA_MEMORY_BASELINE_TEXT_OUT`，默认 `${XDG_CACHE_HOME:-$HOME/.cache}/ursa/memory-baseline/<UTC 时间>-text.json`。

也可以手动指定日志路径：

```text
URSA_MEMORY_BASELINE_TEXT_OUT=/tmp/ursa-memory-baseline-text.json tools/memory-baseline.sh
```

测量部分标记为 `#[ignore]`，因为计时不适合每次 `cargo test` 都跑；`memory::baseline` 里另有四个短测试（工具结果边界、跨天更正、T10 质量样本、当前 text 组合 `baseline_text_combination_is_current`）留在常规测试集中。

## 样本与行为断言

| 样本 | 固定内容 | 行为断言 |
| --- | --- | --- |
| 短轮次 | 4 轮短听写与已确认应答 | 全部原话保留；默认视图包含旧轮；每轮一次维护；无维护失败 |
| 长故事 | 30 轮约 400 字的连续故事 | 30 条原话全部保留；默认视图只保留近期部分；早期线索仍可按页召回 |
| 超长来源 | 一条超过 1.5 倍观察预算的单条来源（按当前预算生成，默认约 5.6 万 token） | 原话完整保留且可按字符偏移分页召回；按实际观察请求预算分成多次有界批次，只有最后一批完成后才标记为已观察；下一条短输入和重启后的短输入都可正常处理；观察失败次数为 0 |
| 工具结果边界 | 最终听写、已确认播完的应答，以及一份超过应用输入预算、从不传入记忆的原始工具结果 | 原始工具结果不进入 `memory.json`，也不进入观察请求；不增加维护调用；播完的工具事实应答仍按普通原话进入维护 |
| 跨天更正 | 第一天蓝色，第二天“其实……红色” | 两条原话都保留、都可召回；更正观察的类型为 `correction`；两条来源 ID 不同 |

超长来源样本的维护上限取当前实际应用输入预算，仍只是**本地合成的请求边界**，不代表任何 provider 的实际拒绝或 token 计数。T0 的失败日志（`/tmp/ursa-memory-baseline-final3.json`）保留为修复前证据；T1 之后同一场景断言分块观察、短输入恢复和分页召回。

## 指标口径

日志只写大小、次数和耗时，不写听写、应答、档案或密钥。

- `maintenance.calls` / `maintenance.failures`：观察/反思 double 被调用的次数和失败次数；`input_batches` 是收到的批次数，不记录内容。
- `timings.foreground`：一轮从记录输入到应答确认、视图装配合计的前台耗时。
- `timings.input_append`、`reply_append`、`finish`：各次 JSON 写入耗时。
- `timings.view`：构建默认 `PromptView` 的耗时。
- `timings.fit`：按本地 tokenizer 估算装配完成请求的耗时；如需压缩，包含同步压缩等待。
- `timings.maintenance_wait`：`quiesce` 等待后台维护结束的时间，和前台等待分开记录。
- `timings.recall_page`、`recall_pages`、`recall_total_matches`：分页召回每页耗时与页数。
- `store_bytes`：场景结束时该目录所用存储文件的大小；`run.backend` 是 `json` 或 `sqlite`。SQLite 文件按页分配，空库也占约 90 KB，不能与 `memory.json` 的字节数直接比较内容大小。
- `context_budget`：本次实际解析出的预算；未设置外部覆盖时应为默认值。

## 缓存和比较条件

所有命令共用主工作区的 `target/`（脚本通过 `git-common-dir` 解析，也可用 `CARGO_TARGET_DIR` 覆盖），并用该目录的 `.om-cargo.lock` 串行运行。日志记录 `cargo_target_dir` 和 `debug_assertions`。

这是 **test 配置的本地测量**，不是 release 基准，也不是 provider 的 token usage 或网络延迟。T10 的 `provider_usage` 保持 `null`：本轮没有可用的隔离 provider 凭据，因此真实模型的 usage、质量和延迟仍未验证，T10 中对应的验收项保持未勾选。前后比较必须使用同一构建配置、同一机器负载和同一组样本（两个后端各自从空目录开始）；不要把不同缓存条件、不同构建配置或真实模型调用与本地数字混在一起。真实模型的质量和 usage 需要另用隔离数据、按现有在线样本规则单独记录；本基线明确记录 `real_model: false` 和 `model_calls: 0`。

