# 记忆基线采集（T0）

这是[记忆观察与反思改进方案](../tasks/memory-om-plan.md) T0 的隔离基线，用于在 T1 之后用同一组样本比较正确性、维护次数和前台等待。它只打开临时目录里的 `memory.json`，不读取 `URSA_DATA_DIR`，不访问生产记忆，也不调用任何真实模型。

## 运行

```text
tools/memory-baseline.sh
```

脚本做的事：

- 用 `flock` 串行化共享 Cargo 缓存构建；
- 清掉 `URSA_APP_INPUT_TOKENS`、`URSA_MODEL_CONTEXT_TOKENS`、`URSA_OUTPUT_TOKENS`、`URSA_MAINTENANCE_OUTPUT_TOKENS`、`URSA_MEMORY_*` 和 `URSA_TOKENIZER_FILE` 的外部覆盖，固定使用默认预算（T4 起：应用输入 131072，模型窗口 262144，业务输出预留 4096，维护输出预留 32768）；T0–T3 的旧日志记录的是当时的应用输入 32768，前后不能直接比较；
- 用同一组样本分别跑 JSON 与 SQLite 两个后端（各自新建临时目录），日志里 `runs` 每项带 `backend`；
- 运行 `cargo test -p server --lib memory::baseline::reports -- --ignored --nocapture --test-threads=1`；
- 把 JSON 日志写到仓库外：
  `${XDG_CACHE_HOME:-$HOME/.cache}/ursa/memory-baseline/<UTC 时间>.json`。

也可以手动指定日志路径：

```text
URSA_MEMORY_BASELINE_OUT=/tmp/ursa-memory-baseline.json tools/memory-baseline.sh
```

测量部分标记为 `#[ignore]`，因为计时不适合每次 `cargo test` 都跑；`memory::baseline` 里另有两个短测试（工具结果边界、跨天更正）留在常规测试集中。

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

## T8：SQLite 与 JSON 的同条件本地对比

新目录默认使用 `memory.sqlite3`；带 `memory.json` 的目录继续用 JSON 后端。上面的样本在 T8 之后对两个后端各跑一遍，断言相同，只有存储实现不同。一次默认预算（应用输入 131072、模型窗口 262144）的本地结果：

| 指标（30 轮长故事 / 超长来源） | JSON | SQLite |
| --- | ---: | ---: |
| 长故事：每次听写追加均值 | 0.75 ms | 0.36 ms |
| 长故事：每次确认应答追加均值 | 0.79 ms | 0.36 ms |
| 超长来源：每次听写追加均值 | 0.91 ms | 0.22 ms |
| 长故事：分页召回单页均值 | 5.85 ms | 5.82 ms |
| 长故事：存储文件字节 | 58989 | 135168（页分配） |
| 超长来源：存储文件字节 | 37108 | 155648（页分配） |
| 维护调用 / 失败 | 1 / 0（长故事），2 / 0（超长来源） | 同左 |
| 超长来源分批与重启后短输入 | 2 批，成功 | 2 批，成功 |

解释与限制：

- 这些是 debug 配置、单次运行、共享机器上的本地数字；差异只有零点几毫秒，不能当作 release 基准或 provider 延迟。
- JSON 每次写回整份文档，追加成本随文件增长；SQLite 每次事务只插入新的片段行并更新该来源的小字段，所以同一场景里长故事与超长来源的追加反而更快。两者在这个规模下都远小于一次前台请求的时间。
- **没有消除全量内存驻留**：两个后端在打开时都把整份文档读进内存，`PromptView`、召回打分和覆盖判断仍遍历内存中的全部来源与观察。SQLite 只改变了持久化和分页读取，来源数量很大时内存占用仍随历史线性增长。分页只在加载（每页 256 行）和 `recall` 的结果分页上生效。
- SQLite 文件按 4 KB 页分配，空库也约 90 KB；文件字节数不能当作「存了多少原话」的指标。

## 缓存和比较条件

所有命令共用主工作区的 `target/`（脚本通过 `git-common-dir` 解析，也可用 `CARGO_TARGET_DIR` 覆盖），并用该目录的 `.om-cargo.lock` 串行运行。日志记录 `cargo_target_dir` 和 `debug_assertions`。

这是 **test 配置的本地测量**，不是 release 基准，也不是 provider 的 token usage 或网络延迟。前后比较必须使用同一构建配置、同一机器负载和同一组样本（两个后端各自从空目录开始）；不要把不同缓存条件、不同构建配置或真实模型调用与本地数字混在一起。真实模型的质量和 usage 需要另用隔离数据、按现有在线样本规则单独记录；本基线明确记录 `real_model: false` 和 `model_calls: 0`。

## 失败证据与 T1 前后对比

T0 日志（`/tmp/ursa-memory-baseline-final3.json`）的 `oversized_source.known_failure` 保存了修复前的两次失败：第一次是下一条短输入，第二次是重启后的短输入；阶段、错误文本和“本地合成边界”的范围说明都在该字段里。这份日志不随代码更新，作为修复前证据保留。

T1 之后同一场景的日志记录 `fixed_by: "T1"`、`observation_batches`、`observation_failures`、`tail_page_heard_chars` 和重启后的维护次数。一次默认预算（应用输入 32768、模型窗口 262144）的本地结果：

| 指标 | T0（修复前） | T1（修复后） |
| --- | ---: | ---: |
| 超长来源 | 约 42005 合成的维护 token 上限下失败 | 96007 字符 / 56005 token，按 32768 预算分 2 批 |
| 观察失败 | 4 / 4 | 0 |
| 下一条短输入 | 失败 | 成功装配 |
| 重启后的短输入 | 失败 | 成功装配 |
| 原话保留 | 是 | 是（96007 字符不变） |
| 分页召回 | 1 页 / 1 条匹配 | 1 页 / 1 条匹配，且可按 `offset` 读到尾部 |
| `memory.json` | 216906 B（场景中途） | 289309 B |

这些仍是 test 配置、单次运行、共享机器上的本地测量，只用于同条件前后比较，不是 release 基准或 provider usage。若某次运行出现其他场景断言失败，测试仍会先写日志再报错，便于保留失败现场；日志路径在标准输出中打印。
