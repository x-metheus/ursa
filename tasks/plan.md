# 当前实施：设备动画与界面

状态：两条独立工作线已完成实现与复审修正，主检出整合、父会话独立复核、主机检查和固件三种配置构建均已完成；本次创建的 worktree 与临时分支已清理。实现已提交为 `b5dffae`，默认固件已按用户后续授权刷入并确认启动；板上交互与性能验收尚未完成。

依据：[能力地图](../CAPABILITY-MAP-device-ui.md)、[动画规格](../SPEC-bear-animation.md)、[设置规格](../SPEC-device-settings.md)。本节只记录本次 UI 工作，下方历史结构梳理计划与记忆 OM 待办保留原样。

## 实施结果与边界

- `bear-animation`：统一 `Theme` 的深色背景、白熊和深色眼睛；28 条 authored 动作与自然眨眼；Listening 的 2–6 秒停顿和 12–25 秒舒展；保留短业务态、轮廓/合成、隐藏恢复和原有性能降档。
- `device-settings`：独立设置页优先音量、亮度，端点夹住；次级页保留 Wi-Fi、对讲与时钟；页面跟手、方向速度/距离判定、取消及控件/导航仲裁。`page=0/1` 含义与主屏点击预留保持一致。
- 两条工作线通过 worktree 隔离，主检出单一写入者整合 `app.slint`、主机回调与测试。父会话已核对最终差异、关键代码、日志和实际渲染；清理前逐字节确认两条工作线的最终 diff 与归档补丁一致，随后删除本次 worktree 和临时分支。
- 集成额外复现并修正不可用按钮被当作空白区域、拖动误导航的问题，四个端点均先红后绿；次级入口显式为规格的 44px，并验证 y297.5 可点、y298 及之后不命中；启用按钮用 `Theme.surface.brighter(0.25)` 区分卡片，端点背景确实变暗；二维码测试排除深色卡片圆角之外的背景，保留四边不少于 4 模块距离断言并新增留白逐像素检查。
- 嵌入字体保留原 159 字符并补齐设置所需 10 字，现 169 字符，增加 2,504 字节。主机截图已观察普通与充电文案，板端字体与可读性仍待实测。

## 实际验证（2026-11-10）

根 Cargo 命令统一设置 `CARGO_TARGET_DIR=/home/colin/storage/Projects/ursa/target` 并由 `.git/ursa-device-ui-cargo.lock` 的 `flock` 顺序执行。固件使用自己的 `esp` 工具链和构建目录。

| 命令 | 结果 |
| --- | --- |
| `cargo test -p protocol` | 65 passed |
| `cargo test -p client --features ui` | 75 passed，含 23 个设置窗口测试、26 个动画/渲染测试 |
| `cargo test -p client --features ui,face-30fps` | 75 passed，测试范围相同 |
| `cargo test` | 771 passed，5 个既有 ignored；0 failed |
| `cargo build -p client --bin ui --features ui` | exit 0 |
| `cargo clippy` | exit 0，保留既有 warning，不加 `-D warnings` |
| `cargo fmt --all -- --check` | exit 0 |
| `firmware/`: `cargo build`、`cargo build --features face-debug`、`cargo build --features face-debug,face-30fps` | 三项均 exit 0 |
| `firmware/`: `cargo fmt -- --check` | exit 0；共享模块消除不同工具链 import 排序冲突 |
| `espflash save-image --chip esp32s3 --flash-size 16mb --partition-table firmware/partitions.csv --target-app-partition factory …` | 仅离线生成镜像，普通/调试/降档分别 4,715,680 / 4,718,720 / 4,723,424 B，均小于现有 6 MiB 应用分区 |

集成复审后追加协议边界与回放覆盖、固件松手后退出的真实窗口回归，并重跑协议、两种完整客户端测试、workspace 和根格式检查。生产改动仅为解释现有调度条件的注释，调度与 Slint 均未改变，因此已有电脑构建、Clippy、固件三种构建/格式、离线镜像大小和截图仍有效，不重复执行。未改任何既有 ignored 条目。

运行日志和实际 Slint 软件渲染产物位于本机临时目录 `/tmp/ursa-device-ui-final/`。主要截图为 `home.png`、`settings-controls.png`、`more.png`、`wifi.png`、`settings-charging.png`，另有七态和停顿/舒展关键帧。`listening-{normal,reduced}.mp4` 各 25 秒，`transitions-{normal,reduced}.mp4` 各 18 秒，输入为确定性 1/60 秒步长序列。它们用于审阅动作与颜色，不能作为真实 FPS。

## 集成复审跟进

- 动画 P1 经实证驳回：现有实现先选动作、实际消耗 rest，再记录可见舒展起点并清零 quiet，`quiet + rest` 不会重复计入未来停顿。扩展 259 组 180 秒回放覆盖全部 16 个 2–6 秒停顿区间，保持可见间隔 12–25 秒；2/4/6 秒的确定性临界点测试及 259 组短暂中断回放确认停顿真正结束才出现动作、只有可见起点清零时钟、中断时间不充当 Listening 时间。
- 审查建议的 `quiet >= 12` 仅作为临时变异验证，种子 5 出现 26.314414 秒间隔（exit 101），违反原有 25 秒上限；已还原该变异并保留原条件。父会话已确认按证据保留原实现。没有降低阈值或删减旧覆盖。
- 设置 P2 确认属于测试缺口：新增真实公共窗口回归，100px 拖动后按固件顺序先 `PointerReleased` 再 `PointerExited`，已完成翻页保留、最终位置正确且没有控件回调；原按住时退出取消检查仍保留。
- 本轮新日志位于 `/tmp/ursa-device-ui-final/review-followup/`；主机最终结果使用 `protocol-final.log`、`client-ui.log`、`client-reduced.log`、`workspace.log`、`root-fmt.log`，初始扩展回放及建议变异分别保存在 `stretch-expanded-initial.log`、`stretch-elapsed-only-mutation.log`。现有图片与视频未改变。

## 剩余验收与限制

- 父会话已复核关键调度、手势、值绑定与固件回调，并独立核对最终日志、字体表、镜像大小和主屏/设置/配网渲染。两条 worktree 与临时分支已清理；实现提交为 `b5dffae`，未推送。
- 板上圆屏观感、触摸导航、二维码实扫、熄屏与唤醒、音频并行尚未执行；截图的 Wi-Fi 状态是尚未接上占位卡，码图与安静区另由真实窗口测试验证。
- 板上 FPS、p95、自动降档观感、峰值内存未测量。离线应用镜像可容纳不代表实际运行资源与 BA-07 已验收。
- 集成阶段不烧录或运行固件；用户后续明确授权后已刷入默认固件并检查真实启动，见 [UI-5 记录](todo.md)。设备启动版本为 `b5dffae`，ELF 哈希前缀与本机镜像一致，管理服务和喇叭初始化成功。语音服务端端口未监听，连接未建立；交互与性能验收仍待执行。

---

# 结构梳理计划

状态：**只读清单已完成，未改任何代码。**
日期：2026-11-07，分支 `skill`。

判据：6 条可检查的「补丁信号」——透传层、布尔标志参数、模式字符串重复判断、多职责文件、生产模块中的测试接缝、重复错误映射/逻辑。

---

## 1. 基线实测（改动前）

| 命令 | 结果 |
| --- | --- |
| `cargo test` | **失败**，exit 101。`server` 单元测试 167 passed / **1 failed** / 2 ignored |
| `cargo test -p ursa-provision` | 通过，142 passed |
| `cargo test -p ursa-loopback` | 通过，7 passed |
| `cargo clippy --all-targets` | exit 0，116 条 warning（与 AGENTS.md 描述一致） |
| `cargo fmt --all -- --check` | **失败**，8 个文件有格式差异 |

失败测试：`cloud::tests::background::direct_call_allows_new_input_and_survives_disconnect_without_old_staged_writes`

- 单独重跑仍失败，**非偶发**。
- panic 位于 `server/src/cloud.rs:3075`：`panic!("HTTP connection ended before the request")`，即服务端在测试 fixture 收到请求前关闭了连接。
- 该测试在最近几个提交关注的区域（直连任务、连接替换、旧暂存写入）。**未能判定是回归还是测试需要更新**，取证到此为止。

整树 `cargo test` 在 `server --bin server` 失败后即停止，`provision`/`loopback` 未在整树运行中执行，已单独补跑。

格式差异文件（8 个）：`client/src/face_ui.rs`、`provision/src/autojoin.rs`、`provision/src/lib.rs`、`provision/src/manage.rs`、`provision/src/server.rs`、`server/src/correction.rs`、`server/src/voice_samples.rs`、`server/tests/voice_samples_delete.rs`

### 1.1 S0 进展（已执行）

`git bisect` 定位：`cloud::tests::background::direct_call_allows_new_input_and_survives_disconnect_without_old_staged_writes` 在 `3311797`（新增该测试的提交）通过，在 `6f5fd09 Handle returned direct facts in the current dialogue after reconnect` 首次失败。

定性结论：**生产代码正确，fixture 过严**。探针日志显示通知确实先被派发到即将被替换的连接（请求被合法取消），随后连接 2 注册时重新派发并完成。失败原因是 fixture 的 `read_request` 在客户端未发请求就关闭连接时 `panic!`，该 panic 杀死整个 fixture 任务，后续 `next()` 全部变为「fixture stopped」。

已修（仅测试代码，`server/src/cloud.rs`）：`read_request` 返回 `Option`，连接提前关闭时安静退出，不再 panic。修完该用例通过。

格式：已执行 `cargo fmt --all`，`cargo fmt --all -- --check` 现在退出 0。

**同时发现第二个基线失败**（原先被第一个失败遮住，因为 `cargo test` 在 server bin 失败即停止）：

- `server/tests/session_memory.rs:616`，用例 `voice_interruption_preserves_the_new_answer_and_whole_confirmation`，稳定超时（3/3 复现，3.6s）。
- 在干净 HEAD `9e44d50` 的 worktree 中同样失败 → **与本次改动无关的既有问题**。
- `git log -S` 显示该用例由 `48ed4ea Retain forgotten tool supervisors until shutdown joins cleanup` 新增；该用例**从未通过过**（`9e44d50` 相对它只改文档）。
- 失败点：打断旧应答后重新说话，等待新应答的 `audio_end` 超时。属 `打断 / 确认归属` 行为，不是结构问题。

当前状态：除上述一个用例外，`cargo test` 全绿（server bin 168 passed 2 ignored，全部集成测试通过）。

### 1.2 第二个失败的诊断（未修）

探针结果（已回退，未保留）：

```
onset new-turn gen=1
release samples=4800 gen=1 live=Some(())  → Listen 收到 Heard，转写，应答
complete transcript="gate seven"
gate-cancel active=1                       ← 打断
onset new-turn gen=3                       ← 新一句开始了新轮次
utterance-interrupt turn_open=true         ← 打断广播到达，保护生效，未丢弃已采集音频
release samples=4800 gen=3 live=Some(())   ← 交接前的状态全部正确
release-pushed gen=3                       ← push_down 已返回
（之后 Listen 从未收到 Heard，complete 从未被调用，应答不会开始）
```

结论：**用例是对的，代码有缺陷。** 新一句的 PCM 已采集（4800 样本）、轮次已开（gen=3）、交接已发起，但 `Heard` 帧没有到达 `Listen`。根因放大器在 flowcat 的 `Link::push`：下游接收端不存在时 `tx.send(env).await` 的 `Err` 被丢弃，交接静默失败。

未确证：为何只在打断之后的下一次交接发生（怀疑 `Interruption` 广播导致下游链路被重建），以及修在 Ursa 侧还是需要动 flowcat。

### 1.3 已修复（提交 `529aa50`）

根因确证：flowcat 的 `run_processor` 在收到 `Frame::Interruption` 时会 **drain 下游普通队列**（`drain_on_interruption`，只保留 End/Stop/FunctionCallResult/UpdateSettings）。打断帧有两个来源：flowcat VAD 的 barge-in 广播，和 `UtteranceGate::onset` 自己的广播。两者都在「新一句刚开始」时发出，但会被排队到该句已交接之后才被下游处理，于是把新一句的 `Heard` 一并丢掉。

经历验证的尝试（均不足以修复，或引入错误语义）：

- 把 `Heard` 标成 `uninterruptible()`：drain 会把它 **转给下一个处理器**，跳过 `Listen`，听写永远不会发生。
- 把各帧改成 `FrameClass::System`：逐跳有效（`Heard` → `HeardText` → `AnswerText`），但每跳都要改一个，而且打断还会重置各处理器的在途状态（`SpeakSentences::on_interruption` 清聚合器），whack-a-mole。
- 只去掉其中一处广播、或只关掉 VAD 的 barge-in：仍失败，任一份都足以丢掉交接。

修复（两处，共 14 增 4 删）：

1. `UtteranceGate::onset` 不再广播 `Interruption`。打断已经由 `gate.cancel()` 推进 generation，各处理器本来就用 generation 判新旧，会话循环在 cancel wake 上给客户端发 `clear`。
2. `build_pipeline` 的 VAD 用 `without_barge_in_interruption()`（flowcat 专为“由 turn controller 拥有打断”提供的入口）。

验证：`cargo test` 全库 502 个用例通过（含原先失败的 `voice_interruption_preserves_the_new_answer_and_whole_confirmation`，3/3 稳定）；`cargo fmt --all -- --check` 退出 0；`cargo clippy --all-targets` 仍为 116 条既有 warning（与基线一致）。

遗留：`processors.rs` 里 4 个 `on_interruption` 实现现在收不到打断帧（flowcat 自己也可能发），保留作为框架语义描述，是否删除待定，见 §8。

---

## 2. 六条判据核对结果

| # | 判据 | 结论 | 证据 |
| --- | --- | --- | --- |
| 1 | 透传层 | **基本干净** | 归一化函数体比对全库只有 1 组跨包重复（`client/src/bin/ui.rs:362` ↔ `firmware/src/main.rs:155`）。`firmware/src/provision.rs` 的 44 个薄封装是对 `ursa-provision` 的板级适配，属预期分层 |
| 2 | 布尔标志参数 | **轻微** | 生产签名 25 处 `: bool`，多为「同一事件的两个方向」（`set_link(linked)`、`note_playing(playing)`、`set_visible(visible)`），不算补丁。需关注成组布尔：`server/src/playback/tests.rs:28` `new(inline, progress, stage)` |
| 3 | 模式字符串重复判断 | **干净** | 唯一的多分支字符串解析（`server/src/config.rs:31`）已集中在成对的 `FromStr`/`as_str` 里 |
| 4 | 多职责文件 | **主要问题**，见 §3 | 单文件生产行数与单个 `impl` 块规模都过大，见下表 |
| 5 | 生产模块中的测试接缝 | **干净，但有隔离隐患** | `server/src/jobs.rs:2157-2174` 的注入点全部 `#[cfg(test)]` 正确门控，生产路径无测试专用分支。隐患在测试侧：7 个测试抢同一个全局 `JOB_SAVE_HOOK_TEST` 互斥量串行执行；clippy 报 **21 处** `await_holding_lock`（cloud 5、jobs 8、memory 5、lib 1、playback/tests 1、session_execution_live 1，全部在测试代码） |
| 6 | 重复错误映射 / 重复逻辑 | **基本干净** | 归一化函数体比对无实质重复；`map_err` 形态统计无长尾（`|e| e.to_string()` 29 次属同一惯例，不是补丁） |

### 本轮取证更正（推翻此前口头结论）

1. `SessionDoubles`（`server/src/lib.rs:299`）**不是测试替身**，是生产 DI 结构：`server/src/main.rs:83` 用它装配真实 provider。
2. `ready`/`sync1`/`sync3`/`sync4`（`server/src/lib.rs:327-371`）**不能**改成 `#[cfg(test)]`：`server/tests/` 下 9 个外部集成测试文件在用（如 `server/tests/interrupt.rs:13`）。它们是合法的公开测试支撑 API，位置在 crate 根是命名问题，不是缺陷。
3. `server/src/cloud.rs` 的 413 处 `unwrap()` 中生产代码只有 **2** 处。
4. 首轮统计把 4 个「测试专用模块文件」误算成生产代码（它们由 `#[cfg(test)] #[path=...] mod` 引入）：`server/src/job_control_live.rs`、`server/src/session_execution_live.rs`、`server/src/playback/tests.rs`、`protocol/src/face/tests.rs`。
5. 首轮用「文件里第一个 `#[cfg(test)]`」作切点，把 `jobs.rs`/`memory.rs` 的行数算反了（这两个文件在生产代码内部就有 `#[cfg(test)]` 字段）。**按 `mod tests` 的真实边界重算后，`jobs.rs` 是全仓最大的生产文件**，比 `cloud.rs` 大。

### 修正后的规模

统计规则：遍历每包 `.rs`，在「顶层 `mod ...tests` 及其 `#[cfg(test)]` 属性」处切分；上述 4 个测试专用文件整份计入测试行。规则可复现。

| 包 | 生产行 | 测试行 |
| --- | --- | --- |
| `protocol` | 2,221 | 1,911 |
| `server` | 14,392 | 20,674 |
| `client` | 1,567 | 599 |
| `provision` | 2,706 | 2,790 |
| `loopback` | 138 | 92 |
| `firmware` | 3,603 | 0 |
| 合计 | 24,627 | 26,066 |

生产行数 > 350 的文件：

| 行数 | 文件 | 备注 |
| --- | --- | --- |
| 2,176 | `server/src/jobs.rs` | `impl JobStore` 604-2042，1,438 行 / 24 个方法 |
| 1,715 | `server/src/cloud.rs` | 另有 **13,843 行**测试在同一文件 |
| 1,685 | `server/src/lib.rs` | 7 类职责 |
| 1,415 | `provision/src/manage.rs` | `impl Provision` 531-1285，754 行 / 44 个方法 |
| 1,376 | `firmware/src/provision.rs` | 本轮不覆盖 |
| 1,327 | `server/src/memory.rs` | `impl MemoryStore` 246-1327，1,081 行 / 13 个方法 |
| 1,233 | `server/src/processors.rs` | **0 测试** |
| 861 | `firmware/src/talk.rs` | 本轮不覆盖 |
| 858 | `server/src/playback.rs` | 测试已分离到 `playback/tests.rs`（1,070 行），是全仓最该效仿的样板 |
| 831 | `protocol/src/face.rs` | 关键帧引擎，测试已分离 |
| 800 | `protocol/src/lib.rs` | 协议常量 + 文本消息 + PCM + `JitterBuffer` |
| 728 | `server/src/tasks.rs` | |
| 592 | `server/src/direct_calls.rs` | |
| 550 | `protocol/src/face/clips.rs` | 手写关键帧数据，属内容不属结构 |
| 538 | `client/src/host.rs` | |
| 516 | `provision/src/autojoin.rs` | |
| 513 | `firmware/src/web/api.rs` | 本轮不覆盖 |
| 460 | `server/src/config.rs` | |
| 391 | `client/src/bin/ui.rs` | |
| 362 | `server/src/memory/forget.rs` | |

`server/src/cloud.rs` 的测试占全库测试行的 **53%**（占 `server` 测试的 67%），单块结构：`mod tests`（1717-3820）、`mod real_rig`（1942 起）、`mod background`（3821-15550，11.7k 行、151 个 `fn`）。

---

## 3. 切片清单

共同约束：

- **一次提交只做一件事**，结构改动不夹带语义改动。
- 搬动类改动（S1/S3/S4/S5/S6）必须证明「行为零变化」，证明方式统一为：改动前后 `cargo test -p <pkg> -- --list` 的用例名集合一致，且测试全绿。
- 语义取舍（如 S2 的持久化边界重划）必须先有失败测试。
- 每片开始前重跑基线，不靠上一片的结论。

### S0 · 让基线变绿（前置，未完成则后续无意义）

- 目标：`cargo test` 与 `cargo fmt --all -- --check` 通过。
- 做法：先定性 §1 的失败测试（回归 → 修代码；预期过时 → 修测试；fixture 时序 → 修 fixture），再 `cargo fmt --all`。
- 验证：`cargo test` 全绿；`cargo fmt --all -- --check` 退出 0。
- 提交：`恢复测试与格式基线`。
- 风险：低。若判定为回归，先读 `server/tests/session_execution_live.md` 的在线样本约定，别用改测试的方式掩盖行为变化。

### S1 · 把 `cloud.rs` 的测试搬出生产文件

**状态：已完成（提交 `2e13434`）。**

- 结果：`cloud.rs` 15,554 → **1,717 行**；测试分到 `server/src/cloud/tests.rs`（225）、`cloud/tests/real_rig.rs`（1,886）、`cloud/tests/background.rs`（11,665）。
- 做法：**逐字搬迁**，模块路径不变（`cloud::tests::real_rig`、`cloud::tests::background`），沿用 `playback.rs` 的写法（`cloud.rs` 里 `#[cfg(test)] mod tests;`）。
- 行为不变证明：`cargo test -p server --bin server -- --list` 前后 diff 为空（170 个用例）；`cargo test` 592 个用例全过；`cargo fmt --all -- --check` 退出 0。

**未做（原计划里的按主题再拆）**，实测后判为负收益：

- `background.rs` 的 117 个用例中 52 个（44%）名以 `a_`/`an_`/`the_` 开头，主题只能读正文判断；主题本身也交错（`direct_*` 分布在 1440-2016 与 2315-4121 两段，中间夹 `forgetting_*`、`replacement_*`）。
- 拆成子模块会改变用例路径（`background::x` → `background::direct_calls::x`），丢掉唯一的机械证明（`--list` diff 为空），换来的只是文件更小。
- 前 866 行是 117 个用例共享的 `Harness`，进一步拆分需要把字段改成 `pub(super)`，纯增噪声。

若仍要拆，建议只做「连续同前缀块」，并保留旧→新用例名对照表。

### S2 · 拆 `impl JobStore`

**状态：部分完成——测试已搬出（`c328111`）；按方法拆到兄弟文件不可行。**

- 已做：`jobs.rs` 的 976 行内联测试 → `jobs/tests.rs`（子模块，私有项仍可达）。`jobs.rs` 3,153 → 2,178 行。`cargo test -p server -- --list` 前后 391 个用例名完全一致；全库 592 个测试通过；fmt/clippy 无变化。
- 不可行原因：Rust 的固有方法私有于**声明它的模块**。把 `impl JobStore` 的 49 个方法拆到 `jobs/{store,persist,lifecycle,read,delivery,forget}.rs` 后，兄弟模块之间互调产生 **27 个 `E0624 method is private`**，另有 4 处 doc comment 被切断。要消除只能给 49 个方法加 `pub(super)`——那是为了绕过编译器而放宽可见性，属于补丁，不是结构。
- 真正可行的两条路：
  1. **拆类型**：`JobStore` 内含 `Persist`/`Lifecycle`/`Delivery`/`Forget` 子结构，各自只在同一文件内实现。属语义改动，需先补测试（`processors.rs` 那类零测试区域的方法论同样适用）。
  2. 维持单文件。2,178 行里 `impl JobStore` 占 1,438 行，可读性靠方法聚类与注释，不靠文件切分。

**最终判断：不拆（`JobStore` 保持单文件）。** 字段层面它已经内聚：一个 `Mutex<State>` 装全部持久状态，其余是 4 个 watch/notify 通道、路径、执行槽和测试钩子。49 个方法都是这个状态机上的操作，必须被同一把锁串行化；拆成 `Persist`/`Lifecycle`/`Delivery`/`Forget` 子类型只会让每个方法绕一层转手，属于仪式而不是结构。真正的接缝在 `State` 的字段语义，不在方法分布。

建议：暂不推进，把 S3（`lib.rs`）提前——`lib.rs` 的拆分对象是类型与自由函数，`pub(super)` 在 crate 根子模块里是自然可见性，不会撞上同一堵墙。


### S3 · 拆 `server/src/lib.rs` 的 7 类职责

**状态：已完成（`47514b6`）。** `lib.rs` 2,183 → **931 行**，拆出 `types.rs`(344)/`turn_state.rs`(483)/`pipeline.rs`(325)/`transport.rs`(123)/`test_support.rs`(55)；`server::X` 路径全部保留（re-export）；8 处 `pub(crate)` 放宽，无新增 `pub`；`--list` 一致、592 通过、`cargo doc` 通过。

- 证据（按行）：模块声明与 re-export（20-66）、共享类型（104-298）、测试支撑 `ready`/`sync1-4`（327-371）、turn 状态机（`TurnInner` 451-467、`TurnState` 468-914，446 行）、绑定与管线装配（`BoundSession` 915-989、`bind*` 990-1116、`build_pipeline` 1137-1189）、传输适配（`ConnectionSocket` 1219-1283）、会话主循环（`session` 1321-1686，365 行）。
- 做法（每步一个提交）：共享类型 → `types.rs`；turn 状态机 → `turn_state.rs`；管线装配 → `pipeline.rs`；传输适配 → `transport.rs`；测试支撑 → `test_support.rs`（仍 `pub`）。
- 行为不变证明：`cargo test -p server` 全绿 + `server` 的公开项清单前后 diff 为空（`grep '^pub '` 或 `cargo public-api`）。
- 风险：中。这是 crate 根，`server::X` 路径被 `server/tests/*.rs` 与 `client` 依赖，re-export 必须保持。

### S4 · 按后端边界拆 `cloud.rs` 生产部分

**状态：已完成（`16d4580`）。** `cloud.rs` 1,717 → **56 行**门面，拆出 `cloud/{session,speech,text,budget,tools}.rs`；`cloud::doubles` 与测试模块声明留在 `cloud.rs`；测试文件只有机械路径改动；`--list` 一致、592 通过。

- 证据：1,715 行里至少 5 个变更理由——会话装配（`AgentSession`、`agent_session`、`connect_mcp`、`OwnedTools`）、语音 I/O（`transcribe`、`synthesize`、`*_http`、`speech_http_*`）、文本补全与流（`prepare_completion`、`push_completion`、`CompletionExecution`、`RecoverModel`、`RetryDispatches`）、上下文预算（`BudgetHook`、`RequestTokenCounter`、`request_estimate`、`log_budget_parts`）、工具注册（`Memory`、`WriteText`、`ScheduledTasks`、`Jobs`、`AskUser`、`DirectCallsTool`）。
- 做法：`cloud/{session,speech,text,budget,tools}.rs`，保持 `cloud::doubles()` 入口不变。工具注册里的 `Memory`/`WriteText` 必须与 `memory.rs`、`playback.rs` 的既有写路径对照，**避免出现第二套写路径**。
- 行为不变证明：S1 完成后测试已独立，`cargo test -p server` 全绿即可。
- 风险：中。`BudgetHook`/`RecoverModel` 实现 `rig` 的 `AgentHook`/`Serve`，搬动时注意 trait 可见性。

### S5 · 拆 `impl MemoryStore`

**状态：已完成可做部分（`c2844c7`）。** `memory.rs` 2,957 → **1,658 行**，1,292 行内联测试搬到 `memory/tests.rs`（子模块，私有项仍可达，零可见性改动）；`--list` 一致、592 通过。

**未做**：把 `impl MemoryStore`（1,081 行 / 13 方法）拆成 recall/compact/forget/maintain 子模块——与 S2 同一堵隐私墙，需拆类型（语义改动）。

- 证据：`server/src/memory.rs` 1,327 行生产；`impl MemoryStore` 246-1327（1,081 行 / 13 个方法），其中 `recall`、`compact`、`forget`、`maintain` 是四个大体量方法。同目录已有 `memory/forget.rs`（362 行），说明拆分方向已经存在但没做完。
- 做法：`memory/{recall,compact,forget,maintenance}.rs`，与既有 `memory/` 目录对齐；`memory.rs` 只留 `MemoryStore` 定义与构造。
- 行为不变证明：`cargo test -p server` 全绿；记忆相关测试（`server/tests/session_memory.rs`）用例名集合不变。
- 风险：中。记忆写入与遗忘有「持久化失败」「重启恢复」断言，搬动不动断言。

### S6 · 整顿 `provision/src/manage.rs`

**状态：已完成（`372c455`）。** `manage.rs` 1,485 → **31 行**门面 + `manage/{credentials,codec,status,state,tests}.rs` + 新建 `provision/src/json.rs`（`push_json_string` 的新家）；`crate::manage::X` 与 `ursa_provision::X` 路径不变；6 处 `SavedNetwork` 字段放宽为 `pub(super)`（等于原 `manage` 子树）；provision `--list` 一致（145）、592 通过。

- 证据：1,415 行；`impl Provision` 531-1285（754 行 / 44 个方法）；同文件还有凭据类型、二进制编解码（`encode_saved`/`decode_saved`/`put`/`take`）、4 组错误类型、管理页 JSON 输出（1285-1390）。另一处：通用 JSON 转义函数 `push_json_string`（`manage.rs:1394`）被 `scan.rs:14` 与 `server.rs:207-213` 以 `crate::manage::` 引用——通用工具寄居在领域模块。
- 做法：`manage/{codec,status,state}.rs` + 新的 `json.rs`（`push_json_string` 与手写 JSON 的公共归处）。
- 行为不变证明：`cargo test -p ursa-provision` 142 用例全绿；JSON 转义已有用例（`scan.rs:414`）。
- 风险：低-中。`ursa-provision` 被固件依赖，改完必须编译一次固件。

### S7 · 给 `processors.rs` 补网

**状态：已完成（`a18ea11`）。** 新增 `processors/tests.rs` 1,025 行 / **22 个用例**，全部通过真实 `flowcat_core` 流水线驱动，不直接调私有步骤；生产代码只多一行 `mod tests;`；原有用例名不变，总数 592 → **614**。

- 证据：1,233 行生产代码、**0** 测试，内含 5 个 `FrameProcessor` 实现（`UtteranceGate`、`Listen`、`Answer`、`SpeakSentences`、`Downlink`）。
- 做法：只补特征测试锁住现状，不重构。可与其他切片并行。
- 风险：低，工作量最大。**这一片不做，`processors.rs` 就不该参与任何重构。**

### S8 · 可选收尾（每项独立评估，默认不做）

**状态（本轮结果）：**

- ✅ **S8b 已完成（`b4735dc`）**：jobs 的两个故障注入点挂到 store 实例上，删除全局 `JOB_SAVE_HOOK_TEST` 与 `Reset` 守卫，钩子先 clone 再调用；clippy 116 → 107。测试断言与用例名零改动。
- ✅ **S8d 已完成（`11b3460`）**：107 条 clippy warning 全部真修，**未新增任何 `#[allow]`/`#[expect]`/crate 级屏蔽**，clippy 现在 **0 条**；唯一改写的断言是 `assert_eq!(x.is_some(), true)` → `assert!(x.is_some())`（等价）。614 测试通过、`--list` 一致。
- ✅ **S8a 已完成（`187faec`）**：`client/src/ui_settings.rs` 用 `#[path]` 被两边分别包含（与仓库已有的 `face_ui.rs` 同一套做法），逻辑一份、类型各解析到本 crate 生成的 `AppWindow`。主机侧 `--features ui` 构建通过、614 测试通过、clippy 0；固件未编译验证。
- ✅ **S8c 已完成（`6d039af`）**：`JitterBuffer`（325 行 + 18 个测试）从 `protocol` 搬到 `ursa-loopback`；`protocol` 73 → 55 个用例，`ursa-loopback` 7 → 25，总数 614 不变。固件本来就依赖 `ursa-loopback`，依赖图未变，`talk.rs` 只改两处路径。固件编译未验证（本机无 ESP-IDF）。

- `processors.rs` 的 4 个 `on_interruption` 实现（`UtteranceGate`/`Listen`/`SpeakSentences`/`Downlink`）在 §1.3 之后收不到打断帧。保留还是删除，需与“打断 = generation 推进”的约定一并决定；若删除，`Downlink` 里的 `turns.cancel_older_than` 需要改用其他入口。

- `client/src/bin/ui.rs:362-397` 与 `firmware/src/main.rs:155-190` 的 `set_setting_detail`/`toggle_setting_detail` 完全相同：两个二进制共用 `client/ui/app.slint`，但 Slint 逻辑没有共享宿主。消除它需要新建不依赖平台的 UI 逻辑模块，属结构决策。
- `server/src/jobs.rs` 的 7 个测试靠全局 `JOB_SAVE_HOOK_TEST` 串行；改成每测试独立注入即可并行。连带 21 处 `await_holding_lock`（全部在测试）可一并消除。
- `protocol/src/lib.rs` 的 `JitterBuffer`（274-577，约 300 行）只被 `firmware/src/talk.rs` 使用，却是共享协议的公开 API——是否下沉到 `loopback/`（主机可验证、不依赖板子）值得单独决策。
- 清理 116 条 clippy warning（`chunks_exact_to_as_chunks` 4、`redundant_closure_call` 5、`type_complexity` 2、`too_many_arguments` 2 等），按 lint 分批提交。

---

## 4. 明确不做

- 不改 `cloud.rs`、`jobs.rs` 的行为、提示词与协议。
- 不动 `protocol/src/face/clips.rs`（549 行手写关键帧数据，是内容不是结构）。
- 不碰工作区里已有的 `.agents/skills/` 删除改动；本计划所有提交与之分开。
- 不为了「消除 `unwrap`」改测试代码；生产只有 2 处。
- 不加 `-D warnings`。
- 不在同一提交里同时搬文件与改语义。

## 5. 待决定

1. **S0 剩余的失败用例** —— **已修复**，见 §1.3，提交 `529aa50`。
2. **本轮范围**：只做 S1+S2+S3（`server` 主干），还是连 S4/S5 一起做？
3. **固件验证**：S6 触及 `ursa-provision`，需要一次固件编译确认；是否本轮执行？
4. **S2 的深度**：只搬动（低风险），还是顺带重划「预约/交付」的状态机边界（需要先写失败测试）？
5. **S8 是否纳入**：三项都是结构决策，建议各自单独评估。

## 6. 未覆盖范围

`firmware/src/`（3,603 行、0 测试）与 `web/` 未做判据核对。固件是 `exclude` 的独立包，需要它自己的工具链和板级验证；若纳入，按 `firmware/AGENTS.md` 单独取证。
