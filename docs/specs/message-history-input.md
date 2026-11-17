# 消息历史输入契约

状态：M06–M08 已实现并通过 Checkpoint C 全量检查和独立审阅；用户“继续”已确认，输入契约冻结；M09 格式升级已完成，读取 API 不触发升级。上层目标见 [Message History 规格](message-history.md)，实施状态见 专用任务清单。

## 权威与交付事实

正式历史从同一个 SQLite 中的 `sources`、确认片段和工具记录投影。人格属于 Agent instructions，档案/Working Memory 属于资料，均不作为原话历史消息。最终听写是 User 消息；只有已确认播完的片段构成用户已听到的 assistant 文字。工具请求与真实终态是另外的事实，标记 `not_spoken`，不据此宣称结果已向用户说过。

Job 与定时执行每次有独立执行来源，宿主保存真实 Job ID 或定时 ID/revision、实际接受目标的父来源。它没有新的听写或已听应答；空来源的 legacy `observed` 只说明零原话，不是新 OM 覆盖。保存目标、内部运行标签不会变成 User 发言。父来源可以仍在播放中：接受目标不依赖应答播完，来源关系也不授予执行权限。

未完成请求保留原始证据，正式配对视图暂不显示。历史读取不会恢复执行 owner、权限、旧模型续文或音频，更不会重放工具来补齐配对。后台原生取消仍可使结果接收 future 消失；没有收到真实终态时留下 pending，不编造远端已取消或已完成。

## 普通窗口与 OM 后续范围

普通窗口先排除当前输入对应的 User 消息，再按正式投影选择最近 10 条候选。User、确认 assistant、工具请求和结果分别计数；若窗口边缘切断工具对，过滤孤立半边，所以最终可少于 10 条。相同正文的不同稳定 ID 保留。当前输入在请求末尾出现一次，同源已确认 assistant 片段仍可进入历史。画像与工具目录等固定资料不属于这 10 条正式消息。

OM 模式从已激活的版本与 parts 覆盖之后读取，不再另装最近 10 条。边界按稳定消息 ID 记录已完整消费的 parts 指纹和可选部分 part 的 Unicode 字符进度；不能仅以创建序号或最后一个 ID 判断。旧 assistant ID 新增确认 part，以及请求较早、后来才完成的工具对，都会成为未覆盖内容。仅改变来源状态不会重复正文。

`HistoryWindow.boundary` 是整个返回窗口全部消费后的候选；分片必须从 `coverage_start` 开始。`HistoryRangePage.candidate_boundary()` 只覆盖实际返回的字符。读取不是观察激活，调用方只能在观察结果经过验证后提交相应候选。EOF 仍保留进度，后续同 ID 追加可继续读取。

## 字符范围与编码

范围携带消息 ID、revision、原始 part 下标、`char_start..char_end`、来源/时间/角色/交付状态及工具配对引用。offset 是 Rust `char` 对应的 Unicode 标量位置，不是字节位置。每一 part 的范围首尾衔接；拼接恢复完整 payload，数据库原文不裁剪。

听写和确认文本使用 literal text。工具参数和 tagged outcome 使用同一确定性 JSON codec；片段本身可以不是合法 JSON，不能逐片解析来猜原类型。部分 base64 也不是完整图片。旧 `result_prefixes` 只保留兼容归属，不能作为新增已听正文或模型元数据输入。

修订版本可以增长，但已消费前缀必须一致；版本逆退、已消费前缀改写或遗忘代次不匹配都返回错误。无关提交不使范围游标失效。普通 `page` 的快照游标仍遵循“任意提交后重新分页”，两者不得混用。

`read_message` 按消息 ID 精确回读，绕过最近窗口；其独立游标不提供可激活的全局覆盖。`read_ranges` 从连续覆盖读取。所有入口验证持久代次、恢复状态及未完成 paired Job forget，读取不释放遗忘 gate、不写观察标记或创建表。JSON 不隐式导入；旧 SQLite 由 M09 在启动期间执行可恢复升级，可靠完成前不开放会话，读取 API 本身不会触发格式升级。

## Native 协议与预算

原始 Call ID 保留为资料；native wire ID 由完整 `pair_id` 稳定映射，避免不同 scope 的 `call_0` 错配。为满足 provider 协议，结果紧接准确调用，真实请求/返回时间、来源与交付状态仍单独保留。历史工具调用不会被 dispatcher 执行。

当边界落在参数中或仅剩结果时，准确完整的旧 call 可以通过 `pairing` 作为协议依赖补入。name/arguments 保持真实，不能将参数片段拼成假完整 JSON。完整依赖计入实际 provider 请求预算，但不加入 OM 新范围、观察正文或阈值，也不推进 coverage。预算不足明确失败，不回退旧 loader。

部分结构化结果作为明确标注的历史 JSON 片段发送，保留实际终态和字符范围；完整结果继续保留 typed text/json/image。正文只在实际消息出现一次，元数据仅包含身份、范围与状态，不重复错误正文或旧生成前缀。

范围页缓存实际序列化输入和 `input_tokens`，计数等于这份输入的 tokenizer 结果，不再加一次正文或完整原消息成本。预算连必要头部和最小片段都容纳不了时返回错误。实际模型请求另由相同冻结快照构造并完整测量，包含 profile、目录、元数据、协议依赖与 framing；选定正式窗口不会调用旧裁剪/compact 来悄悄丢掉未覆盖内容。

同一次运行内成功遗忘后，下一次实际 provider 请求不再重放轮初快照。宿主按遗忘建立的代次重新读取档案、Working Memory、活动观察状态和正式历史窗口，并以真实调用身份（call id、工具名、原始参数）移除已删除的工具对；不修改原参数、不补造调用或结果、不重新执行工具。遗忘自身的原生对因参数携带被删正文而移除，其真实结果以不含正文的宿主事实说明；当前输入仍只出现一次，当前来源被遗忘时不再发送该输入。重建后的完整请求仍按同一预算测量，多个遗忘和后续步骤每次都从当前代次重建。

## 存储读取边界与验证

存储读取扫描稳定 key、revision 与 part 数，跳过同版本且已完整覆盖的正文，按需解码一个活动消息；单消息回读直接定位 ID。一页最多返回一个有新内容的消息。内存边界是 key 与覆盖元数据、一个活动消息、页面输入及候选副本；活动 assistant 的所有确认片段仍可能一起解码，因此不是严格的 `O(max_tokens)` 存储读取。

验证依据来自真实 SQLite、现有服务工具和本地 mock provider 的实际序列化请求，包括角色与配对、跨 scope 同 Call ID、读取不执行归档工具、超预算 provider 请求为零、范围重组及遗忘恢复。真实模型理解质量仍属于 M27，不能由这些本地测试推断。生产默认路径在新组合 ready 切换前保持原有选择。

实现入口：[窗口与覆盖](../../server/src/memory/history/window.rs)、[范围与 payload codec](../../server/src/memory/history/range.rs)、[存储读取](../../server/src/memory/store/history.rs)、[原生请求适配](../../server/src/cloud/text.rs)。实际断言见 [范围测试](../../server/src/memory/history/window.rs)、[provider 请求测试](../../server/src/cloud/tests/real_rig.rs) 和 [三通道工具测试](../../server/src/cloud/tests/background.rs)。完整命令、数量与尚未完成的阶段见 Checkpoint C。
