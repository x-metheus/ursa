# Working Memory 存储与恢复

状态：R0 已移除旧数据迁移。当前格式使用同一 SQLite 权威保存消息历史和 Working Memory；完整 Markdown 遗忘由 M12 实现，M13 的主 Agent 更新工具立即可靠提交；当前默认组合是 MessageHistory + Working Memory + thread TEXT 观察日志（M23 已接管），在线模型语义验收仍属 M27，本轮 0 provider 请求、未验证，不声称在线通过。历史 M09–M11 与 Checkpoint D 的迁移实现、测试和审阅结果仅作为当时的证据保留在专用任务清单，不再是运行时要求。

## 初始化与格式边界

新目录创建 SQLite 当前 schema、稳定 thread/resource 身份，以及版本 1 的 Mastra 九栏目 Markdown 模板。空 Facts 的兼容映射指向模板的零宽范围，不改变模板字节。当前 Working Memory 保存在 `texts('working_memory')`，配合 `meta('working_memory_format')`；普通来源、观察和覆盖提交不覆盖它。正文、版本、宿主来源引用和可选 Facts 映射同事务保存。

启动前以只读方式检查已有 SQLite 的 schema、历史身份及 Working Memory 格式。不支持的旧 SQLite、`memory.json`、旧档案文件或未完成的旧迁移目录明确拒绝；不回填、导入、重命名、删除、重置或创建空权威遮蔽既有数据。当前格式如果缺少 Working Memory 行也拒绝，不能当成新库重新初始化。最终格式不再写入或接受历史迁移标记：出现 `working_memory_migration` 行时按 generic unsupported-state 拒绝，不解析、不恢复、不转换。

## 快照、提交与兼容视图

完整替换验证宿主保存的 resource、版本、当前持久 generation、来源存在性和提交活性。过期快照、无效来源、资源预算、损坏行或持久化失败明确报错。正文替换不会悄悄深合并；来源引用按提交规则保留。任意完整 Markdown 更新清除 Facts 映射，不能猜测重建。映射存在时，稳定档案入口仍读写同一 Working Memory 权威，保留其他栏目；它不从旧文件导入资料。

主 Agent 使用 `updateWorkingMemory({"memory":"完整 Markdown"})`；宿主绑定当前来源、resource、版本、遗忘代次和活动语音轮，同轮成功后更新与遗忘能力共同推进到新版本，其他旧句柄仍被拒绝。保存失败或未确认时不返回成功；并发旧快照被拒绝。前台 `write_text` 只允许人格，后台仍可按既有规则暂存档案；宿主按通道收窄工具 schema 并对同一 schema 计预算，执行时再次强制权限。

人格保持独立配置和原有播放确认规则。前台兼容档案提交与实际 ProfileCommit、后台来源、遗忘意图、WM 版本及代次关联；来源或代次过期时不能提交。读取已生成文字不代表用户已听到；确认播完与工具执行事实仍分开。

## 当前格式恢复

`pending_forget`、ProfileCommit、工作记忆意图绑定和 Job 派发门仍按持久授权恢复。`memory` 的 `working_memory` 操作读取完整 Markdown、resource、独立版本与遗忘代次；`forget` 必须带这些读取值（`expected_markdown`、`working_memory_resource`、`working_memory_version`、`memory_epoch`）及明确的 `replacement_markdown`，或者提供可证明映射的稳定 Facts 兼容字段 `expected_profile`/`profile`。后者仅在其他栏目为空的默认结构下可用；不带替换、字段不完整或混用均拒绝。完整 Markdown 替换在同一 SQLite 事务中与来源删除、代次推进提交；Job 先失效、持久意图先保存，完成恢复后才释放 Job hold。调用方负责提供去除相关内容并保留无关知识的完整替换，系统不猜测语义。待恢复期间不得凭旧快照写入或释放 Job hold；持久删除和 ProfileCommit 的事务失败时保留可重试状态。重启只恢复已记录的记忆事务，不重放工具、恢复旧执行许可或重播语音。

未完成的 paired Job forget 关闭的是旧结果读取、新外部派发和记忆读取，不是“记录这一轮实际发生了什么”。工具请求与真实终态仍写入正式历史，否则报告遗忘失败的那一轮会因自身请求无法保存而中止，用户也拿不到失败通知；旧结果和新派发由 Direct 注册表的可用性判断关闭，不靠拒绝历史写入。Job 失效写入本身失败时没有任何 Job 被作废，此时不得把派发永久关闭，否则配对的遗忘永远无法在新一轮里重试。

工具对的删除依赖宿主记录的读取边，不扫描存储正文。宿主在记录请求/终态时附上这一调用真正投影或读取的 source，以及它携带的 Working Memory resource/version；`delete_source` 按这条边删除，不再用 `outcome LIKE` 匹配任意 payload。因此真正读过的 recall/history 派生无论序列化成 json 还是转义文本都会随来源删除，而一个只在正文里恰好出现同一 source id 的无关外部结果会保留。成功遗忘替换 Working Memory 正文时（无论是否同时删除来源、`source_ids` 是否为空），携带旧 Working Memory snapshot 的工具对都被标记为已移除（正文清空、不进模型可见页），因为旧 Markdown 就是被忘内容最直接的派生副本；模型仍可用自己的工具重读当前 Working Memory。被标记的行保留下来，好让遗忘自己的那对仍能如实完成：终态照常写入，不会被当成未发出或持久化失败，也不会为了凑配对复活旧正文或旧 scope。未选中来源的原话和无关来源不被删除。

同一次运行内成功遗忘后，下一次实际 provider 请求由宿主按新代次重建：档案、Working Memory、活动观察和正式历史窗口重新读取，已删除的工具对按真实调用身份移除，遗忘自身的真实结果以不含正文的宿主事实说明。重建不重放旧快照、不修改原参数、不重新执行工具；完整请求仍按同一预算测量。

`jobs` 和 `scheduled_tasks` 的 `get`/`list` 与 `direct_calls` 的 `get`/`list` 一样，把返回内容所属的宿主来源记录为读取边；来源来自 JobStore/TaskStore/注册表，不取自返回正文。`jobs`/`scheduled_tasks` 的读取边同时覆盖接受/定义来源和 `history_origins` 里的实际执行来源，因此遗忘执行来源会移除后续来源里对结果的读取副本，而定义来源自己的提示与无关外部同形文本保留。

当前格式的 Job 遗忘恢复、ProfileCommit 和失败注入测试见 [存储测试](../../server/src/memory/store/tests.rs) 与 [Working Memory 测试](../../server/src/memory/working_memory.rs)。历史检查计数是历史结果；本轮实际命令、结果和未完成项见专用任务清单。
