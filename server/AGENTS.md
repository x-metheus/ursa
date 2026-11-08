# 服务端

接待客户端，并与云端语音模型通信。包名 `server`。仓库级规则在根目录 `AGENTS.md`。

## 运行

在仓库根目录：

- `cargo run -p server`

模板在根目录 [`.env.example`](../.env.example)：复制成 `.env` 后填值，进程启动时读取，已存在的环境变量优先。所有配置在 `server/src/config.rs` 解析一次。缺少必填项时进程以状态码 1 退出，并打印缺少的名字。

先注册 provider，再用路由引用：

- provider 名字只用小写字母、数字、下划线；环境变量是 `URSA_PROVIDER_<大写名字>_KIND` 和 `URSA_PROVIDER_<大写名字>_API_KEY`。
- `KIND` 省略时为 `openai`（OpenAI 兼容 HTTP）；火山 Agent Plan 语音写 `volc_agent_plan`。
- 必填的三组路由：`URSA_TRANSCRIBE_PROVIDER/BASE_URL/MODEL`、`URSA_TEXT_PROVIDER/BASE_URL/MODEL`、`URSA_SYNTHESIZE_PROVIDER/BASE_URL/MODEL`。
- 路由引用的 provider 必须有 API_KEY。同一 provider 的密钥只写一次，供其所有路由使用。

听写与合成：

- 可选 `URSA_SYNTHESIZE_VOICE`；未设置且走火山合成时用 `zh_female_vv_uranus_bigtts`（2.0 音色，语音指令才生效）。
- 本轮听写会放进 `req_params.additions` 的 `context_texts`，不会被念出来；同一轮应答的每一句共用该轮的 `section_id`。

文本模型适配：

- `URSA_TEXT_DISABLE_THINKING` 为 `1`、`true` 或 `yes` 时，请求文本模型不要写隐藏的思考过程。
- `URSA_SYSTEM_PROMPT_FILE` 覆盖开发者默认提示词；`URSA_TOKENIZER_FILE` 用于非内置 DeepSeek v4 系列模型。
- 上下文预算：`URSA_APP_INPUT_TOKENS`（默认 131072）、`URSA_MODEL_CONTEXT_TOKENS`（默认 262144）、`URSA_OUTPUT_TOKENS`（默认 4096）、`URSA_MAINTENANCE_OUTPUT_TOKENS`（观察/反思输出，默认 32768）。完整输入加上较大的输出预留必须装进模型窗口。
- 记忆预算：`URSA_MEMORY_*` 定义未激活原话阈值、观察间隔、原话保留、观察批次、反思预生成/激活阈值和反思正文上限，默认值见 `.env.example`；组合不相容时启动报错并列出要调整的变量。
- 可选 `URSA_CORRECTION_MODEL` 启用听写纠错；`URSA_CORRECTION_PROVIDER` 不设置时沿用文本路由，`URSA_CORRECTION_BASE_URL` 也默认沿用文本路由；密钥来自所选 provider。其余纠错变量见 [听写纠错运行说明](../docs/transcript-correction.md)。

运行与服务：

- `URSA_BIND_ADDR` 是监听地址，默认 `0.0.0.0:8080`。
- `URSA_DATA_DIR` 是 记忆、人格、档案、定时任务与独立任务的目录，默认 `data`。
- 新目录的 记忆 存在 `memory.sqlite3`；目录里已有 `memory.json` 时继续用它。两者同时存在时启动报错并保持两个文件不变，不自动导入、合并或删除（T9 暂缓）。
- `URSA_HTTP_TIMEOUT_SECS` 是单次模型 HTTP 请求超时，默认 60 秒。
- `URSA_MAX_RETRIES` 是瞬时失败后的重试次数，默认 2；`0` 表示不重试。
- `URSA_MCP_URL` 是核心工具网关，有值时启动连接（可选配 `URSA_MCP_TOKEN` 支持 Bearer Token 认证），连不上只记一条警告，应答照常走。

若使用火山方舟 Agent Plan 语音模型，注册一个 `KIND=volc_agent_plan` 的 provider，并让 `URSA_TRANSCRIBE_PROVIDER`、`URSA_SYNTHESIZE_PROVIDER` 指向它。`URSA_TRANSCRIBE_BASE_URL` 设置为火山端点（如 `wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_nostream`），`URSA_TRANSCRIBE_MODEL` 设置为 Resource ID（如 `volc.seedasr.sauc.duration`）；`URSA_SYNTHESIZE_BASE_URL` 设置为 `https://openspeech.bytedance.com/api/v3/plan/tts/unidirectional`，`URSA_SYNTHESIZE_MODEL` 设置为 `seed-tts-2.0`。音色要用 2.0 列表里的（`*_uranus_bigtts`）。文本模型通常使用 `KIND` 省略（即 `openai`）的 Ark provider。

Ctrl-C 结束。开发者提示词、预算环境变量、记忆工具和旧数据无备份切换的操作范围见[长期记忆规格的 Runtime Contract 与 Cutover and Reset](../.scratch/durable-memory/spec.md#runtime-contract)。新记忆不需要 embedding 配置。

## 后台任务参考

涉及 Job 控制、显式遗忘或后台本机变更提交时，查阅[背景任务规格](../.scratch/background-jobs/spec.md)及[02 控制](../.scratch/background-jobs/issues/02-cancel-or-change-job.md)、[09 遗忘](../.scratch/background-jobs/issues/09-forget-invalidates-old-jobs.md)、[11 提交](../.scratch/background-jobs/issues/11-commit-allowed-background-changes.md)工单中的适用约定与验收证据。

## 测试

在仓库根目录：

- `cargo test -p server`
