# 服务端

接待客户端，并与云端语音模型通信。包名 `server`。仓库级规则在根目录 `AGENTS.md`。

## 运行

在仓库根目录：

- `cargo run -p server`

缺少环境变量时进程以状态码 1 退出，并打印缺少的名字。必填：

- `URSA_TRANSCRIBE_BASE_URL`、`URSA_TRANSCRIBE_API_KEY`、`URSA_TRANSCRIBE_MODEL`
- `URSA_TEXT_BASE_URL`、`URSA_TEXT_API_KEY`、`URSA_TEXT_MODEL`
- `URSA_SYNTHESIZE_BASE_URL`、`URSA_SYNTHESIZE_API_KEY`、`URSA_SYNTHESIZE_MODEL`

可选：`URSA_SYNTHESIZE_VOICE`、`URSA_TRANSCRIBE_BOOSTING_TABLE_ID`。火山 ASR 识别若需绑定热词词表，可通过 `URSA_TRANSCRIBE_BOOSTING_TABLE_ID` 配置（默认回退到已建词表 `46f6b634-5cfe-4127-b378-5214d536f7c7`）。未设置且走火山合成时用 `zh_female_vv_uranus_bigtts`（2.0 音色，语音指令才生效）。本轮听写会放进 `req_params.additions` 的 `context_texts`，不会被念出来；同一轮应答的每一句共用该轮的 `section_id`。`URSA_TEXT_DISABLE_THINKING` 为 `1`、`true` 或 `yes` 时，请求文本模型不要写隐藏的思考过程。`URSA_MCP_URL` 有值时，启动连这个 MCP（可选配 `URSA_MCP_TOKEN` 支持 Bearer Token 认证），连不上只记一条警告，应答照常走。
若使用火山方舟 Agent Plan 语音模型，`URSA_TRANSCRIBE_BASE_URL` 设置为火山端点（如 `wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_nostream`），`URSA_TRANSCRIBE_MODEL` 设置为 Resource ID（如 `volc.seedasr.sauc.duration`）；`URSA_SYNTHESIZE_BASE_URL` 设置为 `https://openspeech.bytedance.com/api/v3/plan/tts/unidirectional`，`URSA_SYNTHESIZE_MODEL` 设置为 `seed-tts-2.0`。音色要用 2.0 列表里的（`*_uranus_bigtts`）。

默认监听 `0.0.0.0:8080`，可通过 `URSA_BIND_ADDR` 修改监听地址。记忆写在工作目录的 `data/`，人格、定时任务与独立任务也使用此目录。Ctrl-C 结束。开发者提示词、预算环境变量、记忆工具和旧数据无备份切换的操作范围见[长期记忆规格的 Runtime Contract 与 Cutover and Reset](../.scratch/durable-memory/spec.md#runtime-contract)。新记忆不需要 embedding 配置。

## 后台任务参考

涉及 Job 控制、显式遗忘或后台本机变更提交时，查阅[背景任务规格](../.scratch/background-jobs/spec.md)及[02 控制](../.scratch/background-jobs/issues/02-cancel-or-change-job.md)、[09 遗忘](../.scratch/background-jobs/issues/09-forget-invalidates-old-jobs.md)、[11 提交](../.scratch/background-jobs/issues/11-commit-allowed-background-changes.md)工单中的适用约定与验收证据。

## 测试

在仓库根目录：

- `cargo test -p server`
