# 服务端

接待客户端，并与云端语音模型通信。包名 `server`。仓库级规则在根目录 `AGENTS.md`。

## 运行

在仓库根目录：

- `cargo run -p server`

缺少环境变量时进程以状态码 1 退出，并打印缺少的名字。必填：

- `URSA_TRANSCRIBE_BASE_URL`、`URSA_TRANSCRIBE_API_KEY`、`URSA_TRANSCRIBE_MODEL`
- `URSA_TEXT_BASE_URL`、`URSA_TEXT_API_KEY`、`URSA_TEXT_MODEL`
- `URSA_SYNTHESIZE_BASE_URL`、`URSA_SYNTHESIZE_API_KEY`、`URSA_SYNTHESIZE_MODEL`
- `URSA_EMBED_BASE_URL`、`URSA_EMBED_API_KEY`、`URSA_EMBED_MODEL`

可选：`URSA_SYNTHESIZE_VOICE`。`URSA_TEXT_DISABLE_THINKING` 为 `1`、`true` 或 `yes` 时，请求文本模型不要写隐藏的思考过程。`URSA_MCP_URL` 有值时，启动连这个 MCP，连不上只记一条警告，应答照常走。
若使用火山方舟 Agent Plan 语音模型，`URSA_TRANSCRIBE_BASE_URL` 设置为火山端点（如 `https://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_nostream`），`URSA_TRANSCRIBE_MODEL` 设置为 Resource ID（如 `volc.seedasr.sauc.duration`）；`URSA_SYNTHESIZE_BASE_URL` 设置为 `https://openspeech.bytedance.com/api/v3/plan/tts/unidirectional`，`URSA_SYNTHESIZE_MODEL` 设置为 `seed-tts-2.0`。服务端会自动识别火山协议。

监听 `127.0.0.1` 上的临时端口。记忆写在工作目录的 `data/`。Ctrl-C 结束。

## 测试

在仓库根目录：

- `cargo test -p server`
