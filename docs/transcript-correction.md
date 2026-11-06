# 听写纠错运行说明

纠错默认关闭。开启后，每句非空、成功的供应商听写，在首次保存前发送一次独立文本请求；无重试。等待时保持 Thinking，客户端协议和业务态不变。失败、超时、空结果、格式拒绝或数字／否定保护拒绝均使用原文继续。

## 配置

配置在启动时读取，修改后重启。常规听写、应答、合成路由仍按 `server/AGENTS.md` 配置。纠错是一条可选文本路由：默认沿用文本路由的 provider 与 URL，但使用单独指定的模型名，也不使用主模型 tokenizer。

| 变量 | 默认／要求 |
| --- | --- |
| `URSA_CORRECTION_MODEL` | 不设置则关闭；设置后启用，部署者选择轻量文本模型 |
| `URSA_CORRECTION_PROVIDER` | 可选，默认沿用文本路由的 provider |
| `URSA_CORRECTION_BASE_URL` | 可选，默认沿用文本路由的 URL；换 provider 时必填 |
| `URSA_CORRECTION_TIMEOUT_MS` | 默认 `500`，正整数毫秒，覆盖请求发送、响应及输出接收 |
| `URSA_CORRECTION_TERMS_FILE` | 不设置为空词表；相对工作目录的 UTF-8 文件 |

密钥由 provider 决定：`URSA_PROVIDER_<大写名字>_API_KEY`，不再单独配置纠错密钥。只设置其他纠错变量、没有 `URSA_CORRECTION_MODEL` 时，纠错保持关闭，也不解析这些值。启用后等待为零／非整数／溢出、指定词表不可读或非 UTF-8 均启动失败。词表一行一个正确专名，忽略首尾空白及空行，允许空文件。不把它解释为错词替换规则，也不从历史提取或同步供应商热词。

例如，只换轻量模型、沿用文本路由：

```sh
URSA_CORRECTION_MODEL=light-text-model \
cargo run -p server --bin server
```

需要另一个 provider 时，显式指定 provider、URL 和该 provider 的密钥：

```sh
URSA_PROVIDER_LOCAL_API_KEY=local-fixture \
URSA_CORRECTION_PROVIDER=local \
URSA_CORRECTION_BASE_URL=http://127.0.0.1:9001/v1 \
URSA_CORRECTION_MODEL=light-text-model \
URSA_CORRECTION_TIMEOUT_MS=500 \
URSA_CORRECTION_TERMS_FILE=/absolute/path/correct-terms.txt \
cargo run -p server --bin server
```

## 模型接口约定

请求为单次 `POST <base_url>/chat/completions`，`stream:false`，`response_format:{"type":"json_object"}`。只发固定系统指令和包含 `transcript`、`terms` 的用户 JSON 数据，不发历史、档案、检索或工具定义。端点必须支持 JSON 输出模式；不兼容时按请求失败回退原文，不尝试第二种协议。

响应要求恰好一个 choice，`finish_reason:"stop"`、`message.role:"assistant"`，`message.content` 为 JSON 字符串，解码后只有一个非空单行文本字段：

```json
{"text":"请打开小爱音箱"}
```

只将 `text` 的值用作最终听写；这个 JSON 包装用于区分文本与解释，不进入记忆。工具调用、拒绝、非空 `reasoning_content`、额外解释字段、Markdown、思考标签、空文本和截断响应都拒绝。部署者应选择能在预算内返回该格式的非思考文本模型。通过格式检查不证明模型没有在字段内改写语义。

数字保护逐字比较按出现顺序提取的阿拉伯／全角／中文数字表达，以及 `不、没、未、无、别、勿、莫` 的顺序。小数、符号连接表达、数字相邻的逗号和标点都保守参与比较，所以格式修复或带数字／否定字符的专名也可能被误拒绝。相同标记移动作用对象、句法改写及未覆盖否定仍可能改意；程序没有证明语义等价，真实样本必须单独评估。

## 留存、取消及日志

只保存最终文本；记忆、检索、当轮应答及每句合成上下文使用同一份。纠错成功后无法从记忆回查供应商原文。纠错期间打断或断线立即取消本地等待并丢弃该句，不保存原文、不后台完成。结果和取消同时就绪时取消优先；持久化时先准备临时文件，仅在原子重命名期间持轮次读锁，使提交与取消有确定顺序。取消先完成则不提交，提交先完成则后续打断仍保留已存文本。持久化失败不继续应答。取消本地 HTTP 请求不保证供应商停止计费。

正常日志不含纠错正文。`听写纠错结束` 记录 `elapsed_ms` 和 `outcome`（`accepted`、`timeout`、`request_failed`、`invalid_output`、`protected_change`）；`听写纠错已取消` 记录轮次 `generation`。这里的接受表示通过格式与标记检查，不能作为纠错正确率。按样本评估仍需经授权的原文、候选和人工正确文本，不从最终记忆猜回退原因。

临时 PCM 采样与纠错独立，须显式配置 `URSA_VOICE_SAMPLES_DIR`，默认不采集；在真实整句进入听写、纠错前记录原始 PCM，进程停止即关闭窗口。样本启用、同意要求、标签和安全删除命令见[采样说明](../.scratch/speaker-recognition/sampling.md)及[声纹采样工单](../.scratch/speaker-recognition/issues/01-explicit-audio-sampling.md)；采样数据不是记忆的纠错前备份。

## 集成验证

以下为可执行命令，本文不把未运行的检查写成通过：

```sh
cargo test -p server correction
cargo test -p server voice_samples_capture_button_and_realtime_before_correction_and_stop_with_server
cargo test -p server --test session_memory --test button_interrupt --test turn_lifecycle
cargo build
cargo test
cargo clippy
```

实际进程烟测使用本地可控的听写、纠错、应答和合成 HTTP 夹具，配置以上变量后启动 `cargo run -p server --bin server`；通过真实客户端连接发送 16 kHz mono PCM，按键模式发送 `interrupt`／`finish`，确认播完边界。核对只存最终文本，随后重启回查；将纠错响应保持在屏障上再打断／断线，确认旧句无来源；延迟超过配置预算则原文继续且迟到结果无效。这些夹具检查证明接线和生命周期，不证明真实云端修复率或新增等待分布。
