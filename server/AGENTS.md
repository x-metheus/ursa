# 服务端 agent 指南

先读取根目录 [AGENTS.md](../AGENTS.md)。本目录是包 `server`，负责接待客户端并连接云端语音模型。

## 环境与命令

以下命令在仓库根目录执行：

| 任务 | 命令 |
| --- | --- |
| 运行服务端 | `cargo run -p server` |
| 测试服务端 | `cargo test -p server` |
| 测试库内记忆模块 | `cargo test -p server --lib memory::`，可继续加具体测试名 |
| 测试云适配目标 | `cargo test -p server --bin server cloud::tests::`，可继续收窄模块/测试 |
| 测试指定协议集成目标 | `cargo test -p server --test session_memory`，按实际目标替换 |
| 检查服务端 lint | `cargo clippy -p server` |

配置入口是 [src/config.rs](src/config.rs)，模板是根目录 [.env.example](../.env.example)。进程启动时读取工作目录的 `.env`，已有环境变量优先。缺少必填配置时打印变量名并以状态码 1 退出。

## 配置边界

- 先注册 provider，再由听写、文本、合成路由引用。provider 名只用小写字母、数字和下划线；配置前缀为 `URSA_PROVIDER_<大写名字>_`。
- 每个被引用的 provider 都需要 `API_KEY`。`KIND` 默认 `openai`，火山 Agent Plan 语音使用 `volc_agent_plan`。
- 必填路由是 `URSA_TRANSCRIBE_*`、`URSA_TEXT_*`、`URSA_SYNTHESIZE_*`，每组包含 `PROVIDER`、`BASE_URL`、`MODEL`。新增配置或修改默认值时同步更新 `.env.example` 和配置测试。
- 设置 `URSA_CORRECTION_MODEL` 才启用听写纠错；其 provider 和地址的继承规则以配置解析为准。
- 默认监听 `0.0.0.0:8080`。`URSA_DATA_DIR` 默认 `data`，用于会话数据、人格、档案、定时任务和独立任务。
- `URSA_MCP_URL` 有值时才连接工具网关。配置缺失和外部服务失败应沿现有错误路径处理，避免泄露密钥或完整配置。

## 代码入口

| 路径 | 修改前关注的内容 |
| --- | --- |
| `src/config.rs`、`src/cloud.rs` | 配置解析、provider 和模型路由 |
| `src/lib.rs`、`src/connections.rs` | 会话生命周期与连接替换 |
| `src/execution.rs`、`src/response.rs` | 执行与应答交付 |
| `src/memory/`、`src/durable.rs` | 记忆与持久化 |
| `src/jobs.rs`、`src/job_action.rs` | 独立任务执行与控制 |
| `src/playback/` | 播放确认与中断 |
| `prompts/default.md`、`src/prompts.rs` | 默认开发者提示词与提示词组装 |
| `tests/` | 通过客户端协议验证服务端的集成测试与在线样本说明 |

## 行为边界

- 生成文本、合成结束和客户端确认播完是不同事件。记忆与交付状态应以对应的协议事件为依据。
- 打断应答不等于取消独立任务。修改控制逻辑时覆盖取消、更正、补充和继续聊天的区别。
- 人格、档案、记忆和遗忘各有独立语义。改动持久化或恢复路径时覆盖进程重启、写入失败和遗忘后的行为。

## 验证

- 高风险行为仍需各自证据：授权、播放确认、真实工具结果、持久化失败、遗忘和重启不重放不能以一个普通成功用例替代；新场景优先扩展已有目标，避免重复建库、启动服务和真实时长等待。
- 普通测试通过不能代替真实模型验证。涉及自然语言任务控制时，阅读 [Job 在线样本](tests/job_control_live.md) 和 [会话执行在线样本](tests/session_execution_live.md)。在线样本需要项目的模型配置，不能使用 agent 会话凭据代替。
- 在线样本只连接隔离测试数据和测试工具。保留实际输出与失败，逐项核对应答和真实效果；不要将协议烟测写成模型理解能力的验证。
- 修改会话协议或共享状态定义后，执行根目录的 `cargo test`，同时检查客户端处理路径。
