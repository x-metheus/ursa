# Ursa

装在语音板上的语音客户端，以及接待它、连接云端语音模型的服务端。

客户端运行在 ESP32-S3 语音板上，负责按键采集、播放和屏幕界面。服务端负责云端模型接入、应答、会话、记忆、定时任务和由 subagent 执行的委派任务。

## 快速开始

1. 准备 Rust 工具链（根 workspace 用主机工具链，固件用独立的 `esp` 工具链）
2. 配置服务端：`cp .env.example .env`，填入模型密钥
3. 构建：`cargo build`
4. 运行服务端：`cargo run -p server`

首次启动可以使用空数据目录。独立调试 Agent 用 `cargo run -p server -- --agent-only '请自我介绍'`，只需要文本模型配置。固件使用 BOOT 键录音，松开后提交，回复期间再按下即可打断。见 [服务端结构与验证](server/docs/issue-37-cutover.md)和[固件按键语音验收](firmware/docs/issue-38-push-to-talk-acceptance.md)。

管理页依赖：`npm --prefix web ci`。

升级时使用当前格式的数据目录。旧版 Subagent 或 Scheduled Execution 存储会拒绝启动，旧 Working Memory 会报告不可用。保留原目录供归档或离线转换，或将 `URSA_DATA_DIR` 指向一个新目录。仅保存过旧版单条 Wi-Fi 凭据的设备需要通过配网热点重新连接。

## 命令

除另有说明，命令都在仓库根目录执行。

| 任务 | 命令 |
| --- | --- |
| 构建 workspace | `cargo build` |
| 测试 workspace | `cargo test` |
| 测试单个包 | `cargo test -p server`，按需替换包名 |
| 测试板端界面 | `cargo +stable test --manifest-path firmware/Cargo.toml --bin ursa-firmware` |
| Rust lint | `cargo clippy` |
| 检查 Rust 格式 | `cargo fmt --all -- --check` |
| 运行服务端 | `cargo run -p server` |
| 安装管理页依赖 | `npm --prefix web ci` |
| 检查管理页类型与组件 | `npm --prefix web run check` |
| 构建管理页 | `npm --prefix web run build` |

根目录的 Cargo 命令覆盖 `protocol` 和 `server`。固件的独立构建见 [firmware/AGENTS.md](firmware/AGENTS.md)。

## 架构

| 路径 | 职责 |
| --- | --- |
| `protocol/` | 客户端与服务端共用的消息、语音交互和界面状态定义 |
| `server/` | 独立 Agent、设备侧 Voice Server 和模型适配 |
| `firmware/` | ESP32-S3 客户端、Slint 屏幕界面、音频、配网、设备设置和管理接口 |
| `web/` | 手机管理页；Svelte、TypeScript、Vite、daisyUI |

服务端负责接入云端模型和工具。客户端负责板级采集、播放和确认。协议变更应同时检查服务端和固件的收发路径，共用定义放在 `protocol/`。

## 文档

| 主题 | 入口 |
| --- | --- |
| 文档索引 | [docs/README.md](docs/README.md) |
| 术语 | [docs/glossary/](docs/glossary/README.md) |
| 规格 | [docs/specs/](docs/specs/) |
| 架构决策 | [docs/adr/](docs/adr/) |
| 调研 | [docs/research/](docs/research/) |
| 当前实施计划与任务 | [tasks/plan.md](tasks/plan.md)、[tasks/todo.md](tasks/todo.md) |

## 参与开发

仓库约定从 [AGENTS.md](AGENTS.md) 开始；修改服务端前读 [server/AGENTS.md](server/AGENTS.md)，修改板端代码前读 [firmware/AGENTS.md](firmware/AGENTS.md)。

`.env`、`data/` 中的用户数据、网络凭据和模型密钥不得进入提交、日志或测试样例。
