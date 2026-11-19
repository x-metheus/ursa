# Ursa

装在语音板上的语音客户端，以及接待它、连接云端语音模型的服务端。

客户端运行在 ESP32-S3 语音板上，负责采集、播放、回声处理和屏幕界面；服务端负责云端模型接入、应答、会话、记忆、定时任务和独立任务。

## 快速开始

1. 准备 Rust 工具链（根 workspace 用主机工具链，固件用独立的 `esp` 工具链）
2. 配置服务端：`cp .env.example .env`，填入模型密钥
3. 构建：`cargo build`
4. 运行服务端：`cargo run -p server`

管理页依赖：`npm --prefix web ci`。

## 命令

除另有说明，命令都在仓库根目录执行。

| 任务 | 命令 |
| --- | --- |
| 构建 workspace | `cargo build` |
| 测试 workspace | `cargo test` |
| 测试单个包 | `cargo test -p server`，按需替换包名 |
| Rust lint | `cargo clippy` |
| 检查 Rust 格式 | `cargo fmt --all -- --check` |
| 运行服务端 | `cargo run -p server` |
| 安装管理页依赖 | `npm --prefix web ci` |
| 检查管理页类型与组件 | `npm --prefix web run check` |
| 构建管理页 | `npm --prefix web run build` |

根目录的 Cargo 命令覆盖 `protocol`、`server`、`ui`、`provision`、`loopback`，不构建 `firmware/` 或 `web/`。固件构建见 [firmware/AGENTS.md](firmware/AGENTS.md)。

## 架构

| 路径 | 职责 |
| --- | --- |
| `protocol/` | 客户端与服务端共用的消息、语音交互和界面状态定义 |
| `server/` | 云端模型接入、应答、会话、记忆、定时任务和独立任务 |
| `ui/` | 设备界面：Slint 布局、熊脸动画驱动和设置档位规则 |
| `provision/` | 不依赖板子的配网、网络管理、扫描、自动加入与服务端地址逻辑 |
| `loopback/` | 不依赖板子的环回、音量档和四路峰值逻辑 |
| `firmware/` | ESP32-S3 客户端、板级组件和设备 HTTP 服务 |
| `web/` | 手机管理页；Svelte、TypeScript、Vite、daisyUI |
| `tools/speaker_eval/` | 独立的本地声纹离线评估工具 |

云端模型与工具接入由服务端负责；板级采集、播放和回声处理由客户端负责。协议变更应同时检查服务端和固件的收发路径，共用定义放在 `protocol/`。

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
