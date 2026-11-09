# Ursa agent 指南

Ursa 是装在 ESP32-S3 语音板上的语音客户端，以及接待它、连接云端语音模型的服务端。电脑上也运行同一份客户端界面。

本文件记录仓库约定。修改服务端前读取 [server/AGENTS.md](server/AGENTS.md)，修改板端代码前读取 [firmware/AGENTS.md](firmware/AGENTS.md)。通用工程流程按任务加载 `.agents/skills/` 中的技能。

## 术语

使用 [GLOSSARY.md](GLOSSARY.md) 中的名称，遵守各条目的 Avoid 列表。连接、会话、记忆、档案、打断和独立任务各有明确含义；代码、测试和文档都应使用同一套词。

## 环境与命令

除另有说明，命令都在仓库根目录执行。根 Rust workspace 使用主机工具链；固件使用独立的 `esp` 工具链。

| 任务 | 命令 |
| --- | --- |
| 构建 workspace | `cargo build` |
| 测试 workspace | `cargo test` |
| 测试单个包 | `cargo test -p server`，按需替换包名 |
| Rust lint | `cargo clippy` |
| 检查 Rust 格式 | `cargo fmt --all -- --check` |
| 运行服务端 | `cargo run -p server` |
| 运行电脑客户端 | `URSA_SESSION_URL=ws://127.0.0.1:8080/session cargo run -p client --bin client` |
| 运行客户端界面 | `cargo run -p client --bin ui --features ui` |
| 安装管理页依赖 | `npm --prefix web ci` |
| 检查管理页类型与组件 | `npm --prefix web run check` |
| 构建管理页 | `npm --prefix web run build` |

根目录的 Cargo 命令覆盖 `protocol`、`server`、`client`、`provision`、`loopback`，不构建 `firmware/` 或 `web/`。当前 `cargo clippy` 存在已有 warning，检查仍以状态码 0 结束；不要加 `-D warnings`。

服务端配置模板在 [.env.example](.env.example)。电脑客户端从运行环境读取 `URSA_SESSION_URL`，不自动读取 `.env`。

## 仓库结构

| 路径 | 职责 |
| --- | --- |
| `protocol/` | 客户端与服务端共用的消息、语音交互和界面状态定义 |
| `server/` | 云端模型接入、应答、会话、记忆、定时任务和独立任务 |
| `client/` | 电脑客户端、音频处理，以及客户端共用的 Slint 界面 |
| `provision/` | 不依赖板子的配网、网络管理、扫描、自动加入与服务端地址逻辑；包名 `ursa-provision` |
| `loopback/` | 不依赖板子的环回、音量档和四路峰值逻辑；包名 `ursa-loopback` |
| `firmware/` | ESP32-S3 客户端、板级组件和设备 HTTP 服务；独立包 `ursa-firmware` |
| `web/` | 手机管理页；Svelte、TypeScript、Vite、daisyUI |
| `tools/speaker_eval/` | 独立的本地声纹离线评估工具 |
| `docs/` | 长期规格、架构决策、调研和运行说明，入口为 [docs/README.md](docs/README.md) |

## 架构边界

- 协议变更应同时检查服务端、电脑客户端和固件的收发路径。共用定义放在 `protocol/`。
- 电脑和板端共用 [client/ui/app.slint](client/ui/app.slint)，固件在构建时编译这份界面。修改时考虑软件渲染和板端资源限制。
- 配网和环回中可在主机验证的逻辑放在 `provision/`、`loopback/`；ESP-IDF、NVS 和驱动适配留在 `firmware/`。
- `web/` 构建生成 `web/dist/`；`firmware/build.rs` 将其编进固件。修改管理接口时同时检查前端与固件处理代码。
- 云端模型与工具接入由服务端负责。板级采集、播放和回声处理由客户端负责。

## 代码标准

- Rust 使用默认 rustfmt；仓库没有自定义 `rustfmt.toml` 或 `clippy.toml`。
- 沿用目标模块已有的错误处理、日志和测试写法。注释说明约束、兼容问题和取舍，避免复述代码。
- 修改行为时添加能复现问题或验证新行为的测试。不要跳过测试、删断言或放宽验收条件来获得通过结果。
- `Cargo.lock` 和 `web/package-lock.json` 随相应依赖变更更新。构建产物由构建命令生成，不手工修改 `web/dist/` 或 `target/`。
- 依赖尽量使用 `default-features = false`，只启用代码实际使用的能力；新增或调整 feature 时用 `cargo tree -e features` 检查，避免把 `full`、未使用的界面后端或重复 TLS provider 带进构建。传递依赖强制的 feature 不能只靠本仓库清单关闭，应记录来源。
- 开发 profile 保留调试信息；发布构建使用 `cargo build --release`，根目录的 release profile 不包含调试信息，且 Cargo 不会编译 dev-dependencies。客户端的 Slint 界面和构建工具由 `ui` feature 控制，默认客户端构建不会编译它们。
- `.env`、`data/` 中的用户数据、网络凭据和模型密钥不得进入提交、日志或测试样例。

## 验证要求

- 修改 Rust 后先运行相关包或测试的检查，再执行适用的 workspace 检查。提交或合并前必须通过根目录的 `cargo test`。
- 修改管理页后执行 `npm --prefix web run check` 和 `npm --prefix web run build`；交互与布局变化还应在浏览器中验证。
- 修改固件按其子目录指南构建。主机测试、固件编译、板上运行是不同的验证结果，分别报告。
- 仅修改文档时检查路径、链接和命令与当前代码是否一致。
- 失败时定位并修复问题，或如实报告阻塞原因。报告实际执行的命令和结果，明确尚未完成的验证。

## 计划与文档

- 通用工作流程以已加载的技能为准，本文件补充项目特有的路径与限制。
- 当前实施计划默认写入 `tasks/plan.md`，任务清单写入 `tasks/todo.md`。创建前检查已有任务，保留其他未完成工作的状态。
- 长期文档按 [docs/README.md](docs/README.md) 的约定按需创建。更新行为时同步更新对应说明，链接到当前有效的代码与验证依据。

## 工作区与提交

- 修改前检查 `git status`，保留用户已有改动，保持变更范围与当前任务一致。
- 附加 worktree 放在仓库根目录的 `.worktrees/`，使用 `git worktree add/remove` 管理，结束后清理自己创建的 worktree。
- 附加 worktree 的根 workspace 构建将 `CARGO_TARGET_DIR` 设为主工作区 `target/` 的绝对路径。共享缓存的 Cargo 构建顺序运行；固件按自己的构建配置执行。
- 提交、推送和合并按用户授权执行。提交应围绕一个完整改动，并说明目的与验证结果。
