# Ursa agent 指南

Ursa 是装在 ESP32-S3 语音板上的语音客户端，以及接待它、连接云端语音模型的服务端。

本文件记录仓库约定。修改服务端前读取 [server/AGENTS.md](server/AGENTS.md)，修改板端代码前读取 [firmware/AGENTS.md](firmware/AGENTS.md)。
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
| 安装管理页依赖 | `npm --prefix web ci` |
| 检查管理页类型与组件 | `npm --prefix web run check` |
| 构建管理页 | `npm --prefix web run build` |

根目录的 Cargo 命令覆盖 `protocol`、`server`、`ui`、`provision`、`loopback`，不构建 `firmware/` 或 `web/`。当前 `cargo clippy` 存在已有 warning，检查仍以状态码 0 结束；不要加 `-D warnings`。

服务端配置模板在 [.env.example](.env.example)。

## 仓库结构

| 路径 | 职责 |
| --- | --- |
| `protocol/` | 客户端与服务端共用的消息、语音交互和界面状态定义 |
| `server/` | 云端模型接入、应答、会话、记忆、定时任务和独立任务 |
| `ui/` | 设备界面：Slint 布局、熊脸动画驱动和设置档位规则；包名 `ursa-ui` |
| `provision/` | 不依赖板子的配网、网络管理、扫描、自动加入与服务端地址逻辑；包名 `ursa-provision` |
| `loopback/` | 不依赖板子的环回、音量档和四路峰值逻辑；包名 `ursa-loopback` |
| `firmware/` | ESP32-S3 客户端、板级组件和设备 HTTP 服务；独立包 `ursa-firmware` |
| `web/` | 手机管理页；Svelte、TypeScript、Vite、daisyUI |
| `tools/speaker_eval/` | 独立的本地声纹离线评估工具 |
| `docs/` | 长期规格、架构决策、调研和运行说明，入口为 [docs/README.md](docs/README.md) |

## 架构边界

- 协议变更应同时检查服务端和固件的收发路径。共用定义放在 `protocol/`。
- [ui/app.slint](ui/app.slint) 是设备界面，固件在构建时编译；主机测试用同一份界面和驱动验证契约。修改时考虑软件渲染和板端资源限制。
- 配网和环回中可在主机验证的逻辑放在 `provision/`、`loopback/`；ESP-IDF、NVS 和驱动适配留在 `firmware/`。
- `web/` 构建生成 `web/dist/`；`firmware/build.rs` 将其编进固件。修改管理接口时同时检查前端与固件处理代码。
- 云端模型与工具接入由服务端负责。板级采集、播放和回声处理由客户端负责。

## 代码标准

- Rust 使用默认 rustfmt；仓库没有自定义 `rustfmt.toml` 或 `clippy.toml`。
- 沿用目标模块已有的错误处理、日志和测试写法。注释说明约束、兼容问题和取舍，避免复述代码。
- 行为变更补充能复现问题或验证新行为的测试，优先扩展已有目标、场景或断言；新增 case 应覆盖独立失效模式。纯机械改名或已有行为测试覆盖的转发重构，不增加镜像实现的测试。不要跳过测试、删断言或放宽验收条件来获得通过结果。
- `Cargo.lock` 和 `web/package-lock.json` 随相应依赖变更更新。构建产物由构建命令生成，不手工修改 `web/dist/` 或 `target/`。
- 依赖尽量使用 `default-features = false`，只启用代码实际使用的能力；新增或调整 feature 时用 `cargo tree -e features` 检查，避免把 `full`、未使用的界面后端或重复 TLS provider 带进构建。传递依赖强制的 feature 不能只靠本仓库清单关闭，应记录来源。
- 开发 profile 保留调试信息；发布构建使用 `cargo build --release`，根目录的 release profile 不包含调试信息，且 Cargo 不会编译 dev-dependencies。`ursa-ui` 的 Slint 依赖按目标区分：固件用 `libm` 和单线程配置，主机用 `std`。
- `.env`、`data/` 中的用户数据、网络凭据和模型密钥不得进入提交、日志或测试样例。

## 验证要求

- 测试名过滤只减少运行，不代替编译目标选择。服务端优先明确 `--lib`、`--bin server` 或 `--test <目标>`，避免为单个测试默认编译整个包的所有测试目标。
- 记录通过检查对应的源码与构建条件；源码、依赖、feature、profile 和结论未变化时复用结果，不因文档补字、报告修订或更换 agent 重跑全量检查。已有相关测试已完成编译验证时，不默认再串联同目标的 `cargo check`、`--no-run` 和构建。
- 保留调试信息与可复用缓存；共享 target 的构建顺序执行。不为每个切片变更 `RUSTFLAGS`/`codegen-units` 或清理缓存，特殊隔离需记录理由与产物身份。空间处理先测量范围与重编译代价，不把 `cargo clean` 当作常规验证。
- 修改管理页后执行 `npm --prefix web run check` 和 `npm --prefix web run build`；交互与布局变化还应在浏览器中验证。
- 修改设备界面后运行 `cargo test -p ursa-ui`，再按固件指南构建；界面契约以 `ui/tests/` 的主机测试为准。
- 修改固件按其子目录指南构建。主机测试、固件编译、板上运行是不同的验证结果，分别报告。
- 仅修改文档时检查路径、链接和命令与当前代码是否一致。
- 失败时定位并修复问题，或如实报告阻塞原因。报告实际执行的命令和结果，明确尚未完成的验证。

## 工作区与提交

- 修改前检查 `git status`，保留用户已有改动，保持变更范围与当前任务一致。
- 提交、推送和合并按用户授权执行。提交应围绕一个完整改动，并说明目的与验证结果。
