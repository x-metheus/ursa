# Ursa

装在语音板上的语音客户端，以及接待它、连接云端语音模型的服务端。在这台电脑上跑的是同一份客户端。术语以 `GLOSSARY.md` 为准。

根 workspace 的成员是 `protocol`、`server`、`client`、`provision`。`firmware/` 被排除在外，规则在 `firmware/AGENTS.md`。服务端的运行和测试在 `server/AGENTS.md`。

`provision` 是配网里不依赖板子的部分：热点地址、DNS、已保存网络、扫描节奏、自动加入与失败恢复，以及设备共用的服务端地址。固件调用它；管理行为的主机测试也在这里。

`web/` 是设备管理页前端（Svelte + TypeScript + Vite + daisyUI）。它不在根 workspace 里：`npm --prefix web ci`，`npm --prefix web run build` 产出 `web/dist`，再由 `firmware/build.rs` 编进固件。

## 构建、测试、lint

在仓库根目录：

- `cargo build`
- `cargo test`
- `cargo clippy`

这三条只覆盖 workspace 成员，不编译 `firmware/`。`cargo clippy` 会打印已有 warning，仍以状态码 0 结束；不要加 `-D warnings`。

## 代码风格

- 没有 `rustfmt.toml` 或 `clippy.toml`。格式用默认 rustfmt。
- 命名用 `GLOSSARY.md` 里的词。不要用该条目 Avoid 下列出的说法。
- 界面是 `client/ui/app.slint`。固件编译同一份文件。

## PR

- 从 `main` 拉新分支。不要直接改 `main`。
- `cargo test` 通过之后才开 PR。
- 测试失败就修代码或如实报告。不要改测试来凑过。
- 不要合并。

## 什么时候用哪个技能

- 新功能或修 bug：`tdd`，然后 `implement`
- 改界面（`.slint` 或 Slint 接线）：`slint`
- 排查失败、报错或变慢：`diagnosing-bugs`
- 审查分支或 PR：`code-review`

## Agent skills

### Issue tracker

Issues live as markdown files under `.scratch/<feature>/`. See `docs/agents/issue-tracker.md`.

### Triage labels

The five canonical roles, each label matching its name (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.
