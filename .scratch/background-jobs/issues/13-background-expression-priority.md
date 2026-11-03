# 13: 后台表情不干扰对话

**What to build:** 独立任务执行时，屏幕可呈现恰当的后台工作状态并正常息屏；用户开始说话、agent 思考、发声或出现错误时，界面立即反映当前交互，不被后台状态盖住。

**Blocked by:** 03 — 晚到结果自然接上。

**Status:** done

- [x] 后台执行可呈现 Working 但不保持屏幕常亮；真正开始说话时沿现有 Speaking 和唤醒行为，用户采集与声音播放优先。
- [x] 后台状态更新不覆盖前台 Listening、Thinking、Working、Speaking 或 Error；结束的错误轮回到正确空闲基线，新正常轮可提前结束 Error，不恢复过期 Thinking。
- [x] 断线重连后状态基线重新建立，不把旧任务的前台表情留给新连接；没有为 Job 新增人物状态或界面入口。
- [x] 通过运行服务端的状态协议、桌面客户端和固件主机边界检查可观察状态与息屏信号；板上帧率、听感和实际显示需后续上板验证，本票不烧板。

合入 `bg-tasks-integration` 后，运行中的服务端用真实 WebSocket 验证了后台 Working 为 inactive、前台开始/思考/发声/Error 优先、Job 边沿与前台开轮竞态，以及重连拿到当前基线。`protocol` 的 `ErrorFace` 测试确认 inactive 基线不覆盖 Error、不重置其计时，新正常轮会清掉 Error。取消、替换、提问后继续和遗忘仍只让仍在执行的 Job 更新后台基线。`cargo test --workspace` 与 `cargo clippy --workspace --all-targets` 已通过。固件主机边界只随 `firmware/src/talk.rs` 合入，未做固件 `cargo check`，也未烧板；源分支的固件检查仍因基线 `esp-idf-svc::ws::client` cfg 失败，不能当作固件通过。
