# 当前实施：设备动画与界面

状态：两条独立工作线已完成实现与复审修正，主检出整合、父会话独立复核、主机检查和固件三种配置构建均已完成；本次创建的 worktree 与临时分支已清理。实现已提交为 `b5dffae`，默认固件已按用户后续授权刷入并确认启动；板上交互与性能验收尚未完成。

依据：[动画规格](../docs/specs/bear-animation.md)、[设置规格](../docs/specs/device-settings.md)。

## 实施结果与边界

- `bear-animation`：统一 `Theme` 的深色背景、白熊和深色眼睛；28 条 authored 动作与自然眨眼；Listening 的 2–6 秒停顿和 12–25 秒舒展；保留短业务态、轮廓/合成、隐藏恢复和原有性能降档。
- `device-settings`：独立设置页优先音量、亮度，端点夹住；次级页保留 Wi-Fi、对讲与时钟；页面跟手、方向速度/距离判定、取消及控件/导航仲裁。`page=0/1` 含义与主屏点击预留保持一致。
- 两条工作线通过 worktree 隔离，主检出单一写入者整合 `app.slint`、主机回调与测试。父会话已核对最终差异、关键代码、日志和实际渲染；清理前逐字节确认两条工作线的最终 diff 与归档补丁一致，随后删除本次 worktree 和临时分支。
- 集成额外复现并修正不可用按钮被当作空白区域、拖动误导航的问题，四个端点均先红后绿；次级入口显式为规格的 44px，并验证 y297.5 可点、y298 及之后不命中；启用按钮用 `Theme.surface.brighter(0.25)` 区分卡片，端点背景确实变暗；二维码测试排除深色卡片圆角之外的背景，保留四边不少于 4 模块距离断言并新增留白逐像素检查。
- 嵌入字体保留原 159 字符并补齐设置所需 10 字，现 169 字符，增加 2,504 字节。主机截图已观察普通与充电文案，板端字体与可读性仍待实测。

## 实际验证（2026-11-10）

根 Cargo 命令统一设置 `CARGO_TARGET_DIR=/home/colin/storage/Projects/ursa/target` 并由 `.git/ursa-device-ui-cargo.lock` 的 `flock` 顺序执行。固件使用自己的 `esp` 工具链和构建目录。

| 命令 | 结果 |
| --- | --- |
| `cargo test -p protocol` | 65 passed |
| `cargo test -p client --features ui` | 75 passed，含 23 个设置窗口测试、26 个动画/渲染测试 |
| `cargo test -p client --features ui,face-30fps` | 75 passed，测试范围相同 |
| `cargo test` | 771 passed，5 个既有 ignored；0 failed |
| `cargo build -p client --bin ui --features ui` | exit 0 |
| `cargo clippy` | exit 0，保留既有 warning，不加 `-D warnings` |
| `cargo fmt --all -- --check` | exit 0 |
| `firmware/`: `cargo build`、`cargo build --features face-debug`、`cargo build --features face-debug,face-30fps` | 三项均 exit 0 |
| `firmware/`: `cargo fmt -- --check` | exit 0；共享模块消除不同工具链 import 排序冲突 |
| `espflash save-image --chip esp32s3 --flash-size 16mb --partition-table firmware/partitions.csv --target-app-partition factory …` | 仅离线生成镜像，普通/调试/降档分别 4,715,680 / 4,718,720 / 4,723,424 B，均小于现有 6 MiB 应用分区 |

集成复审后追加协议边界与回放覆盖、固件松手后退出的真实窗口回归，并重跑协议、两种完整客户端测试、workspace 和根格式检查。生产改动仅为解释现有调度条件的注释，调度与 Slint 均未改变，因此已有电脑构建、Clippy、固件三种构建/格式、离线镜像大小和截图仍有效，不重复执行。未改任何既有 ignored 条目。

运行日志和实际 Slint 软件渲染产物位于本机临时目录 `/tmp/ursa-device-ui-final/`。主要截图为 `home.png`、`settings-controls.png`、`more.png`、`wifi.png`、`settings-charging.png`，另有七态和停顿/舒展关键帧。`listening-{normal,reduced}.mp4` 各 25 秒，`transitions-{normal,reduced}.mp4` 各 18 秒，输入为确定性 1/60 秒步长序列。它们用于审阅动作与颜色，不能作为真实 FPS。

## 集成复审跟进

- 动画 P1 经实证驳回：现有实现先选动作、实际消耗 rest，再记录可见舒展起点并清零 quiet，`quiet + rest` 不会重复计入未来停顿。扩展 259 组 180 秒回放覆盖全部 16 个 2–6 秒停顿区间，保持可见间隔 12–25 秒；2/4/6 秒的确定性临界点测试及 259 组短暂中断回放确认停顿真正结束才出现动作、只有可见起点清零时钟、中断时间不充当 Listening 时间。
- 审查建议的 `quiet >= 12` 仅作为临时变异验证，种子 5 出现 26.314414 秒间隔（exit 101），违反原有 25 秒上限；已还原该变异并保留原条件。父会话已确认按证据保留原实现。没有降低阈值或删减旧覆盖。
- 设置 P2 确认属于测试缺口：新增真实公共窗口回归，100px 拖动后按固件顺序先 `PointerReleased` 再 `PointerExited`，已完成翻页保留、最终位置正确且没有控件回调；原按住时退出取消检查仍保留。
- 本轮新日志位于 `/tmp/ursa-device-ui-final/review-followup/`；主机最终结果使用 `protocol-final.log`、`client-ui.log`、`client-reduced.log`、`workspace.log`、`root-fmt.log`，初始扩展回放及建议变异分别保存在 `stretch-expanded-initial.log`、`stretch-elapsed-only-mutation.log`。现有图片与视频未改变。

## 剩余验收与限制

- 父会话已复核关键调度、手势、值绑定与固件回调，并独立核对最终日志、字体表、镜像大小和主屏/设置/配网渲染。两条 worktree 与临时分支已清理；实现提交为 `b5dffae`，未推送。
- 板上圆屏观感、触摸导航、二维码实扫、熄屏与唤醒、音频并行尚未执行；截图的 Wi-Fi 状态是尚未接上占位卡，码图与安静区另由真实窗口测试验证。
- 板上 FPS、p95、自动降档观感、峰值内存未测量。离线应用镜像可容纳不代表实际运行资源与 BA-07 已验收。
- 集成阶段不烧录或运行固件；用户后续明确授权后已刷入默认固件并检查真实启动，见 [UI-5 记录](todo.md)。设备启动版本为 `b5dffae`，ELF 哈希前缀与本机镜像一致，管理服务和喇叭初始化成功。语音服务端端口未监听，连接未建立；交互与性能验收仍待执行。

