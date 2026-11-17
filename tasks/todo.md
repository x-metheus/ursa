# 当前任务：设备动画与界面

状态：实现、独立复审、整合及主机/固件检查已完成，实现提交为 `b5dffae`；用户随后授权刷入默认固件，已完成烧录与真实启动检查。板上交互和性能验收仍待执行。依据见 [plan.md](plan.md)、[动画规格](../docs/specs/bear-animation.md) 与 [设置规格](../docs/specs/device-settings.md)。

## UI-0：准备隔离与共同边界

- [x] 确认动画与设置模块边界、主屏点击预留和共同 `Theme` 配色。
- [x] 建立两个隔离 worktree 和统一 Cargo 构建锁，使用原生 Pi 子 agent 工作流。

## UI-1：恢复白熊与丰富动画

- [x] 恢复深色背景、白色身体和深色眼睛，保持软件合成、圆屏边界与轮廓连续。
- [x] 完成六类安静动作、七态组合、停顿、确定性轮换；短暂打断后保留舒展时钟并重新安定停留。
- [x] 保留短业务态、大角度转头、过渡中断、隐藏恢复和原有降档保证，新增极端姿态轮廓检查。

证据：`protocol/src/face{.rs,/clips.rs,/tests.rs}`、`client/src/face_ui.rs`、共用 Slint 与 `ui_redesign.rs`。根协议 65 passed；两种完整客户端测试各含 26 个动画/渲染检查。用户对动作与实屏观感的审阅仍待执行。

## UI-2：改善独立设置页与导航

- [x] 补齐 `SPEC-device-settings.md` 的 Theme、结构、风格、命令、测试、行为边界与 S1–S13 验收要求。
- [x] 音量、亮度优先、方便加减且端点不循环；保留电池、配网、对讲模式与时钟。
- [x] 页面跟手、距离/方向速度提交与可靠取消，主屏点击预留，控件拖动不导航；四个不可用端点拖动新增先红后绿回归；次级入口显式 44px，底边半开命中区与端点背景变暗均有真实窗口回归。
- [x] 检查主机/固件当前值和回调；音量默认 100、亮度 80；硬件成功回填与活动计时保留，Wi-Fi 打开关闭及嵌套返回有公共窗口回归。
- [x] 三层半径 178 与十个控件命中区检查；二维码四边留白 ≥4 模块并逐像素为浅色；嵌入字体补齐设置所需 10 字。

证据：`client/tests/ui_device_settings.rs` 23 passed，`ui_settings.rs` 的档位测试与 `ui.rs` 的真实活动计时回调测试；两种完整客户端测试各 75 passed。实际设备扫码与触摸仍待板上验证。

## UI-3：独立审查与整合

- [x] 两条工作线各经独立 reviewer 审查，原 worker 修正必要问题。
- [x] 整合 Slint、主机回调及测试，保留动画几何、透明合成、短态、极端姿态、隐藏/恢复与复用帧缓冲断言；旧布局断言改为新布局的完整宽度、间隔和安全圆检查。
- [x] 根 `cargo test -p protocol` 65 passed；`cargo test -p client --features ui` 和 `--features ui,face-30fps` 各 75 passed；根 `cargo test` 771 passed / 5 既有 ignored / 0 failed。
- [x] 电脑界面构建、`cargo clippy`、根与固件格式检查退出 0；固件普通、`face-debug`、`face-debug,face-30fps` 三种配置均编译通过。
- [x] 离线生成三种应用镜像，均可容纳现有 6 MiB 分区（最大 4,723,424 B，75.08%）；集成阶段只做离线验证，后续默认固件刷入见 UI-5。
- [x] 观察主屏、控件、More、Wi-Fi 占位卡和充电文案；生成七态/停顿/舒展关键帧，以及普通/降档各 25 秒 Listening 与 18 秒七态切换片段；更新根规格和文档入口。
- [x] 父会话对最终整合 diff 独立复核：检查调度/过渡、手势仲裁、共享档位和固件回调，独立核对实际测试日志、字体 name/cmap、镜像大小和主屏/设置/配网渲染；未发现新的必要修正。
- [x] 父会话已清理本次两个 worktree 和临时分支；清理前逐字节确认原始最终 diff 与归档补丁一致，没有未知未跟踪文件。主工作区与实际渲染产物保留。

集成复审跟进：动画 P1 在 259 组回放（覆盖全部 16 个停顿区间）、确定性 2/4/6 秒临界点及跨中断回放下不成立；现有条件等待停顿实际结束后才记录可见起点。建议改为 `quiet >= 12` 的临时变异在种子 5 产生 26.314414 秒间隔而失败，已还原并经父会话确认保留原调度。设置 P2 的松手后退出回归已补齐，100px 完成翻页后 `PointerExited` 不取消、不派发控件回调；原取消回归保留。

日志与渲染产物：本机临时目录 `/tmp/ursa-device-ui-final/`，复审后最终主机日志在 `review-followup/{protocol-final,client-ui,client-reduced,workspace,root-fmt}.log`；此前电脑构建、Clippy 与固件 `logs/firmware-final2-{default,debug,reduced}.log` 的证据仍有效。此次只扩展测试并澄清注释，生产调度和 Slint 均未改变，未重复构建或生成相同截图。截图与 MP4 是真实软件渲染，离线速度不代表板端 FPS。初轮布局/二维码测试与不可用端点拖动的失败日志保留，最终均修正通过。

## UI-4：板上验收

- [ ] 实际验证圆屏观感、设置触摸、二维码扫码、熄屏唤醒和语音并行表现。
- [ ] 普通与降档场景采集真实 FPS、绘制/传输 p95、自动降档观感和峰值内存，对照规格门槛。

默认固件已按用户授权刷入并通过基本启动检查，详见 UI-5；上述实际交互、扫码、音频和性能测试仍未执行，未宣称 BA-07 全部通过。

## UI-5：提交、刷入与启动检查（2026-11-10）

- [x] 提交实现与验证文档：`b5dffae`（`feat: enrich bear animation and improve device settings`），未推送。
- [x] 在 `firmware/` 使用独立 `esp` 工具链执行 `cargo build`，构建默认配置；通过 USB JTAG `/dev/ttyACM0` 刷入并校验成功，镜像使用现有 16 MiB Flash 与 6 MiB factory 分区。
- [x] 发现 ESP-IDF 版本标签沿用缓存后，按固件构建缓存流程使 `esp-idf-sys` 构建脚本重新执行并重建；再次刷入后的真实日志显示 `App version: b5dffae`，ELF SHA256 前缀 `b0a8473ee` 与本机待刷镜像一致。
- [x] 约 26 秒串口观察期内进入 `app_main`，设备管理服务与喇叭初始化成功，只有一个启动周期，没有 panic、看门狗或回溯标记；监视结束后释放串口。

烧录命令在 `firmware/` 执行：

```sh
espflash flash --port /dev/ttyACM0 --chip esp32s3 --before usb-reset --flash-size 16mb --partition-table partitions.csv --target-app-partition factory --non-interactive target/xtensa-esp32s3-espidf/debug/ursa-firmware
```

设备已取得网络地址，但配置的语音服务端端口未监听，未能建立语音连接。未更改设备保存的网络或服务端配置。构建、烧录及启动证据保存在本机 `/tmp/ursa-firmware-flash-b5dffae/`；原始串口中的网络标识在保留日志时脱敏，不写入仓库。

