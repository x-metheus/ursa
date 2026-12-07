# #38 固件按键语音验收

集成基线为 `99fa88dd57977930764c612ca04e3a5eb15c67b5`。本地软件验证通过。**实体 BOOT 键、麦克风、扬声器、播放确认时机和板上重连待集成人员验证。** 实现期间未操作 `/dev/ttyACM0`。

本地证据记录 #38 集成基线。下列协议和实体设备通过条件用于发言权控制切换后的回归验收。跨端日志采用 `connection`、`epoch` 和 `segment` 关联。 [全链路分段计时与端到端验收](../../docs/voice-pipeline-acceptance.md)

## 协议和板级入口

- [板级适配](../src/talk.rs)以 5 ms 间隔读取 BOOT GPIO，边沿稳定 10 ms 后处理。按下时锁存硬件可证实已经播出的样本下界、同步静音并清空旧播放，再排入带游标的 `AcquireFloor`。按住时上行当前纪元的单麦 PCM；松开时，有 PCM 发送 `CommitFloor`，零 PCM 发送 `CancelFloor`。
- [WebSocket 适配](../src/talk/socket.rs)在 Upgrade 发送本次连接的 UUID。双向 PCM 与控制帧按纪元校验。断线撤销播放和采集，重连时仍按住 BOOT 的用户需要松开后重新申请发言权。当前纪元收到 `TurnFailed` 时立即终止录音，物理松开后才接受新的按下。 [共享协议](../../protocol/docs/adr/0002-parity-turn-epoch-and-floor-control.md)
- [播放抖动缓冲](../src/audio/jitter.rs)把 `SegmentEnd` 对应到该段的输出位置。硬件播放游标以已经排空的有效段样本为依据，排除仍在 DMA、I2S FIFO 或软件队列中的样本，以及欠载产生的静音填充。段尾排空后只发一次 `PlaybackAck`。Barge-in 与可能在途的 ACK 以连接写入顺序结算。 [板级 I2S 驱动](../components/panel/ursa_board.c)
- 界面在 `Idle` 使用平静待机动作，在实际采集的 `Listening` 使用专注动作，提交后显示 `Thinking`，等待段间工具执行时显示 `Working`，实际播放时显示 `Speaking`。按键边沿和当前纪元终态即时更新；`Speaking` 的短暂音频欠载可使用表现消抖。
- 屏幕设置的 `BOOT 键` 行是操作提示。配网和服务端地址通过现有管理页配置。

## 本地复现命令

从仓库根目录运行。验证使用 Rust stable `1.99.0`、ESP Rust `1.97.0-nightly (8ea53bcd7)`、ESP-IDF `v5.5.3`、`ldproxy`、Node `26.13.1`、npm `11.20.0`、GCC `16.2.1` 和 espflash `4.6.0`。

```sh
mkdir -p target/issue-38/artifacts
npm --prefix web ci
npm --prefix web run check
npm --prefix web run build
cargo fmt --all -- --check
cargo +stable fmt --manifest-path firmware/Cargo.toml -- --check
cargo test --locked --workspace --offline --no-fail-fast
cargo check --locked --workspace --all-targets --offline
cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings
cargo test --locked --offline -p server --test integration voice_71:: -- --nocapture
cargo +stable test --locked --offline --manifest-path firmware/Cargo.toml --bin ursa-firmware
cargo +stable clippy --locked --offline --manifest-path firmware/Cargo.toml --tests --all-features -- -D warnings
rustc +stable --edition=2021 --test firmware/src/settings/mod.rs -o target/issue-38/settings-tests
target/issue-38/settings-tests
cc -std=c11 -Wall -Wextra -Werror -DURSA_AUDIO_OUTPUT_SELF_TEST \
  firmware/components/panel/ursa_board.c -o target/issue-38/audio-output-test
target/issue-38/audio-output-test
(cd firmware && cargo build --locked)
```

在已有 ESP-IDF 构建目录增量验证 C 改动时，先用 Cargo 初始化或刷新构建环境，再在 ESP-IDF 环境中运行 Ninja，最后重新链接固件。集成验证的 Ninja 日志包含 `ursa_board.c.obj` 的重新编译。

```sh
(cd firmware && cargo build --locked)
(cd firmware && . .embuild/espressif/esp-idf/v5.5.3/export.sh && \
  ESP_IDF_VERSION=v5.5.3 ninja -C target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/out/build)
(cd firmware && cargo build --locked)
```

以下命令只生成本地文件。`ursa-firmware.bin` 是位于 `0x10000` 的独立应用镜像。实测应用镜像为 4,387,984 字节，factory 分区为 6,291,456 字节。

```sh
cp firmware/target/xtensa-esp32s3-espidf/debug/ursa-firmware target/issue-38/artifacts/ursa-firmware.elf
cp firmware/target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/out/build/bootloader/bootloader.bin \
  target/issue-38/artifacts/bootloader.bin
espflash save-image --skip-update-check --chip esp32s3 --flash-mode dio --flash-size 16mb --flash-freq 80mhz \
  --partition-table firmware/partitions.csv \
  target/issue-38/artifacts/ursa-firmware.elf target/issue-38/artifacts/ursa-firmware.bin
(cd target/issue-38/artifacts && sha256sum bootloader.bin ursa-firmware.bin ursa-firmware.elf > SHA256SUMS)
```

## 本地证据

| 检查 | 结果 | `target/issue-38/` 下的日志 |
| --- | --- | --- |
| 根工作区测试，两次完整重跑 | 每次 121 通过，2 项维护者正式验收保持忽略 | `workspace-retry.log`、`workspace-final.log` |
| 根工作区 check、严格 Clippy、根和固件格式 | 通过 | `workspace-check.log`、`workspace-clippy.log` |
| 固件主机和独立设备设置测试 | 47 和 148 项通过，固件主机严格 Clippy 通过 | `firmware-host.log`、`settings-test.log`、`firmware-clippy.log` |
| 原生 DMA、功放控制及回归反证 | 通过，原代码在模拟功放关闭断言上失败 | `dma-test.log`、`dma-red.log` |
| 传输及播放回归 | 6 项包含在固件主机测试中，覆盖短按序列、分片、逐段排空、迟到段标记、打断、断线重连 | `firmware-host.log`、`ordering-red.log` |
| WebSocket fixture 自检 | 模拟设备经三个本地 WebSocket 连接跑完，包含分片 JSON 和两种断线 | `fixture-test.log` |
| Web 管理页及 ESP32-S3 | 安装、类型检查、资源构建、C 重编译、固件链接和本地镜像生成通过 | `web.log`、`esp-ninja.log`、`esp-build.log`、`image.log` |

首次根工作区运行在 `voice_32::foreground_claims_are_user_scoped_and_removal_does_not_replay_history` 失败，原始输出保存在 `workspace-test.log`，退出码为 101。测试在 `server/tests/voice_32.rs:220` 捕获到 `Reply::Failed`，输入为 `在这个故事里，假设我最喜欢喝葡萄汽水。`。该测试直接调用 Agent，未经过设备传输和播放路径。原始日志只记录了 `Reply::Failed`，无法确认内部失败原因。同一用例单独重跑通过，之后隔离重复 20 次全部通过，两次完整重跑也通过。记录为一次未复现的失败。未调用 #29 或 #31 的正式验收命令。

```sh
cargo test --locked --offline -p server --test integration \
  foreground_claims_are_user_scoped_and_removal_does_not_replay_history -- --nocapture
```

隔离重跑的结果保存在 `voice-32-retry.log` 和 `voice-32-repeat.log`。镜像和 SHA-256 清单位于 `target/issue-38/artifacts/`。

## 实体设备验收，待集成人员执行

使用[板级验收工具](../../scripts/voice-board-acceptance/README.md)启动生产 Voice Server 与本地语音夹具，核对短按抢占、正常录音和音频播报，并保存串口和服务端日志。按下面的步骤烧录和采集实体板证据。

1. 用本次 ELF 给集成人员保留的 ESP32-S3 板烧录并保存串口日志。记录板型、提交、ELF SHA-256、固件版本和验收人。确保按键处于松开状态再启动，GPIO0 同时是板子的 BOOT 脚。以下命令仅由集成人员在板子可用时运行。

   ```sh
   mkdir -p target/issue-38/hardware
   set -o pipefail
   espflash flash --port /dev/ttyACM0 --before usb-reset --chip esp32s3 \
     --flash-mode dio --flash-size 16mb --flash-freq 80mhz \
     --bootloader target/issue-38/artifacts/bootloader.bin \
     --partition-table firmware/partitions.csv --monitor \
     target/issue-38/artifacts/ursa-firmware.elf 2>&1 | tee target/issue-38/hardware/serial.log
   ```

2. 在板子可达的局域网启动已配置流式 ASR、模型和合成的 Voice Server。通过设备 Wi-Fi 管理页设置服务端的 LAN 地址和端口，确认保存回显及串口的 `语音会话已连接`。屏幕设置中检查 `BOOT 键` 提示，轻触该行确认没有采集。确认 Wi-Fi 与时钟入口仍能操作。

   ```sh
   mkdir -p target/issue-38/hardware
   set -o pipefail
   URSA_DATA_DIR="$(mktemp -d)" URSA_BIND_ADDR=0.0.0.0:8080 cargo run --locked -p server \
     2>&1 | tee target/issue-38/hardware/server.log
   ```

3. 逐项记录设备和服务端日志，并同时录下按键动作和扬声器声音。

   | 场景 | 通过条件 |
   | --- | --- |
   | 空闲说话 | 3 秒窗口内没有设备控制消息或 PCM。 |
   | 按住说话，松开提交 | `AcquireFloor`、同纪元 PCM、`CommitFloor` 依序出现。界面进入 `Listening`，松开进入 `Thinking`。每个完整播完的段只有一次 ACK，终态后回到 `Idle`。 |
   | 短按或空转写 | 零 PCM 短按发送 `CancelFloor`，界面可立即待机。在当前奇数纪元终态到达前，在途偶数轮仍保持静音。ASR 空转写收到 `TurnEnded` 后立即结束等待。 |
   | 正在发声时按下 | 功放立即静音。`AcquireFloor` 上报上一段已播样本的保守下界，未排空的段没有完整播放确认，旧纪元音频不再出声。连续输出时用外部音频核对，游标不得领先实际出声，目标最多低估 320 样本（20 ms）。功放已开启但首个排空进度未确认时可报告零。 |
   | 段间工具期 | 在首段播完后阻塞工具或委派接纳，设备显示 `Working`；下一段播放时切回 `Speaking`。 |
   | 录音超限或失败 | 当 BOOT 仍按住时发送当前纪元 `TurnFailed`，采集立即停止，界面显示 `Error`。 |
   | 播放中断线并接管 | 新连接完成握手后立即可用。旧连接的音频和确认失效；同 Conversation 的待播主动结果按租约重新认领。 |
   | 录音中断线并重连 | 持键断线后恢复连接，保持按住或首次松开期间不发送旧纪元控制帧或 PCM。下一次完整按键操作可以收到新回复。 |

4. 将串口和服务端日志、语音清晰度、按键到静音的时间、播放确认、两种重连结果及录像与本次提交关联。自动化的三连接 WebSocket 验收见 `voice_71`。扬声器是否真正播完、何时静音以及声音是否重播，需要听音或板级观测。
