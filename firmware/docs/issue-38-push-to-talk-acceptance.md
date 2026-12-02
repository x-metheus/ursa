# #38 固件按键语音验收

集成基线为 `99fa88dd57977930764c612ca04e3a5eb15c67b5`。本地软件验证通过。**实体 BOOT 键、麦克风、扬声器、播放确认时机和板上重连待集成人员验证。** 实现期间未操作 `/dev/ttyACM0`。

设备里程碑日志字段（`connection`、`turn`、`segment`、`mute_us`、`rx_dropped`、`tx_underruns`）及采集方法见 [全链路分段计时与端到端验收](../../docs/voice-pipeline-acceptance.md)。

## 协议和板级入口

- [板级适配](../src/talk.rs) 以 5 ms 间隔读取 BOOT GPIO，边沿稳定 10 ms 后处理。按下时 [会话](../src/voice/mod.rs) 同步调用板级静音，撤销旧播放和未开始发送的 ACK，并排入 `ButtonDown`。采集直接取四路 PCM 中的麦克风槽 1，以 16 kHz、有符号 16 位小端单声道二进制上行。麦克风读取在后台持续清空 RX，跨采集代数的读块丢弃。松开排入 `ButtonUp`。
- [WebSocket 适配](../src/talk/socket.rs) 为每次连接生成 UUID 并随 Upgrade 请求发送。适配器重组 JSON 和 PCM 消息，按 [`protocol::voice`](../../protocol/src/voice.rs) 解码。旧轮在途下行由 `Recording` 隔开。按键仍按住时屏蔽播报。断线撤销播放、上行和录音，重连时若按键仍按住，需要松开再按。连接代数隔离旧回调和旧发送。
- [播放缓冲](../src/audio/jitter.rs) 把每个 `SegmentEnd` 对应到该段的输出样本位置。[板级 I2S 驱动](../components/panel/ursa_board.c) 在描述符 EOF 之后再等一次 EOF，覆盖 DMA 到 I2S 的 FIFO 尾部。固件等该位置排空才上行 `PlaybackAck`。重组后发现当前段 PCM 格式错误时，设备静音、清空该段并忽略其段尾。旧段带段号的错误 PCM 不影响当前段。完整消息缺少段号时，设备断开连接并撤销未确认播放。静音立即关闭功放 GPIO，丢弃软件 PCM，等待 DMA 环和 FIFO 排除旧 PCM 后才允许新音频打开功放。功放实际响应和单麦录音音质需板上验证。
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
cargo test --locked --offline -p server --example issue_38_device_fixture -- --nocapture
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
cargo test --locked --offline -p server --test voice_32 \
  foreground_claims_are_user_scoped_and_removal_does_not_replay_history -- --nocapture
```

隔离重跑的结果保存在 `voice-32-retry.log` 和 `voice-32-repeat.log`。镜像和 SHA-256 清单位于 `target/issue-38/artifacts/`。

## 实体设备验收，待集成人员执行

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

2. 在板子可达的局域网运行 [fixture](../../server/examples/issue_38_device_fixture.rs)。通过设备 Wi-Fi 管理页配置 fixture 主机的 LAN 地址和端口，确认保存回显及串口的 `语音会话已连接`。屏幕设置中检查 `BOOT 键` 提示，轻触该行确认没有采集；Wi-Fi 与时钟入口仍能操作。准备好同时录下手指、喇叭和终端日志，便于对齐按键、声音与 ACK。

   ```sh
   mkdir -p target/issue-38/hardware
   set -o pipefail
   cargo run --locked --offline -p server --example issue_38_device_fixture -- 0.0.0.0:8080 \
     2>&1 | tee target/issue-38/hardware/fixture.log
   ```

3. 跟随 fixture 提示，逐项记录观察和日志行。

   | 场景 | 通过条件 |
   | --- | --- |
   | 空闲说话 | 3 秒窗口内没有设备控制消息或 PCM。 |
   | 按住说话，松开提交 | `ButtonDown`、非零的 PCM、`ButtonUp` 依序出现。松开后没有 PCM。440 Hz 和 660 Hz 两段各听完一次，随后分别看到 `PlaybackAck { segment: 1 }` 和 `{ segment: 2 }`。 |
   | 在段 3 正在发声时按下 | 330 Hz 旧声在此次按键时停止。继续按住说出新内容，再松开。即便 fixture 发来迟到的段 3 PCM 和结束标记，旧声也不恢复。记录完整段 4 的 880 Hz 音和对应 ACK，段 3 没有 ACK。 |
   | 播放中断线 | fixture 发段 5，约 650 ms 后关闭连接。听到已开始的 330 Hz 播放切断。重连后无残留声或段 5 的 ACK。 |
   | 录音中断线并重连 | 第二条连接出现 `ButtonDown` 和 PCM 后主动关闭。保持按住直到第三条连接提示松开。保持和松开两个窗口内都没有旧 `ButtonUp` 或 PCM。按提示重新按下并松开，新一轮播放 550 Hz，段 ID 1 在新连接正确确认一次。 |

4. 确认 fixture 输出 `PASS fixture wire sequence`。用已配置听写、模型和合成的正常 Voice Server 再试两轮，确认它能听懂真实说话、播放语音回复并在第二次按键时停止旧播报。可用以下命令启动默认入口。若使用同一端口，先结束 fixture。

   ```sh
   URSA_DATA_DIR="$(mktemp -d)" URSA_BIND_ADDR=0.0.0.0:8080 cargo run --locked -p server
   ```

5. 将串口和 fixture 日志、实测语音清晰度、按键到静音的观察、按段播放与 ACK 的对应关系、两种重连结果以及录像或时间戳与本次提交关联。fixture 的 ACK 耗时在发送首个音频块时起算，只能检查明显过早的 ACK。扬声器是否真实停止、是否重播旧声音、上一段是否已从扬声器播完，需要听音或板级观测佐证。
