# 固件 agent 指南

先读取根目录 [AGENTS.md](../AGENTS.md)。本目录是 ESP32-S3 客户端，包名 `ursa-firmware`，独立于根 Rust workspace。

## 环境

构建配置以文件为准：

| 文件 | 当前配置 |
| --- | --- |
| [rust-toolchain.toml](rust-toolchain.toml) | 工具链 `esp` |
| [.cargo/config.toml](.cargo/config.toml) | 目标 `xtensa-esp32s3-espidf`，链接器 `ldproxy`，MCU `esp32s3`，ESP-IDF `v5.5.3`（全局工具目录 `~/.espressif`） |
| [Cargo.toml](Cargo.toml) | Rust 依赖、板级组件和 `esp_websocket_client` |

需要可用的 ESP Rust 工具链、`ldproxy` 和 ESP-IDF 构建环境；烧录另需 `espflash`。工具链失败时报告具体命令和原因。

## 命令

以下命令在 `firmware/` 执行：

| 任务 | 命令 |
| --- | --- |
| 安装管理页依赖 | `npm --prefix ../web ci` |
| 检查管理页 | `npm --prefix ../web run check` |
| 构建管理页资源 | `npm --prefix ../web run build` |
| 构建固件 | `cargo build` |
| 检查 Rust 格式 | `cargo fmt -- --check` |
| 烧录并打开串口监视 | `cargo run` |

先生成 `web/dist/` 再构建固件。[build.rs](build.rs) 将管理页资源编进 Flash；缺少 `web/dist/index.html` 时构建失败。生成的资源表和压缩副本由构建流程维护。

`cargo run` 使用配置中的 `espflash flash --monitor`。本机没有串口时会报 `espflash::no_serial`，这不代表已烧录。板载 USB JTAG 通常是 `/dev/ttyACM0`，本机需要 `uucp` 组权限；使用 USB JTAG 烧录时需给 `espflash` 加 `--before usb-reset`。

## 代码结构与边界

- [ui/app.slint](ui/app.slint) 是板端屏幕布局。[src/ui/](src/ui/) 驱动熊脸动画，构建脚本将字体和轮廓资源编进固件。界面从 `settings` 读取配置。
- `src/talk.rs` 连接 BOOT 按键、采集、播放 DMA 和 WebSocket；`src/voice/` 维护按键语音会话。`src/platform.rs` 和 `src/screen.rs` 负责屏幕。
- `src/web/` 提供设备管理接口与 Flash 静态资源。保持固定大小分块传输，避免将整个资源复制进内存。
- [src/settings/](src/settings/) 管理设备的已保存网络、服务端地址、音量、亮度和时钟格式。[Wi-Fi 生命周期](src/settings/network/lifecycle.rs) 推进无线连接、扫描和配网热点。[src/wifi.rs](src/wifi.rs) 接入 ESP 驱动并发布屏幕和管理页状态。
- `src/audio/` 实现播放抖动缓冲和 Spoken segment 的样本位置跟踪。
- `components/panel/` 包含屏幕、触摸、ES8311、ES7210、功放和 I2S 的板级 C 代码。按键语音直接使用单路麦克风。

## 配网与持久化约束

- `ursa` NVS 命名空间中的 `nets` 存放已保存网络，`server` 存放服务端地址。驱动的试连配置保存在 RAM。修改网络设置时同时检查管理页请求和固件读写。
- 保留当前原生 NVS 写入路径。`EspNvs::set_str`、`set_blob` 会先删除旧值，不能满足写入失败保留旧配置的要求；读取失败也应与键不存在区分。
- 热点是否启动以 `is_ap_started` 生命周期为准；配置模式和残留地址不能代替实际状态。重配失败后仍应恢复管理入口。
- 扫描取消或失败后释放驱动的接入点记录。站点配置一次提交认证模式和 PMF，WPA3 需要 PMF。认证模式需板上验证。

## 板级组件重编译

`esp-idf-sys` 不会自动跟踪本地 C 组件的所有改动。修改 `components/` 后，确认 C 侧确实重新编译：

- 仅修改 C 源码时，在本目录执行 `ninja -C target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/out/build`。
- 修改组件目录、`extra_components` 或 `partitions.csv` 时，删除 `target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/output` 后再执行 `cargo build`；移除板级能力时同步清理未引用的 `components/`、`extra_components` 与 `components_esp32s3.lock`。
- 修改 `sdkconfig.defaults` 后执行 `cargo build`，并核对构建输出。

## 验证

- 修改设备设置规则后，从仓库根目录运行设置回归测试。

  ```sh
  settings_test_dir="$(mktemp -d)" &&
    rustc +stable --edition=2021 -D warnings --test firmware/src/settings/mod.rs -o "$settings_test_dir/settings-tests" &&
    "$settings_test_dir/settings-tests"
  ```

- 修改界面后，从仓库根目录运行 `cargo +stable test --manifest-path firmware/Cargo.toml --bin ursa-firmware` 验证 Slint 界面，再构建 ESP32-S3 固件。
- 仅在 `#[cfg(target_os = "espidf")]` 下编译的文件（如 `src/settings/nvs.rs`、`src/wifi.rs`）不会被主机测试覆盖；改动这些文件时须执行 ESP32-S3 交叉检查，或逐行核对导入、trait 签名与未用符号。
- 管理页变化先通过类型检查和前端构建，再构建固件。
- 涉及采集、播放、回声、认证模式、屏幕或触摸时，分别报告构建结果与实际板级验证。按键语音使用 [#38 实体设备验收](docs/issue-38-push-to-talk-acceptance.md#实体设备验收待集成人员执行)。
