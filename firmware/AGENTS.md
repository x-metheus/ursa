# 固件 agent 指南

先读取根目录 [AGENTS.md](../AGENTS.md)。本目录是 ESP32-S3 客户端，包名 `ursa-firmware`，独立于根 Rust workspace。

## 环境

构建配置以文件为准：

| 文件 | 当前配置 |
| --- | --- |
| [rust-toolchain.toml](rust-toolchain.toml) | 工具链 `esp` |
| [.cargo/config.toml](.cargo/config.toml) | 目标 `xtensa-esp32s3-espidf`，链接器 `ldproxy`，MCU `esp32s3`，ESP-IDF `v5.5.3` |
| [Cargo.toml](Cargo.toml) | Rust 依赖、板级组件和 ESP-SR `2.4.7` |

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

- [../ui/app.slint](../ui/app.slint) 是设备界面，由 `ursa-ui` 的构建脚本编译；熊脸动画驱动和设置档位规则在 [../ui/src](../ui/src)。界面变化要同时通过 `cargo test -p ursa-ui` 和固件构建。
- `src/platform.rs`、`src/talk.rs` 负责板端语音交互适配；`src/screen.rs` 负责屏幕。
- `src/web/` 提供设备管理接口与 Flash 静态资源。保持固定大小分块传输，避免将整个资源复制进内存。
- `src/provision.rs` 对接 Wi-Fi、NVS 和板端配网状态；不依赖硬件的规则放在根 workspace 的 `provision/`。
- `src/loopback.rs`、`src/volume.rs` 是板端适配；可在主机测试的环回、音量档和四路峰值逻辑放在 `loopback/`。
- `components/panel/` 包含屏幕、触摸、ES8311、ES7210 和 I2S 的板级 C 代码；`components/afe/` 封装 ESP-SR AFE。

## 配网与持久化约束

- 网络管理、扫描、自动加入和设备共用的服务端地址分别由 `provision/` 的对应模块管理。修改行为时同时检查管理页和固件适配。
- 保留当前原生 NVS 写入路径。`EspNvs::set_str`、`set_blob` 会先删除旧值，不能满足写入失败保留旧配置的要求；读取失败也应与键不存在区分。
- 热点是否启动以 `is_ap_started` 生命周期为准；配置模式和残留地址不能代替实际状态。重配失败后仍应恢复管理入口。
- 扫描取消或失败后释放驱动的接入点记录。保留 `apply_pmf` 对驱动配置的补写，认证模式是否可用需板上验证。

## 板级组件重编译

`esp-idf-sys` 不会自动跟踪本地 C 组件的所有改动。修改 `components/` 后，确认 C 侧确实重新编译：

- 仅修改 C 源码时，在本目录执行 `ninja -C target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/out/build`。
- 修改组件目录、`extra_components` 或 `partitions.csv` 时，删除 `target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/output` 后再执行 `cargo build`。
- 修改 `sdkconfig.defaults` 后执行 `cargo build`，并核对构建输出。

## 验证

- 在根目录用 `cargo test -p ursa-provision`、`cargo test -p ursa-loopback` 验证对应的主机逻辑；界面变化用 `cargo test -p ursa-ui`。
- 管理页变化先通过类型检查和前端构建，再构建固件。
- 编译成功不能代替板上测试。涉及采集、播放、回声、认证模式、屏幕或触摸时，分别报告构建结果与实际板级验证。
