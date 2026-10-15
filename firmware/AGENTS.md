# Firmware

ESP32-S3 上的客户端，包名 `ursa-firmware`。不在根 workspace 里。仓库级规则在根目录 `AGENTS.md`。

## 工具链

配置以这些文件为准：

- `rust-toolchain.toml`：channel `esp`
- `.cargo/config.toml`：target `xtensa-esp32s3-espidf`，linker `ldproxy`，runner `espflash flash --monitor`
- 同一份 `[env]`：`MCU=esp32s3`，`ESP_IDF_VERSION=v5.5.3`

## 构建

在 `firmware/`：

- `cargo build`

ESP-SR 通过 `Cargo.toml` 的 `extra_components` 拉回来（`espressif/esp-sr` 2.4.0，自带 `esp-dsp` 和 `dl_fft`）。

热点地址、DNS 回答和「连接中」在仓库的 `provision/`，由根目录的 `cargo test` 覆盖。
包外的可测逻辑（环回、音量档、四路峰值）在仓库的 `loopback/`，由根目录的 `cargo test` 覆盖。

## 板级组件

`components/panel/` 是这块 1.85B 的板级包（屏幕、触摸、ES8311、ES7210、I2S）；`components/afe/` 把 ESP-SR 的 AFE 包了一层给 Rust 用（板级 AEC，见 ADR-0013）。

两个都是自己写的 C，**esp-idf-sys 不会跟踪它们的改动**：改了 `components/` 里的文件，它不会重跑构建脚本。

- 只想重编 C 侧：`ninja -C target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/out/build`
- 改了组件目录名、`Cargo.toml` 的 `extra_components` 或 `partitions.csv`：删掉 `target/xtensa-esp32s3-espidf/debug/build/esp-idf-sys-*/output` 再 `cargo build`
- 改了 `sdkconfig.defaults`：`cargo build` 会重跑

## 烧录

在 `firmware/`：

- `cargo run`

这条命令会执行 `espflash flash --monitor`，并传入 `target/xtensa-esp32s3-espidf/debug/ursa-firmware`。本机没有串口时它以 `espflash::no_serial` 退出，没有烧进板子。

板载 USB JTAG（`/dev/ttyACM0`）要 `uucp` 组才读得到，且 `--before usb-reset` 才能进下载模式。

## 界面

界面是仓库里的 `client/ui/app.slint`（`firmware/build.rs` 编译这一份）。改界面用 `slint`。
