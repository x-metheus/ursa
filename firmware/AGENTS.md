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

热点地址、DNS 回答和「连接中」在仓库的 `provision/`，由根目录的 `cargo test` 覆盖。

## 烧录

在 `firmware/`：

- `cargo run`

这条命令会执行 `espflash flash --monitor`，并传入 `target/xtensa-esp32s3-espidf/debug/ursa-firmware`。本机没有串口时它以 `espflash::no_serial` 退出，没有烧进板子。

## 界面

界面是仓库里的 `client/ui/app.slint`（`firmware/build.rs` 编译这一份）。改界面用 `slint`。
