---
status: accepted
---

# 客户端以 ESP-IDF 5.5.3 为底

这块 1.85B 没有 Slint 固件。微雪的出厂文件 `ESP32-S3-Touch-LCD-1.85B-Factory.bin` 只用于恢复演示。客户端用 Rust 和 Slint 编译，底是 ESP-IDF 5.5.3，板级包是微雪示例里的 `waveshare__esp32_s3_touch_lcd_1_85B`。

这份板级包带齐屏幕 ST77916、触摸 CST816S、喇叭 ES8311、麦克风 ES7210，以及 GPIO0 上的 BOOT。Wi-Fi 用 ESP-IDF 自己的协议栈。

## Considered Options

- Arduino。微雪也提供了示例，驱动要另找一套。
- 按 Slint 的无标准库路径自己写这块屏的驱动。

## Consequences

- 板级包启动屏幕的函数会带上 LVGL。界面仍由 Slint 画，不把 LVGL 留在客户端里。
- 出厂 bin 只在要恢复微雪演示时烧回去。
