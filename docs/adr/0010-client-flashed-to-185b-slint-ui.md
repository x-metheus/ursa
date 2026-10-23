---
status: accepted
---

# 客户端烧进这块 1.85B，界面用 Slint

使用的板是微雪 ESP32-S3-Touch-LCD-1.85B（360×360，ST77916，CST816S，带麦和喇叭）。Slint 的板级名单里没有它。烧进板子的就是客户端：界面用 Slint 写，屏幕、触摸和音频用这块板的底层初始化。微雪那份 LVGL 演示不保留。

## Considered Options

- 换成 Slint 已有板级支持的开发板。
- 在微雪的演示程序里再跑一层界面。

## Consequences

- 界面按 360×360 呈现。
- 显示芯片的初始化来自微雪的底层示例，不从数据手册重写，也不套用 1.8 寸 AMOLED 那份支持。
