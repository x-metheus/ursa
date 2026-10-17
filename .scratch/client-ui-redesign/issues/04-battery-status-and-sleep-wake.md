# 04: 设置页电池状态显示与自动熄屏唤醒

**What to build:** 设置页顶部常驻微型电池状态指示条（电量百分比与充电状态图标）；引入闲置 1 分钟自动熄屏节能控制（背光调节为 0%），任何触控事件或物理 BOOT 按键按下瞬间唤醒并重置倒计时，完成节能状态机闭环。

**Blocked by:** 03: 精简设置卡片与交互回调接线

**Status:** ready-for-agent

- [x] 设置页顶部标题栏右侧实现 `BatteryIndicator`，显示电池轮廓、电量填充条与百分比文本（或充电中）
- [x] 支持通过属性 `battery-status` 与 `battery-charging` 动态注入电量状态
- [x] `AppWindow` 暴露 `screen-wake()` 回调，任意触摸按下或按键事件均触发唤醒信号
- [x] 固件与测试环境维护 60 秒闲置定时器，无音频、无触控时调用 `bsp_display_brightness_set(0)` 熄灭背光
- [x] 唤醒时自动恢复到当前设置项所配置的屏幕亮度级别
