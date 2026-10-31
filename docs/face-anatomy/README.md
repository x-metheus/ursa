# 表情动画软件渲染

所有影片从真实 `AppWindow` 的 `take_snapshot()` 软件渲染生成，动画以固定 `dt = 1/60 s` 逐帧回放，PNG 编成 H.264 MP4。普通质量、固定 seed `0x5552_5341`；这是确定性画面证据，不是板上实际帧率测量。

本轮幅度对比见 [21 片段旧新版峰值对照](amplitude-comparison.png)：每态一行，每片段各取旧版、新版自身幅度峰值的真实软件快照并排。峰值按 body 位移、缩放、morph 和 head 角度相对目标幅度的平方和选择；不是统一时刻，也不代表板上帧率。
峰值在 40 s 的固定步长轨迹内搜索，避免首次随机相位漏掉峰值；超出 24 s 影片的峰值以同一程序回放到对应帧补图。归一化采用 x/y 10 px、scale 相对 1 的差值 0.08、morph 0.7、yaw/pitch/roll 15°/10°/8°。

| 文件 | 时长 | 帧数 | 场景 |
| --- | ---: | ---: | --- |
| [Offline](Offline.mp4) | 24 s | 1440 | 慢呼吸、打盹点头、侧倒歪头 |
| [Connecting](Connecting.mp4) | 24 s | 1440 | 左右张望、小跳落地、前倾等待 |
| [Listening](Listening.mp4) | 24 s | 1440 | 前倾注视、歪头听、两次点头 |
| [Thinking](Thinking.mp4) | 24 s | 1440 | 右上注视、歪头慢摇、微眯慢移 |
| [Working](Working.mp4) | 24 s | 1440 | 快速扫描、随机左右 65°–68° 转头加低头点头、蓄力压扁拉伸 |
| [Speaking](Speaking.mp4) | 24 s | 1440 | 0.3 s 说话律动、左右摆身、强调点头歪头 |
| [Error](Error.mp4) | 24 s | 1440 | E_0 入态、甩头、下沉塌缩、困惑后退 |
| [短 Thinking](Thinking-short.mp4) | 4 s | 240 | 上一版参考：Listening 起始，1.0 s 切 Thinking，2.2 s 切 Working |
| [Listening 抖动](Listening-jitter.mp4) | 4 s | 240 | 上一版参考：raw 在 1.0 s 切 Speaking，1.2 s 回 Listening |
| [W_B 特写](W_B-closeup.mp4) | 4 s | 240 | 上一版参考：Working 序列裁切熊脸区域并放大 |

生成七态时分别设 `URSA_UI_STATE`：

```sh
cargo build -p client --features ui --bin ui
URSA_UI_SCREENSHOT=/tmp/ursa-frames/Working URSA_UI_STATE=Working URSA_UI_CAPTURE_SECONDS=24 target/debug/ui
ffmpeg -framerate 60 -i /tmp/ursa-frames/Working/%05d.png -c:v libx264 -crf 18 -pix_fmt yuv420p -movflags +faststart Working.mp4
```

短停留使用 `URSA_UI_STATE=Listening URSA_UI_TRANSITIONS=1.0:Thinking,2.2:Working URSA_UI_CAPTURE_SECONDS=4`。抖动使用 `URSA_UI_STATE=Listening URSA_UI_TRANSITIONS=1.0:Speaking,1.2:Listening URSA_UI_DEBOUNCE=1 URSA_UI_CAPTURE_SECONDS=4`。特写在编码时加 `-vf crop=240:184:60:80,scale=720:552:flags=neighbor`。`URSA_UI_SCREENSHOT` 为目录，保留每张原始 PNG；仅单张快照时使用文件名并可设置 `URSA_UI_TIME`。

W_A 保留 −32°/+34°（66° 跨度），W_B 每次入段随机选择左或右及 65°–68° 的幅度，整段保持方向和幅度；低头点头节奏不变。独立的 seeded 随机序列不影响洗牌袋和眨眼时钟，同 seed 可复现。65° 下限包含微视线偏移的余量，仍保留远侧眼隐藏。其他原有大转头也保留。眼睛边界回放及 workspace 测试用于验证数据约束；影片只用于动作幅度与多样性审阅，等认可后再讨论板上验证。本轮没有烧录。
