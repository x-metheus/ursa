# 表情动画软件渲染

所有影片从真实 `AppWindow` 的 `take_snapshot()` 软件渲染生成，动画以固定 `dt = 1/60 s` 逐帧回放，PNG 编成 H.264 MP4。普通质量、固定 seed `0x5552_5341`；这是确定性画面证据，不是板上实际帧率测量。

[七态同一时刻对照](states-contact.png) 按行顺序：Offline、Connecting、Listening、Thinking、Working、Speaking、Error；截图均为序列第 120 帧（2.0 s）。

| 文件 | 时长 | 帧数 | 场景 |
| --- | ---: | ---: | --- |
| [Offline](Offline.mp4) | 12 s | 720 | 三段离线轮播 |
| [Connecting](Connecting.mp4) | 12 s | 720 | 搜索、踮起、对焦 |
| [Listening](Listening.mp4) | 12 s | 720 | 竖耳、侧耳、点头 |
| [Thinking](Thinking.mp4) | 12 s | 720 | 三段向上思考 |
| [Working](Working.mp4) | 12 s | 720 | 扫视、探头、专注 |
| [Speaking](Speaking.mp4) | 12 s | 720 | 三段讲话律动 |
| [Error](Error.mp4) | 12 s | 720 | 随机首次相位的 E_0 与轮播 |
| [短 Thinking](Thinking-short.mp4) | 4 s | 240 | Listening 起始，1.0 s 切 Thinking，2.2 s 切 Working；Thinking 停留 1.2 s |
| [Listening 抖动](Listening-jitter.mp4) | 4 s | 240 | raw 在 1.0 s 切 Speaking，1.2 s 回 Listening；33 ms 防抖后仍为 Listening |
| [W_B 特写](W_B-closeup.mp4) | 4 s | 240 | Working 序列裁切熊脸区域并放大；2.0 s 远侧眼 opacity=0 |

生成七态时分别设 `URSA_UI_STATE`：

```sh
cargo build -p client --features ui --bin ui
URSA_UI_SCREENSHOT=/tmp/ursa-frames/Working URSA_UI_STATE=Working URSA_UI_CAPTURE_SECONDS=12 target/debug/ui
ffmpeg -framerate 60 -i /tmp/ursa-frames/Working/%05d.png -c:v libx264 -crf 18 -pix_fmt yuv420p -movflags +faststart Working.mp4
```

短停留使用 `URSA_UI_STATE=Listening URSA_UI_TRANSITIONS=1.0:Thinking,2.2:Working URSA_UI_CAPTURE_SECONDS=4`。抖动使用 `URSA_UI_STATE=Listening URSA_UI_TRANSITIONS=1.0:Speaking,1.2:Listening URSA_UI_DEBOUNCE=1 URSA_UI_CAPTURE_SECONDS=4`。特写在编码时加 `-vf crop=240:184:60:80,scale=720:552:flags=neighbor`。`URSA_UI_SCREENSHOT` 为目录，保留每张原始 PNG；仅单张快照时使用文件名并可设置 `URSA_UI_TIME`。

板上由 SiShen 用 `face-debug` 验收 `FACE_FRAME`、perf 与 raw/output transition 日志；本次没有烧录。120 槽日志容量、短态眼高与迭代数完全相等的数值冲突见草稿 PR 待确认列表，影片不表示这些原始数字已经验收。
