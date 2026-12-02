---
status: accepted
---

# 下行 Spoken segment 使用无压缩二进制 PCM

Voice Server 用二进制 WebSocket 消息传送 16 kHz 单声道有符号 16 位小端 PCM，每条消息以 8 字节小端段号开头，控制事件和 Playback acknowledgment 继续使用 JSON 文本。无压缩 PCM 逐字节保留已生成的样本，设备可直接送入播放缓冲，代价是持续播放时约 32 kB/s 的 PCM 载荷。Opus 等有损编解码器可以节省带宽，但会改变样本，也需要额外的编解码处理。

Voice Server、Device 与验收夹具同步切换到 Shared protocol 的单一线缆契约。保留旧版 JSON 音频会增加协议分支与双端测试负担。[父规格 #52](https://github.com/x-metheus/ursa/issues/52) · [实施 #53](https://github.com/x-metheus/ursa/issues/53)
