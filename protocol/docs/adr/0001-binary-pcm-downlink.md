---
status: accepted
---

# 上下行语音音频使用带纪元头的无压缩二进制 PCM

Device 与 Voice Server 在 WebSocket 二进制消息中传送 16 kHz 单声道有符号 16 位小端 PCM，控制事件与 Playback acknowledgment 使用 JSON 文本。上行录音二进制帧以 8 字节小端 Turn epoch 开头；下行 Spoken segment 二进制帧以 8 字节小端 Turn epoch 与 8 字节小端段号开头。无压缩 PCM 逐字节保留原始样本，设备可直接送入 Playout jitter buffer，代价是持续播放时约 32 kB/s 载荷。

双向帧都以 Turn epoch 开头，接收方可检查帧是否属于当前话轮，并丢弃 Barge-in 或发言权切换前仍在途的 PCM。Voice Server、Device 与测试夹具同步切换到这一种线缆格式。 [发言权控制](0002-parity-turn-epoch-and-floor-control.md)
