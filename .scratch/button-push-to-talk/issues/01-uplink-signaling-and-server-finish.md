# 01: 上行信令契约与服务端即时停说（finish 链路）

**What to build:** 客户端在流式发送 PCM 音频后立即发送 `{"type":"finish"}` 文本帧，服务端收到后立即将收集到的音频送入听写模型，并流式合成应答返回客户端，无需等待 300ms 静音门限。短于 200ms 且无发声音量的输入被静默丢弃，不触发无效听写。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `protocol` 中新增上行控制文本帧定义及编解码，包括 `FINISH_TEXT = "{\"type\":\"finish\"}"` 与 `INTERRUPT_TEXT = "{\"type\":\"interrupt\"}"`
- [ ] 服务端连接循环建立文本消息的分派处理分支，在收到 `finish` 时绕过 VAD 静音等待，直接向 `UtteranceGate` 发出结束信号
- [ ] 客户端发送 20ms PCM 帧并在结尾紧跟 `finish` 消息，能在最高测试切缝（`server::bind` + 真实 WebSocket 连接）上即刻收到合成音频应答，且播放结束后正常写入记忆
- [ ] 小于 10 帧（<200ms）且无有效语音的输入收到 `finish` 时被静默丢弃，不调用听写与文本模型，内部缓冲复位
- [ ] 原有全双工连续拾音下的 VAD 停说测试全部继续保持绿灯
