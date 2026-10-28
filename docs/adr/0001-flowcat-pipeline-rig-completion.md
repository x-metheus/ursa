---
status: superseded by ADR-0019
---

# Flowcat 级联管道，Rig 只做流式补全

本记录保留最初方案。连接器、取消和播完的现行职责见 [ADR-0019](0019-voice-turn-cancellation-and-playback-ack.md)；回声处理由 ADR-0013 取代，不能从本记录推断当前代码使用了 Flowcat 的云端连接器。

客户端与服务端要在插板之前跑通一轮可打断的语音。服务端嵌入 Flowcat 的级联管道，用它的 VAD 分句、用它的 OpenAI 兼容连接器做听写和合成；Rig 只作为 `LlmService`，对这一次新的听写做流式补全。这样帧、打断和音频厂商都留在 Flowcat，Rig 不承担听写或合成。现行记忆职责和跨进程持久化见 [ADR-0003](0003-memory-survives-process-exit.md)。

## Considered Options

- 在服务端自写一条薄管道。
- 用一个实时语音模型，音频进、音频出，不经过 Rig。
- 让 Rig 同时做听写、会话记忆和合成。

## Consequences

- 客户端仍是我们的程序。`protocol` 规定 20 ms 的 16 kHz PCM 帧，以及文本帧 `{"type":"clear"}`。以后只换 ESP32 的平台接口。
- 这一版不注册工具，不在 `AgentBrain` 里做对话策略。这一版也不做回声消除，本机演示戴耳机；一体机上的喇叭回声由 ADR-0013 取代这一条。
- 听写、合成和文本模型的地址与密钥以后再配。
