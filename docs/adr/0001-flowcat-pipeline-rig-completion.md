---
status: accepted
---

# Flowcat 级联管道，Rig 只做流式补全

客户端与服务端要在插板之前跑通一轮可打断的语音。服务端嵌入 Flowcat 的级联管道，用它的 VAD 分句、用它的 OpenAI 兼容连接器做听写和合成；Rig 只作为 `LlmService`，对管道里已有的上下文做流式补全。这样帧、打断和音频厂商都留在 Flowcat，Rig 不另存一份会话，也不承担听写或合成。

## Considered Options

- 在服务端自写一条薄管道。
- 用一个实时语音模型，音频进、音频出，不经过 Rig。
- 让 Rig 同时做听写、会话记忆和合成。

## Consequences

- 客户端仍是我们的程序。`protocol` 规定 20 ms 的 16 kHz PCM 帧，以及文本帧 `{"type":"clear"}`。现在跑在本机，以后只换 ESP32 的平台接口。
- 这一版不注册工具，不在 `AgentBrain` 里做对话策略，也不做回声消除。本机演示戴耳机。
- 听写、合成和文本模型的地址与密钥以后再配。
