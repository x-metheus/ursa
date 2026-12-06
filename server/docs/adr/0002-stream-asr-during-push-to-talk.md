---
status: accepted
---

# 在 Push-to-talk 期间流式运行 ASR

Voice Server 在收到 Device 的 `AcquireFloor` 后立即打开流式 ASR 会话，将同一 Turn epoch 的上行 PCM 边录边送给支持实时输入的 ASR 适配器，并同时读取识别响应。收到 `CommitFloor` 后结束音频输入，仅将非空最终转写交给 Agent；收到 `CancelFloor` 或最终转写为空时立即归还 Floor 并向 Device 发送 `TurnEnded`，避免设备停留在等待状态。

## 后果

- 火山双向 WebSocket 适配器以约 100 ms 的 PCM 音频包上传，保留最后一包音频并在提交时以终止标记发出。Voice Server 负责录音队列与话轮生命周期，供应商线缆协议完全封装在适配器内。[火山 Agent Plan 流式 ASR](https://docs.volcengine.com/docs/ark/agent-plan-personal-voice-model?lang=zh)
- 尚未结束的识别严格归属当前 Turn epoch。发生 Barge-in、录音超限或断线时丢弃旧会话与结果，只将有效最终转写写入 Message History。
- ASR 适配器通过供应商无关的流式字节接缝接收原始 PCM；共享协议使用带 `epoch` 围栏的 `AcquireFloor`、上行 PCM 帧、`CommitFloor` 与 `CancelFloor`。
