---
status: accepted
---

# 让 ASR 在按键录音期间处理音频

Voice Server 在用户按住 BOOT 的同一次语音轮次中打开流式听写会话，将设备发来的 PCM 边录边送给支持实时输入的 ASR，并同时读取识别响应。松开按键后结束音频输入，Voice Server 只将最终转写交给 Agent。这样可以让连接和识别与说话重叠，同时由按键明确决定用户何时提交本轮输入。

## 后果

- 火山双向 WebSocket 适配器以约 100 ms 的 PCM 音频包上传。适配器保留最后一包音频，在松开按键后用终止标记发出，识别结果文本已经被服务端确认时才结束请求。Voice Server 负责录音、输入队列和会话生命周期，火山线协议由适配器处理。 [火山 Agent Plan 流式 ASR](https://docs.volcengine.com/docs/ark/agent-plan-personal-voice-model?lang=zh)
- 尚未结束的识别属于当前按键录音。用户重新按下按键或设备断线时，丢弃旧会话和结果。只接受本轮最终转写为 Message History 中的用户输入，由此触发 Agent 与工具。
- 只接受完整录音的 HTTP 提供商使用相同的录音接口，收齐音频后一次性发出请求。共享设备协议仍使用 `ButtonDown`、PCM 帧和 `ButtonUp`。
