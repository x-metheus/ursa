---
status: accepted
---

# 复用火山双向 TTS 的 WebSocket 连接

Voice Server 的火山双向 TTS 适配器为每个口播段启动一个独立的合成会话。只有收到当前会话的显式 `SessionFinished(152)`、音频输出仍开启且没有待读残余帧时，适配器才保留这条 WebSocket。后续会话使用新会话 ID 直接发送 `StartSession`，省去重复的建连握手。 [火山双向流式 WebSocket 协议](https://www.volcengine.com/docs/6561/1329505)

## 后果

- 共享客户端最多保留一条空闲连接。空闲 TTL 默认 30 秒，测试可注入。取用时丢弃已过期或已有待读消息的连接。
- 按键取消、超时、协议错误、`0xf` 错误帧、`51/151/153`、连接截断、对端关闭、`ConnectionFinished(52)`、会话归属不明及检测到的晚到帧均使连接立即丢弃。
- 热连接在空闲期或 `StartSession` 握手期间失效时，适配器静默新建一条连接。此时尚未读取文本或输出 PCM。会话启动后若出现故障，按原合成接缝报告错误，已产出的 PCM 绝不重播。
- 连接管理完整封装在适配器内。Voice Server 继续通过原有合成接缝提交文本、接收 PCM 和取消会话。
