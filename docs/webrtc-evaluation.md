# ESP32-S3 语音链路采用 WebRTC 的评估

结论：WebRTC 对弱网、公网实时语音和带宽控制有价值；当前优先把 TTS 首段传到现有播放器。此次不实现 WebRTC，也不将它当作缩短模型推理时间的手段。

## 当前链路

`protocol/src/lib.rs` 定义 16kHz、16bit、单声道、20ms PCM 帧，每帧640字节；裸音频每个方向256kbps（不含WebSocket/TCP开销）。设备通过 ESP-IDF WebSocket 客户端接收音频，`ursa-loopback::JitterBuffer` 已有300ms音频水位、短音频开播超时、欠载补音与淡入淡出，`segment_end`/`audio_end` 按真实DMA播放进度确认。

此前缓冲 TTS 的测量中，服务端合成完成到首个成功 socket 发送的本地计时约 1–4ms。出处是 `~/.cache/ursa/voice-baseline/absolute-date-final-20261108.jsonl` 的20个样本：`first_audio_sent` 减 `first_synthesis_complete`，最小1ms、中位2.5ms、最大4ms；不是本次TTS三组对照的测量字段。这只证明服务端下发队列很短，不是设备端网络、Wi-Fi丢包或实际开声延迟的测量。现有隔离样本与原始真实对话中，ASR、模型/工具往返和收齐整句TTS占主要等待；没有证据表明改传输协议即可省掉这些计算等待。

## WebRTC 可能带来的收益

- RTP/SRTP 媒体通常走UDP，可结合时间戳、序号、抖动缓冲、丢包恢复/隐藏和拥塞反馈，让实时音频不用始终等待TCP中的缺包重传。UDP受限或TURN中继走TCP时，优势会受路径影响，不承诺所有网络更快。
- Opus可显著降低相对256kbps原始PCM的带宽；实际码率、编码延迟、音质及丢包参数需要按板子负载测量，不用固定低码率冒充同等质量。
- ICE/STUN与必要时TURN有助于公网连接和NAT穿越。服务端有固定可达地址时，设备已有的主动WebSocket连接本来就能穿过许多NAT，不能把ICE视为当前缺失的连接能力。
- WebRTC提供媒体加密；若目标只是为现有连接加密，WSS也能做到，无需为此迁移整套媒体协议。

真正迁移音频时应使用WebRTC媒体轨道；仅把可靠有序WebSocket换成可靠有序DataChannel，不会自动得到实时媒体的缓冲、时序或丢包策略。

## 成本与设备可行性

Espressif有官方`esp-webrtc-solution`与`esp_peer`，后者支持Opus、G.711和数据通道，并提供可调缓冲与资源配置。官方`openai_demo`默认使用ESP32-S3-Korvo-2，包含Opus与AEC，说明ESP32-S3有可行的官方语音实现路径。

这不等于Ursa当前板子的Slint、ESP-SR AFE、Wi-Fi、I2S与WebRTC并发已经验证。应测CPU占用、内部堆与PSRAM余量、任务栈、音频欠载、打断延迟及长时间稳定性；不能只凭历史分配失败注释断言现板一定不能运行，也不预设必须升级硬件。

服务端需要增加WebRTC终端、协商/连接状态、Opus编解码及RTP时序；公网可能需要TURN服务。现有播放确认、打断与完整片段的记忆归属仍要映射到实际音频样本进度。回声消除来自采集/播放/AEC链路；完整SDK可以集成AEC，传输协议本身不会修复错误的声学参考或回声路径。

## 建议的采用条件

先完成并测量TTS首段下发。若之后观察到弱Wi-Fi或公网下明显的TCP积压、断音、过期音频延迟，或原始PCM带宽成为限制，再做隔离WebRTC PoC；在同一网络条件下对照到设备的音频延迟、欠载/丢包、码率、CPU/内存和打断/播完确认。不能只比较服务器socket发送耗时。

## 官方依据

- [Espressif esp_peer](https://github.com/espressif/esp-webrtc-solution/blob/main/components/esp_peer/README.md)：音频编解码、RTP可靠性、抖动缓冲和资源配置。
- [Espressif OpenAI语音示例](https://github.com/espressif/esp-webrtc-solution/blob/main/solutions/openai_demo/README.md)：默认ESP32-S3-Korvo-2、Opus和AEC。
- [RFC8834](https://www.rfc-editor.org/rfc/rfc8834)：WebRTC RTP/RTCP、媒体恢复与拥塞控制。
- [RFC8835](https://www.rfc-editor.org/rfc/rfc8835)：ICE、UDP及TURN/TCP等传输路径与回退。
- [RFC7874](https://www.rfc-editor.org/rfc/rfc7874)：WebRTC音频编解码及回声处理要求。

本评估为代码和官方资料核对，没有声称已完成Ursa板上的WebRTC编译、烧录或资源测试。
