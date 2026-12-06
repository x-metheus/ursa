---
status: accepted
---

# 用奇偶分区的话轮纪元协调发言权

设备和 Voice Server 可以同时发起话轮。每条 WebSocket 连接上，设备为 User turn 分配递增奇数（`1, 3, 5, …`），服务端为 Proactive turn 分配递增偶数（`2, 4, 6, …`）。两端独立分配，省去申请编号的往返；纪元取值为 `1..=2^53−1`，可在 JSON 中精确表示。HTTP/2 也用奇偶区分发起方，QUIC 则用流 ID 的最低位区分发起方。 [RFC 9113 §5.1.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1.1) · [RFC 9000 §2.1](https://www.rfc-editor.org/rfc/rfc9000.html#section-2.1) · [RFC 8259 §6](https://www.rfc-editor.org/rfc/rfc8259.html#section-6)

新鲜有效的 `AcquireFloor` 优先于在途或活跃的 Proactive turn，也会结束被抢占的旧 User turn。新鲜性按发起方核查。发言权由抢占规则和当前状态决定，即使用户纪元的数值小于活跃的主动纪元也同样生效。每次重连开始新的编号范围。

## 协议后果

- 设备发送 `AcquireFloor { epoch, interrupted }`、`CommitFloor { epoch }`、`CancelFloor { epoch }` 和 `PlaybackAck { epoch, segment }`。可选的 `interrupted` 同帧携带 `segment` 和 `played_samples`，将被打断段的硬件播放游标与新话轮的取得绑定为一次状态转换。段号在连接内唯一，服务端只接受属于当前待结算段的游标。
- 服务端发送 `TurnStarted { epoch, origin }`、`TurnState { epoch, phase }`、`SegmentEnd { epoch, segment }`、`TurnEnded { epoch }` 和 `TurnFailed { epoch }`。`origin` 区分 `User` 与 `Proactive`，`TurnState` 可通报工具执行阶段 `Working`。在仍可写的连接上，每个已接受的话轮产生一次终态。取消、空转写、正常完成或被抢占以 `TurnEnded` 收口，录音、识别或播放失败以 `TurnFailed` 收口。固件只对当前纪元应用终态，收到当前纪元的失败后立即停止采集。
- 重复或过期的事件与 PCM 不能改变当前话轮。播放确认必须匹配已经完成段尾写入的当前段。设备在本地申请发言权后即可采集。 [双向 PCM 格式](0001-binary-pcm-downlink.md)
- 从设备在本地按键取得新奇数纪元起，直到收到该纪元的终态，设备丢弃偶数纪元的启动和 PCM，上行 `AcquireFloor` 仍在排队时也适用。短按发送 `CancelFloor` 后可立即显示 `Idle`，协议仍等待终态。丢弃的偶数纪元不可恢复，旧奇数纪元的终态不能解除当前约束。服务端按线序先发送当前用户纪元终态，再启动随后获得发言权的主动轮。
- WebSocket Upgrade 必须提供有效的 `x-ursa-connection-id` UUID。关联日志和连接生命周期使用同一个连接标识。有效新连接立即接管设备会话，旧连接的剩余事件失效。Conversation 跨连接存续，负责后台结果归属。 [连接接管](../../../server/docs/adr/0005-bounded-transport-writes-and-ack-timeout.md) · [主动话轮](../../../server/docs/adr/0006-scope-proactive-turns-to-conversation.md)
