# 全链路分段计时与端到端验收

## 发言权控制切换的目标

本节用于新协议落地后的验收。既有 #71 软件结果见下文基线记录。

| 环节 | 通过条件 |
| --- | --- |
| 建连和抢占 | WebSocket Upgrade 携带有效连接 UUID。新设备连接成功后立即接管，旧连接的音频、确认及任务结果不能影响新连接。 |
| 发言权与 PCM | User turn 使用奇数纪元，Proactive turn 使用偶数纪元，两端独立递增。上下行 PCM 都以 8 字节小端纪元开头，下行随后携带 8 字节段号，PCM 格式为 16 kHz、单声道、有符号 16 位小端。有效用户申请优先于在途或活跃的主动话轮。设备本地获取奇数纪元后即屏蔽偶数轮，直到当前用户终态到达，短按回 `Idle` 时也适用。 |
| Push-to-talk 与流式 ASR | 持键期间发送当前纪元音频并启动 ASR。取消或空转写产生 `TurnEnded`；上限或识别失败产生 `TurnFailed`；固件收到当前纪元失败时停止采集。 |
| 流式 TTS 与单段前瞻预取 | 首个可朗读增量启动合成。当前段等待确认时可以预取下一段，只有有效确认后才发下一段。音频与文本通过供应商无关的接口对齐。 |
| 播报截断与记忆 | 硬件播完才确认。Barge-in 在 `AcquireFloor` 汇报可证实的已播样本下界。下一模型请求等待先前应写的结算；等待预算耗尽时结束该轮。迟到或重复确认不能造成重复写回。 |
| 主动话轮 | 同会话的后台结果在空闲时可认领。零游标或播放进度未知时退避重试。已有播放证据但写回失败时，只保留待写回结算，重连后仍不可重新认领。空转写与失败终态释放发言权。 |
| 有界传输和确认超时 | 控制帧有保留容量，写入背压期间继续消费抢占，旧纪元待写 PCM 被清除。`SegmentEnd` 写出后开始确认计时，预算为该段已写样本时长加 2 s 排空裕度。 |
| 设备呈现 | `Idle`、`Listening`、`Thinking`、`Working`、`Speaking` 对应实际状态；按键边沿及终态立即更新。 |

[共享协议 ADR](../protocol/docs/adr/0002-parity-turn-epoch-and-floor-control.md) · [播报同步提交](../server/docs/adr/0004-full-streaming-single-spoken-segment.md) · [有界写入与超时](../server/docs/adr/0005-bounded-transport-writes-and-ack-timeout.md) · [主动话轮待播策略](../server/docs/adr/0006-scope-proactive-turns-to-conversation.md)

## 分段计时与日志关联

目标日志使用 `connection`、`epoch` 和 `segment` 串联设备与服务端事件，`conversation` 标识持久会话。新连接使用新的 UUID，并从各自发起方的首个纪元重新编号。设备尚未建连时观测到的物理按键只有本地时间标记。相同的 `epoch` 或 `segment` 跨连接须结合 `connection` 比较。

| 阶段 | 采集内容 |
| --- | --- |
| 设备按键和采集 | BOOT 边沿时间、`AcquireFloor`、`CommitFloor` 或 `CancelFloor` 的发送时间，帧数及 `rx_dropped` 差值。 |
| 流式 ASR | 启动、建连、首包发送、首个识别文本、终止包和最终转写，记录成功、空转写或失败。 |
| 上下文和模型 | 前一段结算、预热复用、历史写入、请求投影、Agent `queue_ms`、模型 `ttft_ms`。 |
| TTS | 段号、连接冷暖复用、连接耗时、首块 PCM `ttfa_ms`、下一段预取就绪时间。 |
| 传输到扬声器 | 首块 PCM 写入 `send_ms`、设备接收、首次有效 DMA 写入、功放开启、下行 `stream_ms`。 |
| 播放确认 | `SegmentEnd` 的写出时间、匹配 ACK 的接收时间、`ack_ms`、样本数。单独记录早到、迟到、无效或超时的确认。 |
| Barge-in | 旧纪元与段号、新纪元、`played_samples`、静音 `mute_us`、截断与租约结算结果。 |

从接收 `CommitFloor` 开始统计松键到最终转写、模型启动、首个文本、首块 TTS PCM 和首块 WebSocket 写入。流式 ASR、预热和段结算可以在松键前完成，阶段耗时可能重叠。`ack_ms` 单独从写出 `SegmentEnd` 计到收到有效 `PlaybackAck`。用设备侧时间线和外部音视频测量物理松键到出声以及物理按键到静音。

Barge-in 的 `mute_us` 从设备处理稳定按下到完成同步静音计时，`played_samples` 是锁存时硬件可证实已播的有效样本数下界。连续输出时不得高估，按当前 160 样本 DMA 描述符回归目标为最多低估 320 样本（20 ms）。队列丢帧用采集窗口内的 `rx_dropped` 差值统计。`tx_underruns` 在段确认或被打断时取样。无有效终点的试次保留原始记录并将该指标记为缺失。

## 软件自动化验收清单

实现和评审完成后，从仓库根目录运行 `bash scripts/validate.sh`，或在 GitHub Actions 手动触发 `Final software validation`。两者调用同一入口，按提交保留日志和各项退出码。配齐 ESP 工具链的主机可用 `bash scripts/validate.sh --esp` 加跑交叉编译。 [最终验证入口](../scripts/validate.sh)

#71 的 16 项软件门禁曾在 `t3/voice-llm-pipeline-optimization` 通过，包括工作区和固件格式检查、编译、严格 Clippy、测试、独立 C DMA 测试及 ESP32-S3 构建。历史语音集成覆盖二进制 PCM、分片、TTS 冷暖复用、录音断线重连及跨端日志关联。固件主机测试 80 项通过，设备设置独立测试 148 项通过。以下为当前命令入口，新协议落地后重跑。

| 检查 | 命令 |
| --- | --- |
| 工作区格式、编译与 lint | `cargo fmt --all -- --check`；`cargo check --workspace --all-targets --locked`；`cargo clippy --locked --workspace --all-targets --all-features -- -D warnings` |
| 工作区测试 | `cargo test --locked --workspace --no-fail-fast` |
| WebSocket 端到端回归 | `cargo test --locked -p server --test integration voice_71:: -- --nocapture` |
| 上下文准备和有界写端 | `cargo test --locked -p server --test integration voice_60:: -- --nocapture`；`cargo test --locked -p server --test integration voice_64:: -- --nocapture` |
| 固件格式、lint 与主机测试 | 见 [#38 本地复现命令](../firmware/docs/issue-38-push-to-talk-acceptance.md#本地复现命令) |
| 固件板级构建和 DMA 回归 | 见 [#38 本地复现命令](../firmware/docs/issue-38-push-to-talk-acceptance.md#本地复现命令) |

新增或改写场景应包括新旧连接交叠、用户与主动话轮并发申请、无供应商时间戳的 TTS、部分与零样本打断、空 ASR、录音失败、ACK 超时、迟到确认、主动结果重接管以及设备阶段映射。回归覆盖零 PCM 短按后在途主动播报仍被屏蔽、ACK 后历史写回失败时新连接不重播、首音前后合成失败的退避语义、ACK 超时与迟到确认，以及升级前保存的提醒继续执行。通过协调器事件接口和生产 WebSocket 入口观察状态、协议与历史。

### #71 长短 Message History 准备阶段实测（`voice_60`）

| 场景 | 原始消息数 | 工具交互对 | 预热复用 | 静态前缀字节 | 前缀稳定 | 输入持久化 | 上下文投影 | 模型准备 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `short` | 4 | 0 | `reused` | 3402 B | `true` | 149 µs | 41 µs | 48 µs |
| `long` | 64 | 30 | `reused` | 3402 B | `true` | 408 µs | 108 µs | 33 µs |

### #71 板级与传输基线

I2S 使用 4 个 DMA 描述符，每个 160 帧，在 16 kHz 下对应 4 × 10 ms。播放抖动缓冲首播水位为 1,280 样本（80 ms），首包起算等待上限 100 ms，欠载恢复水位为 2,400 样本（150 ms）。TTS 队列基线为每段 2,560 样本、最多 32 个音频块和 256 条文本增量；服务端发送提前量上限 200 ms。写队列 56 帧含 6 帧控制余量，录音上行队列 256 帧，整段 PCM 上限 60 秒。火山 TTS 默认空闲连接期限为 30 s，按本段的 `reused` 区分冷暖。 [I2S 配置](../firmware/components/panel/include/bsp/ursa_audio.h) · [播放抖动缓冲](../firmware/src/audio/jitter.rs) · [传输队列](../server/src/voice_server/transport.rs) · [TTS 适配器](../server/src/providers/speech/volcengine/tts.rs)

## 维护者实体 ESP32-S3 上板实测清单

在验收票中记录板卡与采集设备、现场操作负责人、证据位置和合并所需的指标。按 #38 的步骤烧录并设置设备，记录提交、板型和固件版本。使用板级验收工具采集串口与 Voice Server 日志，用录像或外部音频记录物理按键和扬声器。先对齐一次按键抢占和首音样本，确认同一时间线能定位按键边沿与出声，再采集完整矩阵。每格至少采集 20 次，包含完整播放和按键抢占。 [板级验收工具](../scripts/voice-board-acceptance/README.md) [实体设备验收](../firmware/docs/issue-38-push-to-talk-acceptance.md#实体设备验收待集成人员执行)

| TTS 连接复用 | 后台负载 | Wi-Fi | 目标样本数 | 实得样本数 |
| --- | --- | --- | --- | --- |
| 冷 `reused=false` | 无 | 正常 | ≥20 | |
| 冷 `reused=false` | 无 | 扰动 | ≥20 | |
| 冷 `reused=false` | Subagent 或 Scheduled Task | 正常 | ≥20 | |
| 冷 `reused=false` | Subagent 或 Scheduled Task | 扰动 | ≥20 | |
| 暖 `reused=true` | 无 | 正常 | ≥20 | |
| 暖 `reused=true` | 无 | 扰动 | ≥20 | |
| 暖 `reused=true` | Subagent 或 Scheduled Task | 正常 | ≥20 | |
| 暖 `reused=true` | Subagent 或 Scheduled Task | 扰动 | ≥20 | |

## P50/P95 采集模板

每个采集格填写冷暖状态、后台负载和 Wi-Fi 条件。阶段耗时使用单调时钟或经对齐的同一时间线。

| 维度 | 指标 | 单位 | P50 | P95 |
| --- | --- | --- | --- | --- |
| 端到端 | 物理松键到出声 `release_to_audible_ms` | ms | | |
| ASR | 松键到最终转写 `asr_final_ms` | ms | | |
| Agent | `queue_ms` | ms | | |
| 模型 | `ttft_ms` | ms | | |
| TTS | `ttfa_ms` | ms | | |
| 下行 | `send_ms`、`stream_ms` | ms | | |
| 设备 | 首包到首个有效 DMA 写入 `first_dma_ms` | ms | | |
| 设备 | 首个有效 DMA 写入到功放开启 `dma_to_audible_ms` | ms | | |
| Barge-in | 物理按键到功放静音 `press_to_silence_us` | µs | | |
| Barge-in | `mute_us` | µs | | |
| 播放确认 | `ack_ms` | ms | | |
| 采集 | `rx_dropped` 差值 | 帧 | | |
| 播放 | `tx_underruns` | 次 | | |

将同一格的每次采集写成一行 JSONL，保留连接 UUID、话轮纪元、段号和采集条件。以下命令按最近秩法计算数值字段的百分位。

```sh
jq -s --arg metric mute_us '
  map(.[$metric] | numbers) | sort
  | def percentile($p): if length == 0 then null else .[((length * $p | ceil) - 1)] end;
    {samples: length, p50: percentile(0.50), p95: percentile(0.95)}
' target/issue-71/one-cell.jsonl
```
