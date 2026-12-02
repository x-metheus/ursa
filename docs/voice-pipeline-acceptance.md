# 全链路分段计时与端到端验收

## 架构基线（#71 起）

| 环节 | 基线 | 实现 |
| --- | --- | --- |
| 二进制 PCM 下行 | `DownlinkAudio` 使用 8 字节小端段号和 16 kHz 单声道有符号 16 位小端 PCM。控制事件和播放确认继续使用 JSON 文本。 | [`protocol::voice::DownlinkAudio`](../protocol/src/voice.rs) |
| 跨设备关联 | 设备在 WebSocket Upgrade 请求的 `x-ursa-connection-id` 中发送本次连接的 UUID。前台 `turn` 为本连接按线序发送的 `ButtonDown` 序号，从 1 开始。空闲播报用 `turn_started` 在首块 PCM 前公布独立轮次。 | [共享语音协议](../protocol/src/voice.rs) |
| 全流式单段口播 | 每个模型轮次的可朗读增量流入同一 Spoken segment，首个增量即启动合成，换行保留在段内。工具调用和模型轮次结束标记段边界，委派回执和 Report 各自成段。 | [Agent `SpokenReply`](../server/src/agent/mod.rs) · [单段口播 ADR](../server/docs/adr/0004-full-streaming-single-spoken-segment.md) |
| 火山双向 WebSocket 热复用 | 合成会话显式结束且连接无残余帧时保留空闲连接，默认 `idle_ttl` 为 30 s。`reused` 记录本段实际取得的连接。 | [`VolcTtsClient`](../server/src/providers/speech/volcengine/tts.rs) |
| 共享 DMA | 板级 I2S 使用 `URSA_AUDIO_DMA_DESCRIPTORS=4`、`URSA_AUDIO_DMA_FRAMES=160`，16 kHz 下为 4 × 10 ms。 | [`ursa_audio.h`](../firmware/components/panel/include/bsp/ursa_audio.h) |
| ISR 唤醒播放确认 | `ursa_audio_on_sent` 更新硬件输出进度并唤醒信号量。固件播放任务看到有效段尾排空后排队发送 `PlaybackAck`。 | [`ursa_board.c`](../firmware/components/panel/ursa_board.c) · [播放任务](../firmware/src/talk.rs) |
| 单调时钟预缓冲 | 首播目标 60–80 ms，`START_WATERMARK_SAMPLES=1280` 对应 80 ms 音频。`OPEN_TIMEOUT=100 ms` 从首包起算。欠载后恢复门限 150 ms（`RESUME_WATERMARK_SAMPLES=2400`）。 | [`audio/jitter.rs`](../firmware/src/audio/jitter.rs) |
| 有界背压 | `WRITE_QUEUE_FRAMES=56` 含 `WRITE_CONTROL_HEADROOM=6`。每段 TTS 音频队列最多容纳 2,560 个样本（160 ms）和 32 个块，文本队列最多容纳 256 个增量。服务端按已写出的样本数控制发送节奏，播放提前量上限为 200 ms，每次最多有一块 PCM 正在写出。上行录音队列为 `RECORDING_QUEUE_FRAMES=256`，整段上限以 `MAX_RECORDING_BYTES` 表示，为 60 秒 PCM。 | [传输队列](../server/src/voice_server/transport.rs) · [语音会话](../server/src/voice_server/mod.rs) |
| 单段 ACK 超时 | `SegmentEnd` 完成传输写入后开始计时，预算为该段实际写出的样本数除以采样率，再加 `ACK_DRAIN_MARGIN`（2 s）。 | [`Playback::end_segment`](../server/src/voice_server/mod.rs) |

## 分段计时埋点字段

服务端在 `ursa::voice` 输出事件。`voice_connection` span 提供 UUID `connection` 和 `conversation`，其下的 `voice_turn` span 提供 `connection` 和 `turn`。表中列出事件自身字段，段号 `segment` 也在其中。火山 TTS 在独立任务记录的事件显式携带 `connection`、`turn` 和 `segment`。

| 服务端阶段 | 日志消息 | 事件字段 |
| --- | --- | --- |
| 建连 | `device connected` | `connection`, `conversation`（span） |
| 按下 | `button down` | `connection`, `turn`（span） |
| 空闲播报启动 | `idle announcement started` | `connection`, `turn`（span） |
| 听写启动 | `transcription started` | `connection`, `turn`（span） |
| 录音信号 | `recording signal sent` | `elapsed_ms` |
| 松开 | `button up` | `bytes`, `recording_ms` |
| ASR 建连 | `ASR websocket connected` | `connect_ms` |
| ASR 首包 | `first ASR audio packet sent` | `elapsed_ms`, `bytes` |
| ASR 末包 | `terminal ASR audio packet sent` | `elapsed_ms`, `bytes` |
| ASR 首个文本 | `first ASR text received` | `elapsed_ms` |
| ASR 总结 | `ASR transcription complete` | `total_ms`, `connect_ms`, `first_packet_ms`, `terminal_ms`, `first_text_ms` |
| 提交最终转写 | `transcription finished` | `outcome`, `has_text`, `elapsed_ms` |
| Agent 取得轮次 | `Agent turn started` | `queue_ms` |
| Recording Preheat 候选就绪 | `recorded context resolved` | `prewarmed`, `preheat`, `elapsed_ms` |
| 输入持久化 | `input saved to history` | `elapsed_ms`, `persistence_ms` |
| 读取 Observational Memory | `saved observations loaded` | `elapsed_ms` |
| 上下文投影 | `context projected` | `projection_ms`, `messages` |
| 后台结果匹配 | `background results checked` | `elapsed_ms`, `matched`, `ok` |
| 模型启动 | `Rig run started` | `preparation_ms`, `queue_ms` |
| 首个模型文本 | `first model text received` | `elapsed_ms`, `ttft_ms` |
| 开始合成 | `synthesis started` / `synthesis started ahead of playback` | `segment`, `since_button_up_ms`，播报 Report 时另有 `result` |
| TTS 开始取得连接（适配器模块日志） | `opening Volcengine synthesis session` | `connection`, `turn`, `segment` |
| TTS 会话取得连接 | `TTS session started` | `connection`, `turn`, `segment`, `reused`, `connect_ms` |
| TTS 首个 PCM | `first TTS audio received` | `connection`, `turn`, `segment`, `ttfa_ms` |
| 下一段预取 | `next segment synthesis reached first audio` | `segment`, `synthesis_ms`, `ready` |
| 首次下行 PCM | `first audio sent` | `segment`, `first_segment`, `pcm_samples`, `ttfa_ms`, `send_ms`, `since_button_up_ms` |
| 段尾下行 | `segment end sent` | `segment`, `stream_ms` |
| 有效播放确认 | `playback acknowledged` | `segment`, `ack_ms`, `sent_audio_frames` |
| 打断听写 | `transcription interrupted` | `interrupting_turn`, `since_button_up_ms` |
| 打断播放 | `playback interrupted` | `interrupting_turn`, `segment`（已选中未确认的段）, `unconfirmed_count`, `signal_ms` |
| 迟到或无效确认 | `playback acknowledgment ignored` | `connection`（span）, `segment` |
| 确认超时 | `playback acknowledgment timed out` | `segment`, `waited_ms` |
| 持久化回复 | `reply history saved` | `elapsed_ms`, `ok`, `turn_ms` |
| 合成或音频写入失败 | `speech synthesis failed` / `audio write failed` | `segment`, `error` |
| 录音失败 | `recording failed` | `reason`, `frame_bytes` |

配对新版设备和新版服务端时，用相同的 `connection`、`turn` 和已知的 `segment` 关联日志。重连更换 UUID 并从前台轮次 1 重新计数。本地回调和采集代数仍用于隔离旧连接及旧 PCM。在 WebSocket 就绪之前按下的按键没有线上轮次，记录为 `turn=0`。空闲播报的 `turn` 设置第 63 位，后续前台轮次继续按 `ButtonDown` 计数。请求未携带有效 UUID 的旧设备继续使用原有线上消息。

| 设备阶段 | 日志消息 | 字段 |
| --- | --- | --- |
| BOOT 稳定按下，完成同步静音 | `BOOT 按键稳定沿按下` | `connection`, `turn`, `previous_turn`, `interrupted_segment`, `input_serial`, `replay`, `mute_us`, `mute_ms` |
| BOOT 稳定松开 | `BOOT 按键稳定沿松开` | `connection`, `turn`, `input_serial`, `captured_audio` |
| 上行按下 | `上行 ButtonDown 已发送` | `connection`, `turn`, `segment`, `rx_dropped`, `tx_underruns` |
| 上行松开 | `上行 ButtonUp 已发送` | `connection`, `turn`, `segment`, `rx_dropped`, `tx_underruns` |
| 空闲播报启动 | `空闲播报开始` | `connection`, `turn` |
| 首块二进制下行 | `首个二进制 PCM 收到` | `connection`, `turn`, `segment`, `samples` |
| 首次有效 DMA 写入 | `首个有效 DMA 写入` | `connection`, `turn`, `segment`, `samples`, `output_end` |
| 功放开启 | `功放已出声` | `connection`, `turn`, `segment` |
| 上行播放确认 | `上行 PlaybackAck 已发送` | `connection`, `turn`, `segment`, `rx_dropped`, `tx_underruns` |

- 从 `button up` 起，按顺序查看 `transcription finished.elapsed_ms`、`Agent turn started.queue_ms`、`first model text received.ttft_ms`、`first TTS audio received.ttfa_ms`、`first audio sent`、`segment end sent` 和 `playback acknowledged.ack_ms`。ASR 明细从听写开始计时，部分阶段可在松开之前完成。`recorded context resolved.preheat` 表示提交时取得候选的情况，存储版本匹配后的实际复用由 `preheat_reuses` 统计。`Rig run started.queue_ms` 包括此前的准备时间，纯排队取 `Agent turn started.queue_ms`。
- `first audio sent.send_ms` 从服务端提交首块二进制 PCM 起，到传输端完成写出为止。`since_button_up_ms` 从服务端收到松开事件计起。接上设备的首包、首个 DMA 写入与功放状态可定位设备侧等待。`ack_ms` 从服务端写入 `SegmentEnd` 到收到有效 ACK。各阶段可能重叠，松键到实际出声总时长以设备时间线和外部音视频为准。
- 旧段被打断时，`playback interrupted` 归属被打断的轮次。迟到或无效 `playback acknowledgment ignored` 归属收到确认的轮次，`segment` 标识被放弃或已失效的 Spoken segment。未确认的 Delivery fact 进入下一轮模型的 preamble。
- 重按时用设备的 `turn` 查询服务端同一 `connection` 下的 `interrupting_turn`，找回被打断的服务端轮次。即使设备尚未收到空闲播报信号或首块 PCM，该关联仍有效。设备未知的 `interrupted_segment` 记为 0。用 `replay=true` 定位有下行或功放活动的按键沿。`mute_us` 从设备处理稳定按下到同步清理播放返回，`mute_ms` 为向下取整的毫秒值。视频或外部音频用于记录物理按下到实际静音。`rx_dropped` 是设备采集队列累计挤出的 PCM 帧数，可取上行快照差值。`tx_underruns` 是自本次播放清空以来的抖动缓冲欠载次数，在 ACK 处取样。打断导致该段缺少 ACK 时，标记为缺失。

## 软件自动化验收清单

初版 #71 的 16 项软件自动化门禁在集成分支 `t3/voice-llm-pipeline-optimization` 全量通过。`issue_38_device_fixture.rs` 通过 3 条真实 TCP/WebSocket 环回连接验证二进制 PCM 下行与段内分片契约。共享标识和残缺 PCM 的回归覆盖见表后的说明。

| 状态 | 命令 |
| --- | --- |
| 已通过 | `cargo fmt --all -- --check` |
| 已通过 | `cargo +stable fmt --manifest-path firmware/Cargo.toml -- --check` |
| 已通过 | `cargo check --workspace --tests --examples --locked --offline -j 2` |
| 已通过 | `cargo +stable check --locked --offline --manifest-path firmware/Cargo.toml --tests -j 2` |
| 已通过 | `cargo clippy --workspace --tests --examples --locked --offline -- -D warnings` |
| 已通过 | `cargo +stable clippy --manifest-path firmware/Cargo.toml --tests --locked --offline -- -D warnings` |
| 已通过 | `cargo test --locked --workspace --offline --no-fail-fast`（protocol 54 + server unit 111 + mcp_receipts 2 + voice_29 11 + voice_30 24 + voice_32 5 + voice_33 10 + voice_34 17 + voice_35 2 + voice_36 5 + voice_60 3 + voice_64 2 + voice_71 2，全绿） |
| 已通过 | `cargo test --locked --offline -p server --test voice_71 -- --nocapture` |
| 已通过 | `cargo test --locked --offline -p server --test voice_60 -- --nocapture` |
| 已通过 | `cargo test --locked --offline -p server --example issue_38_device_fixture -- --nocapture` |
| 已通过 | `cargo +stable test --locked --offline --manifest-path firmware/Cargo.toml --bin ursa-firmware`（80 项全绿） |
| 已通过 | `rustc +stable --edition=2021 --test firmware/src/settings/mod.rs -o target/issue-71/settings-tests`，然后执行 `target/issue-71/settings-tests`（148 项全绿） |
| 已通过 | `cc -std=c11 -Wall -Wextra -Werror -DURSA_AUDIO_OUTPUT_SELF_TEST firmware/components/panel/ursa_board.c -o target/issue-71/audio-output-test`，然后执行 `target/issue-71/audio-output-test` |
| 已通过 | `cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings` |
| 已通过 | `cargo +stable clippy --locked --offline --manifest-path firmware/Cargo.toml --tests --all-features -- -D warnings` |
| 已通过 | `(cd firmware && cargo build --locked)`（ESP32-S3 ELF 零错误零警告） |

直接编译两个独立测试前创建 `target/issue-71/`。`voice_71` 通过环回 WebSocket 连接生产 `server` 二进制，检查单段二进制 PCM、冷暖复用、播放确认、重按后的 Delivery fact、设备提交的连接 UUID、重连后的轮次，以及首块 PCM 发送前后的中断日志关联。`voice_34` 检查空闲播报的轮次信号先于 PCM 到达。固件主机测试覆盖残缺 PCM 使当前段无法确认、旧段隔离和录音信号在途时的按键轮次。`voice_60` 输出每个长短 Message History 场景的 `history-comparison` JSON 行，记录 Recording Preheat 复用、前缀一致性和准备阶段耗时。

### 长/短 Message History 准备阶段实测对比（`voice_60`）

| 场景 | 原始消息数 | 工具交互对 | Recording Preheat | 静态前缀字节 | 前缀稳定 | 输入持久化 | 上下文投影 | 模型准备 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `short` | 4 | 0 | `reused` | 3402 B | `true` | 149 µs | 41 µs | 48 µs |
| `long` | 64 | 30 | `reused` | 3402 B | `true` | 408 µs | 108 µs | 33 µs |

## 维护者实体 ESP32-S3 上板实测清单

按 [#38 实体设备验收](../firmware/docs/issue-38-push-to-talk-acceptance.md#实体设备验收待集成人员执行) 烧录和设置设备，记录提交、板型和固件版本，确认串口与 Voice Server 日志均在采集。用录像或外部音频记录物理按键和喇叭，保留便于对齐的时间标记。每格至少采集 20 次，包含完整播完和播放中重按。

| 火山 TTS 连接 | 后台负载 | Wi-Fi | 目标样本数 | 实得样本数 |
| --- | --- | --- | --- | --- |
| 冷 `reused=false` | 无 | 正常 | ≥20 | |
| 冷 `reused=false` | 无 | 扰动 | ≥20 | |
| 冷 `reused=false` | Subagent 或 Scheduled Task | 正常 | ≥20 | |
| 冷 `reused=false` | Subagent 或 Scheduled Task | 扰动 | ≥20 | |
| 暖 `reused=true` | 无 | 正常 | ≥20 | |
| 暖 `reused=true` | 无 | 扰动 | ≥20 | |
| 暖 `reused=true` | Subagent 或 Scheduled Task | 正常 | ≥20 | |
| 暖 `reused=true` | Subagent 或 Scheduled Task | 扰动 | ≥20 | |

逐次记录松键到出声总时长、最终 ASR、排队、TTFT、TTS TTFA、首块下行写入、设备首个 DMA 写入和功放出声，保留按段 ACK 及各阶段时间戳。重按样本记录物理按下到静音及日志中的 `mute_us`。另记录设备的 `rx_dropped` 差值、`tx_underruns` 和 Wi-Fi 扰动条件。

## P50/P95 采集模板

每个采集格复制一张，填写冷暖状态、后台负载和 Wi-Fi 条件。阶段耗时用对应的单调时钟段或在同一时间线上对齐的时间戳。未得到有效终点的试次保留原始记录，统计该指标时将其记为缺失。

| 维度 | 指标 | 单位 | P50 | P95 |
| --- | --- | --- | --- | --- |
| 端到端 | 物理松键到出声 `release_to_audible_ms` | ms | | |
| 听写 | 松键到最终转写 `asr_final_ms`（`transcription finished.elapsed_ms`） | ms | | |
| Agent | `queue_ms` | ms | | |
| 模型 | `ttft_ms` | ms | | |
| TTS | `ttfa_ms`（`first TTS audio received`） | ms | | |
| 下行 | `send_ms` | ms | | |
| 下行 | `stream_ms` | ms | | |
| 设备 | 首包到首个有效 DMA 写入 `first_dma_ms` | ms | | |
| 设备 | 首个有效 DMA 写入到功放开启 `dma_to_audible_ms` | ms | | |
| 打断 | 物理重按到功放静音 `press_to_silence_us` | µs | | |
| 打断 | `mute_us` | µs | | |
| 播放确认 | `ack_ms` | ms | | |
| 采集 | `rx_dropped` 差值 | 帧 | | |
| 播放 | `tx_underruns` | 次 | | |

将同一格每次采集写成一条 JSONL，保留设备与服务端共享的连接 UUID、轮次标识、段号及采集条件。日志直接提取的字段为 `mute_us`、`ack_ms`、`ttfa_ms`、`ttft_ms`、`queue_ms`、`stream_ms`、`send_ms`、`rx_dropped` 和 `tx_underruns`。以下示例用最近秩法计算指定数值字段的百分位。

```sh
jq -s --arg metric mute_us '
  map(.[$metric] | numbers) | sort
  | def percentile($p): if length == 0 then null else .[((length * $p | ceil) - 1)] end;
    {samples: length, p50: percentile(0.50), p95: percentile(0.95)}
' target/issue-71/one-cell.jsonl
```
