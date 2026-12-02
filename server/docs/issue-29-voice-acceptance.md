# #29 按键语音验收

## 运行入口

在仓库根目录执行 `cargo run --locked -p server`，启动本次新增的 WebSocket 入口。沿用 `.env.example` 中的 `URSA_TEXT_*`、`URSA_TRANSCRIBE_*`、`URSA_SYNTHESIZE_*` 路由设置及相应 provider 密钥。工作目录的 `.env` 可提供默认值，进程环境优先。`URSA_MCP_URL` 和 `URSA_MCP_TOKEN` 配置 MCP Streamable HTTP，`URSA_BIND_ADDR` 配置监听地址。新入口在标准输出打印监听 URL。

无设备调试可运行 `cargo run --locked -p server -- --agent-only '请自我介绍'`。该模式只需文本路由的配置，MCP 可选。

## 维护者正式验收

在本提交的仓库根目录用 Bash 执行以下命令。测试启动真实 `voice` 进程，让模拟设备通过 WebSocket 操作。听写、OpenAI Chat Completions SSE、合成和 MCP JSON-RPC 使用本机环回地址的固定样本。测试进程给子进程提供独立的空目录和测试环境变量。

```bash
set -o pipefail
report=$(mktemp /tmp/ursa-29-acceptance.XXXXXX)
{
  git rev-parse HEAD &&
  rustc --version &&
  cargo tree --locked -p server --depth 1 &&
  cargo test --locked -p server --test voice_29 maintainer_acceptance_29 -- --ignored --exact --nocapture
} 2>&1 | tee "$report"
status=$?
printf 'acceptance_exit=%s\n' "$status" | tee -a "$report"
printf 'report=%s\n' "$report"
test "$status" -eq 0
```

请回传报告文件。通过记录应包含 `acceptance_exit=0`、`rig v0.47.1`、`rmcp v3.12.0`、一条通过的测试结果及 `{"issue":29,"result":"passed"}`。实现方根据以下证据核验报告。

1. `recording` 后出现 `{"asr":21}`。样本在按下前发送了其他 PCM 和单独的松开事件，听写端只收到按下到松开之间的采样。
2. `wire_tool_call` 是环回 MCP 服务接收的 `station_reading` JSON-RPC 调用，参数为 `{"station":"test"}`。`tool_result` 与模型实际收到的同一调用结果吻合。
3. 第一段有 `audio`、`segment_end` 和 `playback_confirmed`。第二段先有 `audio`，随即因按键出现 `interrupted`，其 ID 位于 `unconfirmed`。模拟设备在第二段结束标记发出之前按键，随后以已收到的音频 ID 构造迟到确认。该确认实际发到 WebSocket 并得到 `playback_ack_ignored`。释放测试合成服务里被拦住的尾块后，设备收到的下一份音频属于新片段。
4. `follow_up_model_messages` 是第二轮 Rig 真实发出的 HTTP 请求中的消息，包含上一轮输入、两段已生成文本、带相同调用 ID 的工具请求和响应，以及新的用户输入。第一段和第二段的播放事实分别为 `playback confirmed` 和 `playback unconfirmed`。此请求到达测试模型时，上一轮模型尾流仍在等待释放。
5. 新片段的 `segment_end` 后再次发旧确认，服务仍返回 `playback_ack_ignored`。正确的新片段确认随后得到自己的 `playback_confirmed`。

## 协议与运行边界

模拟设备使用 WebSocket JSON 文本帧发送 `button_down`、`button_up` 和携带 `segment` 的 `playback_ack`。录音使用二进制 PCM，格式为 16 kHz、单声道、16 位小端。服务端通过 `recording` 确认开始录音，使用 `audio` 的 `segment` 和 `samples` 下发 PCM。设备在该段所有采样播完后确认 `segment_end` 的 ID。再次按下时设备立即清除本地的旧音频队列，服务停止旧音频并报告 `interrupted`。服务拒绝未到结束标记、已确认或已失效的 ID。当前入口一次服务一个模拟连接。

Ursa Agent 通过 `rig-memory::DirStore` 保存会话历史。每次 Rig run 通过 `AgentRunner::history` 传入已有历史，正常结束采用 `FinalResponse.messages`。按键打断 Voice turn 时，Agent 丢弃 `AgentRunner::stream()` 返回的流，并保存此前观察到的 `StreamEvent::Text`。`AgentHook::on_model_turn_finished`、`on_dispatch` 和 `on_outcome` 用于保存已观察到的工具调用，包括整批工具尚未提交时已经返回的结果，以及结果未知的在途调用。`McpConnection` 随 Agent 生命周期保留，工具由 Rig 的 `ToolServer` 管理。Voice Server 将最近一轮的播放确认传给 Agent，历史保存独立于设备确认。

工作区锁定 Rig `0.47.1` 和 rmcp `3.12.0`，最低 Rust 版本为 `1.97.1`。 [官方迁移指南](https://github.com/0xPlaygrounds/rig/blob/v0.47.1/MIGRATING.md) · [AgentRunner](https://docs.rs/rig/0.47.1/rig/struct.AgentRunner.html) · [AgentHook](https://docs.rs/rig/0.47.1/rig/agent/trait.AgentHook.html) · [流式事件](https://docs.rs/rig/0.47.1/rig/agent/enum.MultiTurnStreamItem.html) · [Rig MCP](https://docs.rs/rig-rmcp/0.47.1/rig_rmcp/)

正式验收覆盖固定模型样本。可朗读文本增量立即进入当前口播段的合成会话。工具调用和模型轮次结束标记段边界，委派回执和 Report 各自成段。播放事实限于连接生命周期。实体固件接入与播放确认的验收步骤见 [#38 固件按键语音验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md)。

## #71 全链路基线

下行音频使用带段号的二进制 PCM。单个模型轮次的可朗读文本增量流入同一口播段，火山双向 TTS 在正常结束后热复用空闲 WebSocket。服务端从 `SegmentEnd` 计量到有效播放确认，按连接、轮次和段号串起各阶段。字段和设备采集步骤见 [全链路分段计时与端到端验收](../../docs/voice-pipeline-acceptance.md)。

`voice_71` 自动化验收通过真实 WebSocket 配对生产 `server` 二进制和模拟设备。
