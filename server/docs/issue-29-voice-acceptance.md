# #29 按键语音验收

## 运行入口

在仓库根目录执行 `cargo run --locked -p server` 启动 Voice Server。使用 `.env.example` 中的 `URSA_TEXT_*`、`URSA_TRANSCRIBE_*`、`URSA_SYNTHESIZE_*` 和相应的供应商设置。进程环境优先于工作目录的 `.env`。`URSA_MCP_URL` 和 `URSA_MCP_TOKEN` 配置 MCP Streamable HTTP，`URSA_BIND_ADDR` 配置监听地址。

无设备调试可运行 `cargo run --locked -p server -- --agent-only '请自我介绍'`。该模式只需文本路由设置，MCP 可选。

## 运行服务端语音验收

以下命令运行 #29 的集成回归。测试启动生产服务端，模拟设备通过 WebSocket 发送控制帧和音频，ASR、OpenAI Chat Completions SSE、合成和 MCP 使用本地固定样本。测试进程为子进程提供隔离数据目录。

```bash
set -o pipefail
report=$(mktemp /tmp/ursa-29-acceptance.XXXXXX)
{
  git rev-parse HEAD &&
  rustc --version &&
  cargo tree --locked -p server --depth 1 &&
  cargo test --locked -p server --test integration voice_29:: -- --nocapture
} 2>&1 | tee "$report"
status=$?
printf 'acceptance_exit=%s\n' "$status" | tee -a "$report"
printf 'report=%s\n' "$report"
test "$status" -eq 0
```

保留退出码、测试通过结果和依赖版本。#29 基线记录了按键约束的 ASR 音频窗口、本地 MCP 的 `station_reading` 调用与结果、分段合成、有效和迟到的播放确认，以及后续模型使用的历史。

## 发言权控制切换后的核验项

1. 模拟设备成功提供握手 UUID。ASR 只收到当前 `AcquireFloor` 与 `CommitFloor` 之间的有效纪元 PCM。空转写和取消收到 `TurnEnded`。
2. 环回 MCP 服务执行 `station_reading` 后，后续模型请求中的工具调用和结果保持配对，即使用户抢占时相应播报仍在播放。
3. 第一段播完并确认后保存全文。第二段收到 `SegmentEnd` 前后均可用 Barge-in 抢占，携带的游标决定持久化的文本前缀。零样本省略该段文字；迟到确认不能改变结算结果。
4. 下一轮模型输入包含上一轮用户输入、确认全文或截断前缀、已执行的工具记录和本轮输入。硬件时序与上下行日志关联由全链路验收覆盖。 [播报结算 ADR](adr/0004-full-streaming-single-spoken-segment.md) · [设备验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md) · [全链路验收](../../docs/voice-pipeline-acceptance.md)
