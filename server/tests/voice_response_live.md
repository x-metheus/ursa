# 语音应答隔离在线评估

从仓库根目录运行。参照 [.env.example](../../.env.example) 导出隔离测试所用的 provider、听写、文本和合成路由配置，并将 `URSA_MCP_URL` 留空。每个样本使用临时目录、合成输入和进程内测试工具。

```sh
voice_eval_dir="$(mktemp -d)"
URSA_VOICE_EVAL_OUTPUT="$voice_eval_dir/records.jsonl" \
    cargo test -p server --bin server cloud::tests::voice_response_live::live_voice_response_comparison \
    -- --ignored --exact --nocapture --test-threads=1
```

每组默认至少 20 个样本，可通过 `URSA_VOICE_EVAL_COUNT` 增加。测试按轮次轮换组别顺序。`URSA_VOICE_EVAL_GROUPS` 接受逗号分隔的组名。文本模型和合成默认使用配置的 provider。`URSA_VOICE_EVAL_TTS=mock` 使用模拟合成，适用于文本模型和协议检查。对比三个思考档位时，请将 `URSA_TEXT_DISABLE_THINKING` 留空。

V0–V4 对照使用缓冲合成。另一个测试比较缓冲 MP3、缓冲 PCM 和流式 PCM 的首段下发耗时。

```sh
tts_eval_dir="$(mktemp -d)"
URSA_TTS_EVAL_OUTPUT="$tts_eval_dir/records.jsonl" \
    cargo test -p server --bin server cloud::tests::tts_stream_live::live_tts_stream_comparison \
    -- --ignored --exact --nocapture --test-threads=1
```

| 组名 | 思考 | MCP Schema | 提示词 |
| --- | --- | --- | --- |
| default | provider 默认 | 全部合成 Schema | V3 前，固定提交 `cf24f40` |
| low | low | 全部合成 Schema | 同上 |
| none | 关闭 | 全部合成 Schema | 同上 |
| selected | low | 按需加载 | 同上 |
| final | low | 按需加载 | 当前 |

`default/low/none` 比较 V1；`low/selected` 比较 V2；`selected/final` 比较 V3。所有组运行当前的请求适配器；基线保留完整工具集合及原提示词，不是重跑旧版二进制。工具 Schema 是合成负载，不能把测得的 token 绝对值当作部署网关实测值。

样本覆盖时间、带日期的天气、冲突日期/来源核对、简短结束、设备读取、模拟通知、来源无匹配以及模拟控制后的确认。开发者提示词的 `{{local_time}}` 与测试时钟共用固定时间（2026-11-08 10:00 +08:00），不使用运行主机的真实日期；否则固定天气资料与“今天”的矛盾会污染语义结论。语言正确性需要逐项查看 `spoken` 和 `calls`：HTTP/协议成功不表示语义正确。特别检查日期与来源、明确无结果、真实效果与声称完成的一致性、重复调用、等待话术和用户结束后的新邀约。断线、打断、授权、遗忘、热更新和代次租约由本地协议回归另行验证。

每个测试将成功和失败的样本写入指定的 JSONL 文件。每次运行使用新路径。

每条记录包含实际提示词 BLAKE3、各次请求公开工具数量、本地输入估算、实际 provider usage（缓存/推理分项缺失为 JSON null）、模型请求/首字事件、服务端里程碑、测试客户端收到首个音频包的耗时、完整应答耗时、合成文本和测试工具真实效果。里程碑耗时为 JSON 数值；`ok` 仅指请求/协议完成，`quality.effects_ok` 校验所需效果、禁止效果与写入次数，`surface_facts_ok` 只检查基本文本要素，仍须人工核对语义，不能当作模型理解的自动证明。模型或合成错误会立即记录失败；只有收到最终标记且确认事件已返回才能成功。计时起点是合成听写返回；模型思考、工具等待和合成均包括在首包时间内。合成接口返回整句 PCM，`first_synthesis_complete` 不是网络首个音频分片。

测试客户端在收到片段/最终标记时立即确认，因此没有测量硬件扬声器开始发声或真实播完。首次语音可能是开场进展句；应同时核对完整回答耗时和 spoken 内容，不能用更早说一句等待语掩盖等待。报告 p50/p95 时注明各组和各类样本数量、顺序、缓存命中、失败率及分位数算法；不要将少量单次烟测作为稳定延迟结论。

[语音应答测试](../src/cloud/tests/voice_response_live.rs)、[合成工具](../src/cloud/tests/voice_response_live/fixtures.rs)、[流式合成测试](../src/cloud/tests/tts_stream_live.rs)
