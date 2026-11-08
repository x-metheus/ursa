# 语音应答隔离在线评估

从仓库根目录执行：

```sh
python3 tools/voice-eval.py /absolute/path/to/project/.env --count 20
```

脚本只转发项目文本/语音路由、相应 provider 凭据、tokenizer 和预算设置。它不转发生产 MCP 地址、数据目录、提示词覆盖或听写纠错路由。每个样本使用新的临时目录和合成输入；天气、时钟、家居、通知均为内存中的测试工具，不会访问网关、控制真实设备或发送真实通知。文本模型与默认合成使用项目配置的真实 provider；全局关闭思考仍优先，使用该覆盖时三个思考组不能用于比较档位。

默认每组 20 个样本，按轮次轮换组别顺序。需要更多稳定性证据时增加 `--count`。`--groups` 可选逗号分隔的子集；`--tts mock` 只检查文本模型和协议，此时不得将首包时间当作真实合成/播音性能。

| 组名 | 思考 | MCP Schema | 提示词 |
| --- | --- | --- | --- |
| default | provider 默认 | 全部合成 Schema | V3 前，固定提交 `cf24f40` |
| low | low | 全部合成 Schema | 同上 |
| none | 关闭 | 全部合成 Schema | 同上 |
| selected | low | 按需加载 | 同上 |
| final | low | 按需加载 | 当前 |

`default/low/none` 比较 V1；`low/selected` 比较 V2；`selected/final` 比较 V3。所有组运行当前的请求适配器；基线保留完整工具集合及原提示词，不是重跑旧版二进制。工具 Schema 是合成负载，不能把测得的 token 绝对值当作部署网关实测值。

样本覆盖时间、带日期的天气、冲突日期/来源核对、简短结束、设备读取、模拟通知、来源无匹配以及模拟控制后的确认。语言正确性需要逐项查看 `spoken` 和 `calls`：HTTP/协议成功不表示语义正确。特别检查日期与来源、明确无结果、真实效果与声称完成的一致性、重复调用、等待话术和用户结束后的新邀约。断线、打断、授权、遗忘、热更新和代次租约由本地协议回归另行验证。

输出默认保存在 `~/.cache/ursa/voice-baseline/<UTC时间>.jsonl`，同时保留构建日志和执行日志；可以用 `--output /absolute/path/report.jsonl` 指定位置。构建使用主 workspace 的 `target/` 和 `.voice-cargo.lock`，在线阶段释放编译锁。失败样本和输出保留，测试进程以非零状态退出，不应通过过滤日志掩盖失败。

每条记录包含本地输入估算、实际 provider usage（缓存/推理分项缺失时仍未知）、模型请求/首字事件、服务端里程碑、测试客户端收到首个音频包的耗时、完整应答耗时、合成文本和测试工具真实效果。计时起点是合成听写返回；模型思考、工具等待和合成均包括在首包时间内。合成接口返回整句 PCM，`first_synthesis_complete` 不是网络首个音频分片。

测试客户端在收到片段/最终标记时立即确认，因此没有测量硬件扬声器开始发声或真实播完。首次语音可能是开场进展句；应同时核对完整回答耗时和 spoken 内容，不能用更早说一句等待语掩盖等待。报告 p50/p95 时注明各组和各类样本数量、顺序、缓存命中、失败率及分位数算法；不要将少量单次烟测作为稳定延迟结论。

对应实现：[在线夹具](../src/cloud/tests/voice_response_live.rs)、[合成工具](../src/cloud/tests/voice_response_live/fixtures.rs)、[运行脚本](../../tools/voice-eval.py)。实施目标见 [V0–V4 计划](../../tasks/voice-response-plan.md)。
