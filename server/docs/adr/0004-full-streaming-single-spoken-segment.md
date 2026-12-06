---
status: accepted
---

# 增量流式合成、单段前瞻预取与播报同步提交

Voice Server 收到首个可朗读文本增量即打开流式 TTS，同一模型轮次的可朗读文本在一个 Spoken segment 内与 PCM 并行流动。工具调用和模型轮次结束确定段边界，委派回执和 Report 各自成段。设备一次接收一个播报段。上一段等待 Playback acknowledgment 时，可以预取下一段的首块 PCM。

设备模式下，Message History 以设备的播放进度为依据。当前段收到有效 Playback acknowledgment 时写入全文。Barge-in 时，以 `AcquireFloor` 携带的 Playout cursor 确定已播放范围，完整排空可结算全文，部分已播的前缀以 `…` 收尾。Playout cursor 是硬件能证实已排空的有效样本数下界。游标为零或缺少播放证据时，省略该未确认段的助手文本。已确认的段及已执行的工具调用和结果继续保留，仍在途的外部调用沿用既有的未知结果语义。文本模式直接按现有规则提交文本及工具记录。 [发言权控制](../../../protocol/docs/adr/0002-parity-turn-epoch-and-floor-control.md) · [回放位置与上下文同步的业界实例](https://developers.openai.com/api/reference/resources/realtime)

## 供应商无关的对齐

流式合成接口以 PCM 为基本输出，可附带归一化的文本与样本边界。适配器处理供应商事件，播放结算使用统一的段内样本位置。优先用词级边界，再用已完成的句级边界；在未覆盖且有可用时间范围的区间内，按可发音单位的权重做比例估算，向下取到完整字词边界。汉字和英文词计权重，标点和空白不占发音权重。仅输出 PCM 的适配器也可使用已知音频时长做估算。仍在生成且缺少可靠时间范围时，只保留已有边界支持的前缀，避免把当前已产生的样本量当成整句时长。部分播放的文字范围是估算，硬件游标记录的是已播放样本数。

## 后果

- 抢占时并发启动旧段结算、新录音、流式 ASR 和上下文预热。下一次模型请求等待同一 Conversation 中先前应写的播放结算，再复验预热快照。正常路径将这些工作重叠在用户持键期间。写入失败按原结算标识退避重试。当前轮的等待预算耗尽时发送 `TurnFailed`，该轮止于模型调用之前。
- 工具交换按执行事实和顺序保存。Observational Memory、Working Memory 和 Recall 使用已提交的 Message History，模型 preamble 中删除临时的播放免责声明。
- 后台结果使用同一套播放结算。 [Conversation 级待播策略](0006-scope-proactive-turns-to-conversation.md)
