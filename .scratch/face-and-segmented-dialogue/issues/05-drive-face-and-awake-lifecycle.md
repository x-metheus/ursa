# 05: 工具与实际播放驱动表情，对话期间保持亮屏

**What to build:** 用户能看到真实的 Thinking、Working 与 Speaking 交替，按键开始对话后直到处理和播放结束一直亮屏。工具和语音重叠时优先显示实际说话，后台工作不干扰当前脸；结束后仍正常闲置熄屏。

**Blocked by:** 03: 一次输入内边执行边说；04: 七态自有熊脸替换旧双眼与徽标。

**Status:** ready-for-human — 状态与活动接线完成，板上背光与真实播放待 08。

- [x] 真实工具开始／结束事件驱动 Working，使用工具标识集合保留多工具活动，不由客户端猜测。
- [x] 本地播放优先 Speaking，结束后恢复服务端执行事实，后台任务不驱动前台脸；板级活动与确认分开追踪。
- [x] 状态保持连接／轮次归属，本地打断过滤旧状态，远端 clear 后允许同轮重复状态重新放行 PCM。
- [x] BOOT 本地采集与服务端 active 独立于脸，覆盖模型、工具、合成和重试；按键即时唤醒继续使用既有亮度设置。
- [x] 结束后恢复闲置计时；短按使用有序 discard interrupt + finish 结束空采集，不遗留永久 active。
- [x] 真实连接、共享状态回归及本地延迟 MCP 观察 Working，合成临时失败后仍恢复 Working；软件 UI 保留设置与触控契约。
- [ ] 物理板观察 Speaking／Working 交替、BOOT 即时亮度、跨一分钟处理保持亮屏和结束后熄屏；串口设备已发现，主机结果不代替此项。

证据：recovery 5 项及 button_finish 的实际短按控制序列回归通过；延迟工具 smoke 观察 Thinking → Error → Thinking → Working → Thinking → Listening。服务端消费者不是实际扬声器，板级 DMA 活动和物理背光需单独验收。
