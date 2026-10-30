---
status: accepted
---

# 客户端界面：七态程序化熊脸、轻扫转场与精简设置

2026-10-28 冻结主屏幕表情方案：用程序化「身体轮廓 + 双眼」取代原四态彩色矢量眼，移除主界面状态徽标胶囊，状态只靠脸和动作片段（clip）表达。业务态与视觉表现分离，Working 独立于 Thinking；以一款自有默认皮控制首版范围，避免引入完整角色播放器及其渲染成本。

本次修订取代本 ADR 原有的表情部分；设置页、轻扫翻页、超时自动熄屏与唤醒决策继续有效。设置页移除非功能性硬件死项，顶置电池电量与状态，仅保留 Wi-Fi、喇叭音量、对讲模式、时钟与屏幕亮度五项；页面导航采用轻扫（Swipe）离散翻页转场替代像素级连续拖拽。

## 业务态与默认表情

业务态使用枚举 `Offline | Connecting | Listening | Thinking | Working | Speaking | Error`；协议、客户端逻辑与界面按枚举分支，不比较中文显示字符串。业务态表示正在发生什么，表情和 clip 决定如何呈现；blink、glance 不增加业务态。

| 业务态 | 默认表情 |
| --- | --- |
| `Offline` | 眯眼睡着，慢呼吸。 |
| `Connecting` | 眼睛轻转，有等待感。 |
| `Listening` | 睁大，注视微漂。 |
| `Thinking` | 眼向上或微眯，偏静。 |
| `Working` | 更活跃的「在忙」，必须能与 Thinking 区分。 |
| `Speaking` | 说话律动，眼或嘴形轻动；默认皮可先通过眼睛表达。 |
| `Error` | 明显不对劲、好认。 |

Connecting、Listening、Thinking、Working、Speaking 共用全局时钟上的槽式眨眼排期；Offline、Error 不排期。各态片段、视线漂移和子表情只改变视觉，不改变业务态。

Working 与 Thinking 分离，对齐 Grok Bot 的 thinking/working 区分：服务端检测到 tool call 时下发 Working，板子只负责显示，不从停顿、提示词或应答文本猜测工具是否运行。实际播放期间优先显示 Speaking；播放结束而工具仍在执行时恢复 Working。工具结束后回到 Thinking 或进入 Speaking，具体状态边由协议／服务端定义。

一次用户输入内支持分段应答：agent 根据请求先说明具体行动，执行中有有用的新结果时报告进展，最后给出结论；短任务可以直接回答，不强制三段，也不在没有新结果时编造进度。「我查一下」只是例子，不是固定垫词。提示词负责自然表达，服务端代码负责保留片段边界、及时刷新合成缓冲、按序播放及取消；工具执行不等待前一片段播完。需修订默认提示词中一律拿到工具结果后才说的限制；最终听写独立保存、应答片段确认及中断保留规则见 [ADR-0003](0003-memory-survives-process-exit.md) 与 [ADR-0019](0019-voice-turn-cancellation-and-playback-ack.md)。

按键即唤醒并保持亮屏，覆盖收音、Thinking、Working、分段播放与重试等待；本次处理结束后恢复闲置熄屏计时。静候下一次按键时可以显示 Listening，表情态不单独决定是否保持亮屏。

Error 最多显示 3 秒；提前开始重试时立即显示对应的 Connecting、Thinking 或 Working。连接沿用自动重连；明确可安全重复的临时失败最多自动重试 2 次，不从头重跑整次工具链，不重播已经播出的内容。已产生外部效果或执行结果不明的写操作不自动重复。重试期间保持亮屏；耗尽后结束本次处理，在线回 Listening、离线回 Offline，恢复闲置计时并允许下一次按键正常发起对话。Error 消失不表示操作成功；重试耗尽时简短说明失败，语音通道不可用时保留错误记录。

## 视觉与动画驱动

- 视觉引擎程序化生成身体轮廓与双眼，皮肤可换；第一版只锁一款自有默认皮，不做多 shape 或皮肤选择功能。
- 默认皮为黑身、白眼的圆润熊脸；耳朵属于同一轮廓。2026-10-28 按用户后续决定加入有界控制点形变、横纵压缩及球面眼投影，取代首版排除球面眼的范围约束；最终仍用 2D 绘制，不引入 3D 引擎。
- `FaceAnimation::new(state, seed)` 持有时钟、片段洗牌袋与当前姿态；调用 `set_state`、`blink`、`advance(dt)` 后用 `frame()` 取帧。相同 seed 与操作序列逐位复现，推进限制在 0–0.1 s，运行期不从零遍历历史。
- 每态三段自有关键帧片段，Error 另有每次进入先播一次的 E_0；七个洗牌袋跨状态保留，整个生命周期只在首次加载随机相位。轨道直接 smoothstep 插值；切态或换片段从当前 head/body/lids 建桥，通常 0.35 s，进入 Error 为 0.12 s，桥结束才推进新片段。桥使用 64 项 cubic-bezier(0.4,0,0.2,1) 查表；形状在眨眼闭合峰值换目标，只有形状与漂移增益使用 120 Hz 临界阻尼弹簧。
- 保留原球面锚点、切平面椭圆与眼睛边界框；roll 旋转眼睛位置和胶囊方向，眨眼沿屏幕竖直方向压扁投影。远侧眼按球面 z 值改变填充 alpha；Slint 的改动限于 FaceEye.opacity 的定义、填充与初始值，不增加身体旋转或 transform。
- 动画采样使用固定大小数据，无每帧堆分配。默认皮的自有矢量轮廓在构建期生成 33 张单通道遮罩，形变量按 1/16 就近选择；运行期着色及缩放，眼睛保留程序化矢量。身体与双眼使用独立界面属性，避免只动眼睛时使身体失效。固件依据 Slint 损坏区域传输像素，DMA 完成后再复用内部条带；性能以真实板上计时为准，不把定时器周期当实际帧率。
- 轮廓缓存以约 1.4 MB 额外只读资源换取免除运行期轮廓光栅化；单通道白色遮罩由界面着黑色，避免四通道资源膨胀。缓存不会消除全身移动／缩放时的像素混合成本，不据 Listening 的局部更新成绩推断 Working／Speaking 的帧率。
- 不做 53 个业务态、多皮肤选择或通用动画编辑器；只参考 anatomy 播放器的架构，不搬播放器代码、`grok-recipes.json` 或官方轮廓数据。

## 参考来源

- [agent-robot-avatar](https://github.com/CX-ArtLab/agent-robot-avatar)：参考程序化表情、自动眨眼与细微空闲动作的表现方式，不引入其 Web Component 或完整动作目录。
- [bloub](https://github.com/jeremy-prt/bloub)：参考身体与双眼分离、球面投影、分层动作及 [sample(t) 时间采样架构](https://github.com/jeremy-prt/bloub/blob/main/docs/architecture.md)。Ursa 保留自有熊轮廓和业务生命周期。该项目说明 MIT 许可覆盖代码，不覆盖其模仿的设计。
- [grokbot-animation-anatomy 的 grok-player.js](https://github.com/ArvinYin1/grokbot-animation-anatomy/blob/main/js/vendor/grok-player.js)：参考洗牌袋、首次相位、过渡桥和通过眨眼切换子表情的结构；Ursa 的片段、PRNG、投影与业务态保持自有实现。

## Considered Options

- **逐像素跟手连续拖拽**：在 ESP32-S3 SPI 传输与 PSRAM 软件光栅化下，每滑动 1 像素都会造成 360×360 双缓冲整屏重绘，导致严重卡顿。改为轻扫阈值检测触发平滑转场动画。
- **保留完整硬件 16 项列表**：大量项目无驱动也无法在圆屏交互（如纯字符服务端地址、陀螺仪、SD卡等），仅充当占位；精简为真实可用的核心控制项，并在设置页顶置电池状态。
- **字幕文本流**：1.85 寸圆屏空间狭窄且当前协议无下行听写/应答文本，优先将屏幕面积用于高帧率矢量灵动生命体动画。

## Consequences

- `protocol::face::FaceAnimation` 共用固定大小采样参数；`client/src/face_ui.rs` 将同份采样接到桌面与固件。`client/ui/app.slint` 使用 `UrsaFace` 绘制黑身白眼和一体耳朵，主界面徽标与旧四态逻辑已移除。
- 协议使用 `BusinessState` 与独立 `active` 生命周期事实，迁移连接、预览、活动和熄屏判断；预览支持指定状态、采样时间与连续切态。
- 服务端在实际 tool call／tool result 事件切换 Working／Thinking；客户端依据本地输出优先显示 Speaking，合成重试恢复仍在运行的工具状态。片段与最终确认遵守 [ADR-0019](0019-voice-turn-cancellation-and-playback-ack.md)。
- 客户端与固件以真实流逝时间驱动，通常 16 ms 定时请求帧。固件按 33 ms 节拍防抖 Listening/Speaking：进入至少 300 ms 且连续离开至少 250 ms 才输出最新 raw，Error/Offline 立即输出；进入 100 ms 后离开的主机用例在 350 ms 首次满足条件，板上取首个满足条件的节拍。
- 固件记录 sample、render、flush、gap，120 槽环形缓冲每 2 s 批量输出；帧数包含被覆盖样本，日志报告覆盖数。连续三窗 p95 总耗时 >15000 us 或 fps <55 时，本次开机永久改为 33 ms 与 0.30 s easeOutCubic 桥；`face-30fps` 直接采用降级模式。桌面软件后端没有展示完成通知，桌面快照验证画面，真实耗时与帧率留给 SiShen 板上验收。
- `URSA_UI_SCREENSHOT=路径 URSA_UI_STATE=状态 URSA_UI_TIME=秒数` 从零按 1/60 s 回放到目标帧；再设 `URSA_UI_CAPTURE_SECONDS=12` 时将路径作为目录，保存 720 张逐帧 PNG。`URSA_UI_TRANSITIONS=1.0:Thinking,2.2:Working` 重放短停留；`URSA_UI_DEBOUNCE=1` 以固件 33 ms 节拍过滤切态，供短抖动场景核对。
- 触控交互优化为轻扫翻页，提升 360×360 圆屏在 MCU 上的流畅度。
- 固件与客户端界面统一接入新的精简设置项与熄屏超时控制。
