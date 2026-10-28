# 04: 七态自有熊脸替换旧双眼与徽标

**What to build:** 用户在主屏幕看到一张自有黑身白眼的圆润 2D 熊脸，耳朵融入身体轮廓，七种业务态通过脸和动作表达。桌面预览与固件使用同一动画采样行为，现有连接、收音和播放事实接到新脸；七态可独立预览，真实工具驱动由 05 接入。

**Blocked by:** None (can start immediately).

**Status:** ready-for-human — 主机画面验证完成，板上性能与交互观察待 08。

- [x] 用 UrsaFace 取代 UrsaEyes，移除旧四态彩色眼、主界面状态徽标胶囊及旧动画时序。共享业务态为 Offline、Connecting、Listening、Thinking、Working、Speaking、Error 枚举，迁移现有客户端、固件、预览和活动判断中的中文状态比较，不留兼容别名或第八态。
- [x] 默认皮为自有黑身白眼、圆润熊脸，耳朵属于身体轮廓凸起。自有矢量轮廓在构建期缓存为单通道遮罩，运行时着色、缩放及选择有界形变；双眼保持程序化矢量。只实现一款默认皮，不增加多 shape、注册器或选择界面，不抄官方轮廓或搬完整播放器。
- [x] Offline 眯眼慢呼吸，Connecting 眼睛轻转，Listening 睁大并注视微漂，Thinking 向上看或微眯偏静，Working 更活跃且与 Thinking 可辨认，Speaking 轻微律动，Error 明显好认；Speaking 可先只动眼睛。
- [x] Listening、Thinking、Working 定期 blink，Listening 偶尔 glance；这些动作不改变业务态。共用时间采样输出身体、左眼与右眼参数，Slint 只绘制；同场景同时间可重复，连续切态从当前画面衔接，避免跳回旧目标姿态。
- [x] 后续批准轮廓形变、横纵压缩、球面眼投影及七态有限关键帧编排；采样无每帧堆分配，不被低频设置轮询限制，不可见／熄屏不绘制。真实聊天发现短工具状态被过渡吞掉后改用 100 ms 平滑缓动，从当前显示姿态接续且不延长真实状态；不实现 53 态、120Hz 全量弹簧或 3D。
- [x] 桌面预览可指定七态、固定采样时刻和连续过渡场景；固件共用同份动画行为并连接现有本地事实。Working 可在预览明确选择，不伪造真实工具检测，05 负责真实服务端事件；本票以类型化事实保留现有活动行为，完整生命周期常亮由 05 完成。
- [x] 公开窗口与软件渲染回归验证熊脸、无徽标、七态、blink／glance、连续切态及异常双眼斜向；设置、配网、电池、轻扫、触控与亮度契约保留。
- [ ] 实际运行桌面预览与语音板观察七态、blink／glance、触控及动画性能；已完成桌面软件渲染、真实板上计时及卡顿后的平滑缓动切换，仍需直接观察物理屏幕和交互。

Implementation evidence: `protocol::face::FaceAnimation` samples fixed-size body/eye poses; `client/src/face_ui.rs` is the shared desktop/firmware bridge, driven every 33 ms independently of settings polling and skipping hidden/asleep faces. `TalkPhase::state()` and `talk::status()` return `BusinessState`; `talk::is_active()` preserves local activity independently of the face. The first six checkboxes record code delivered, not runtime or hardware proof.

TDD evidence: integration owner observed the original bear-body regression fail before implementation. The later Error slant regression also failed against horizontal eyes: installed Slint software renderer ignores rotation/scale transforms. Capsule paths bake eye rotation into geometry; body dimensions and eye positions apply scale directly. The public UI suite now includes 14 tests, including repeated-frame comparisons between a retained framebuffer and full redraw through motion and page transitions.

Preview controls: `URSA_UI_STATE` accepts exactly `Offline`, `Connecting`, `Listening`, `Thinking`, `Working`, `Speaking`, `Error`. `URSA_UI_TIME` freezes nonnegative seconds. `URSA_UI_TRANSITIONS='1:Listening,1.09:Working,2:Speaking'` schedules chronological transitions on that same clock. Examples:

```sh
URSA_UI_STATE=Working URSA_UI_TIME=0.25 URSA_UI_SCREENSHOT=/tmp/ursa-face-Working.png cargo run -p client --features ui --bin ui
URSA_UI_STATE=Listening URSA_UI_TIME=3.6 URSA_UI_SCREENSHOT=/tmp/ursa-face-blink.png cargo run -p client --features ui --bin ui
URSA_UI_STATE=Offline URSA_UI_TRANSITIONS='1:Listening,1.09:Working,2:Speaking' cargo run -p client --features ui --bin ui
```

Runtime evidence: all seven preview states rendered successfully at controlled times. Software rendering preserves opposite Error eye slopes, bounded morphs, eye containment, scaling and existing settings/navigation. Cached contour generation and body/eye invalidation are shared by desktop and firmware. Board timing and remaining physical acceptance are recorded in 08; timer frequency does not establish actual frame rate.
