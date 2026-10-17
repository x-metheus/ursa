Status: ready-for-agent

## Problem Statement

当前装在语音板上的客户端界面（360×360 圆形屏幕）存在明显的体验与性能缺陷：
1. **主界面缺乏生命感与交互反馈**：主界面居中仅有一行静态文本（如「未接上」或状态词），没有动效与表情，无法直观反映客户端与服务端的实时语音交互状态（未接上、在听、在想、在说）。
2. **双屏连续滑动严重卡顿**：主页面与设置页面之间采用 720 像素宽画布逐像素跟手拖拽，在微雪 ESP32-S3 硬件平台（PSRAM 软件光栅化 + SPI 分条带传输）下，每移动一像素均触发整屏双缓冲重绘，导致明显的掉帧与卡顿。
3. **设置项充斥无用死项**：设置列表中硬编码了 16 个项目，但其中 13 项（如服务端地址、麦克风增益、喇叭静音、麦克风静音、屏幕开关、时钟、蓝牙、电池、陀螺仪、触摸、SD卡、片内存储等）均为无驱动、不可操作或固定显示「未接上」的静态占位行，用户不仅无法使用，还需在圆屏上长距离滚动，严重侵占了宝贵的屏幕展示空间。
4. **缺少电量直观状态与自动熄屏机制**：便携或接电使用场景下无法便捷查看电池电量与充电状态；且屏幕始终常亮，无闲置超时息屏节能机制。

## Solution

彻底重构客户端界面与设置架构：
1. **主界面（聊天页）以灵动矢量双眼表情为核心**：构建四态矢量参数化眼睛组件（未接上、在听、在想、在说），在 360×360 圆屏中央通过形态平滑形变、眨眼、高光与眼神微动传递灵动生命感，底部配合精炼的状态徽标；移除主界面所有杂乱的状态栏，对讲严格遵循物理 BOOT 键操作。
2. **轻扫（Swipe）离散转场替代逐像素拖拽**：导航重构为轻扫手势判定。当水平轻扫位移超过阈值时触发固定时间（220ms）的平滑翻页转场，避免手指拖动过程中的连续高频整屏重绘，彻底解决滑动卡顿。
3. **精简实用设置卡片**：彻底移除不可操作与硬件测试死项，将设置页收敛为 5 个核心功能卡片（Wi-Fi 配网、喇叭音量、对讲模式、时钟、屏幕亮度），尺寸自适应内嵌于圆屏安全区域内，无需纵向滚动。
4. **设置页顶置电池状态栏与系统自动熄屏**：在设置页顶部常驻微型电池状态图标（电量百分比与充电状态）；并在系统层引入 1 分钟闲置超时自动熄屏与触控/BOOT 按键即时唤醒。

## User Stories

1. As a user looking at the 客户端 on the 语音板, I want the 主界面 to show a pair of lively animated eyes, so that the voice assistant feels like an engaging, living companion.
2. As a user, I want the eyes to appear calmly closed in a sleeping posture with a subtle breathing motion when the client is "未接上", so that I immediately know the assistant is offline or waiting for a network link.
3. As a user pressing the BOOT button to speak, I want the eyes to open wide and look alert with bright highlights and a green "在听" badge, so that I have unmistakable visual confirmation that my speech is being collected.
4. As a user releasing the BOOT button, I want the eyes to morph smoothly into a thinking expression (looking upward with curious circular pupils and an amber "在想" badge), so that I know the cloud model is generating the reply.
5. As a user listening to the assistant's voice from the speaker, I want the eyes to pulse or blink expressively with a blue "在说" badge, so that the visual motion synchronizes with the speech playback.
6. As a user viewing the 主界面, I do not want any status bar clutter (such as clock or battery) on the main face, so that the screen focuses purely on the character's expression.
7. As a user holding the device, I want speech input to be controlled strictly by the physical BOOT button rather than a touch button on the main screen, so that accidental touch triggers are avoided.
8. As a user swiping horizontally on the screen, I want a quick swipe to cleanly flip between the 主界面 and the 设置 page with a smooth 220ms ease-out slide, so that page switching is snappy and never stutters.
9. As a user interacting with the 360×360 round screen, I do not want continuous pixel-by-pixel drag that re-renders the whole display buffer on ESP32-S3, so that the microcontroller does not drop frames or lag behind my finger.
10. As a user entering the 设置 page, I want to see the battery percentage and charging status at the very top of the page, so that I can monitor power without wasting a full list row.
11. As a user browsing the 设置 page, I want the page to contain only 5 functional items (Wi-Fi, 喇叭音量, 对讲模式, 时钟, 屏幕亮度), so that I am not distracted by non-functional test items.
12. As a user on the 设置 page, I want all 5 setting rows to fit completely inside the circular screen boundary without scrolling or having text clipped by the round bezel.
13. As a user tapping the "Wi-Fi" row in 设置, I want the 配网 page to slide in showing the QR code, so that I can provision the wireless network using my mobile phone.
14. As a user on the 配网 page, I want to swipe right or tap the "返回" pill button to smoothly return to the 设置 page.
15. As a user tapping the "喇叭音量" row in 设置, I want the volume percentage to step cyclically (e.g. 100% -> 0% -> 20% -> 40% -> 60% -> 80%), so that I can easily adjust speaker loudness.
16. As a user tapping the "对讲模式" row in 设置, I want to toggle the mode between "按键" and "实时", so that I can choose between physical push-to-talk and full-duplex hands-free conversation.
17. As a user tapping the "时钟" row in 设置, I want to toggle time display format preferences (e.g. "24小时制" vs "12小时制"), so that the clock presentation matches my habits.
18. As a user tapping the "屏幕亮度" row in 设置, I want the backlight brightness to step through levels (e.g. 100% -> 80% -> 60% -> 40% -> 20%), so that I can adapt the display to daytime or nighttime lighting.
19. As a user leaving the device idle on my desk, I want the screen to automatically turn off its backlight after 1 minute of inactivity, so that power is conserved and screen wear is minimized.
20. As a user whose device is asleep, I want touching anywhere on the screen or pressing the BOOT button to instantly restore the backlight to my configured brightness, so that the device is immediately ready for interaction.
21. As a user looking at the bottom of the screen, I want subtle pagination pill dots to indicate whether I am on the 主界面 or the 设置 page, so that I always know my navigation position.
22. As a developer verifying the 客户端界面, I want keyboard arrow keys to switch pages identically to touch swipes, so that automated snapshot tests can exercise navigation without a touch digitizer.

## Implementation Decisions

- **界面视觉表现与矢量动态表情**:
  - The 主界面 (Chat page) is redesigned around procedural vector geometry rather than pre-rendered image sequences or GIF decoders, ensuring minimal Flash usage (< 5 KB) and high-framerate partial updates on microcontroller hardware.
  - The vector eyes component (`UrsaEyes`) binds to `talk-status` and interpolates width, height, border radius, vertical offset, and background color over 200ms using Slint property animations.
  - Four discrete state shapes:
    - `未接上`: calm horizontal sleep slits (width 46px, height 6px, radius 3px, muted slate color).
    - `在听`: alert capsules (width 44px, height 64px, radius 22px, vivid cyan/slate) with top-right reflection highlight.
    - `在想`: focused inquisitive circles (width 38px, height 40px, radius 19px, shifted upward by 8px) with centered top highlights.
    - `在说`: lively dynamic capsules (width 46px, height 54px, radius 23px) rhythmically synchronized with playback presence.
  - Below the eyes, a centered pill capsule displays a small colored status dot (grey for offline, green for listening, amber for thinking, blue for speaking) and the exact status text.

- **轻扫转场手势导航 (Swipe Gesture Navigation)**:
  - Replaces the previous pixel-by-pixel drag handler where `drag-x` was continuously modified on every move event.
  - Touch input tracks the initial touch-down coordinate and evaluates gesture velocity and displacement on touch-up.
  - If horizontal displacement exceeds 36px and significantly exceeds vertical displacement (`abs(dx) > abs(dy) * 1.2`):
    - Left swipe on page 0 flips to page 1.
    - Right swipe on page 1 flips to page 0.
    - Right swipe on the Wi-Fi modal exits back to page 1.
  - Page container animates its horizontal offset with a single 220ms ease-out transition. Between swipes, the coordinate is static, entirely avoiding the continuous 360×360 PSRAM framebuffer rasterization bottlenecks.

- **设置页结构与死项裁剪**:
  - Drops 13 non-functional/hardware-diagnostic placeholders (服务端地址, 麦克风增益, 喇叭静音, 麦克风静音, 屏幕开关, 蓝牙, 陀螺仪, 触摸, SD卡, 片内存储等).
  - The top section renders a compact `BatteryIndicator` (battery outline with proportional fill level and percentage text / charging label) alongside the "设置" title.
  - The settings list contains exactly 5 functional rows arranged in a vertical layout with 42px row height and 6px spacing:
    1. `Wi-Fi`: displays network name or "未接上", chevron indicator, opens Wi-Fi QR modal on tap.
    2. `喇叭音量`: displays current output volume percentage, cycles through volume steps on tap.
    3. `对讲模式`: displays "按键" or "实时", toggles intercom mode on tap.
    4. `时钟`: displays clock format (e.g. "24小时制" / "12小时制"), toggles format preference on tap.
    5. `屏幕亮度`: displays backlight brightness percentage, cycles through brightness steps on tap.
  - Geometry safety: The 5 rows span vertical coordinates from y = 62px to y = 296px. At y = 296px, the circle's chord width is ~270px, comfortably enclosing the 240px card width without circular clipping.

- **熄屏与背光节能状态机**:
  - Exposes `screen-wake` callback and brightness/sleep properties on `AppWindow`.
  - Inactivity timer (1 minute) counts idle time without touch events or audio streaming.
  - When idle time exceeds 60s, backlight brightness is set to 0% (or display enters low power).
  - Any touch down event or physical BOOT button press immediately resets the idle timer and restores backlight to the active brightness percentage.

## Testing Decisions

- **Good Test Criteria**:
  - Tests verify user-observable behavior and component contracts: page navigation state transitions, status label and eye state bindings, callback invocations on tap events, and visual snapshot geometry.
  - Tests do not assert incidental styling details, private internal variables, or intermediate frame pixel hashes.
- **Highest Seam: The 客户端界面 Component Seam**:
  - Unit and integration tests instantiate `AppWindow` via Slint's software renderer harness:
    1. **Page Navigation**: Assert that simulated swipe left switches `page` from 0 to 1; swipe right switches `page` from 1 to 0; swipe right on open Wi-Fi page closes Wi-Fi.
    2. **Callback Dispatch**: Assert that tapping row bounds in the settings list fires the corresponding callbacks (`volume_tapped`, `intercom_mode_tapped`, `clock_format_tapped`, `brightness_tapped`, `wifi_opened`).
    3. **Status Expression Synchronization**: Assert that calling `set_talk_status` with "在听", "在想", "在说", "未接上" updates property bindings and matches the expected layout state.
    4. **Snapshot Regression Smoke Check**: Render reference snapshots via `take_snapshot()` at 360×360 resolution to verify visual centering, font rendering, and zero edge clipping.
- **Prior Art**:
  - Existing `client/src/bin/ui.rs` preview binary and snapshot generation using Slint's software renderer.
  - Existing protocol unit tests in `protocol/src/lib.rs` for `intercom_mode` and `TalkPhase`.

## Out of Scope

- Audio signal processing or echo cancellation modifications (covered by ADR-0013 and ADR-0015).
- Cloud-side transcription, LLM model selection, or voice synthesis updates.
- MicroSD card file system drivers or audio logging to SD card.
- Bluetooth peripheral stack or BLE provisioning (network provisioning remains QR code-based per ADR-0012).
- IMU gesture recognition (shake-to-interrupt or lift-to-wake is deferred to future hardware iterations).

## Further Notes

- Adheres strictly to the canonical domain vocabulary defined in `GLOSSARY.md` (客户端, 界面, 设置, 配网, 对讲模式, 听写, 应答, 合成).
- Aligns with `docs/adr/0010-client-flashed-to-185b-slint-ui.md` (360×360 Slint UI on Waveshare 1.85B) and `docs/adr/0017-client-ui-redesign-expressions-and-settings.md`.
