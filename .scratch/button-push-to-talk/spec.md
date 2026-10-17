Status: ready-for-agent

## Problem Statement

当前客户端与服务端的语音交互完全依赖全双工连续拾音与基于音量门限的服务端 VAD。在微雪 ESP32-S3 语音板一体机上，由于喇叭与麦克风共用腔体，播放应答时的残余回声以及环境噪声容易越过服务端的起音门限，导致严重的误打断；同时发声结束依赖 300ms 的静音检测，不仅带来明显的停说延迟，还常因背景杂音导致静音判定失败，整个语音链路不稳定。

## Solution

在语音板上引入基于物理 BOOT 键（GPIO 0）的「按键对讲」模式，并将其设为系统默认的对讲模式，同时在界面设置中保留「实时」全双工模式。
用户按下 BOOT 键瞬间，客户端立即清空本地喇叭缓冲并静音，同时向服务端发送打断信令，服务端立即停止生成中的应答与合成；按住按键期间，客户端以 20ms PCM 帧流式上行音频；用户松开按键时，停止音频上行并发送显式结束信令，服务端立即截断音频送入听写模型并生成应答，彻底消除对音量 VAD 与 300ms 静音等待的依赖。

## User Stories

1. As a user holding the 语音板, I want to talk by pressing and holding the physical BOOT button, so that ambient noise and residual echo do not trigger accidental speech recognition.
2. As a user, I want the client to begin streaming 20ms PCM audio frames to the server the moment I press down the BOOT button, so that audio transcription begins immediately without latency.
3. As a user, I want the client to stop sending microphone audio and immediately send a finish signal when I release the BOOT button, so that the server knows my utterance has completed without waiting for silence.
4. As a user listening to an 应答 from the speaker, I want pressing down the BOOT button to instantly silence the speaker and discard remaining audio, so that I do not have to speak over the previous reply.
5. As a user, I want pressing down the BOOT button during playback to immediately notify the server to cancel in-flight text generation and synthesis, so that wasted cloud resources and network bandwidth are eliminated.
6. As a user, I want an interrupted 应答 to be excluded from the 会话's 记忆, so that the next response follows my new question rather than the half-finished one.
7. As a user who accidentally taps the BOOT button very briefly (< 200ms) while idle, I want the system to ignore the tap rather than sending an empty utterance to the cloud model, so that I am not interrupted by an empty response.
8. As a user who taps the BOOT button briefly during playback, I want the tap to serve as an instant stop button that cuts the playback immediately without requiring me to say anything.
9. As a user, I want the 界面 on the screen to show "在听" while I am holding the BOOT button, so that I have clear visual feedback that recording is active.
10. As a user, I want the 界面 to show "在想" as soon as I release the BOOT button, so that I know the server is processing my speech.
11. As a user, I want to open the 设置 page and find a "对讲模式" item showing the current mode, so that I can see whether button or real-time interaction is active.
12. As a user, I want the default mode in 设置 to be "按键", so that the voice assistant starts in the most reliable mode out of the box.
13. As a user, I want to tap "对讲模式" in 设置 to toggle between "按键" and "实时", so that I can still use full-duplex hands-free voice when in a quiet environment.
14. As a user in "实时" mode, I want microphone audio to stream continuously and rely on server-side VAD, so that previous hands-free continuous conversation behavior is preserved.
15. As a client, I want to send a text message `{"type":"interrupt"}` over the WebSocket connection when the button is pressed down, so that the server has an unambiguous cancellation signal.
16. As a client, I want to send a text message `{"type":"finish"}` over the WebSocket connection when the button is released, so that the server has an unambiguous turn-completion signal.
17. As a server, I want to accept uplink text messages `{"type":"interrupt"}` and `{"type":"finish"}` alongside binary PCM frames, so that client-driven signaling is handled cleanly on the existing socket.
18. As a server, I want receiving `{"type":"finish"}` to immediately bypass the VAD silence timer and forward all buffered PCM frames into the 听写 processor, so that transcription starts with zero end-of-speech delay.
19. As a server, I want receiving `{"type":"interrupt"}` to cancel the in-flight completion and TTS synthesis pipeline, so that no trailing audio is sent down to the client.
20. As a developer, I want button debouncing and state transitions encapsulated behind the platform layer, so that mechanical switch bounce does not generate multiple false press events.

## Implementation Decisions

- **对讲模式 Wire Contract (`protocol`)**:
  - Binary frames remain 20 ms blocks of 16 kHz, 16-bit, little-endian, mono PCM (640 bytes).
  - Downlink text frame remains `{"type":"clear"}`.
  - Uplink gains two explicit control text messages:
    - `{"type":"interrupt"}`: client signals immediate cancellation of any in-flight playback, completion, or synthesis.
    - `{"type":"finish"}`: client signals end of utterance (停说), committing the speech segment immediately without waiting for VAD silence.

- **服务端会话管道 (`server`)**:
  - The WebSocket server accepts both binary PCM frames and JSON control text messages (`interrupt` and `finish`).
  - Upon receiving `{"type":"interrupt"}`:
    - Sets the suppress flag and triggers pipeline interruption.
    - Cancels any running text model completion and flushes synthesis queues.
    - Discards in-flight turns from memory so they are never committed.
  - Upon receiving `{"type":"finish"}`:
    - Bypasses/short-circuits `MockVad`'s silence window (`STOP_SILENCE`).
    - Flushes the gated audio buffer directly to the 听写 processor.
    - If fewer than 10 frames (~200ms) of audio were received and no speech power is present, the buffer is dropped without invoking 听写 or LLM.

- **语音板物理按键与消抖 (`firmware`)**:
  - Connect GPIO 0 (BOOT button) using the hardware board package's button driver (`iot_button`).
  - Implement debouncing and detect three discrete events: Press Down, Holding, and Release Up.
  - State machine:
    - **Press Down**: If speaker is currently playing (or server is thinking), immediately clear the local playback queue, mute speaker, and send `{"type":"interrupt"}` to the server. Start gating microphone audio into the uplink queue. Update display status to "在听".
    - **Holding**: Continue pushing cleaned microphone PCM frames to the WebSocket uplink queue.
    - **Release Up**: Stop pushing PCM frames. If duration was < 200ms and no audio was produced during idle, drop silently; otherwise, send `{"type":"finish"}` to the server. Update display status to "在想".

- **设置与界面模式切换 (`client/ui` & `firmware`)**:
  - Replace the placeholder "BOOT 键" row in the settings list with "对讲模式".
  - Detail text displays "按键" or "实时", defaulting to "按键".
  - Tapping this row toggles between the two modes.
  - In "按键" mode, microphone uplink is gated by the BOOT button. In "实时" mode, microphone uplink runs continuously as before.

## Testing Decisions

- **Highest Seam: The WebSocket 会话 (Session) Wire Seam**:
  - Test against `server::bind` using in-process session doubles for 听写, completion, and 合成 (identical to existing test harness in `server/tests/`).
  - Tests simulate a client connection over real WebSocket:
    1. Send binary audio followed immediately by `{"type":"finish"}`: assert downlink synthesis PCM is received promptly without 300ms silence padding, and the turn commits to memory.
    2. During downlink audio playback, send `{"type":"interrupt"}`: assert completion cancels immediately, no further audio is sent, and the turn is not stored in memory.
    3. Send `{"type":"finish"}` after negligible audio (< 200ms of near-zero PCM): assert no completion is triggered and no downlink audio is returned.
- **Protocol Contract Seam**:
  - Unit tests in `protocol` verifying serialization and deserialization of the new `interrupt` and `finish` control messages.
- **Client Uplink Gating Seam**:
  - Unit tests verifying that the client session loop gates PCM transmission and dispatches `interrupt` / `finish` control frames on button state transitions.

## Out of Scope

- A software push-to-talk button on desktop PC preview (per user instruction, PC dual-code path descriptions are removed; physical BOOT button on the 语音板 is the primary target).
- Local storage of audio recordings in PSRAM or flash.
- Multiple configurable VAD threshold settings in the UI.
- Cloud-side changes to external ASR/LLM/TTS vendor APIs.

## Further Notes

- Strictly respect domain glossary terms from `GLOSSARY.md`: 客户端, 语音板, 界面, 设置, 服务端, 听写, 应答, 合成, 停说, 打断, 对讲模式. Avoid banned synonyms.
- Conforms to ADR-0016 ("默认对讲模式改为 BOOT 键按键发送与即时打断").
