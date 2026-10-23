Status: ready-for-agent

## Problem Statement

人要在这台电脑上跟一个语音程序说话：说完能听见应答，应答播放时开口能把它打断，同一条连接里接着说它还记得前面的内容。这个程序就是以后要装到 ESP32 上的客户端，现在先在本机跑通。服务端负责听写、文本模型和合成，不能做成事后拆掉的脚本。

## Solution

同时启动服务端和客户端。客户端启动后连上一条会话并一直保持，用本机麦克风采集、用本机扬声器播放。人停说之后听见应答。播放期间再开口，未播完的声音立刻停止。新的一句要等再次停说才得到下一次应答。断开再连是一次新会话，记忆仍在，直到服务端进程退出。线上只有 16 kHz PCM 和一种清空播放缓冲的文本消息，以便以后把同一套会话行为装到 ESP32 上。

## User Stories

1. As a person, I want the client to connect to the server as soon as it starts, so that I can speak without a separate connect step.
2. As a person, I want that connection to stay up for the whole time the client is running, so that each sentence does not pay for a new handshake.
3. As a person, I want the client to take audio from this computer's microphone and play audio on this computer's speakers, so that I can use the demo before an ESP32 is attached.
4. As a person, I want to wear headphones for the demo, so that the speakers do not re-enter the microphone.
5. As a person, I want my utterance to become a 听写 only after 停说, so that I do not need a button or a fixed timer.
6. As a person, I want silence that is not speech to produce no 应答, so that the room's quiet is not treated as a question.
7. As a person, I want to hear 合成 audio after 停说, so that the server has answered me out loud.
8. As a person, I want playback to begin at sentence boundaries in the 应答, so that I do not wait for the entire 应答 before any sound.
9. As a person, I want those sentence boundaries to be `。！？.!?`, so that the split is not tied to one language.
10. As a person, I want to speak whichever language the configured text model handles, so that the demo does not force Mandarin.
11. As a person, I want a second utterance on the same 会话 to be answered with the earlier 听写 and 应答 in mind, so that I can continue one conversation.
12. As a person, I want no tools to run, so that this version only talks.
13. As a person, I want 打断 as soon as I start speaking during playback, so that I do not have to finish the new sentence before the old 应答 stops.
14. As a person, I want 打断 not to wait for 停说, so that opening my mouth is enough to cut the playback.
15. As a person, I want unplayed 合成 audio to be discarded on 打断, so that the speaker does not keep talking over me.
16. As a person, I want the 应答 that was interrupted not to keep playing and not to count as a finished 应答 in the 记忆, so that the next reply follows what I actually said next.
17. As a person, I want the words I speak after 打断 to become a 听写 only after the next 停说, so that a half-said phrase is not answered.
18. As a person, I want that new 听写 to produce a new 应答, so that the interruption leads into another turn instead of dead air.
19. As a person, I want closing the client or losing the connection to end the 会话, so that the socket is gone while the 记忆 stays.
20. As a person, I want a new connection to the same server to still have the earlier 听写 and 应答, so that reconnecting continues the conversation until the server process exits.
21. As a client, I want to send 16 kHz, 16-bit, mono PCM in 20 ms frames, so that an ESP32 can later send the same bytes.
22. As a client, I want 合成 audio to arrive as that same PCM, so that I can play it without knowing the cloud sample rate.
23. As a client, I want a text frame `{"type":"clear"}` to mean drop the playback buffer, so that 打断 has one visible effect on the wire.
24. As a client, I want to keep sending microphone audio during playback, so that the server can hear 打断.
25. As a developer, I want the client's capture, playback, and socket behind a platform interface, so that an ESP32 backend can replace them later without rewriting the 会话 loop.
26. As a developer, I want the server to depend on Flowcat rather than a copied-in tree, so that the voice pipeline stays the one described in the accepted ADR.
27. As an operator, I want the 听写 connector, the text model, and the 合成 connector to read their addresses and keys from configuration, so that those hosts can be filled in later.
28. As an operator, I want a missing or refused cloud credential to fail the server visibly, so that a silent half-wired demo is not mistaken for a working 会话.

## Implementation Decisions

The original implementation decisions below are historical. ADR-0019 supersedes the connector and cancellation choices, adds `audio_end` / `played` response identifiers, and requires client playback confirmation before memory is committed. It also replaces the original process-local memory assumptions together with ADR-0003 and ADR-0004. A connection can restart without creating a new 会话. Board echo cancellation and button mode are defined by ADR-0013 and ADR-0016.

- Three crates. `protocol` is the wire contract shared by the client and the server. `client` is the device program. `server` is the embedder of Flowcat.
- A binary WebSocket frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM (640 bytes). A text frame `{"type":"clear"}` tells the client to drop audio not yet played. No other control frame is required for this version.
- The client connects at process start to the server's WebSocket and keeps that socket until the process exits or the socket drops. Reconnect is a new 会话.
- The client's 会话 loop is platform-agnostic. The host platform implements microphone capture, speaker playback, and the socket. Playback honors `clear` by discarding queued PCM. This version ships only the host platform.
- The server embeds Flowcat's cascaded pipeline (听写, text model, 合成), including Flowcat's VAD and turn detection. 停说 is that turn boundary. The server does not vendor the Flowcat repository.
- 听写 and 合成 use Flowcat's OpenAI-compatible connectors. The text model is reached only by a Rig streaming completion that implements Flowcat's `LlmService`. `run_llm` passes the new 听写 to that agent. The agent's 记忆 holds prior 听写 and 应答 for every connection until the server process exits. Rig's transcription and audio-generation calls are not used.
- `AgentBrain` is present only as the empty implementation the cascaded pipeline requires. It does not change prompts, register tools, or decide turns.
- Streamed 应答 text is split on `。！？.!?` before 合成, using Flowcat's sentence aggregator, so the first sentence can be synthesized before the 应答 ends. A trailing fragment without punctuation is still synthesized when the completion ends.
- If 合成 audio is not 16 kHz PCM, the server converts it to the wire format before sending.
- During playback the uplink stays open. Speech onset is 打断: Flowcat's `Interruption` cancels the in-flight Rig stream and the in-flight 合成, and the server sends `clear`. Audio gathered after onset is not transcribed until the next 停说.
- A 应答 cancelled by 打断 is not stored in the 记忆. The next model input is the new 听写.
- Configuration supplies the base URL, API key, and model name for 听写, the text model, and 合成. The demo does not hard-code a vendor hostname.
- No acoustic echo cancellation.

## Testing Decisions

- One seam: a WebSocket 会话. A test acts as the client, sends timed PCM, and observes downlink PCM and `clear`. That is the only behavior under test.
- Cloud 听写, completion, and 合成 are test doubles inside the server. Tests do not call the network and do not assert Flowcat frame types or Rig types.
- A good test checks what a client can see: whether playback bytes arrive, whether they match the double's 合成 audio after any required resample, whether `clear` arrives when speech starts during playback, whether a second turn on the same socket sees prior 听写 and 应答, and whether a new socket to the same server still does.
- Cover at least: silence produces no playback; 停说 produces playback; a second turn on the same 会话 is answered with memory of the first; 打断 yields `clear` and stops further audio of the cancelled 应答; the following 停说 yields a new 应答; a new connection to the same server still has that 记忆; downlink frames are 20 ms 16 kHz PCM; `clear` is the text frame above.
- The repository has no prior tests of this behavior. These session tests are the first ones.
- The host microphone and speaker are not part of the automated seam. A person wearing headphones checks that path by ear.

## Out of Scope

- Flashing or compiling the client for ESP32, I2S, or Wi-Fi.
- Acoustic echo cancellation.
- Tools, and any conversation policy inside `AgentBrain`.
- A realtime speech-to-speech model.
- Rig transcription and Rig audio generation.
- Opus, a new socket per utterance, and push-to-talk.
- Copying the Flowcat repository into this workspace.
- Choosing the concrete cloud hosts and keys. Configuration must accept them; provisioning them is separate.

## Further Notes

- Vocabulary is the repo glossary: 客户端, 服务端, 会话, 听写, 应答, 合成, 停说, 打断. Do not rename 服务端 to 网关, or the client to a simulator.
- The current pipeline and playback completion contract is ADR-0019, “语音流程以停说、打断和客户端播完为准”; ADR-0001 records the superseded initial plan.
- Flowcat's README treats the Gemini Live telephony path as the one combination already run live against real services. The OpenAI-compatible 听写 and 合成 connectors are part of the catalogue but still need a real credentialed run when an operator fills in configuration. Automated tests use doubles, not that live run.
