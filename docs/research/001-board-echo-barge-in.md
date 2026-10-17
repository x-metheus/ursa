# 001 — 这块板的回声和打断，官方怎么做

范围：乐鑫（esp-sr、ESP-ADF、esp-brookesia、ESP Private Agents）和微雪自己的仓库、文档，对 ESP32-S3-Touch-LCD-1.85B（ES7210 麦克风 ADC、ES8311 DAC、NS4150B 功放、回采进 AFE）怎么说消回声、怎么判打断。每句事实后面是出处。查不到的标成 unknown，不补。不写 Ursa 的改法。

板子身份：微雪产品页写「双麦克风 + echo cancellation circuitry」「ES7210 Echo Cancellation Chip」，外设表给 ES7210 @ 0x80、ES8311 @ 0x30、功放使能 GPIO9、I2S MCLK GPIO2 / BCLK GPIO48 / LRCK GPIO38 / DIN GPIO39 / DOUT GPIO47。<https://docs.waveshare.com/ESP32-S3-Touch-LCD-1.85B>。原理图 Rev 1.1 在 <https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/hardware/ESP32-S3-Touch-LCD-1.85B%20Rev1.1.pdf>，这次拉下来读不出网络标号，`AEC` 这一网是否就是回采，从这份 PDF **unknown**。

## 1. 微雪自己的例子

仓库 <https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B>。ESP-IDF 例子在 `Examples/ESP-IDF-V5.5.3/`，文档要求 IDF V5.5.3 及以上。<https://docs.waveshare.com/ESP32-S3-Touch-LCD-1.85B/ESP-IDF>。例子锁的是 `espressif/esp-sr` **2.4.0**。<https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/Examples/ESP-IDF-V5.5.3/04_esp_wakeword_det/dependencies.lock>。

### 1.1 `04_esp_wakeword_det`

`main/wake_word_det/wake_word_drv.c`，分支 `main`，2026-10-15 拉的。<https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/Examples/ESP-IDF-V5.5.3/04_esp_wakeword_det/main/wake_word_det/wake_word_drv.c>

| 项 | 例子里的值 | 位置 |
| --- | --- | --- |
| `input_format` | `"RMNM"` | `bsp_get_input_format()` 返回字面量 |
| 读入通道 | 4（`ADC_I2S_CHANNEL`） | 同文件 |
| `AFE_TYPE_*` | `AFE_TYPE_SR` | `afe_config_init(..., AFE_TYPE_SR, AFE_MODE_LOW_COST)` |
| `AFE_MODE_*` | `AFE_MODE_LOW_COST` | 同一调用 |
| `aec_mode` | 例子没赋 | 文件里没有 `aec_mode` |
| 滤波器长度 | 例子没赋 | 没有 `aec_filter_length` |
| NLP | 例子没赋 | 没有 `aec_nlp_level` |
| VAD | 例子没赋 | 没有 `vad_init` / `vad_mode` |
| WakeNet | 开 | `esp_srmodel_init("model")`；fetch 只看 `WAKENET_DETECTED` 和 `WAKENET_CHANNEL_VERIFIED` |
| 麦模拟增益 | **30.0 dB** | `esp_codec_dev_set_in_gain(record_dev, 30.0)` |
| 参考延迟 | 没有 | 文件里没有延迟 |
| 削顶处理 | 没有 | 文件里没有余量或削顶逻辑 |
| 采样格式 | 32 bit、2 通道、16 kHz | `esp_codec_dev_open` |

`bsp_get_feed_data(true, ...)` 把 4 路交织原样喂给 `feed`，所以 `"RMNM"` 是第 0 路参考、第 1 路麦、第 2 路不用、第 3 路麦。同文件里非 raw 的重排分支把参考写进第三槽，也对得上第 0 路是参考。

`sdkconfig.defaults`：`CONFIG_SPIRAM_MALLOC_ALWAYSINTERNAL=0`、`CONFIG_ESP32S3_DATA_CACHE_64KB=y`、`CONFIG_ESP32S3_DATA_CACHE_LINE_64B=y`、`CONFIG_ESP_DEFAULT_CPU_FREQ_MHZ_240=y`。<https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/Examples/ESP-IDF-V5.5.3/04_esp_wakeword_det/sdkconfig.defaults>。微雪文档同一节也印了麦增益 30.0 和 `AFE_TYPE_SR, AFE_MODE_LOW_COST`。<https://docs.waveshare.com/ESP32-S3-Touch-LCD-1.85B/ESP-IDF>

### 1.2 `05_esp-brookesia`

`main/main.cpp` 只初始化屏幕、触摸、SD 和 Brookesia 电话界面，**没有音频初始化，没有 `afe_config_init`，没有 `aec_init`**。<https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/Examples/ESP-IDF-V5.5.3/05_esp-brookesia/main/main.cpp>。`sdkconfig.defaults` 里 `CONFIG_ESP_BROOKESIA_SYSTEMS_ENABLE_SPEAKER=n`。<https://github.com/waveshareteam/ESP32-S3-Touch-LCD-1.85B/blob/main/Examples/ESP-IDF-V5.5.3/05_esp-brookesia/sdkconfig.defaults>。文档把 05 只当成电话式界面，没有音频一节。<https://docs.waveshare.com/ESP32-S3-Touch-LCD-1.85B/ESP-IDF>

所以这两个例子里，只有 04 走了 AEC，而且是 `AFE_TYPE_SR` 加一路参考隐式带上的。05 没有语音路径。

### 1.3 小智（微雪分发，这块板有专门目录）

微雪的 AI 教程把这块板列为支持，指向小智，固件镜像在微雪自己的仓库。<https://docs.waveshare.com/ESP32-S3-Touch-LCD-1.85B/XiaoZhi_AI>、<https://github.com/waveshareteam/ESP32-AIChats/tree/master/xiaozhi-esp32>。上游小智里这块板的目录：<https://github.com/78/xiaozhi-esp32/tree/main/main/boards/waveshare/esp32-s3-touch-lcd-1.85b>。

- `config.json` 编译开关 **`CONFIG_USE_DEVICE_AEC=y`**。<https://github.com/78/xiaozhi-esp32/blob/main/main/boards/waveshare/esp32-s3-touch-lcd-1.85b/config.json>
- `config.h`：`AUDIO_INPUT_REFERENCE true`，采样率 24000。<https://github.com/78/xiaozhi-esp32/blob/main/main/boards/waveshare/esp32-s3-touch-lcd-1.85b/config.h>
- AFE 在 `AfeAudioEngine::Initialize` 里建。<https://github.com/78/xiaozhi-esp32/blob/main/main/audio/engines/afe_audio_engine.cc>

| 项 | 值 |
| --- | --- |
| `input_format` | 按编解码器拼：非参考输入各一个 `M`，参考各一个 `R`。这块板 1 路参考，就是 `"MR"` |
| 类型 / 模式 | `afe_config_init(..., AFE_TYPE_FD, AFE_MODE_LOW_COST)` |
| `aec_init` | `codec_->input_reference()` |
| `aec_mode` | `AEC_MODE_FD_LOW_COST` |
| `aec_nlp_level` | `AEC_NLP_LEVEL_VERYAGGR` |
| `ns_init` | `false`（工程不带 NSNet 模型） |
| `vad_init` | `kUseAfeForVoiceProcessing` |
| `vad_mode` | `VAD_MODE_0` |
| `vad_min_noise_ms` | `100` |
| WakeNet | 有模型就开 |
| 滤波器长度 | 没赋 |
| `afe_linear_gain` | 没赋 |
| 参考延迟 / 削顶 | 这个文件里没有 |

音频引擎说明：「目前用 `FD_LOW_COST` AEC 加 `AEC_NLP_LEVEL_VERYAGGR`。WebRTC/NSNet 降噪故意关掉，因为不带 NSNet 模型。」另外：「AFE 目标上，唤醒检测期间 AEC 保持开着，这样播放时仍有参考信号可以唤醒。」<https://github.com/78/xiaozhi-esp32/blob/main/main/audio/README.md>

## 2. 乐鑫 AFE / AEC 文档

### 2.1 SR 和 FD

英文 <https://docs.espressif.com/projects/esp-sr/en/latest/esp32s3/acoustic_echo_cancellation/README.html>，中文 <https://docs.espressif.com/projects/esp-sr/zh_CN/latest/esp32s3/acoustic_echo_cancellation/README.html>，RST <https://github.com/espressif/esp-sr/blob/master/docs/en/acoustic_echo_cancellation/README.rst>。

- SR：「low-cost mode with **linear filtering only**」（`AEC_MODE_SR_LOW_COST`、`AEC_MODE_SR_HIGH_PERF`）。
- FD：「low-cost full-duplex mode, **includes linear filtering + nonlinear processing**，适合全双工对话」（`AEC_MODE_FD_LOW_COST`、`AEC_MODE_FD_HIGH_PERF`）。
- 同一页建议选 `AEC_MODE_FD_LOW_COST`，说是性能和资源的平衡点。
- 枚举在 `esp_aec.h`：SR_LOW_COST=0、SR_HIGH_PERF=1、VOIP_LOW_COST=3、VOIP_HIGH_PERF=4、FD_LOW_COST=5、FD_HIGH_PERF=6。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_aec.h>。`AFE_TYPE_FD = 3` 的注释是「Full duplex scenarios, including nonlinear noise suppression」。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_config.h>
- 中文页写 VOIP 后续不再支持，建议用 FD 替代。

### 2.2 滤波器长度

- 文档例子 `aec_create(16000, 4, 1, AEC_MODE_SR_LOW_COST)`，注释「Filter length, recommended value is 4, larger values consume more resources」。同上 AEC 页。
- `esp_aec.h`：「`filter_length` Number of filter, recommend to set 4.」
- `esp_afe_aec.h`：ESP32-S3 和 P4 推荐 4，C5 推荐 2。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_aec.h>
- **单位没写**。文档和头文件都只说 “Number of filter”，对应多少毫秒尾音 **unknown**。不要当成帧或毫秒。
- AFE 字段注释只有 “The filter length of aec”。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_config.h>

### 2.3 NLP

同上 AEC 页，加 `esp_aec_nlp.h`。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_aec_nlp.h>

- 「Nonlinear processing (NLP) is used to further suppress residual echo … **Currently, it is only effective for FD mode.**」
- `AEC_NLP_LEVEL_NORMAL`（0）：中等抑制，对语音伤害较小。
- `AEC_NLP_LEVEL_AGGR`（1）：默认，更强，可能影响近端语音。
- `AEC_NLP_LEVEL_VERYAGGR`（2）：最强，对近端语音影响更大。
- AFE 字段默认是 `AEC_NLP_LEVEL_AGGR`。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_config.h>
- 中文页：`aec_nlp_process()` 只对 `AEC_MODE_FD_LOW_COST` 或 `AEC_MODE_FD_HIGH_PERF` 有效。

### 2.4 `fetch` 出来的 VAD 在 AEC 之后

基准页的管线顺序（S3）：`MR, FD, LOW_COST` = AEC(FD_LOW_COST) → VAD(vadnet1_medium) → WakeNet；`MMNR` 则在 AEC 和 VAD 之间插 SE(BSS)。<https://github.com/espressif/esp-sr/blob/master/docs/en/benchmark/README.rst>。所以 `vad_state` 是 **AEC 之后** 算的。

`afe_fetch_result_t` 有 `vad_state`（`VAD_SILENCE` / `VAD_SPEECH`）、`data_volume`（“VAD input mean square energy in dBFS, calculated before AGC”）、`vad_cache`、`wakeup_state`、`raw_data`。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_sr_iface.h>

VAD 旋钮（`esp_afe_config.h`）：`vad_init`、`vad_mode`（0..4）、`vad_min_speech_ms`（默认 128 ms，必须 > 32）、`vad_min_noise_ms`（默认 1000 ms，必须 > 64）、`vad_delay_ms`（默认 128 ms）、`vad_mute_playback`（“If true, the playback will be muted for vad detection. default: false”）、`vad_enable_channel_trigger`、`vad_energy_threshold`（默认 `AFE_VAD_ENERGY_THRESHOLD_DEFAULT = -60.0f` dBFS；“Speech is only reported when the energy of the last `vad_min_speech_ms` reaches this threshold and the vad model triggers as well”）。

VADNet：`vad_init` 默认 true；缓存是因为「直接用 VAD 第一帧触发会把第一个字截掉」。<https://github.com/espressif/esp-sr/blob/master/docs/en/vadnet/README.rst>

### 2.5 文档写明的限制，和没写的

- 「线性 AEC 消不掉削顶 / 非线性失真」：**esp-sr 的 AEC 和 AFE 文档里没有这句话**。英文、中文 AEC 页、AFE 页、AEC/AFE 头文件都查过，unknown。靠得近的是硬件前提：
  - 麦克风设计指南，回声参考信号：「喇叭音量最大时，进麦克风的回声参考信号不应该有 **saturation distortion**」；「参考信号电压不要超过 ADC 最大输入，太高就加衰减」；「音量最大时回采峰值在 **−3 到 −5 dB**」。<https://docs.espressif.com/projects/esp-sr/en/latest/esp32s3/audio_front_end/Espressif_Microphone_Design_Guidelines.html>
  - ESP-FAQ：「AEC 不只看软件参数，还看硬件：播放无失真、录音无噪、参考信号有效。」同一页还写开发板默认用 **NS4150**，大约到 3 W。<https://docs.espressif.com/projects/esp-faq/en/latest/application-solution/audio-development-framework.html>
- **参考延迟**：esp-sr 文档没给。数字在 ESP-ADF：「AEC 内部缓冲要求录音比对应的参考（播放）信号晚大约 **0–10 ms**」，`DEFAULT_REF_DELAY_MS` 为 0。<https://github.com/espressif/esp-adf/blob/release/v2.x/examples/advanced_examples/algorithm/main/algorithm_examples.c>、<https://github.com/espressif/esp-adf/blob/release/v2.x/examples/advanced_examples/aec/README.md>
- **收敛时间**：维护者 sun-xiangyu 说开头收敛「一般为 0.5s 左右，超过了肯定不正常」。<https://github.com/espressif/esp-sr/issues/219>
- **SE**：AFE 有 `se_init`。两路麦克风时 `afe_config_check` 写明 SE(BSS) 优先于 NS。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_config.h>
- **输入格式**：`M` 麦克风、`R` 播放参考、`N` 不用；数据必须通道交织。<https://docs.espressif.com/projects/esp-sr/en/latest/esp32s3/audio_front_end/README.html>
- **独立 AEC 路径只取第一麦和第一路播放**：`afe_aec_create` 注释如此。<https://github.com/espressif/esp-sr/blob/master/include/esp32s3/esp_afe_aec.h>
- **资源（S3 表）**：FD_LOW_COST 内部 RAM 30.9 KB / PSRAM 90.0 KB，每 32 ms 帧 6.28 ms，CPU 19.6%。同上 AEC 页。
- **不是 WebRTC AEC**：sun-xiangyu：“we do not use webrtc AEC”。<https://github.com/espressif/esp-sr/issues/122>
- FD 是 esp-sr **2.4.3** 加的（“Add Full-Duplex AEC and AFE for esp32s3 and esp32p4”）。<https://github.com/espressif/esp-sr/blob/master/CHANGELOG.md>。微雪例子锁的 2.4.0 早于这一版，所以 04 例子用不上 FD。

## 3. 官方例子怎么判打断

- **微雪 04**：没有打断这个概念。只看 `wakeup_state`，不读 `vad_state`，没有「正在播放」标志。同 §1.1 的文件。
- **微雪 05**：没有音频路径。见 §1.2。
- **小智**：板上用 AFE VAD（`result->vad_state == VAD_SPEECH` 走 `vad_state_change_callback_`），**同时仍把消回声后的上行送出去**：`AfeAudioEngine::HandleVoiceResult` 把 `result->data` 交给输出回调，`AudioService` 做 Opus 再发服务端。<https://github.com/78/xiaozhi-esp32/blob/main/main/audio/engines/afe_audio_engine.cc>、<https://github.com/78/xiaozhi-esp32/blob/main/main/audio/audio_service.h>。唤醒命中时 `Application::HandleWakeWordDetectedEvent` 中止正在说的话，并「Clear send queue to avoid sending residues to server」。<https://github.com/78/xiaozhi-esp32/blob/main/main/application.cc>。云端怎么用这段上行判打断，这份固件里 **unknown**。
- **ESP Private Agents**（乐鑫自己的语音固件）：打断是板上开 AEC，再给云发消息。原文：“Speak into the mic while the agent is speaking. With AEC enabled … the device hears you over its own speaker; the firmware sends a `barge_in` message to the cloud, which cancels the in-flight reply.” 另外：“Without AEC, voice barge-in is unreliable on most boards — touch barge-in always works.” 排查表：「Wake word triggers from agent's reply」→ 「AEC isn't on. Enable it.」 AEC 默认关（`CONFIG_ENABLE_AEC=n`），并写明「板子得有硬件 AEC，否则软件 AEC 吃 CPU 且效果差」。<https://docs.agents.espressif.com/docs/firmware/audio-and-wakeword>
- **esp-brookesia 聊天例子**（乐鑫的，但不是这块板）：默认**半双工**。「the Agent will not listen to human voice when speaking, but can be interrupted by the wake word (default: Hi,ESP)」。也就是播着的时候不听，不是用 VAD 门住残余。<https://github.com/espressif/esp-brookesia/blob/master/examples/agent/chatbot/README.md>。支持的板是 EchoEar、ESP-BOX-3、M5Stack CoreS3，微雪表里是 AMOLED 板，没有 1.85B。<https://docs.espressif.com/projects/esp-brookesia/en/latest/hal/boards/index.html>、<https://docs.espressif.com/projects/esp-brookesia/en/latest/hal/boards/waveshare.html>
- **ESP-ADF**：`algorithm` / `aec` 例子读 `res->vad_state`，只打日志或写进录音，没有「正在播放」门。<https://github.com/espressif/esp-adf/blob/release/v2.x/components/audio_stream/algorithm_stream.c>。AEC 例子写明该模式不能同时开 AGC 和 NS。<https://github.com/espressif/esp-adf/blob/release/v2.x/examples/advanced_examples/aec/README.md>
- **GMF `ai_afe`**：唤醒和 VAD 三种组合（只唤醒、只 VAD、两者），事件 `ESP_GMF_AFE_EVT_VAD_START` / `VAD_END`。`delay_samples` 默认 2048 样本，用来补 VAD 检测延迟，换算成时间要大于 `vad_min_speech_ms`。文档例子用 `afe_config_init("MMNR", models, AFE_TYPE_FD, AFE_MODE_LOW_COST)` 且 `aec_init = true`。<https://docs.espressif.com/projects/esp-gmf/en/latest/gmf-framework/gmf-elements/gmf-ai-audio.html>

这一节的结论：没有份第一方例子是「只靠 AEC 之后的 VAD 门住上行、不把残余送上去」。重复出现的做法是：板上开 AEC，上行照送，板上 VAD 或云端再判；AEC 不可信时，esp-brookesia 聊天例子改成半双工，播着就不听，只留唤醒词打断。

## 4. 维护者原话

只记乐鑫维护者或乐鑫文档亲口说的。

| 线程 | 原话 | 出处 |
| --- | --- | --- |
| esp-sr #219（已关） | sun-xiangyu：开头收敛「一般为 0.5s 左右，超过了肯定不正常」。报告者的配置：`AEC_MODE_FD_LOW_COST`、滤波器长度 4、`AEC_NLP_LEVEL_AGGR`、**参考延迟 3 帧 / 96 ms**、ESP-SR 2.4.6、ESP32-S3。报告者测到延迟=3 时前 1–3 秒线性输出回声过冲、线性+NLP 把近端语音也减掉；延迟=1 「感觉好一点」。维护者关问题前没确认修法。 | <https://github.com/espressif/esp-sr/issues/219> |
| esp-sr #210（开着） | sun-xiangyu：建议换 ESP32-S3 或 S31。新 AEC 有三种模式，但算力不够，**在 ESP32 上跑不了实时**。 | <https://github.com/espressif/esp-sr/issues/210> |
| esp-sr #122（已关） | sun-xiangyu：“we do not use webrtc AEC”。 | <https://github.com/espressif/esp-sr/issues/122> |

没用上的：ESP32 论坛 `esp32.com/viewtopic.php?f=20&t=42358` 返回的是验证页，读不到正文。同一话题的 ESP-FAQ 答案是第一方，已写在 §2.5。微雪论坛上没找到引用第一方修法或测量的帖，这一条 **unknown / 没找到**。

## Unknown

1. `aec_filter_length` 的单位。AEC 页、`esp_aec.h`、`esp_afe_config.h` 都没写。
2. esp-sr 文档里「线性 AEC 消不掉削顶」这句话。不存在。只有麦克风设计指南和 ESP-FAQ 的硬件前提（§2.5）。
3. 微雪 04 的隐式 AEC 会不会开 NLP。SR 是「只有线性滤波」，NLP 「只对 FD 有效」，所以 04 不能靠 NLP。这是两条文档拼出来的，不是例子自己写的。
4. 原理图上 `AEC` 网络标号是否就是回采。这次 PDF 读不出来。硬件说法靠微雪文档文字和 04 例子的 `"RMNM"`。
5. esp-sr 自己的参考延迟建议。没有。0–10 ms 只在 ESP-ADF。

## 版本

- 微雪例子：仓库 `main`，`Examples/ESP-IDF-V5.5.3/`；`espressif/esp-sr` **2.4.0**；ESP-IDF V5.5.3。
- esp-sr 文档和头文件：`master`。FD AEC 从 **2.4.3** 起。
- 小智：<https://github.com/78/xiaozhi-esp32> 的 `main`。
- esp-brookesia 聊天例子：<https://github.com/espressif/esp-brookesia> 的 `master`。
