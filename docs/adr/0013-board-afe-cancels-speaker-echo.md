---
status: accepted
---

# 板级 AEC 消掉喇叭回声，取代「本机演示戴耳机」

一体机上喇叭和麦克风同腔体。应答一播放，喇叭的声音就落进麦克风，服务端按音量判打断，于是每次播放都被自己的回声打断一次。ADR-0001 写明「不做回声消除，本机演示戴耳机」，但那块 1.85B 是一体机，板级包里没有耳机检测或耳机输出，前提不成立。这一版在固件里接入板级 AEC：板级包按官方做法读四路，第 0 路是功放输出的回采，交给 ESP-SR 的 AFE 消掉回声，上行只送消回声之后的单路。服务端不改。

## Considered Options

- **板级 AEC**（选了这个）。原理图里功放 NS4150B 的输出经一条网络标号 `AEC` 的支路回采进 ES7210 的第三路 ADC，参考信号硬件层面就有。微雪的官方仓库 `waveshareteam/ESP32-S3-Touch-LCD-1.85B` 里 `04_esp_wakeword_det` 和 `05_esp-brookesia` 两个例子都开了 AEC，读四路，`input_format` 是 `RMNM`。有先例，不用自己发明。
- **只抬服务端门限**。实测人声 −33 ~ −27 dBFS、音量 60 时的回声约 −32 dBFS，余量只有约 5 dB。抬门限是在削人声弱起音换回声抑制，人真的开口也可能被吞掉，且音量一调就失效。
- **改硬件或用耳机**。板级包里没有耳机检测或耳机输出，回到「本机演示戴耳机」等于换使用场景，不是修 bug。

## Consequences

- 板级包改成读四路，顺序是 **R/M/N/M**：第 0 路参考、第 1、3 路麦克风、第 2 路空。`firmware/components/afe/` 把 ESP-SR 的 AFE 包一层，`aec_init = true`、`aec_mode = AEC_MODE_SR_LOW_COST`。
- 采集和播放共用同一条 I2S。ES7210 选三路输入时自己切到 TDM，一帧四个 16 bit 槽；ESP32 侧用两个 32 bit 槽就够读到这四路（BCLK = 采样率 × 2 × 32），播放也按同样的槽宽写，收发共用一套时钟。
- 上行送服务端的仍是 20 ms / 16 kHz / 16 bit / 单声道，`protocol` 不变。**服务端零改动。**
- 打断的判据从「原始电平」变成「AFE 消掉回声之后还有没有语音」。播放期间人真的开口，消回声之后的信号会重新抬起来，打断仍然生效；喇叭的回声被消掉，不再自打断。
- 这一版不装 WakeNet 和 NS 模型，也就不需要模型分区：消回声、双麦和 WebRTC 的 VAD 都是代码里的算法，`afe_config_init` 的 models 传 `NULL`。
- 依赖 `espressif/esp-sr` 2.4.0，走 `Cargo.toml` 的 `extra_components` 拉进来（它自己带 `esp-dsp` 和 `dl_fft`）。分区表不用改。
- AFE 要不少小块缓冲，`sdkconfig.defaults` 里 `CONFIG_SPIRAM_MALLOC_ALWAYSINTERNAL` 从 16384 改成 0（微雪的官方示例同样是 0）。不改的话片内内存只剩约 8 KB，websocket 的任务栈就建不起来。
- 环回测试用的 `Echo` 改名为 `Loopback`，`ursa-echo` crate 改名为 `ursa-loopback`；`回声` 一词让给声学含义，见 GLOSSARY。
- 需要一块带 ES7210 + NS4150B 回采的板子才能验证。板级包之外的部分（`ursa-loopback` 的环回、音量档、四路峰值）有单元测试；AEC 本身只能在板上听。
