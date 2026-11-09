# TTS 首段 PCM 下发

当前火山单向 HTTP 合成在收到第一段可播放 PCM 后即可下发，整句音频继续接收。设备仍使用现有 16kHz、16bit、单声道、20ms WebSocket PCM 协议；板端现有300ms音频水位和实际DMA播放确认保持。

## 实现契约

`SessionOptions.synthesize_streaming` 是可选接缝。已有 `SessionDoubles.synthesize` 保留，缓冲结果被适配为单段流，所有普通语音都经过同一个 `SpeakSentences`、Downlink、socket 和 played 确认路径。火山 HTTP 生产入口启用流式；其他路由沿用缓冲结果，不宣称已获得同样的首段收益。

请求直接使用16kHz PCM。相较原来约64kbps的MP3，这会增加云端TTS到服务端的音频传输量（16kHz/16bit单声道裸PCM为256kbps），换取不依赖整段MP3解码、可直接下发的接缝；服务端到设备原本就是同一PCM格式，设备链路码率没有因此增加。

HTTP响应虽为 `text/plain`，内容是逐行JSON：code0的数据行承载base64音频，元数据行允许data:null，code20000000明确结束。网络块、JSON行和PCM双字节边界分别处理；流必须识别明确完成，截断或损坏不得伪装成短的成功应答。音频大小、响应和单行均有限制，超限报错，不静默截断。

每个非空PCM片段立即进入既有下行拼帧器，片段间不补零；只在整句成功结束时补齐最后一个20ms帧并发送句末标记。

```mermaid
sequenceDiagram
    participant TTS as 语音服务
    participant Server as Ursa服务端
    participant Device as 设备播放器
    TTS->>Server: 第一段16kHz PCM
    Server->>Device: 20ms音频帧
    Note over Device: 缓冲足够后开始播放
    TTS->>Server: 后续PCM片段
    Server->>Device: 继续下发音频帧
    TTS->>Server: 明确合成完成
    Server->>Device: 句末标记
    Device->>Server: 实际播完确认
    Note over Server: 保存已确认的完整句子
```

完整句子仍须等设备played确认才写入记忆；提前播放半句不授权保存整句或暂存修改。部分失败不自动重放，只有尚未产生PCM的瞬时失败才能重试。打断和连接替换会停止等待并丢弃旧尾段。

`first_audio_chunk` 记录首段已解码PCM；`first_synthesis_complete` 仍表示第一句完整合成完成。`first_audio_sent` 表示服务端成功发送首个PCM包，三者不能混用，也不等于硬件扬声器开声。

## 真实供应商能力测量

在项目配置的实际路由，以固定合成文本重复20次，均收到明确完成码，无请求失败。没有调用模型、业务工具或生产记忆。

| 文本类别 | 样本数 | 首段PCM p50 | 整句完成p50 |
| --- | ---: | ---: | ---: |
| 简短结束 | 5 | 575ms | 622ms |
| 问时间式短句 | 5 | 566ms | 714ms |
| 天气句 | 5 | 567ms | 1184ms |
| 较长故事句 | 5 | 594ms | 2106ms |

整体首段p50为575ms、完成p50为908ms；逐样本“完成减首段”的中位差为349ms。这个差值表示原先整句缓冲造成的等待空间，不是全链路省时的保证。

完整通路对照使用当前生产适配器、固定文本和临时SQLite数据，比较旧MP3整句、PCM整句、PCM流式三组，各20次，按样本轮换组别顺序。PCM两组隔离“提前下发”的影响；MP3组检查原有格式与路径的差异。模型和听写均为固定夹具，不访问业务工具或生产记忆。

| 组别 | 客户端首音频 p50 / p95 | 整轮音频下发完成 p50 |
| --- | --- | --- |
| 原MP3整句 | 932 / 1893ms | 975ms |
| PCM整句 | 1083 / 2512ms | 1126.5ms |
| PCM逐片 | 593.5 / 648ms | 1092ms |

相对原MP3路径，首包中位时间提前338.5ms，约36.3%；同格式PCM的逐样本配对提前量中位数为516ms。20次流式样本均在供应商完整结束前收到客户端首包；全部60次请求成功，PCM样本总数与句末补齐后的下发帧数一致，且最终played已保存到临时记忆。各组缓存信息未由供应商报告，不将其计为零或据此推导成本。

| 文本类别 | 每组样本数 | 原MP3首音频p50 | PCM整句首音频p50 | PCM逐片首音频p50 |
| --- | ---: | ---: | ---: | ---: |
| 简短结束 | 5 | 640ms | 673ms | 592ms |
| 问时间式短句 | 5 | 711ms | 731ms | 600ms |
| 天气句 | 5 | 1146ms | 1126ms | 573ms |
| 较长故事句 | 5 | 1867ms | 1954ms | 611ms |

完整下发时间没有统一缩短：这次PCM逐片的全体中位数为1092ms，原MP3为975ms。收益主要在音频更早开始传送，不能解释成供应商计算或整句播放速度提高。短句的提前空间小，长句更明显。

复跑命令：

```sh
python3 tools/tts-eval.py /absolute/path/to/project/.env --count 20
```

脚本清除生产MCP、数据目录与提示词覆盖，只转发项目路由、对应凭据和预算设置，测试仅调用实际TTS。它会从当前worktree重建并核对唯一测试，拒绝少于20次、已有输出路径、零测试或缺少记录。构建缓存使用主workspace的target和`.voice-cargo.lock`，测试进程启动后释放编译锁。输出默认位于`~/.cache/ursa/tts-baseline/`，保存JSONL、状态、构建和执行日志；本次正式对照为`streaming-comparison-20261109.jsonl`及其`.summary.json`、`.status.json`。另一次供应商20次测量保留为`provider-pcm-20261109T024404Z.*`。

p50为中位数，p95为nearest rank（升序第`ceil(0.95*n)`项）。每组只有20次、每种句长只有5次，不能当作生产SLA。

## 验证

隔离工作区已通过 `cargo test`（761 passed，5 ignored）、`cargo fmt --all -- --check`、`cargo clippy --all-targets -p server` 与服务端构建。5个忽略项是显式在线样本；此次TTS比较另行运行并验证了完整60条记录。流式HTTP21项定向回归覆盖真实传输首段、终止码、无换行末行、元数据、网络任意分片、base64/PCM边界、截断、限制、取消以及出音前后不同重试语义。

S0的尾段阻塞回归先观察到失败，再让首片通过；生产HTTP夹具也在末段未发出时确认客户端已收到音频。旧的缓冲调用者沿用相同下行路径。设备侧PCM和结束标记接收代码已核对兼容；没有修改固件、烧录或以主机测试代替实际板上音质/弱网验证。主工作区集成、最终审查与服务切换结果完成后记录。

## 测量限制

- 这里主要测TTS部分；不把它当成包含真实ASR、模型/工具等待的端到端首声时间。
- 首包是可播放PCM到达客户端，硬件缓冲、领先静音和实际开声需要单独验证。板上音质、断音、弱网和长时间运行没有被主机编译/测试替代。
- 相同文本重复可能受供应商缓存和排队影响；接口未报告缓存用量时保持未知。独立样本的新HTTP客户端与生产长驻连接也有差异。
- 20次供应商测量中，15次首块已达到板端4800样本的300ms开播水位；5次简短收尾的首块较小，可能要等下一块或已有开播超时。首段到达并不保证所有句长都立即开声。
- 更短的句子能够提前的空间较小。较长的句子受整句缓冲影响较大，但逐片不保证在所有网络和负载下都有相同收益。
- 失败提示等原有短音频路径仍可使用完整合成结果；不能将普通应答流式接入描述为所有语音路由均改为流式。

## 官方依据

- [火山单向流式HTTP](https://www.volcengine.com/docs/doubao-voice/unidirectional-streaming-text-to-speech-http)：流式推荐PCM，支持16000Hz采样率与分段返回。
- [火山单向流式WebSocket](https://www.volcengine.com/docs/doubao-voice/unidirectional-streaming-text-to-speech-websocket)：可选WS路由的协议资料；本次生产首段下发验证范围为HTTP。

WebRTC的收益、设备资源验证与采用条件另见本次[链路评估](webrtc-evaluation.md)。
