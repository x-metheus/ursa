# 003 — 本地服务端声纹识别候选调研

**设计调研，不是实施或可用性结论。** 调研日期：2026-10-29。沿用 [GLOSSARY.md](../../GLOSSARY.md) 的「声纹识别」；仅比较 FunASR CAMPPlus 中文 common 权重与 SpeechBrain ECAPA-TDNN VoxCeleb 权重，为本地服务端探索提供依据。本次未安装依赖、下载权重、运行推理、采集音频或修改应用代码。下列官方 benchmark 未复现；**家庭、儿童、真实板端链路的准确性、内存和延迟全部未验证**。

## 1. 候选与探索顺序

| 项目 | CAMPPlus / CAM++ | ECAPA-TDNN |
| --- | --- | --- |
| 精确候选 | `funasr/campplus` 的 `campplus_cn_common.bin`；FunASR 官方模型表链接到该 HF 仓库及 ModelScope `iic/speech_campplus_sv_zh-cn_16k-common`。[F1][C1][C2] | `speechbrain/spkrec-ecapa-voxceleb`，官方卡说明使用 VoxCeleb1 + VoxCeleb2 训练。[S1] |
| 背景 | ModelScope 卡标为中文模型，声明约 20 万说话人中文训练集；HF 卡语言标签为 zh/en。这些信息不证明儿童或家庭中文识别质量。[C1][C2] | 官方卡语言标签 en，训练与评测基于 VoxCeleb；没有本次家庭中文或儿童评测证据。[S1] |
| embedding | 本候选为 192 维，80 维 FBank 输入。[C3][C4] | 本候选配置为 192 维，80 维 FBank 输入。[S2] |
| 主权重文件 | `campplus_cn_common.bin`：**28,036,335 bytes**（约 26.74 MiB）。[C5] | `embedding_model.ckpt`：**83,316,686 bytes**（约 79.46 MiB）；另有 `classifier.ckpt`：**5,534,328 bytes**（约 5.28 MiB）。[S3] |

文件大小复用本轮已核实的官方 HF 文件清单，并读取清单核对文件角色；它们是磁盘文件字节，**不是运行时 RAM、完整部署体积或峰值内存**。[C5][S3]

**探索判断：[INFERENCE]** 先探索 CAMPPlus，再以 ECAPA-TDNN 作对照：前者主权重较小，且所选 common 权重有明确中文训练背景。此顺序只降低初次本地服务端探索的负担，不声称 CAMPPlus 在 Ursa、儿童、短句或噪声中更准、更快；也不构成引入依赖或部署的批准。[C2][C5][S3]

## 2. 许可证：代码与权重分别取证

| 范围 | 已取得的官方证据 | 证据边界 |
| --- | --- | --- |
| FunASR 代码 | 仓库 `LICENSE` 为 MIT；README 明确预训练权重单独授权，应查各模型卡，模型卡若链接专用协议才按该协议处理。[F1][F2] | 不能把 MIT 自动套给 `campplus_cn_common.bin`。 |
| CAMPPlus 候选权重 | HF 模型卡声明 `license: apache-2.0`，ModelScope 对应 common 模型卡声明 `Apache License 2.0`。[C1][C2] | 本次取得的是发布者的模型卡授权声明；HF 文件清单未列独立 `LICENSE`/`NOTICE`。尚未取得与这份二进制一同打包的独立许可文本及通知文件，不能声称已完成分发材料核验。[C5] |
| SpeechBrain 代码 | 官方仓库 `LICENSE` 为 Apache-2.0。[S4] | 代码许可证与权重声明是两条独立证据。 |
| ECAPA 候选权重 | 官方模型卡声明 `license: apache-2.0`。[S1] | HF 文件清单未列独立 `LICENSE`/`NOTICE`；尚未取得该权重分发包的独立许可文本及通知文件。不能从代码许可证反推权重授权，也不能据此认定训练数据另行获得了相同授权。[S3][S4] |

两者都已有明确的模型卡许可声明，不应写成「权重完全无许可证」。若后续要分发权重或转换后的模型，需要固定所用 revision，保存对应模型卡与许可/通知材料；本次未下载权重，未核验转换产物的分发包。

## 3. 音频与抽取、比较方式

- **CAMPPlus：** 卡与配置要求 16 kHz；官方 3D-Speaker 抽取脚本将文件重采样到 16 kHz，多通道时取首通道，以 80 维、均值归一化 FBank 抽取 embedding，并用 `torch.nn.CosineSimilarity` 比较两个 embedding。FunASR 的 `CAMPPlus.inference` 返回 `spk_embedding`；其源码同样进行 FBank 与均值处理。[C1][C3][C4][C6]
- **ECAPA-TDNN：** 模型卡明确 16 kHz、单通道；文件入口可作音频归一化，直接 `encode_batch`/`classify_batch` 则要求调用方提供正确采样率的张量。`encode_batch` 依次执行特征提取、归一化和 embedding 模型；官方 `SpeakerRecognition.verify_batch` 实际计算余弦相似度，再比较阈值。[S1][S2][S5][S6]
- **与现有协议衔接：[INFERENCE]** Ursa 当前上行是 16 kHz、16-bit、little-endian、单声道 PCM，每帧 20 ms，采样率/声道与两候选相符；仍需正确将 PCM 解码为相应入口要求的波形，不能把网络字节直接当模型张量，也不能把一帧 20 ms 当作已证明足够的声纹样本。帧格式见[协议源码](../../protocol/src/lib.rs)。本次没有验证任何最短可用语音时长。[C6][S1][S6]

**家庭身份识别的边界：[INFERENCE]** 两者提供 embedding 与成对验证能力，可据此探索「已登记者的独立注册样本 → embedding → 新语音与其比较 → 证据不足时返回未知」。这仍需要本地校准及独立留出录音；官方示例阈值不是家庭阈值，余弦分数不是身份概率。[C2][C6][S5]

FunASR ASR 流水线对 embedding 聚类后给出的 speaker index 只在该次录音内有效，**不等于已登记家庭成员身份**。[F1] SpeechBrain 的 `classifier.ckpt` 对应配置中的 **7,205 个训练类别分类头**，不是家庭登记库。`encode_batch` 的计算路径不调用该分类头，但官方现成 `hyperparams.yaml` 的 pretrainer 仍列出 embedding 模型、embedding 归一化 checkpoint、classifier 与 label encoder。因此 83,316,686 bytes 不能写成「官方默认加载全部文件的体积」，也不能承诺删掉分类头文件后原样调用一定可用；精简加载路径未运行验证。[S2][S3][S6]

## 4. 官方运行与导出证据

| 候选 | 已记录的官方路径 | 本次未验证的部分 |
| --- | --- | --- |
| CAMPPlus | FunASR 提供 Python/PyTorch 抽取，README 记录 CPU/GPU 用法；安装基础包含 Python、torch、torchaudio、funasr。3D-Speaker 官方 ONNX 导出脚本**明确列出本 common 模型 ID、v1.0.0、192 维及同名权重文件**，并提供 Linux C++ ONNX Runtime 示例及外部 FBank 处理。[F1][C4][C7][C8] | 未运行 Python、导出或 C++ 路径；不能把 toolkit 的通用部署支持当成本模型在 Ursa 上已成功部署。ONNX 示例是特征输入，转换并不自动包含完整 PCM 前处理。[C7][C8] |
| ECAPA-TDNN | 官方卡提供 Python/PyTorch 的 `EncoderClassifier`、`SpeakerRecognition` 与 GPU `run_opts` 示例。当前 `develop` 依赖声明含 Python ≥3.8.1、torch/torchaudio ≥2.7.1，以及 HyperPyYAML、NumPy、SciPy、SoundFile、huggingface_hub 等；这是滚动分支声明，不是本次安装成功的版本组合。[S1][S7] | 模型卡和文件清单未提供本候选的现成 ONNX 导出产物或经验证的独立 C++ 部署方案。官方 ONNX 兼容性跟踪 issue 仍开放，故这里只确认 PyTorch 路径；不是断言不能导出。[S1][S3][S8] |

**资源证据边界：** 未安装任何依赖，所以本机依赖兼容性、依赖磁盘占用、CPU/GPU RAM、峰值内存、并发与推理耗时均未知。ModelScope 卡的 `inferencespec` 含资源配置字段，但它不是本次实测 RAM；不能把模型文件大小或卡片资源配置换算成服务端内存保证。[C2][C5][S3]

## 5. 官方 benchmark 与家庭结果分开

- CAMPPlus common 的 ModelScope 卡报告约 20 万说话人训练版本在 **CN-Celeb Test 的 EER 为 4.32%**；卡内另列约 3 千说话人版本为 6.78%，不可混用。[C2]
- SpeechBrain 卡报告 **VoxCeleb1-test（Cleaned）EER 为 0.80%**，并明确不保证其他数据集的性能。[S1]
- 3D-Speaker ONNX Runtime 示例报告 CAM++ 在 **Intel Xeon Platinum 8163、3 秒音频**下 RTF 为 0.049，包含 FBank 与 embedding 抽取；这是其官方环境数据，本次未复现，也不是 Ursa 本地服务端延迟承诺。[C8]

两张模型卡的 EER 来自不同数据集与设置，不能按 4.32% 和 0.80% 排家庭效果名次，也不能把 EER 换成家庭身份识别准确率或固定阈值下的误认率。**儿童表现、相似家庭成员、跨日稳定性、短句、多人重叠、按键模式和实时打断链路均未验证。**

若后续另行获准评测，应使用临时、经同意、化名且可删除的音频与 embedding；注册/校准录音和留出录音分开，包含未登记者，并分别报告按键与实时打断链路的错认率、未知率、跨日稳定性、时长影响、服务端内存和推理时间。没有采样就没有这些结果；小样本零错认也不证明可靠。本次未采样，未作可用性判断。

## 6. 官方来源

以下为调研当日读取的滚动模型卡、文件清单与官方源码；ModelScope 导出脚本中指定的 v1.0.0 不意味着其余 `main`/`develop` 链接已固定到该版本。

- [F1：FunASR README，模型身份、安装、CPU/GPU、匿名 speaker index 与许可边界](https://github.com/modelscope/FunASR/blob/main/README.md)
- [F2：FunASR 代码 MIT LICENSE](https://github.com/modelscope/FunASR/blob/main/LICENSE)
- [C1：FunASR CAMPPlus HF 模型卡](https://huggingface.co/funasr/campplus/blob/main/README.md)
- [C2：ModelScope CAMPPlus 中文 common 模型卡原文，训练、benchmark 与许可声明](https://modelscope.cn/api/v1/models/iic/speech_campplus_sv_zh-cn_16k-common/repo?Revision=master&FilePath=README.md)
- [C3：CAMPPlus 权重仓库配置](https://huggingface.co/funasr/campplus/blob/main/config.yaml)
- [C4：FunASR CAMPPlus 模型与抽取实现](https://github.com/modelscope/FunASR/blob/main/funasr/models/campplus/model.py)，[FBank 与均值处理](https://github.com/modelscope/FunASR/blob/main/funasr/models/campplus/utils.py)
- [C5：CAMPPlus 官方 HF 文件清单与字节数](https://huggingface.co/api/models/funasr/campplus/tree/main)
- [C6：官方 3D-Speaker 音频加载、embedding 与余弦比较实现](https://github.com/modelscope/3D-Speaker/blob/main/speakerlab/bin/infer_sv.py)
- [C7：官方 ONNX 导出脚本，本 common 权重的显式支持项](https://github.com/modelscope/3D-Speaker/blob/main/speakerlab/bin/export_speaker_embedding_onnx.py)
- [C8：官方 C++ ONNX Runtime 示例、前处理与参考 RTF](https://github.com/modelscope/3D-Speaker/blob/main/runtime/onnxruntime/README.md)
- [S1：SpeechBrain ECAPA-TDNN 官方模型卡](https://huggingface.co/speechbrain/spkrec-ecapa-voxceleb/blob/main/README.md)
- [S2：ECAPA 模型配置、训练分类头与默认预训练加载文件](https://huggingface.co/speechbrain/spkrec-ecapa-voxceleb/blob/main/hyperparams.yaml)
- [S3：ECAPA 官方 HF 文件清单与字节数](https://huggingface.co/api/models/speechbrain/spkrec-ecapa-voxceleb/tree/main)
- [S4：SpeechBrain 代码 Apache-2.0 LICENSE](https://github.com/speechbrain/speechbrain/blob/develop/LICENSE)
- [S5：SpeechBrain 余弦验证实现](https://github.com/speechbrain/speechbrain/blob/develop/speechbrain/inference/speaker.py)
- [S6：SpeechBrain embedding 抽取与输入约定](https://github.com/speechbrain/speechbrain/blob/develop/speechbrain/inference/classifiers.py)
- [S7：SpeechBrain 当前 develop 依赖声明](https://github.com/speechbrain/speechbrain/blob/develop/pyproject.toml)
- [S8：SpeechBrain 官方 ONNX 兼容性跟踪 #2661](https://github.com/speechbrain/speechbrain/issues/2661)
