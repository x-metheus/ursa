# 本地声纹离线评估

此工具只处理本地临时材料，不连接 Ursa 日常会话、听写、档案或记忆。比较固定官方 CAMPPlus common 与 SpeechBrain ECAPA-TDNN；真实模型抽取、登记模板、校准冻结、独立留出、计数报告和删除均有 CLI。家庭准确率、儿童、跨天、真实板端播放中插话均未验证。官方样本烟测只能说明模型工程路径，不能说明家庭可用。

## 环境与来源

主 agent 已在隔离 Python 3.11.16 / CPU torch+torchaudio 2.5.1 环境执行 selfcheck，并实际下载固定权重、对官方示例运行 CAMPPlus 和 ECAPA 真实 embedding/余弦 smoke；另用 5 个不同合成波形执行完整 import→双候选校准冻结→同留出 evaluate→comparison→withdraw→delete。撤回验证对应音频与所有关联模板/结果/缓存清除，完整删除保留外部源目录。合成虚拟身份只验证流程，不验证说话人身份或家庭准确率。实际运行官方依赖有 FutureWarning，未抑制。临时执行证据在 `/tmp/ursa-implementation-baseline/speaker-evidence`，不随仓库分发。


建议 Linux x86_64、Python 3.11、独立虚拟环境。以下为安装方案，执行与最终验证由集成者负责：

```sh
uv venv --python 3.11 /tmp/ursa-speaker-runtime
uv pip install --python /tmp/ursa-speaker-runtime/bin/python --index-url https://download.pytorch.org/whl/cpu torch==2.5.1+cpu torchaudio==2.5.1+cpu
uv pip install --python /tmp/ursa-speaker-runtime/bin/python -r tools/speaker_eval/requirements.txt
```

CPU torch/torchaudio 固定匹配版本，避免下载 CUDA 和新版本 API 变化。直接依赖版本见 requirements.txt；传递依赖由安装器解析，报告记录所有实际安装版本；校准和留出期间不得变更环境，工具比较模型导入后的依赖版本和线程数并拒绝变动。此处不是全传递依赖的锁文件。环境兼容性以集成实际运行记录为准。

候选源与固定 revision：

| 候选 | 官方仓库、revision | 官方调用 |
| --- | --- | --- |
| CAMPPlus | [funasr/campplus](https://huggingface.co/funasr/campplus/tree/e4b6ede7ce16997aff4ae69fbca1f0175e2afede), `e4b6ede7ce16997aff4ae69fbca1f0175e2afede` | FunASR 1.2.6 CAMPPlus + `extract_feature`，官方 80 维 Kaldi FBank、逐句均值归一化，192 维 embedding |
| ECAPA | [speechbrain/spkrec-ecapa-voxceleb](https://huggingface.co/speechbrain/spkrec-ecapa-voxceleb/tree/0f99f2d0ebe89ac095bcc5903c4dd8f72b367286), `0f99f2d0ebe89ac095bcc5903c4dd8f72b367286` | SpeechBrain 1.0.3 官方 HyperPyYAML 与 Pretrainer，再构造 EncoderClassifier；`encode_batch(normalize=False)`，官方 FBank、句级均值归一化、192 维 embedding |

ECAPA 采用官方 `from_hparams` 中的配置/Pretrainer 加载路径，直接读取本地配置，避免其默认查找仓库不存在的 custom.py。保留官方 pretrainer 的分类器、label encoder 和 embedding normalization checkpoint，身份推断只用 embedding，不使用训练分类头或训练类别。两模型的 PCM16 除以 32768 转 float32；只接受正确 16kHz 单声道 PCM16 WAV，不静默重采样或裁片，不用人工 overlap/truth 标签帮助推断。embedding 单位化后逐人无权均值，再单位化成为独立模板，比较余弦；余弦不是身份概率。

两模型卡均声明权重 Apache-2.0；FunASR 代码 MIT，SpeechBrain 代码 Apache-2.0。模型卡和配置一起下载并记录 SHA-256。模型仓库未提供独立 LICENSE/NOTICE；不能把代码许可当作权重分发材料已核验。本工具不重新分发权重。更多许可证和预处理证据见 [调研](../../docs/research/003-local-speaker-recognition.md)。

## 准备和真实模型烟测

在录音前准备独立本地工作区，不放 Git、云盘或自动备份目录。新工作区权限 0700，新文件受 umask 077 限制；不接受已存在的无 marker 目录。marker `.ursa-speaker-eval` 绑定绝对路径，重命名后会拒绝管理。可以把独立工作区作为 S01 采样根的子目录，最终由采样删除命令一并删除。

```sh
/tmp/ursa-speaker-runtime/bin/python tools/speaker_eval/evaluate.py prepare --workspace /private/speaker-experiment
/tmp/ursa-speaker-runtime/bin/python tools/speaker_eval/evaluate.py smoke --workspace /private/speaker-experiment
python tools/speaker_eval/selfcheck.py
```

prepare 从上表 revision 的 Hugging Face 官方 resolve URL 下载模型文件和 ECAPA 官方 example1.wav/example2.flac，所有文件只留在工作区。失败的下载留 `.download`，重试会覆盖并仅在完成后改名；已有文件可重用，推理前核对准备时 SHA-256。校准、留出和 smoke 设置 HF_HUB_OFFLINE；模型和缓存路径均位于工作区，不上传波形。prepare 是唯一主动网络下载入口。

smoke 在两个独立进程运行两个模型，对官方示例真实抽取 192 维 embedding，输出同文件重复比较与另一示例的余弦，记录来源、时长、硬件、完整依赖和资源。结果在 results/campplus-smoke.json、ecapa-smoke.json。重复示例不是独立身份判断，没有登记/校准/留出指标，也不绕过后述分组校验。需要排查单个候选时可用 `_smoke --workspace ... --model ecapa`，正常使用 smoke。

## 输入和标注

采样模块的原 manifest.jsonl 保持不变。在同一采样窗口目录创建 UTF-8 annotated.jsonl 副本，逐行补齐以下字段；重复对各采样窗口导入，不需要先合并大清单。音频路径相对于该标注清单目录，不能绝对路径、`..` 或符号链接。

```json
{"id":"D1-reg-001","speaker":"P01","split":"registration","day":"D1","mode":"button","scenario":"quiet-near","samples":32000,"duration_ms":2000,"audio":"001.wav","failure":null,"recording_id":"D1-reg-001","session":"D1-registration-window","kind":"single","cohort":"adult"}
```

采样原字段：id、speaker、split、day、mode、scenario、samples、duration_ms、audio、failure。工具额外要求 recording_id、session、kind，cohort 可省略为 unspecified。这些是评估者确认的元数据，不从波形、听写或模型猜测：

- id 在整个实验唯一；跨窗口原 id 冲突时，标注副本加窗口前缀。recording_id 表示独立原始录音，所有裁片共用原 recording_id；session 表示同一次采集时段。跨组不得共享任一 recording_id/session，也不得共享 PCM SHA-256。留出中重复原录音或相同 PCM 也拒绝，不把裁片/重复条目算独立证据。工具无法从波形可靠判断未声明的同源裁片，必须诚实标注。
- split 为 registration、calibration、holdout。同一登记人应跨组参加；未知人须用 U01 等不同假名，不能用 null 或通用 unknown 代替个人代号。是否登记由 registration 集合决定，未知人在 calibration/holdout 之间按人隔离。单人 speaker 必需；多人/环境可为 null。
- day、scenario、session 必需；mode 为 button 或 realtime。kind 为 single、overlap、noise 或 playback，只用于计数分层；cohort 为 adult、child 或 unspecified。重叠没有唯一身份真值，不选声音较大的人作真值。
- samples 和 duration_ms 为实际输入总样本数/毫秒，必须为非负数且 duration_ms 有限，不接受布尔值、NaN 或 Infinity；导入验证 WAV 一致。无有效输入/采集失败也要保留行，audio 可 null、samples/duration_ms 为实际值、failure 给原因；不为了让模型运行而删除失败行。单人采集失败仍保留计划 participant 代号用于分层。

缺失标签直接报错，不自动把未标注片段当未知。导入复制 WAV 与清单到 owned 工作区；原始采样和标注文件仍由采样目录管理。导入没有推理。

## 登记、校准冻结、留出

先导入独立注册/校准窗口并冻结两模型，再采独立留出，避免评估者提前依据留出调规则：

```sh
python tools/speaker_eval/evaluate.py import --workspace /private/speaker-experiment --manifest /private/window-reg/annotated.jsonl
python tools/speaker_eval/evaluate.py import --workspace /private/speaker-experiment --manifest /private/window-cal/annotated.jsonl
/tmp/ursa-speaker-runtime/bin/python tools/speaker_eval/evaluate.py calibrate --workspace /private/speaker-experiment --model campplus
/tmp/ursa-speaker-runtime/bin/python tools/speaker_eval/evaluate.py calibrate --workspace /private/speaker-experiment --model ecapa
python tools/speaker_eval/evaluate.py import --workspace /private/speaker-experiment --manifest /private/window-holdout/annotated.jsonl
/tmp/ursa-speaker-runtime/bin/python tools/speaker_eval/evaluate.py evaluate --workspace /private/speaker-experiment
```

calibrate 要求每个注册者有独立校准输入，以及单人未知校准输入；注册音频失败会阻止模板建立，校准输入失败逐行统计，至少有已知和未知完成判决才能冻结。calibration 与 holdout 的人工真值只参与计数和校准阈值选择；模型只看到 PCM 与注册模板。

规则：每人模板均值组合；最高余弦达到阈值才返回该假名；最高分差 ≤1e-7 一律未知。短输入默认不设置未经证实的时长限制；可在校准时显式 `--min-duration-ms N` 固定总输入长度门限，并在两候选都使用同一预定值，留出不可修改。低于门限明确 short_reject；全零 PCM/空或坏 WAV 是无效输入，模型不能处理为 inference_failure，不是成功拒识。本工具没有 VAD、自动重叠或无人说话检测，总时长不等于有效语音时长。

候选阈值来自校准余弦断点，含全部拒识选项。字典序先最小化注册认错+未知接纳+困难组命名次数，再最小化已知拒识，再选较高阈值；不给准确率验收线。全部取舍表写入 frozen/<model>.json，包含模板、注册条数/总输入时长、阈值、时长规则、预处理来源/hash、开发清单 fingerprint、依赖/thread、校准计数。已有冻结不覆盖。模板与规则先冻两候选才允许统一 evaluate；holdout 导入保留冻结，但更改开发集或依赖/thread 会拒绝。

evaluate 在每个模型独立进程预热注册音频，随后对同一 holdout 每条只判一次；不重复 warm holdout。results/<model>-holdout.json 和 comparison.json 包含完整计数与资源，清单/逐条结果仍敏感，只留 owned 工作区。工具拒绝覆盖已有 holdout 报告；重做或依据结果调参必须使用新独立留出，不得把重新运行称为新证据。

## 报告和局限

所有指标同时给 count、denominator、rate；分母零 rate=null，含义未测，不能写零错误。

- N_known：完成判决的单人注册者，分别计认对/认错其他注册者/判未知，三者相加为 N_known。
- N_unknown：完成判决的单人未注册者，分别计未知被接纳/正确拒识。失败不进此分母。
- overlap/noise/playback：各组完成判决中的命名数/未知数，单独统计，不混单人身份准确率。
- planned、obtained_audio、completed、sampling_failure/invalid_input/inference_failure 及原因另列；坏 WAV、格式/时长不匹配、empty_pcm 和 all_silence 归 invalid_input，采样写盘/音频缺失归 sampling_failure，模型异常归 inference_failure，均不算未知。模式、day、个人、cohort、scenario、kind、实际总时长 <1s/1–3s/≥3s 分层，各层独立分母，附真值→预测（含 unknown）混淆计数。没有录到的计划片段必须由评估者补 failure 行，否则工具无法知道未计划记录的采集损失。

计时包含模型冷加载（含运行时导入与模型 hash 核验）；预热后逐 PCM 已在内存到预处理/embedding/模板比较/拒识完成的串行时间，给全部观测、次数、nearest-rank p50/p95/max。它不包含磁盘读、板端切句、网络、队列，不能称真机端到端。small smoke 只含 embedding/比较，没有家庭模板/阈值。Linux /proc VmRSS 记录导入前基线、模型加载后、预热后和当前值；getrusage 给进程生命周期峰值，独立采样计数可有微小差异，峰值可能包含加载的瞬时分配。包含运行时/模型/模板/输入，不是 Ursa 集成增量，也不是模型文件大小。只实现 CPU，GPU 未使用，不给显存数。

公开示例/合成输入的报告不能代表家庭、中文、儿童、跨天或真实 Heard.pcm。工具不会凭元数据证明同意或板级来源；必须附采样证据。没有可靠 VAD/overlap 检测，短句/静音/重叠都可能未知或错人，不能承诺可用。校准全拒识也是合法结果，需要展示而不是强迫模型命名。

## 撤回与删除

```sh
python tools/speaker_eval/evaluate.py withdraw --workspace /private/speaker-experiment --speaker P01
# 或指定片段：withdraw --workspace ... --id D1-reg-001
python tools/speaker_eval/evaluate.py delete --workspace /private/speaker-experiment
```

withdraw 删除匹配 owned 音频后才移除清单项；任一音频删除失败保留索引，可修正文件系统问题后重试，已删除音频允许不存在。清空所有 frozen/results/cache（含其他参与者旧模板与关联汇总），不保存被撤回代号的审计副本。其后重新校准、重算所有报告；若旧 holdout 已看过，必须另取独立新 holdout。此命令不回写原采样目录；原录音、标注副本和其他人工副本也必须用 S01 删除命令清除，或一起放在同一采样根内最终整体删除。

delete 只接受 marker 绑定的实验目录，预先检查根/祖先及所有子项，不接受符号链接或特殊文件，再删除整个目录，覆盖 owned 音频、所有模型/缓存、嵌入模板、逐条结果、关联清单和失败下载。先停止所有使用该目录的进程，勿同时改目录；此工具不提供对抗恶意本机并发替换的文件系统隔离。普通 unlink 不是介质安全擦除，不可清除外部备份/手工导出的文件。不要向外导出可关联逐人结果或 embedding。

selfcheck 使用确定性边界样例检查泄漏、分母/失败、tie/低分拒识和 marker/symlink 删除保护，不用模拟模型宣称识别效果。真实模型 smoke 与实际家庭评估分别执行、分别解释。
