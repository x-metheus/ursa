# 02: 完成两个本地声纹候选的离线识别与报告闭环

**What to build:** 评估者可对同一批本地音频分别运行 CAMPPlus 和 ECAPA-TDNN，建立登记模板、校准并冻结判断规则，得到代号或未知及可比较的错误和资源报告；可删除全部实验派生材料。本工单由一个子 agent 完成可运行离线流程，不将声纹接入线上对话。

**Blocked by:** 家庭准确率验证仍需参与者同意、真实板级独立注册/校准/跨日留出；不阻塞工程交付。

**Status:** done (工程闭环已由主 agent 集成验证；家庭识别效果未验证)

- [x] 两个固定官方候选在本地真实运行，记录 revision、许可来源、依赖和官方预处理；官方音频完成真实 embedding/比较烟测，不把加载成功冒充身份效果。
- [x] 与 01 共用 16kHz mono PCM16 WAV + UTF-8 JSONL；原清单保持不变，标注副本补 recording_id/session/kind、可选 cohort。
- [x] 官方特征抽取和独立登记均值模板；不使用训练分类头或把余弦当概率。
- [x] 检查 recording_id/session/PCM hash 跨组泄漏、未知人校准/留出隔离、留出重复原录音；无法识别的未声明同源裁片明确依赖诚实标注。
- [x] 两候选各自校准并冻结模板/阈值/tie/总时长规则，统一留出 fingerprint；人工标签只用于校准取舍和报告。
- [x] 登记代号或未知；采样/无效输入/推理失败分开，不算成功拒识；没有 VAD/自动重叠检测，短输入规则不是有效语音估计。
- [x] 正确分母、零分母 null、混淆计数，模式/采集日/个人/cohort/场景/总时长/kind 分层。
- [x] CPU 冷加载、预热单 PCM 离线时间/全部观测/分位数、基线/加载后/预热后 RSS 与生命周期峰值、硬件/实际依赖；未称真机端到端。
- [x] owned 音频、清单、模板、缓存、逐条和汇总报告删除；withdraw 清关联派生材料，要求重算，已曝光留出不可当新独立证据。
- [x] 保留确定性泄漏/分母/失败/拒识/删除 selfcheck；主 agent 执行通过。两真实模型 official smoke 及合成波形全 CLI 流程已执行。
- [x] 官方样本只证模型路径，合成波形只证流程；家庭、儿童、跨天和真实播放插话未验证。

**External prerequisites:** 工程集成使用 Python 3.11.16、CPU torch/torchaudio 2.5.1、FunASR 1.2.6、SpeechBrain 1.0.3 实际通过。身份效果仍需经同意的真实独立样本，不能由官方烟测或合成波形结果代替。

**Agent contract:** 一个子 agent 独占离线推理、计数报告与派生材料删除，不修改日常会话、协议、档案或记忆。与采样子 agent 按共享输入约定协作，两者无功能先后依赖；无家庭样本也可先用合法样本验证工程路径。

**Implementation:** [CLI、依赖、输入契约和完整命令](../../../tools/speaker_eval/README.md)。本 agent 未运行安装、测试或推理；主 agent 统一实际运行 selfcheck、固定 revision 模型下载、两个真实模型官方音频提取比较，并以 5 个独立合成波形执行 import→calibrate 两候选→freeze→同 holdout evaluate→comparison，随后验证 withdraw 清模板/报告/对应音频、delete 清 owned 工作区且保留外部源目录。合成身份标签不代表任何真实说话人；没有家庭准确率结论。临时证据由主 agent 在 `/tmp/ursa-implementation-baseline/speaker-evidence` 留存，不提交音频/模型/embedding。
