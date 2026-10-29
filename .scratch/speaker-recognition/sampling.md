# 显式本地采样

此工具只保留服务端实际提交的 Heard PCM，不建立声纹身份，不从历史或日常记忆补样。真机回声消除、门禁、切句效果仍需真机验证；工程测试不能证明家庭识别可用性。本次没有录制家庭声音，也未取得参与者同意。

采样是现有在线 Heard 管线的旁路保存，该片段仍会送往已配置的听写、纠错和应答服务，并按现有规则进入记忆；采样开关不会使在线管线离线。参与者须了解这些既有处理，工程验证使用本地模型 fixture。只有后续离线声纹评估不调用这些在线服务。

采集前说明用途、本地目录、保留期限、撤回与删除；所有可能被录到的人明确同意，儿童需监护人同意并尊重其拒绝。没有同意只用受控合成 PCM。不要放在仓库、云同步或自动备份目录。

在已配置服务端模型环境变量的终端，选择一个不存在的实验目录（父目录须已存在）：

```sh
URSA_VOICE_SAMPLES_DIR=/tmp/ursa-experiment-D01-P01 \
URSA_VOICE_SAMPLES_SPEAKER=P01 \
URSA_VOICE_SAMPLES_SPLIT=registration \
URSA_VOICE_SAMPLES_DAY=D01 \
URSA_VOICE_SAMPLES_SCENARIO=quiet \
cargo run -p server
```

只有设置 URSA_VOICE_SAMPLES_DIR 的这个进程保存音频。结束短实验窗口按 Ctrl-C，等待进程退出；此后不再保存。环境变量如用 export 设置，重启前执行 `unset URSA_VOICE_SAMPLES_DIR`。下一窗口必须使用新目录，已有目录不接受重新开启。默认运行 `cargo run -p server` 不保存音频。目录 Unix 权限 0700，文件 0600；勿将其交给其他账号或同步程序。

每个实际 Heard 在听写和纠错前保存为 16 kHz / 16-bit little-endian / mono WAV；保留静音、完整实际切句和样本数，不用听写推测说话人。manifest.jsonl 为 UTF-8，每行有 id、speaker、split、day、mode、scenario、samples、duration_ms、audio、failure。audio 是根目录内相对 WAV 文件名，mode 来自实际 button/realtime 切句路径。split 可为 registration、calibration、holdout。未填标签保留 null，不能在离线评估时猜测。failure 标记 empty_pcm、all_silence 或保存错误，错误同时进入服务端日志；磁盘不能写时日志是失败证据，不声称清单一定写成。没有产生 Heard 的计划片段需评估者另记失败，采样端不能推断它。

离线标注副本也放本目录：补 recording_id（独立原录音）、session（采集时段）、kind（single/overlap/noise/playback），可选 cohort；未知人用 U01 等代号供跨组隔离检查。不要写真实姓名、原话或线上身份。派生 WAV、嵌入、模板、预测和报告都置于此根目录中，便于一并删除。

先停止采样与离线推理进程，再删除全部实验材料：

```sh
cargo run -p server --bin voice-samples -- delete /tmp/ursa-experiment-D01-P01
```

删除仅接受带原始 `.ursa-voice-samples` 标记且仍位于原始规范路径的目录，拒绝符号链接及包含符号链接的目录。目录改名/复制后先移回原始位置；不要伪造或复制 marker。未标记的无关目录拒绝删除。工具删除根内全部派生材料；另行制作过目录外副本、备份或假名映射的评估者必须在同意范围内逐一删除，工具无法追踪外部副本。普通文件删除不是介质安全擦除。

集成负责人检查命令：`cargo test -p server --test voice_samples_delete`；真实会话启停、两种切句与 WAV 内容由服务端外部模型 fixture 测试覆盖（接线维护者提供最终测试目标）。这些命令本工单实现者未运行。实板/儿童/跨日/播放中插话均未验证，家庭采样待同意。
