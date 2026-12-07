# 按键语音板级验收

使用同一提交的固件和生产 Voice Server。先按 [#38 实体设备验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md#实体设备验收待集成人员执行)烧录，并把板卡连接到局域网。板上需已保存一个服务端地址，以便验收结束后恢复。

创建隔离的 Python 环境并准备一段 16 kHz 单声道 16 位 PCM 语音 WAV。`--reply` 应与录音文字一致。下面的 macOS 示例用 `say` 和 `ffmpeg` 生成语音，在 Linux 可提供现成 WAV。

```sh
fixture_dir="$(mktemp -d)"
python3 -m venv "$fixture_dir/venv"
"$fixture_dir/venv/bin/python" -m pip install -r scripts/voice-board-acceptance/requirements.txt
reply='This is the Ursa board acceptance reply. The speaker is reading a long sentence so you have time to interrupt it.'
say -o "$fixture_dir/reply.aiff" "$reply"
ffmpeg -v error -i "$fixture_dir/reply.aiff" -ar 16000 -ac 1 -c:a pcm_s16le "$fixture_dir/reply.wav"
```

从仓库根目录执行，替换板卡 IP、测试机 LAN IP 和串口。将 `--server` 指向待验证版本的软件门禁生成的二进制。`--output` 指定新目录。关闭已有串口监视器，让验收工具独占串口。

```sh
"$fixture_dir/venv/bin/python" scripts/voice-board-acceptance/run.py \
  --server target/debug/server --wav "$fixture_dir/reply.wav" --reply "$reply" \
  --bind 192.168.1.10:8080 --board-ip 192.168.1.11 --serial /dev/ttyACM0 \
  --output "$fixture_dir/evidence"
```

1. 等待 `Preflight passed`。工具先通过生产 WebSocket 验证短录音返回空转写且没有模型调用或下行音频，长录音完整播放并收到终态。随后启动独立的数据目录用于板卡验收。本地 ASR 以 0.45 秒区分短按与模拟说话，这个门槛属于夹具。
2. 按住 BOOT 约一秒再松开。观察录音、等待与播报，等语音播完，再核对设备和服务端的 `PlaybackAck`。用同一个连接 UUID、纪元与段号关联 `serial.log` 和 `board-server.log`。
3. 开始另一轮长按，待播报出声后快速点一下 BOOT。观察旧声音停止。核对旧段的播放游标、短按后的空转写，以及该纪元未调用模型或输出音频。
4. 按 Ctrl-C 结束，确认工具输出已恢复板上原服务端地址。恢复失败时，按证据目录中 `previous-server.json` 的值在板卡管理页还原。

加 `--check` 可只运行软件预检。该模式可省略板卡 IP 和串口，并用 `--bind 127.0.0.1:8080`。板级声学时延、受扰 Wi-Fi 和完整样本矩阵按[全链路验收清单](../../docs/voice-pipeline-acceptance.md#维护者实体-esp32-s3-上板实测清单)另行记录。
