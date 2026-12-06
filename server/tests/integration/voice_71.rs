use std::{
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    response::{IntoResponse, Response},
    routing::post,
};
use futures::{SinkExt, StreamExt, stream};
use protocol::voice::{
    CONNECTION_ID_HEADER, DeviceEvent, DownlinkAudio, MAX_DOWNLINK_AUDIO_BYTES, TurnEpoch,
    TurnOrigin, UplinkAudio, VoiceEvent,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

use crate::support::{asr_ws, profile, tts_ws};

const LIMIT: Duration = Duration::from_secs(30);
const TRANSCRIPT: &str = "Hello there, what is the pipeline status?";
const FIRST: &str = "Hello there";
const SECOND: &str = ", the pipeline is running.";
const PCM_MARKER: [u8; 2] = [1, 0];

#[tokio::test]
async fn two_turns_stream_binary_pcm_reuse_synthesis_and_tie_milestones() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start(None, None).await;
        let id = Uuid::new_v4();
        let (server, mut device) = fixture.connect(id).await;
        let expected_pcm = fixture.pcm.repeat(2);
        for segment in [1, 2] {
            device.begin_recording().await;
            device.record(&PCM_MARKER).await;
            assert_transcript(&fixture.models.recv().await.unwrap());
            let (actual_segment, pcm) = device.collect_segment_audio().await;
            assert_eq!(actual_segment, segment);
            assert_eq!(pcm, expected_pcm);
            device.confirm(segment).await;
            server
                .wait_for_turn_finished(u64::from(device.epoch()))
                .await;
            device.expect_no_trailing_voice_frames().await;
        }

        // Leave both earlier peers open while their replacements Upgrade.
        let abandoned_id = Uuid::new_v4();
        let mut abandoned = timeout(
            Duration::from_secs(4),
            Device::connect(&server.url, abandoned_id),
        )
        .await
        .expect("an idle device must not block the next Upgrade");
        abandoned.begin_recording().await;
        abandoned.send_audio(&PCM_MARKER).await;

        let reconnected_id = Uuid::new_v4();
        let mut reconnected = timeout(
            Duration::from_secs(4),
            Device::connect(&server.url, reconnected_id),
        )
        .await
        .expect("a recording device must not block the next Upgrade");
        reconnected.begin_recording().await;
        reconnected.record(&PCM_MARKER).await;
        assert_transcript(&fixture.models.recv().await.unwrap());
        let (segment, pcm) = reconnected.collect_segment_audio().await;
        assert_eq!(segment, 1);
        assert_eq!(pcm, expected_pcm);
        reconnected.confirm(segment).await;
        reconnected.expect_no_trailing_voice_frames().await;
        assert!(fixture.models.try_recv().is_err());

        let lines = server.finish().await;
        let connection = connection(&lines);
        assert_eq!(connection, id.to_string());
        for (turn, reused) in [(1, "false"), (3, "true")] {
            assert_completed_milestones(&lines, connection, turn, reused);
        }
        let abandoned_id = abandoned_id.to_string();
        let abandoned_lines: Vec<_> = lines
            .iter()
            .filter(|line| field(line, "connection") == Some(&abandoned_id))
            .cloned()
            .collect();
        milestone(&abandoned_lines, &abandoned_id, 1, "button down", None, &[]);
        assert!(
            !abandoned_lines
                .iter()
                .any(|line| is_milestone(line, 1, "button up"))
        );

        let reconnected_id = reconnected_id.to_string();
        let reconnected_lines: Vec<_> = lines
            .into_iter()
            .filter(|line| field(line, "connection") == Some(&reconnected_id))
            .collect();
        for message in ["button down", "button up"] {
            milestone(&reconnected_lines, &reconnected_id, 1, message, None, &[]);
        }
        for message in ["first audio sent", "playback acknowledged"] {
            milestone(
                &reconnected_lines,
                &reconnected_id,
                1,
                message,
                Some(1),
                &[],
            );
        }
    })
    .await
    .expect("two Voice turns should complete over one device connection");
}

#[tokio::test]
async fn pressing_during_playback_mutes_and_carries_unconfirmed_fact_to_next_turn() {
    timeout(LIMIT, async {
        let tail = Arc::new(TailGate::default());
        let mut fixture = Fixture::start(Some(tail.clone()), None).await;
        let id = Uuid::new_v4();
        let (server, mut device) = fixture.connect(id).await;
        device.begin_recording().await;
        device.record(&PCM_MARKER).await;
        assert_transcript(&fixture.models.recv().await.unwrap());
        let Message::Binary(frame) = device.next_frame().await else {
            panic!("expected PCM before pressing again");
        };
        assert_eq!(decode_audio(&frame).segment, 1);
        tail.armed.notified().await;

        let epoch = device.acquire().await;
        // TCP can already hold more old PCM. Its first control message must interrupt the
        // segment while SessionFinished is gated, even though no SegmentEnd has arrived.
        loop {
            match device.next_frame().await {
                Message::Binary(frame) => assert_eq!(decode_audio(&frame).segment, 1),
                frame => {
                    assert_eq!(
                        decode_event(frame),
                        VoiceEvent::TurnEnded {
                            epoch: TurnEpoch::FIRST_USER
                        }
                    );
                    break;
                }
            }
        }
        device
            .expect_event(VoiceEvent::TurnStarted {
                epoch,
                origin: TurnOrigin::User,
            })
            .await;
        device
            .send_event(DeviceEvent::PlaybackAck {
                epoch: TurnEpoch::FIRST_USER,
                segment: 1,
            })
            .await;
        device.record(&PCM_MARKER).await;
        let request = fixture.models.recv().await.unwrap();
        assert_transcript(&request);
        let preamble = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] == "system")
            .expect("system message carrying the previous Delivery fact")["content"]
            .to_string();
        assert!(preamble.contains("Segment 1: playback unconfirmed"));
        assert!(
            preamble.contains(
                "the whole segment is unconfirmed and the device may have heard part of it"
            )
        );

        let (segment, pcm) = device.collect_segment_audio().await;
        assert!(segment >= 2);
        assert_eq!(pcm, fixture.pcm.repeat(2));
        device.confirm(segment).await;
        tail.release.notify_one();

        let lines = server.finish().await;
        let connection = connection(&lines);
        assert_eq!(connection, id.to_string());
        milestone(&lines, connection, 1, "button down", None, &[]);
        milestone(&lines, connection, 1, "synthesis started", Some(1), &[]);
        milestone(
            &lines,
            connection,
            1,
            "first audio sent",
            Some(1),
            &["ttfa_ms"],
        );
        assert!(
            !lines
                .iter()
                .any(|line| is_milestone(line, 1, "segment end sent"))
        );
        milestone(
            &lines,
            connection,
            1,
            "playback interrupted",
            Some(1),
            &["signal_ms"],
        );
        let interrupted = find_milestone(&lines, 1, "playback interrupted").1;
        assert_eq!(field(interrupted, "unconfirmed_count"), Some("1"));
        assert_eq!(field(interrupted, "interrupting_epoch"), Some("3"));
        let ignored = lines
            .iter()
            .find(|line| line.contains("playback acknowledgment ignored"))
            .unwrap();
        assert_eq!(field(ignored, "connection"), Some(connection));
        assert_eq!(field(ignored, "segment"), Some("1"));
        assert_eq!(field(ignored, "epoch"), Some("1"));
        milestone(
            &lines,
            connection,
            3,
            "segment end sent",
            Some(segment),
            &["stream_ms"],
        );
        milestone(
            &lines,
            connection,
            3,
            "playback acknowledged",
            Some(segment),
            &["ack_ms"],
        );
    })
    .await
    .expect("a new press should interrupt playback and submit the next Voice turn");
}

#[tokio::test]
async fn an_interrupt_before_first_audio_still_correlates_both_turns() {
    timeout(LIMIT, async {
        let hold_model = Arc::new(Notify::new());
        let mut fixture = Fixture::start(None, Some(hold_model.clone())).await;
        let id = Uuid::new_v4();
        let (server, mut device) = fixture.connect(id).await;
        device.begin_recording().await;
        device.record(&PCM_MARKER).await;
        assert_transcript(&fixture.models.recv().await.unwrap());

        let epoch = device.acquire().await;
        device
            .expect_event(VoiceEvent::TurnEnded {
                epoch: TurnEpoch::FIRST_USER,
            })
            .await;
        device
            .expect_event(VoiceEvent::TurnStarted {
                epoch,
                origin: TurnOrigin::User,
            })
            .await;
        hold_model.notify_one();

        let lines = server.finish().await;
        let connection = id.to_string();
        let interrupted = milestone(&lines, &connection, 1, "playback interrupted", None, &[]);
        assert_eq!(field(&lines[interrupted], "interrupting_epoch"), Some("3"));
        assert_eq!(field(&lines[interrupted], "unconfirmed_count"), Some("0"));
        assert!(
            lines
                .iter()
                .all(|line| !is_milestone(line, 1, "first audio sent"))
        );
        milestone(&lines, &connection, 3, "button down", None, &[]);
    })
    .await
    .expect("interrupting a model response before audio should correlate both turns");
}

#[derive(Default)]
struct TailGate {
    armed: Notify,
    release: Arc<Notify>,
}

struct Fixture {
    directory: tempfile::TempDir,
    model_url: String,
    models: mpsc::UnboundedReceiver<Value>,
    asr: asr_ws::Fixture,
    tts: tts_ws::Fixture,
    pcm: Vec<u8>,
    model_task: JoinHandle<()>,
}

impl Fixture {
    async fn start(tail: Option<Arc<TailGate>>, model_gate: Option<Arc<Notify>>) -> Self {
        let ramp: Vec<i16> = (-350..350).map(|sample| sample * 32).collect();
        let pcm = protocol::encode_pcm(&ramp);
        let reply_pcm = pcm.clone();
        let tail = Mutex::new(tail);
        let tts = tts_ws::Fixture::start(
            |_, _| true,
            move |text| {
                assert!(
                    [FIRST, SECOND].contains(&text),
                    "unexpected text increment {text:?}"
                );
                let tail = tail
                    .lock()
                    .unwrap()
                    .take_if(|_| text == SECOND)
                    .map(|gate| {
                        gate.armed.notify_one();
                        tts_ws::Tail {
                            release: gate.release.clone(),
                            pcm: None,
                        }
                    });
                tts_ws::Reply {
                    pcm: reply_pcm.clone(),
                    tail,
                }
            },
        )
        .await;
        let asr = asr_ws::Fixture::start(|pcm| {
            assert_eq!(pcm, PCM_MARKER);
            TRANSCRIPT
        })
        .await;
        let (send, models) = mpsc::unbounded_channel();
        let model_gate = Arc::new(Mutex::new(model_gate));
        let app = Router::new().route(
            "/chat/completions",
            post(move |body| model(send.clone(), model_gate.clone(), body)),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}", listener.local_addr().unwrap());
        let model_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            directory: tempfile::tempdir().unwrap(),
            model_url,
            models,
            asr,
            tts,
            pcm,
            model_task,
        }
    }

    async fn connect(&self, id: Uuid) -> (VoiceServer, Device) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_server"))
            .current_dir(self.directory.path())
            .env_clear()
            .env("NO_COLOR", "1")
            .env("URSA_PROVIDER_TEST_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_KIND", "volc_agent_plan")
            .env("URSA_PROVIDER_TEST_TTS_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_TTS_KIND", "volc_agent_plan")
            .env("URSA_TEXT_PROVIDER", "test")
            .env("URSA_TEXT_BASE_URL", &self.model_url)
            .env("URSA_TEXT_MODEL", "fixture")
            .env("URSA_TRANSCRIBE_PROVIDER", "test_asr")
            .env("URSA_TRANSCRIBE_BASE_URL", &self.asr.url)
            .env("URSA_TRANSCRIBE_MODEL", "fixture")
            .env("URSA_SYNTHESIZE_PROVIDER", "test_tts")
            .env("URSA_SYNTHESIZE_BASE_URL", &self.tts.url)
            .env("URSA_SYNTHESIZE_MODEL", "fixture")
            .env("URSA_BIND_ADDR", "127.0.0.1:0")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap()).lines();
        let logs = Arc::new(Logs::default());
        let collected = logs.clone();
        let reader = tokio::spawn(async move {
            while let Some(line) = stderr.next_line().await.unwrap() {
                collected.lines.lock().unwrap().push(line);
                collected.changed.notify_one();
            }
        });
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let url = stdout
            .next_line()
            .await
            .unwrap()
            .expect("Voice Server listening URL");
        let device = Device::connect(&url, id).await;
        (
            VoiceServer {
                child,
                logs,
                reader,
                url,
            },
            device,
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.model_task.abort();
    }
}

async fn model(
    requests: mpsc::UnboundedSender<Value>,
    model_gate: Arc<Mutex<Option<Arc<Notify>>>>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(response) = profile::no_profile_edits(&body) {
        return response;
    }
    assert_eq!(body["stream"], true);
    requests.send(body).unwrap();
    let gate = model_gate.lock().unwrap().take();
    if let Some(gate) = gate {
        gate.notified().await;
    }
    let chunks = [
        chunk(json!({"role": "assistant", "content": FIRST}), None),
        chunk(json!({"content": SECOND}), None),
        chunk(json!({}), Some("stop")),
        "data: [DONE]\n\n".to_owned(),
    ];
    (
        [("content-type", "text/event-stream")],
        Body::from_stream(stream::iter(chunks.map(Ok::<_, std::io::Error>))),
    )
        .into_response()
}

fn chunk(delta: Value, finish_reason: Option<&str>) -> String {
    format!(
        "data: {}\n\n",
        json!({"id":"fixture","object":"chat.completion.chunk","created":1,"model":"fixture",
               "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]}),
    )
}

fn assert_transcript(request: &Value) {
    let last = request["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(last["role"], "user");
    assert!(last["content"].to_string().contains(TRANSCRIPT));
}

struct Device(
    WebSocketStream<MaybeTlsStream<TcpStream>>,
    Option<TurnEpoch>,
);

impl Device {
    async fn connect(url: &str, id: Uuid) -> Self {
        let mut request = url.into_client_request().unwrap();
        request
            .headers_mut()
            .insert(CONNECTION_ID_HEADER, id.to_string().parse().unwrap());
        Self(connect_async(request).await.unwrap().0, None)
    }

    fn epoch(&self) -> TurnEpoch {
        self.1.expect("device pressed BOOT")
    }

    async fn acquire(&mut self) -> TurnEpoch {
        let epoch = self
            .1
            .map_or(TurnEpoch::FIRST_USER, |epoch| epoch.next().unwrap());
        self.1 = Some(epoch);
        self.send_event(DeviceEvent::AcquireFloor {
            epoch,
            interrupted: None,
        })
        .await;
        epoch
    }

    async fn begin_recording(&mut self) {
        let epoch = self.acquire().await;
        self.expect_event(VoiceEvent::TurnStarted {
            epoch,
            origin: TurnOrigin::User,
        })
        .await;
    }

    async fn send_event(&mut self, event: DeviceEvent) {
        self.0
            .send(Message::Text(event.encode_text().unwrap().into()))
            .await
            .unwrap();
    }

    async fn record(&mut self, pcm: &[u8]) {
        self.send_audio(pcm).await;
        self.send_event(DeviceEvent::CommitFloor {
            epoch: self.epoch(),
        })
        .await;
    }

    async fn send_audio(&mut self, pcm: &[u8]) {
        let wire = UplinkAudio {
            epoch: self.epoch(),
            pcm,
        }
        .encode()
        .unwrap();
        self.0.send(Message::Binary(wire.into())).await.unwrap();
    }

    async fn next_frame(&mut self) -> Message {
        loop {
            match self.0.next().await.unwrap().unwrap() {
                Message::Ping(_) => self.0.flush().await.unwrap(),
                Message::Pong(_) => {}
                message => return message,
            }
        }
    }

    async fn expect_event(&mut self, expected: VoiceEvent) {
        assert_eq!(decode_event(self.next_frame().await), expected);
    }

    async fn collect_segment_audio(&mut self) -> (u64, Vec<u8>) {
        let epoch = self.epoch();
        let mut spoken_segment = None;
        let mut pcm = Vec::new();
        let mut sizes = Vec::new();
        loop {
            match self.next_frame().await {
                Message::Binary(frame) => {
                    let audio = decode_audio(&frame);
                    assert_eq!(audio.epoch, epoch);
                    assert_eq!(*spoken_segment.get_or_insert(audio.segment), audio.segment);
                    sizes.push(audio.samples.len());
                    pcm.extend_from_slice(&frame[2 * size_of::<u64>()..]);
                }
                frame => match decode_event(frame) {
                    VoiceEvent::SegmentEnd {
                        epoch: ended,
                        segment,
                    } => {
                        assert_eq!(ended, epoch);
                        assert_eq!(spoken_segment, Some(segment));
                        assert_eq!(sizes, [320, 320, 60, 320, 320, 60]);
                        return (segment, pcm);
                    }
                    event => panic!("unexpected control during synthesis: {event:?}"),
                },
            }
        }
    }

    async fn confirm(&mut self, segment: u64) {
        let epoch = self.epoch();
        self.send_event(DeviceEvent::PlaybackAck { epoch, segment })
            .await;
        self.expect_event(VoiceEvent::TurnEnded { epoch }).await;
    }

    async fn expect_no_trailing_voice_frames(&mut self) {
        let marker = tokio_tungstenite::tungstenite::Bytes::from_static(b"segment complete");
        self.0.send(Message::Ping(marker.clone())).await.unwrap();
        loop {
            match self.0.next().await.unwrap().unwrap() {
                Message::Ping(_) => self.0.flush().await.unwrap(),
                frame => {
                    assert_eq!(frame, Message::Pong(marker));
                    return;
                }
            }
        }
    }
}

fn decode_audio(frame: &[u8]) -> DownlinkAudio {
    assert!(frame.len() <= MAX_DOWNLINK_AUDIO_BYTES);
    DownlinkAudio::decode(frame).unwrap()
}

fn decode_event(frame: Message) -> VoiceEvent {
    let Message::Text(text) = frame else {
        panic!("expected a voice control event, got a non-text frame");
    };
    VoiceEvent::decode_text(text.as_bytes()).unwrap()
}

#[derive(Default)]
struct Logs {
    lines: Mutex<Vec<String>>,
    changed: Notify,
}

struct VoiceServer {
    child: Child,
    logs: Arc<Logs>,
    reader: JoinHandle<()>,
    url: String,
}

impl VoiceServer {
    async fn wait_for_turn_finished(&self, turn: u64) {
        loop {
            if self
                .logs
                .lines
                .lock()
                .unwrap()
                .iter()
                .any(|line| is_milestone(line, turn, "voice turn finished"))
            {
                return;
            }
            self.logs.changed.notified().await;
        }
    }

    async fn finish(mut self) -> Vec<String> {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "Voice Server exited early"
        );
        self.child.kill().await.unwrap();
        self.reader.await.unwrap();
        Arc::try_unwrap(self.logs)
            .ok()
            .unwrap()
            .lines
            .into_inner()
            .unwrap()
    }
}

fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    fields(line, name).next()
}

fn fields<'a>(line: &'a str, name: &str) -> impl Iterator<Item = &'a str> {
    line.split(|ch: char| ch.is_whitespace() || matches!(ch, '{' | '}' | ':'))
        .filter_map(move |token| {
            let (key, value) = token.split_once('=')?;
            (key == name).then(|| value.trim_matches('"'))
        })
}

fn is_milestone(line: &str, turn: u64, message: &str) -> bool {
    field(line, "epoch").and_then(|value| value.parse().ok()) == Some(turn)
        && line.split_once("ursa::voice: ").is_some_and(|(_, event)| {
            event
                .strip_prefix(message)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
        })
}

fn find_milestone<'a>(lines: &'a [String], turn: u64, message: &str) -> (usize, &'a str) {
    let (index, line) = lines
        .iter()
        .enumerate()
        .find(|(_, line)| is_milestone(line, turn, message))
        .unwrap_or_else(|| panic!("missing {message:?} for turn {turn}"));
    (index, line)
}

fn connection(lines: &[String]) -> &str {
    let (_, down) = find_milestone(lines, 1, "button down");
    let connection = field(down, "connection").expect("connection UUID");
    let uuid = uuid::Uuid::parse_str(connection).unwrap();
    assert_eq!(uuid.hyphenated().to_string(), connection);
    assert_eq!(field(down, "conversation"), Some("default"));
    connection
}

fn milestone(
    lines: &[String],
    connection: &str,
    turn: u64,
    message: &str,
    segment: Option<u64>,
    expected_fields: &[&str],
) -> usize {
    let (index, line) = find_milestone(lines, turn, message);
    assert_eq!(field(line, "connection"), Some(connection), "{message}");
    assert!(
        fields(line, "connection").all(|value| value == connection),
        "{message}"
    );
    if let Some(segment) = segment {
        assert_eq!(
            field(line, "segment").and_then(|value| value.parse().ok()),
            Some(segment),
            "{message}"
        );
    }
    for name in expected_fields {
        assert!(field(line, name).is_some(), "missing {name} on {message}");
    }
    index
}

fn assert_completed_milestones(lines: &[String], connection: &str, turn: u64, reused: &str) {
    let segment = Some(turn.div_ceil(2));
    let milestones: &[(&str, Option<u64>, &[&str])] = &[
        ("button down", None, &[]),
        ("transcription started", None, &[]),
        ("ASR websocket connected", None, &["connect_ms"]),
        ("first ASR text received", None, &["elapsed_ms"]),
        (
            "ASR transcription complete",
            None,
            &[
                "total_ms",
                "connect_ms",
                "first_packet_ms",
                "terminal_ms",
                "first_text_ms",
            ],
        ),
        (
            "transcription finished",
            None,
            &["outcome", "elapsed_ms", "has_text"],
        ),
        ("Agent turn started", None, &["queue_ms"]),
        (
            "recorded context resolved",
            None,
            &["prewarmed", "preheat", "elapsed_ms"],
        ),
        ("input saved to history", None, &["persistence_ms"]),
        ("context projected", None, &["projection_ms", "messages"]),
        ("Rig run started", None, &["queue_ms", "preparation_ms"]),
        ("first model text received", None, &["ttft_ms"]),
        ("synthesis started", segment, &[]),
        ("TTS session started", segment, &["reused", "connect_ms"]),
        ("first TTS audio received", segment, &["ttfa_ms"]),
        (
            "first audio sent",
            segment,
            &["ttfa_ms", "send_ms", "pcm_samples"],
        ),
        ("segment end sent", segment, &["stream_ms"]),
        (
            "playback acknowledged",
            segment,
            &["ack_ms", "sent_audio_frames"],
        ),
    ];
    let positions = milestones
        .iter()
        .map(|&(message, segment, fields)| {
            milestone(lines, connection, turn, message, segment, fields)
        })
        .collect::<Vec<_>>();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "milestones out of order for turn {turn}: {positions:?}"
    );
    for packet in [
        "first ASR audio packet sent",
        "terminal ASR audio packet sent",
    ] {
        milestone(
            lines,
            connection,
            turn,
            packet,
            None,
            &["elapsed_ms", "bytes"],
        );
        let (_, packet) = find_milestone(lines, turn, packet);
        assert_eq!(field(packet, "bytes"), Some("2"));
    }
    let (_, tts) = find_milestone(lines, turn, "TTS session started");
    assert_eq!(field(tts, "reused"), Some(reused));
    let (_, first_pcm) = find_milestone(lines, turn, "first audio sent");
    assert_eq!(field(first_pcm, "pcm_samples"), Some("320"));
    let (_, ack) = find_milestone(lines, turn, "playback acknowledged");
    assert_eq!(field(ack, "sent_audio_frames"), Some("6"));
}
