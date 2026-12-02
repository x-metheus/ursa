use std::{path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use futures::{SinkExt, StreamExt, stream};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::{Notify, mpsc},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

const INPUT: &str = "What is the test station reading?";
const OPENING: &str = "I'll look up the reading from the test station.";
const FIRST: &str = "The test station reports 17 degrees.";
const SECOND: &str = "The instrument was calibrated this morning.";
const FOLLOW_UP: &str = "What did you just find?";
const FOLLOW_REPLY: &str = "It read 17 degrees.";
const RESULT: &str = "17 degrees; calibrated this morning";
const BATCH_INPUT: &str = "Read both test stations.";
const CONTINUOUS_INPUT: &str = "Give me two sentences about the test station.";
const SLOW_INPUT: &str = "Read the slow station.";
const SLOW_REPLY: &str = "The slow station reports 17 degrees.";
const SLOW_OPENING: &str = "I'll look up the reading from the slow station.";
const TIMEOUT: Duration = Duration::from_secs(20);

type Device = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[path = "voice_29/asr.rs"]
mod asr;
#[path = "support/asr_ws.rs"]
mod asr_ws;
#[path = "support/profile.rs"]
mod profile;
#[path = "support/tts_ws.rs"]
mod tts_ws;

#[tokio::test]
async fn button_voice_retains_generated_facts_after_interrupt() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let data = fixture.directory.path().join("data");
        assert!(!data.exists());
        scenario(false, &mut fixture).await;
        assert!(data.join("voice-sessions").is_dir());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn button_preserves_completed_tool_while_its_batch_is_pending() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();
        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        record(&mut device, 23).await;
        assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":23}));
        assert!(has_message(
            &fixture.events.recv().await.unwrap()["model"],
            "user",
            BATCH_INPUT
        ));
        for station in ["test", "blocked"] {
            assert_eq!(
                fixture.events.recv().await.unwrap()["mcp"]["arguments"]["station"],
                station
            );
        }

        send(&mut device, json!({"type":"button_down"})).await;
        expect(
            &mut device,
            json!({"type":"interrupted","unconfirmed":[]}),
            false,
        )
        .await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        record(&mut device, 22).await;
        assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":22}));
        let request = fixture.events.recv().await.unwrap();
        assert_tool_exchange(&request["model"]);
        assert!(has_message(&request["model"], "user", BATCH_INPUT));
        let messages = request["model"].as_array().unwrap();
        assert!(messages.iter().any(|message| message["role"] == "tool"
            && message["tool_call_id"] == "call_blocked"
            && message["content"].to_string().contains("outcome unknown")));
        fixture.gates.mcp_tail.notify_one();
        server.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn model_opens_before_tool_and_result_synthesis_overlaps_playback() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();
        let (opening, _) = prepare_slow_station(&mut device, &mut fixture).await;
        fixture.gates.slow_reply.notify_one();

        // Both the tool and the next synthesis advanced while playback was unconfirmed.
        ack(&mut device, opening).await;
        expect(
            &mut device,
            json!({"type":"playback_confirmed","segment":opening}),
            false,
        )
        .await;
        let result = audio(&mut device, false).await;
        assert_ne!(result, opening);
        expect(
            &mut device,
            json!({"type":"segment_end","segment":result}),
            false,
        )
        .await;
        ack(&mut device, result).await;
        expect(
            &mut device,
            json!({"type":"playback_confirmed","segment":result}),
            false,
        )
        .await;
        server.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn streams_multiple_sentences_without_newlines_in_one_spoken_segment() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();
        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        record(&mut device, 25).await;
        assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":25}));
        assert!(has_message(
            &fixture.events.recv().await.unwrap()["model"],
            "user",
            CONTINUOUS_INPUT
        ));

        let segment = tokio::time::timeout(Duration::from_secs(5), audio(&mut device, false))
            .await
            .expect(
                "first PCM should arrive while the model is waiting to emit its second sentence",
            );
        let (first_session, first) = fixture.synthesis.recv().await.unwrap();
        assert_eq!(first, FIRST);
        fixture.gates.second_sentence.notify_one();
        assert_eq!(audio(&mut device, false).await, segment);
        let (second_session, second) = fixture.synthesis.recv().await.unwrap();
        assert_eq!(second_session, first_session);
        assert_eq!(second, format!(" {SECOND}"));

        fixture.gates.model_tail.notify_one();
        expect(
            &mut device,
            json!({"type":"segment_end","segment":segment}),
            false,
        )
        .await;
        ack(&mut device, segment).await;
        expect(
            &mut device,
            json!({"type":"playback_confirmed","segment":segment}),
            false,
        )
        .await;
        ack(&mut device, segment).await;
        expect(
            &mut device,
            json!({"type":"playback_ack_ignored","segment":segment}),
            false,
        )
        .await;
        assert!(fixture.synthesis.try_recv().is_err());
        server.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn button_discards_synthesis_prepared_for_the_next_segment() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();
        let (opening, prepared_session) = prepare_slow_station(&mut device, &mut fixture).await;

        send(&mut device, json!({"type":"button_down"})).await;
        expect(
            &mut device,
            json!({"type":"interrupted","unconfirmed":[opening]}),
            false,
        )
        .await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        fixture.gates.slow_reply.notify_one();
        ack(&mut device, opening).await;
        expect(
            &mut device,
            json!({"type":"playback_ack_ignored","segment":opening}),
            false,
        )
        .await;
        record(&mut device, 22).await;
        assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":22}));
        let request = fixture.events.recv().await.unwrap();
        assert!(has_message(&request["model"], "user", FOLLOW_UP));
        assert!(has_message(&request["model"], "assistant", SLOW_REPLY));
        assert!(has_message(&request["model"], "tool", RESULT));
        let (follow_session, text) = fixture.synthesis.recv().await.unwrap();
        assert_ne!(follow_session, prepared_session);
        assert_eq!(text, FOLLOW_REPLY);
        let frame = receive_audio(&mut device).await;
        assert_eq!(frame.samples, [16384, 16384]);
        let follow = frame.segment;
        assert_ne!(follow, opening);
        expect(
            &mut device,
            json!({"type":"segment_end","segment":follow}),
            false,
        )
        .await;
        ack(&mut device, follow).await;
        expect(
            &mut device,
            json!({"type":"playback_confirmed","segment":follow}),
            false,
        )
        .await;
        server.kill().await.unwrap();
    })
    .await
    .unwrap();
}

async fn prepare_slow_station(device: &mut Device, fixture: &mut Fixture) -> (u64, String) {
    send(device, json!({"type":"button_down"})).await;
    expect(device, json!({"type":"recording"}), false).await;
    record(device, 24).await;
    assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":24}));
    let first_request = fixture.events.recv().await.unwrap();
    assert!(has_message(&first_request["model"], "user", SLOW_INPUT));
    let (opening_session, text) = fixture.synthesis.recv().await.unwrap();
    assert_eq!(text, SLOW_OPENING);
    let opening = audio(device, false).await;
    fixture.gates.slow_opening.notify_one();
    let tool = fixture.events.recv().await.unwrap();
    assert_eq!(tool["mcp"]["arguments"]["station"], "slow");
    expect(
        device,
        json!({"type":"segment_end","segment":opening}),
        false,
    )
    .await;
    fixture.gates.mcp_tail.notify_one();
    let completed_tool_context = fixture.events.recv().await.unwrap();
    assert!(has_message(
        &completed_tool_context["model"],
        "assistant",
        SLOW_OPENING
    ));
    assert!(has_message(
        &completed_tool_context["model"],
        "tool",
        RESULT
    ));
    let (prepared_session, text) = fixture.synthesis.recv().await.unwrap();
    assert_eq!(text, SLOW_REPLY);
    assert_ne!(prepared_session, opening_session);
    (opening, prepared_session)
}

#[tokio::test]
async fn production_voice_connection_exchanges_heartbeats_while_idle() {
    tokio::time::timeout(TIMEOUT, async {
        let fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();

        let probe = b"ursa".as_slice().into();
        device.send(Message::Ping(probe)).await.unwrap();
        assert_eq!(
            device.next().await.unwrap().unwrap(),
            Message::Pong(b"ursa".as_slice().into())
        );
        assert!(matches!(
            device.next().await.unwrap().unwrap(),
            Message::Ping(_)
        ));
        device.flush().await.unwrap();

        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        server.kill().await.unwrap();
    })
    .await
    .expect("the production Voice Server should exchange idle heartbeats");
}

#[tokio::test]
async fn agent_starts_without_voice_configuration() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let mut agent = fixture.command();
        for route in ["TRANSCRIBE", "SYNTHESIZE"] {
            for setting in ["PROVIDER", "BASE_URL", "MODEL"] {
                agent.env_remove(format!("URSA_{route}_{setting}"));
            }
        }
        agent
            .env_remove("URSA_PROVIDER_TEST_TTS_API_KEY")
            .env_remove("URSA_PROVIDER_TEST_TTS_KIND")
            .env("URSA_BIND_ADDR", "invalid voice bind");
        let output = agent
            .args(["--agent-only", FOLLOW_UP])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            FOLLOW_REPLY
        );
        let request = fixture.events.recv().await.unwrap();
        assert!(has_message(&request["model"], "user", FOLLOW_UP));
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "formal #29 acceptance run by the maintainer"]
async fn maintainer_acceptance_29() {
    tokio::time::timeout(TIMEOUT, async {
        scenario(true, &mut Fixture::start().await).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interrupted_history_survives_voice_server_restart_and_device_reconnect() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        scenario(false, &mut fixture).await;

        let (mut server, url) = fixture.voice().await;
        for connection in 1..=2 {
            let (mut device, _) = connect_async(&url).await.unwrap();
            send(&mut device, json!({"type":"button_down"})).await;
            expect(&mut device, json!({"type":"recording"}), false).await;
            record(&mut device, 22).await;
            assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":22}));
            let request = fixture.events.recv().await.unwrap();
            let messages = &request["model"];
            assert!(has_message(messages, "user", INPUT));
            assert!(has_message(messages, "assistant", OPENING));
            assert!(has_message(messages, "assistant", SECOND));
            assert_tool_exchange(messages);
            let follow_ups: usize = messages.as_array().unwrap().iter()
                .filter(|message| message["role"] == "user")
                .map(|message| message["content"].to_string().matches(FOLLOW_UP).count())
                .sum();
            assert_eq!(follow_ups, connection + 1, "{messages}");
            assert!(!messages.to_string().contains("obsolete model tail"));
            device.close(None).await.unwrap();
        }
        server.kill().await.unwrap();
        println!("{}", json!({"voice_process_restarted":true,"device_connections_after_restart":2,"persisted": ["accepted input", "both generated segments", "paired MCP call and result"]}));
    })
    .await
    .unwrap();
}

async fn scenario(report: bool, fixture: &mut Fixture) {
    let (mut server, url) = fixture.voice().await;
    let (mut device, _) = connect_async(url).await.unwrap();

    device
        .send(Message::Binary(vec![99, 0].into()))
        .await
        .unwrap();
    send(&mut device, json!({"type":"button_up"})).await;
    send(&mut device, json!({"type":"button_down"})).await;
    expect(&mut device, json!({"type":"recording"}), report).await;
    record(&mut device, 21).await;

    let first_recording = fixture.events.recv().await.unwrap();
    assert_eq!(first_recording, json!({"asr":21}));
    if report {
        println!("{first_recording}");
    }
    let first_request = fixture.events.recv().await.unwrap();
    assert!(has_message(&first_request["model"], "user", INPUT));
    assert!(
        first_request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["function"]["name"] == "station_reading")
    );
    let tool = fixture.events.recv().await.unwrap();
    assert_eq!(tool["mcp"]["name"], "station_reading");
    assert_eq!(tool["mcp"]["arguments"], json!({"station":"test"}));
    let tool_context = fixture.events.recv().await.unwrap();
    let result = assert_tool_exchange(&tool_context["model"]);
    if report {
        println!(
            "{}",
            json!({"wire_tool_call":tool["mcp"], "tool_result":result})
        );
    }

    let first = audio(&mut device, report).await;
    expect(
        &mut device,
        json!({"type":"segment_end","segment":first}),
        report,
    )
    .await;
    ack(&mut device, first).await;
    expect(
        &mut device,
        json!({"type":"playback_confirmed","segment":first}),
        report,
    )
    .await;
    let second = audio(&mut device, report).await;
    assert_ne!(first, second);

    send(&mut device, json!({"type":"button_down"})).await;
    expect(
        &mut device,
        json!({"type":"interrupted","unconfirmed":[second]}),
        report,
    )
    .await;
    expect(&mut device, json!({"type":"recording"}), report).await;
    // Deliver the old ack after interruption, while the earlier audio and model tails are gated.
    ack(&mut device, second).await;
    expect(
        &mut device,
        json!({"type":"playback_ack_ignored","segment":second}),
        report,
    )
    .await;
    fixture.gates.tts_tail.notify_one();
    if report {
        println!("{}", json!({"released_obsolete_audio_tail":second}));
    }
    record(&mut device, 22).await;

    let next_recording = fixture.events.recv().await.unwrap();
    assert_eq!(next_recording, json!({"asr":22}));
    if report {
        println!("{next_recording}");
    }
    // The previous Rig SSE response is still open and gated when this request arrives.
    let follow_request = fixture.events.recv().await.unwrap();
    let context = &follow_request["model"];
    assert!(has_message(context, "user", INPUT));
    assert!(has_message(context, "assistant", OPENING));
    assert!(has_message(context, "assistant", SECOND));
    assert_tool_exchange(context);
    assert!(has_message(context, "user", FOLLOW_UP));
    let request_text = context.to_string();
    assert!(
        request_text.contains(&format!("Segment {first}: playback confirmed")),
        "{context}"
    );
    assert!(
        request_text.contains(&format!("Segment {second}: playback unconfirmed")),
        "{context}"
    );
    for (segment, ordinal) in [(first, 1), (second, 2)] {
        let (_, after_id) = request_text
            .split_once(&format!("Segment {segment}:"))
            .unwrap();
        let (fact, _) = after_id.split_once(')').unwrap();
        assert!(
            fact.ends_with(&format!(", spoken reply {ordinal}")),
            "{fact}"
        );
    }
    assert!(!request_text.contains("obsolete model tail"));
    if report {
        println!(
            "{}",
            json!({"follow_up_model_messages":context,"old_model_tail_still_gated":true})
        );
    }
    fixture.gates.model_tail.notify_one();

    let next = audio(&mut device, report).await;
    assert_ne!(first, next);
    assert_ne!(second, next);
    expect(
        &mut device,
        json!({"type":"segment_end","segment":next}),
        report,
    )
    .await;
    // Replay the old ack again while a new segment is eligible for acknowledgment.
    ack(&mut device, second).await;
    expect(
        &mut device,
        json!({"type":"playback_ack_ignored","segment":second}),
        report,
    )
    .await;
    ack(&mut device, next).await;
    expect(
        &mut device,
        json!({"type":"playback_confirmed","segment":next}),
        report,
    )
    .await;
    server.kill().await.unwrap();
    if report {
        println!("{}", json!({"issue":29,"result":"passed"}));
    }
}

fn has_message(messages: &Value, role: &str, text: &str) -> bool {
    messages
        .as_array()
        .unwrap()
        .iter()
        .any(|message| message["role"] == role && message["content"].to_string().contains(text))
}

fn assert_tool_exchange(messages: &Value) -> &Value {
    let messages = messages.as_array().unwrap();
    let call = messages
        .iter()
        .flat_map(|msg| msg["tool_calls"].as_array().into_iter().flatten())
        .find(|call| call["id"] == "call_station")
        .unwrap();
    assert_eq!(call["function"]["name"], "station_reading");
    assert_eq!(
        serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap()).unwrap(),
        json!({"station":"test"})
    );
    let result = messages
        .iter()
        .find(|msg| msg["role"] == "tool" && msg["tool_call_id"] == "call_station")
        .expect("model context carries the MCP result");
    assert!(result["content"].to_string().contains(RESULT));
    result
}

async fn record(device: &mut Device, sample: u8) {
    device
        .send(Message::Binary(vec![sample, 0].into()))
        .await
        .unwrap();
    send(device, json!({"type":"button_up"})).await;
}

async fn send(device: &mut Device, event: Value) {
    device
        .send(Message::Text(event.to_string().into()))
        .await
        .unwrap();
}

async fn ack(device: &mut Device, segment: u64) {
    send(device, json!({"type":"playback_ack","segment":segment})).await;
}

async fn receive_voice_frame(device: &mut Device) -> Message {
    loop {
        match device.next().await.unwrap().unwrap() {
            Message::Ping(_) => device.flush().await.unwrap(),
            Message::Pong(_) => {}
            voice => return voice,
        }
    }
}

async fn receive(device: &mut Device, report: bool) -> Value {
    let wire = receive_voice_frame(device).await;
    let event: Value = serde_json::from_str(wire.to_text().unwrap()).unwrap();
    if report {
        println!("{event}");
    }
    event
}

async fn expect(device: &mut Device, expected: Value, report: bool) {
    assert_eq!(receive(device, report).await, expected);
}

async fn receive_audio(device: &mut Device) -> protocol::voice::DownlinkAudio {
    let wire = receive_voice_frame(device).await;
    let Message::Binary(bytes) = wire else {
        panic!("expected binary PCM for the Spoken segment, got {wire:?}");
    };
    protocol::voice::DownlinkAudio::decode(&bytes).unwrap()
}

async fn audio(device: &mut Device, report: bool) -> u64 {
    let audio = receive_audio(device).await;
    if report {
        println!(
            "Spoken segment {} with {} PCM samples",
            audio.segment,
            audio.samples.len()
        );
    }
    audio.segment
}

#[derive(Default)]
struct Gates {
    model_tail: Notify,
    slow_opening: Notify,
    slow_reply: Notify,
    second_sentence: Notify,
    tts_tail: Arc<Notify>,
    mcp_tail: Notify,
}

struct Fixture {
    directory: tempfile::TempDir,
    address: String,
    gates: Arc<Gates>,
    events: mpsc::UnboundedReceiver<Value>,
    synthesis: mpsc::UnboundedReceiver<(String, String)>,
    asr: asr_ws::Fixture,
    tts: tts_ws::Fixture,
}

impl Fixture {
    async fn start() -> Self {
        let gates = Arc::new(Gates::default());
        let (tx, events) = mpsc::unbounded_channel();
        let (synthesis_tx, synthesis) = mpsc::unbounded_channel();
        let tts_gates = gates.clone();
        let tts = tts_ws::Fixture::start(
            move |id, text| synthesis_tx.send((id.to_owned(), text.to_owned())).is_ok(),
            move |text| {
                assert!(
                    [
                        OPENING,
                        FIRST,
                        SECOND,
                        FOLLOW_REPLY,
                        SLOW_OPENING,
                        SLOW_REPLY
                    ]
                    .contains(&text.trim()),
                    "unexpected synthesis {text}"
                );
                let pcm = if text == FOLLOW_REPLY {
                    vec![0, 64, 0, 64]
                } else {
                    vec![1, 0, 2, 0]
                };
                let tail = (text == SECOND).then(|| tts_ws::Tail {
                    release: tts_gates.tts_tail.clone(),
                    pcm: Some(pcm.clone()),
                });
                tts_ws::Reply { pcm, tail }
            },
        )
        .await;
        let asr_events = tx.clone();
        let asr = asr_ws::Fixture::start(move |pcm| transcribe(&asr_events, pcm)).await;
        let mcp_events = tx.clone();
        let model_gates = gates.clone();
        let mcp_gates = gates.clone();
        let app = Router::new()
            .route(
                "/chat/completions",
                post(move |body| model(tx.clone(), model_gates.clone(), body)),
            )
            .route(
                "/mcp",
                post(move |body| mcp(mcp_events.clone(), mcp_gates.clone(), body)),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            directory: tempfile::tempdir().unwrap(),
            address,
            gates,
            events,
            synthesis,
            asr,
            tts,
        }
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(PathBuf::from(env!("CARGO_BIN_EXE_server")));
        cmd.current_dir(self.directory.path())
            .env_clear()
            .env("URSA_PROVIDER_TEST_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_KIND", "volc_agent_plan")
            .env("URSA_PROVIDER_TEST_TTS_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_TTS_KIND", "volc_agent_plan")
            .env("URSA_TEXT_PROVIDER", "test")
            .env("URSA_TEXT_BASE_URL", &self.address)
            .env("URSA_TEXT_MODEL", "fixture")
            .env("URSA_TRANSCRIBE_PROVIDER", "test_asr")
            .env("URSA_TRANSCRIBE_BASE_URL", &self.asr.url)
            .env("URSA_TRANSCRIBE_MODEL", "fixture")
            .env("URSA_SYNTHESIZE_PROVIDER", "test_tts")
            .env("URSA_SYNTHESIZE_BASE_URL", &self.tts.url)
            .env("URSA_SYNTHESIZE_MODEL", "fixture")
            .env("URSA_MCP_URL", format!("{}/mcp", self.address))
            .env("URSA_BIND_ADDR", "127.0.0.1:0")
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        cmd
    }

    async fn voice(&self) -> (Child, String) {
        Self::start_voice(self.command()).await
    }

    async fn start_voice(mut command: Command) -> (Child, String) {
        let mut child = command.spawn().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let address = stdout
            .next_line()
            .await
            .unwrap()
            .expect("voice listening address");
        (child, address)
    }
}

fn transcribe(events: &mpsc::UnboundedSender<Value>, pcm: &[u8]) -> &'static str {
    let [sample, 0] = pcm else {
        panic!("unexpected PCM {pcm:?}");
    };
    events.send(json!({"asr":sample})).unwrap();
    match sample {
        21 => INPUT,
        22 => FOLLOW_UP,
        23 => BATCH_INPUT,
        24 => SLOW_INPUT,
        25 => CONTINUOUS_INPUT,
        _ => panic!("unexpected PCM sample {sample}"),
    }
}

async fn model(
    events: mpsc::UnboundedSender<Value>,
    gates: Arc<Gates>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(response) = profile::no_profile_edits(&body) {
        return response;
    }
    assert_eq!(body["stream"], true);
    let messages = &body["messages"];
    events
        .send(json!({"model":messages,"tools":body["tools"]}))
        .unwrap();
    let chunk = |delta: Value, finish_reason: Option<&str>| {
        format!(
            "data: {}\n\n",
            json!({
                "id":"fixture", "object":"chat.completion.chunk", "created":1, "model":"fixture",
                "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]
            })
        )
    };
    let done = "data: [DONE]\n\n";
    if has_message(messages, "user", SLOW_INPUT) && !has_message(messages, "tool", RESULT) {
        let opening = chunk(json!({"role":"assistant","content":SLOW_OPENING}), None);
        let call = chunk(
            json!({"tool_calls":[{"index":0,"id":"call_station","type":"function",
            "function":{"name":"station_reading","arguments":"{\"station\":\"slow\"}"}}]}),
            None,
        );
        let finish = chunk(json!({}), Some("tool_calls"));
        return (
            [("content-type", "text/event-stream")],
            body_stream(vec![opening], async move {
                gates.slow_opening.notified().await;
                format!("{call}{finish}{done}")
            }),
        )
            .into_response();
    }
    let (head, tail) = if has_message(messages, "user", FOLLOW_UP) {
        (
            vec![chunk(
                json!({"role":"assistant","content":FOLLOW_REPLY}),
                None,
            )],
            format!("{}{done}", chunk(json!({}), Some("stop"))),
        )
    } else if has_message(messages, "tool", RESULT) && has_message(messages, "user", SLOW_INPUT) {
        let result = chunk(json!({"role":"assistant","content":SLOW_REPLY}), None);
        let end = format!("{}{done}", chunk(json!({}), Some("stop")));
        return (
            [("content-type", "text/event-stream")],
            body_stream(vec![result], async move {
                gates.slow_reply.notified().await;
                end
            }),
        )
            .into_response();
    } else if has_message(messages, "tool", RESULT) {
        let second = chunk(
            json!({"role":"assistant","content":format!("{SECOND}\n")}),
            None,
        );
        let tail = format!(
            "{}{done}",
            chunk(json!({"content":" obsolete model tail."}), Some("stop"))
        );
        return (
            [("content-type", "text/event-stream")],
            body_stream(vec![second], async move {
                gates.model_tail.notified().await;
                tail
            }),
        )
            .into_response();
    } else if has_message(messages, "user", CONTINUOUS_INPUT) {
        let first = chunk(
            json!({"role":"assistant","content":format!(" \t{FIRST} ")}),
            None,
        );
        let second = chunk(json!({"content":format!("{SECOND}  ")}), None);
        let tail = format!("{}{done}", chunk(json!({"content":"  "}), Some("stop")));
        let second_gates = gates.clone();
        let chunks = stream::iter([first])
            .chain(stream::once(async move {
                second_gates.second_sentence.notified().await;
                second
            }))
            .chain(stream::once(async move {
                gates.model_tail.notified().await;
                tail
            }));
        return (
            [("content-type", "text/event-stream")],
            Body::from_stream(chunks.map(Ok::<_, std::io::Error>)),
        )
            .into_response();
    } else {
        let mut calls = vec![json!({"index":0,"id":"call_station","type":"function",
            "function":{"name":"station_reading","arguments":"{\"station\":\"test\"}"}})];
        if has_message(messages, "user", BATCH_INPUT) {
            calls.push(json!({"index":1,"id":"call_blocked","type":"function",
                "function":{"name":"station_reading","arguments":"{\"station\":\"blocked\"}"}}));
        }
        let mut head = Vec::new();
        if has_message(messages, "user", INPUT) {
            head.push(chunk(json!({"role":"assistant","content":OPENING}), None));
        }
        head.push(chunk(json!({"role":"assistant","tool_calls":calls}), None));
        (
            head,
            format!("{}{done}", chunk(json!({}), Some("tool_calls"))),
        )
    };
    (
        [("content-type", "text/event-stream")],
        body_stream(head, std::future::ready(tail)),
    )
        .into_response()
}

async fn mcp(
    events: mpsc::UnboundedSender<Value>,
    gates: Arc<Gates>,
    Json(request): Json<Value>,
) -> Response {
    let result = match request["method"].as_str().unwrap() {
        "initialize" => json!({"protocolVersion":request["params"]["protocolVersion"],
            "capabilities":{"tools":{}}, "serverInfo":{"name":"station-fixture","version":"1"}}),
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => {
            json!({"tools":[{"name":"station_reading","description":"Read the fixture station",
            "inputSchema":{"type":"object","properties":{"station":{"type":"string"}},"required":["station"]}}]})
        }
        "tools/call" => {
            events.send(json!({"mcp":request["params"]})).unwrap();
            if matches!(
                request["params"]["arguments"]["station"].as_str(),
                Some("blocked" | "slow")
            ) {
                gates.mcp_tail.notified().await;
            }
            json!({"content":[{"type":"text","text":RESULT}],"isError":false})
        }
        other => panic!("unexpected MCP call {other}"),
    };
    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
}

fn body_stream(head: Vec<String>, tail: impl Future<Output = String> + Send + 'static) -> Body {
    Body::from_stream(
        stream::iter(head)
            .chain(stream::once(tail))
            .map(Ok::<_, std::io::Error>),
    )
}
