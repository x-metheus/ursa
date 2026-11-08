//! Real WebSocket regression seam for presentation lifetime and Job queries.
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};

use crate::{CompletionEvent, SessionDoubles};

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
const RESULT: &str = "第一项已经查到。第二项已经查到。第三项已经查到。";
const NEW_REPLY: &str = "现在说新话题。";
static NEXT_FIXTURE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
const FRESH_REPLY: &str = "重新说明完整查询结论。";

struct Fixture {
    dir: std::path::PathBuf,
    bound: crate::BoundSession,
    doubles: SessionDoubles,
    release: Arc<Notify>,
    started: Arc<Notify>,
    queried: mpsc::UnboundedReceiver<(Value, Value)>,
}
impl Fixture {
    async fn new(inline: bool, progress: bool) -> Self {
        Self::with_recording(inline, progress, false).await
    }
    async fn with_recording(inline: bool, progress: bool, stage: bool) -> Self {
        Self::with_result(inline, progress, stage, RESULT).await
    }
    async fn with_result(inline: bool, progress: bool, stage: bool, result: &'static str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "ursa-playback-ended-{}-{}-{}",
            std::process::id(),
            NEXT_FIXTURE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let release = Arc::new(Notify::new());
        let started = Arc::new(Notify::new());
        let (queried_tx, queried) = mpsc::unbounded_channel();
        let job_release = release.clone();
        let job_started = started.clone();
        let model_dir = dir.clone();
        let doubles = SessionDoubles {
            transcribe: crate::sync1(|pcm: Arc<[i16]>| {
                Ok(if pcm.contains(&8_000) {
                    "开始查询"
                } else if pcm.contains(&12_000) {
                    "新话题"
                } else if pcm.contains(&20_000) {
                    "遗忘旧内容"
                } else {
                    "再次询问结果"
                }
                .to_owned())
            }),
            complete: Arc::new(move |input, view| {
                let release = job_release.clone();
                let started = job_started.clone();
                let queried = queried_tx.clone();
                let dir = model_dir.clone();
                Box::pin(futures::stream::once(async move {
                    let reply = match input.as_str() {
                        "后台查询" => {
                            if progress {
                                view.jobs()
                                    .call(json!({"action":"progress", "facts":"正在核对信息。"}))
                                    .await?;
                            }
                            started.notify_one();
                            release.notified().await;
                            result.to_owned()
                        }
                        "开始查询" => {
                            if stage {
                                assert_eq!(
                                    view.write(crate::TextTarget::Persona, "确认后的人格"),
                                    crate::WriteOutcome::Staged
                                );
                                assert_eq!(
                                    view.write(crate::TextTarget::Profile, "确认后的档案"),
                                    crate::WriteOutcome::Staged
                                );
                                view.tasks().call(json!({"action":"create", "schedule":"in 1h", "prompt":"确认后的任务"}))?;
                            }
                            let job = view
                                .jobs()
                                .call(json!({"action":"start", "goal":"后台查询"}))
                                .await?;
                            if inline {
                                let done = view
                                    .jobs()
                                    .call(json!({"action":"get", "id":job["id"]}))
                                    .await?;
                                assert_eq!(done["status"], "succeeded");
                                done["result"].as_str().unwrap().to_owned()
                            } else {
                                "任务已经接下。".to_owned()
                            }
                        }
                        "遗忘旧内容" => {
                            started.notify_one();
                            release.notified().await;
                            assert_eq!(
                                recorded(&dir)["sources"][0]["reply"],
                                "",
                                "forget begins while the old ACK is still pending"
                            );
                            std::fs::remove_dir(dir.join("memory.tmp")).unwrap();
                            let forgotten = view
                                .memory()
                                .call(json!({"action":"forget", "source_ids":["source-1"]}))
                                .await?;
                            queried.send((Value::Null, forgotten)).unwrap();
                            NEW_REPLY.to_owned()
                        }
                        "新话题" => NEW_REPLY.to_owned(),
                        "再次询问结果" => {
                            let job = view
                                .jobs()
                                .call(json!({"action":"get", "id":"job-1"}))
                                .await?;
                            let memory = view
                                .memory()
                                .call(json!({"action":"recall", "source_ids":[if inline {"source-1"} else {"source-2"}]}))
                                .await?;
                            queried.send((job, memory)).unwrap();
                            FRESH_REPLY.to_owned()
                        }
                        other => panic!("unexpected model input {other}"),
                    };
                    Ok(CompletionEvent::Text(reply))
                }))
            }),
            synthesize: crate::sync3(|text: String, _: String, _: u64| {
                let sample = match text.as_str() {
                    "好的。" => 0x1212,
                    "第一项已经查到。" => 0x1111,
                    "第二项已经查到。" => 0x2222,
                    "第三项已经查到。" => 0x3333,
                    NEW_REPLY => 0x4444,
                    FRESH_REPLY => 0x5555,
                    "任务已经接下。" => 0x6666,
                    "正在核对信息。" => 0x7777,
                    other => panic!("unexpected speech {other}"),
                };
                Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: crate::Summarize::unmeasured(crate::sync4(|_, _, _, _| {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })),
        };
        // This fixture blocks `memory.tmp` and reads `memory.json` to observe
        // the legacy file backend, so it starts on that backend explicitly.
        crate::memory::seed_json_store(&dir).unwrap();
        let bound = crate::bind(doubles.clone(), &dir, "127.0.0.1:0")
            .await
            .unwrap();
        Self {
            dir,
            bound,
            doubles,
            release,
            started,
            queried,
        }
    }
    async fn connect(&self) -> Socket {
        tokio_tungstenite::connect_async(format!("ws://{}", self.bound.local_addr))
            .await
            .unwrap()
            .0
    }
    async fn finish(self) {
        self.bound.shutdown().await;
        std::fs::remove_dir_all(self.dir).unwrap();
    }
}
fn frame(sample: i16) -> Vec<u8> {
    (0..protocol::SAMPLES_PER_FRAME)
        .flat_map(|_| sample.to_le_bytes())
        .collect()
}
async fn send(socket: &mut Socket, text: &str) {
    socket
        .send(Message::Text(text.to_owned().into()))
        .await
        .unwrap();
}
async fn say(socket: &mut Socket, sample: i16) {
    send(socket, protocol::INTERRUPT_TEXT).await;
    utterance(socket, sample).await;
}
async fn utterance(socket: &mut Socket, sample: i16) {
    for _ in 0..20 {
        socket
            .send(Message::Binary(frame(sample).into()))
            .await
            .unwrap();
    }
    for _ in 0..(crate::STOP_SILENCE.as_millis() / 20) {
        socket.send(Message::Binary(frame(0).into())).await.unwrap();
    }
    send(socket, protocol::FINISH_TEXT).await;
}
async fn response(socket: &mut Socket) -> (Vec<u64>, u64, Vec<Vec<u8>>) {
    timeout(Duration::from_secs(3), async {
        let mut segments = Vec::new();
        let mut audio = Vec::new();
        loop {
            match socket.next().await.expect("open session").unwrap() {
                Message::Binary(bytes) => audio.push(bytes.to_vec()),
                Message::Text(text) => {
                    if let Some(id) = protocol::parse_segment_end(&text) {
                        segments.push(id);
                    }
                    if let Some(id) = protocol::parse_audio_end(&text) {
                        return (segments, id, audio);
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("response must finish")
}
async fn clear(socket: &mut Socket) {
    timeout(Duration::from_secs(3), async {
        loop {
            if matches!(socket.next().await.unwrap().unwrap(), Message::Text(text) if text == protocol::clear_text()) { return; }
        }
    }).await.expect("interrupt must clear immediately");
}
async fn quiet(socket: &mut Socket) {
    assert!(
        timeout(Duration::from_millis(300), async {
            loop {
                match socket.next().await.expect("open idle session").unwrap() {
                    Message::Binary(_) => return,
                    Message::Text(text) if protocol::parse_audio_end(&text).is_some() => return,
                    _ => {}
                }
            }
        })
        .await
        .is_err(),
        "an ended presentation must never replay when idle"
    );
}

#[tokio::test]
async fn dedicated_result_interruption_ends_presentation_and_preserves_complete_query() {
    ended_result(false, 2, false).await;
}

#[tokio::test]
async fn inline_result_interruption_ends_presentation_and_preserves_complete_query() {
    ended_result(true, 2, false).await;
}

#[tokio::test]
async fn dedicated_result_interrupted_before_first_ack_is_not_offered_again() {
    ended_result(false, 0, false).await;
}

#[tokio::test]
async fn inline_result_interrupted_before_first_ack_is_not_offered_again() {
    ended_result(true, 0, false).await;
}

#[tokio::test]
async fn late_dedicated_confirmation_records_original_source_without_replay() {
    ended_result(false, 2, true).await;
}

#[tokio::test]
async fn late_inline_confirmation_records_original_source_without_replay() {
    ended_result(true, 2, true).await;
}

#[tokio::test]
async fn late_final_confirmation_records_all_interrupted_sentences_without_replay() {
    ended_result(false, 3, true).await;
    ended_result(true, 3, true).await;
}

async fn ended_result(inline: bool, heard: usize, late: bool) {
    let mut fixture = Fixture::new(inline, false).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    if !inline {
        let (_, id, audio) = response(&mut socket).await;
        assert_eq!(audio, [frame(0x6666)]);
        send(&mut socket, &protocol::played_text(id)).await;
    }
    fixture.release.notify_one();
    let (segments, original_final_id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x1111), frame(0x2222), frame(0x3333)]);
    let heard_id = if heard == segments.len() {
        original_final_id
    } else {
        segments[heard.saturating_sub(1)]
    };
    if heard > 0 && !late {
        send(&mut socket, &protocol::played_text(heard_id)).await;
    }
    send(&mut socket, protocol::INTERRUPT_TEXT).await;
    clear(&mut socket).await;
    // A duplicate confirmation after clear can only affect the old source.
    if heard > 0 {
        send(&mut socket, &protocol::played_text(heard_id)).await;
    }
    utterance(&mut socket, 12_000).await;
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(
        audio,
        [frame(0x4444)],
        "old audio cannot enter the next reply"
    );
    send(&mut socket, &protocol::played_text(original_final_id)).await;
    send(&mut socket, &protocol::played_text(id)).await;
    quiet(&mut socket).await;
    say(&mut socket, 16_000).await;
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(
        audio,
        [frame(0x5555)],
        "a fresh question gets a fresh answer"
    );
    let (job, memory) = timeout(Duration::from_secs(3), fixture.queried.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job["status"], "succeeded");
    assert_eq!(job["result"], RESULT);
    let source = memory["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|source| source["state"] == "interrupted")
        .expect("original interrupted source retained");
    assert_eq!(
        source["reply"],
        match heard {
            0 => "",
            3 => RESULT,
            _ => "第一项已经查到。第二项已经查到。",
        }
    );
    if inline {
        assert_eq!(source["heard"], "开始查询");
    }
    send(&mut socket, &protocol::played_text(id)).await;
    quiet(&mut socket).await;
    fixture.finish().await;
}

#[tokio::test]
async fn interrupting_progress_keeps_job_running_and_offers_its_final_result_once() {
    let fixture = Fixture::new(false, true).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x6666)]);
    send(&mut socket, &protocol::played_text(id)).await;
    let (_, _, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x7777)]);
    send(&mut socket, protocol::INTERRUPT_TEXT).await;
    clear(&mut socket).await;
    utterance(&mut socket, 12_000).await;
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x4444)]);
    send(&mut socket, &protocol::played_text(id)).await;
    quiet(&mut socket).await;
    // The background model remains alive across the interruption. Its first
    // final result is still due even though the progress presentation ended.
    fixture.release.notify_one();
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x1111), frame(0x2222), frame(0x3333)]);
    send(&mut socket, &protocol::played_text(id)).await;
    quiet(&mut socket).await;
    fixture.finish().await;
}

#[tokio::test]
async fn ended_result_does_not_restart_on_any_connection_or_server_open() {
    for (inline, heard, interrupt) in [
        (false, 0, false),
        (true, 0, false),
        (false, 2, true),
        (true, 2, true),
    ] {
        let mut fixture = Fixture::new(inline, false).await;
        let mut socket = fixture.connect().await;
        say(&mut socket, 8_000).await;
        timeout(Duration::from_secs(3), fixture.started.notified())
            .await
            .unwrap();
        if !inline {
            let (_, id, _) = response(&mut socket).await;
            send(&mut socket, &protocol::played_text(id)).await;
        }
        fixture.release.notify_one();
        let (segments, _, audio) = response(&mut socket).await;
        assert_eq!(audio.len(), 3);
        if heard > 0 {
            send(&mut socket, &protocol::played_text(segments[heard - 1])).await;
        }
        if interrupt {
            send(&mut socket, protocol::INTERRUPT_TEXT).await;
            clear(&mut socket).await;
        }
        socket.close(None).await.unwrap();
        let mut other = fixture.connect().await;
        quiet(&mut other).await;
        other.close(None).await.unwrap();
        fixture.bound.shutdown().await;
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        let mut reconnected = fixture.connect().await;
        quiet(&mut reconnected).await;
        say(&mut reconnected, 16_000).await;
        let (_, id, audio) = response(&mut reconnected).await;
        assert_eq!(audio, [frame(0x5555)]);
        let (job, _) = fixture.queried.recv().await.unwrap();
        assert_eq!(job["result"], RESULT);
        send(&mut reconnected, &protocol::played_text(id)).await;
        quiet(&mut reconnected).await;
        fixture.finish().await;
    }
}

fn legacy_job(id: &str, status: &str) -> Value {
    json!({"id":id,"goal":"后台查询","status":status,"created_at":10,
        "started_at":20,"finished_at":if status == "succeeded" {Some(100)} else {None},
        "result":if status == "succeeded" {Some(RESULT)} else {None},"error":null})
}
fn legacy_source(at: u64, state: &str, heard: &str, reply: &str, job: Option<&str>) -> Value {
    json!({"id":"source-1","at_ms":at,"heard":heard,"reply":reply,"revision":1,
        "state":state,"job":job,"segments":if reply.is_empty() {json!([])}
        else {json!([{"text":reply,"at_ms":at,"jobs":["job-1"],"result_prefixes":[reply]}])}})
}
fn seed_legacy(dir: &std::path::Path, remaining: &str, sources: Vec<Value>, running: bool) {
    let mut jobs = vec![legacy_job("job-1", "succeeded")];
    if running {
        jobs.push(legacy_job("job-2", "running"));
    }
    std::fs::write(
        dir.join("jobs.json"),
        serde_json::to_vec(&json!({
            "next_id":jobs.len(),"jobs":jobs,"deliveries":[{"job":"job-1","remaining":remaining}]
        }))
        .unwrap(),
    )
    .unwrap();
    let observations = if sources.first().is_some_and(|source| source["reply"] != "") {
        json!([{"id":"observation-1","text":"已经确认前两项","kind":"event",
            "source_ids":["source-1"],"at_ms":200}])
    } else {
        json!([])
    };
    std::fs::write(dir.join("memory.json"), serde_json::to_vec(&json!({
        "schema_version":3,"next_id":sources.len()+1,"generation":0,"sources":sources,
        "observed":if sources.is_empty() {json!([])} else {json!(["source-1"])},"observations":observations,"reflection":"保留的观察关联",
        "profile_sources":[],"profile_commit":null
    })).unwrap()).unwrap();
}

#[tokio::test]
async fn legacy_started_presentations_keep_results_sources_and_observations_without_resuming() {
    for (heard, reply, remaining) in [
        ("", "", RESULT),
        ("", "第一项已经查到。第二项已经查到。", "第三项已经查到。"),
        (
            "开始查询",
            "第一项已经查到。第二项已经查到。",
            "第三项已经查到。",
        ),
    ] {
        let mut fixture = Fixture::new(true, false).await;
        fixture.bound.shutdown().await;
        seed_legacy(
            &fixture.dir,
            remaining,
            vec![legacy_source(
                if heard.is_empty() { 200 } else { 5 },
                "in_progress",
                heard,
                reply,
                Some("job-1"),
            )],
            false,
        );
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        let mut socket = fixture.connect().await;
        quiet(&mut socket).await;
        let mut other = fixture.connect().await;
        quiet(&mut other).await;
        other.close(None).await.unwrap();
        // The original socket was permanently replaced, not promoted again.
        let mut socket = fixture.connect().await;
        say(&mut socket, 16_000).await;
        let (_, id, audio) = response(&mut socket).await;
        assert_eq!(audio, [frame(0x5555)]);
        let (job, memory) = fixture.queried.recv().await.unwrap();
        assert_eq!(job["result"], RESULT);
        assert_eq!(memory["sources"][0]["id"], "source-1");
        assert_eq!(memory["sources"][0]["reply"], reply);
        assert_eq!(memory["sources"][0]["state"], "restarted");
        let persisted: Value =
            serde_json::from_slice(&std::fs::read(fixture.dir.join("memory.json")).unwrap())
                .unwrap();
        if !reply.is_empty() {
            assert_eq!(
                persisted["observations"][0]["source_ids"],
                json!(["source-1"])
            );
        }
        send(&mut socket, &protocol::played_text(id)).await;
        quiet(&mut socket).await;
        fixture.bound.shutdown().await;
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        quiet(&mut fixture.connect().await).await;
        fixture.finish().await;
    }
}

#[tokio::test]
async fn legacy_never_offered_final_result_survives_progress_and_ordinary_query_sources() {
    for source in [
        None,
        Some(legacy_source(50, "interrupted", "", "", Some("job-1"))),
        Some(legacy_source(200, "completed", "问进度", "", None)),
        Some(legacy_source(5, "completed", "以前的话题", "", None)),
    ] {
        let mut fixture = Fixture::new(true, false).await;
        fixture.bound.shutdown().await;
        seed_legacy(&fixture.dir, RESULT, source.into_iter().collect(), false);
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        let mut socket = fixture.connect().await;
        let (_, id, audio) = response(&mut socket).await;
        assert_eq!(audio, [frame(0x1111), frame(0x2222), frame(0x3333)]);
        send(&mut socket, &protocol::played_text(id)).await;
        quiet(&mut socket).await;
        fixture.bound.shutdown().await;
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        quiet(&mut fixture.connect().await).await;
        fixture.finish().await;
    }
}

#[tokio::test]
async fn ambiguous_or_corrupt_legacy_data_is_rejected_before_any_startup_recovery_write() {
    for kind in [
        "inline-zero-ack",
        "equal-progress-time",
        "unmatched-tail",
        "unknown-field",
    ] {
        let fixture = Fixture::new(true, false).await;
        fixture.bound.shutdown().await;
        let source = match kind {
            "inline-zero-ack" => legacy_source(5, "in_progress", "开始查询", "", None),
            "equal-progress-time" => legacy_source(100, "in_progress", "", "", Some("job-1")),
            _ => legacy_source(200, "in_progress", "", "", Some("job-1")),
        };
        seed_legacy(
            &fixture.dir,
            if kind == "unmatched-tail" {
                "无关的损坏正文。"
            } else {
                RESULT
            },
            vec![source],
            true,
        );
        if kind == "unknown-field" {
            let path = fixture.dir.join("jobs.json");
            let mut data: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            data["unknown"] = json!(true);
            std::fs::write(path, serde_json::to_vec(&data).unwrap()).unwrap();
        }
        let jobs = std::fs::read(fixture.dir.join("jobs.json")).unwrap();
        let memory = std::fs::read(fixture.dir.join("memory.json")).unwrap();
        let result = crate::bind(fixture.doubles, &fixture.dir, "127.0.0.1:0").await;
        let error = match result {
            Ok(bound) => {
                bound.shutdown().await;
                panic!("{kind} must be rejected")
            }
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("job-1") || error.contains("unknown field"),
            "{error}"
        );
        assert!(
            !error.contains(RESULT),
            "errors identify records without printing user text"
        );
        assert_eq!(std::fs::read(fixture.dir.join("jobs.json")).unwrap(), jobs);
        assert_eq!(
            std::fs::read(fixture.dir.join("memory.json")).unwrap(),
            memory
        );
        std::fs::remove_dir_all(fixture.dir).unwrap();
    }
}

#[tokio::test]
async fn failed_first_offering_write_prevents_speech_and_reopen_uses_the_visible_lifecycle() {
    for visible in [false, true] {
        let mut fixture = Fixture::new(true, false).await;
        fixture.bound.shutdown().await;
        seed_legacy(&fixture.dir, RESULT, Vec::new(), false);
        let attempted = Arc::new(Notify::new());
        let notify = attempted.clone();
        let options = crate::SessionOptions {
            before_job_dir_sync: visible.then(|| {
                Arc::new(move |_: &std::path::Path| {
                    notify.notify_one();
                    Err(std::io::Error::other(
                        "injected presentation directory sync failure",
                    ))
                }) as crate::JobDirectorySyncHook
            }),
            ..Default::default()
        };
        fixture.bound = crate::bind_with_options(
            fixture.doubles.clone(),
            &fixture.dir,
            "127.0.0.1:0",
            options,
        )
        .await
        .unwrap();
        let blocked = fixture.dir.join("jobs.json.tmp");
        if !visible {
            std::fs::create_dir(&blocked).unwrap();
        }
        let mut socket = fixture.connect().await;
        if visible {
            timeout(Duration::from_secs(3), attempted.notified())
                .await
                .unwrap();
        }
        quiet(&mut socket).await;
        fixture.bound.shutdown().await;
        if !visible {
            std::fs::remove_dir(blocked).unwrap();
        }
        fixture.bound = crate::bind(fixture.doubles.clone(), &fixture.dir, "127.0.0.1:0")
            .await
            .unwrap();
        let mut socket = fixture.connect().await;
        if visible {
            quiet(&mut socket).await;
        } else {
            let (_, id, audio) = response(&mut socket).await;
            assert_eq!(audio, [frame(0x1111), frame(0x2222), frame(0x3333)]);
            send(&mut socket, &protocol::played_text(id)).await;
            quiet(&mut socket).await;
        }
        say(&mut socket, 16_000).await;
        let (_, id, audio) = response(&mut socket).await;
        assert_eq!(audio, [frame(0x5555)]);
        let (job, _) = fixture.queried.recv().await.unwrap();
        assert_eq!(job["result"], RESULT);
        send(&mut socket, &protocol::played_text(id)).await;
        fixture.finish().await;
    }
}

async fn barrier(socket: &mut Socket) {
    socket.send(Message::Ping(vec![9].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
}
fn recorded(dir: &std::path::Path) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn live_cumulative_ack_retries_its_entire_range_before_final_commit() {
    let fixture = Fixture::with_recording(true, false, true).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    fixture.release.notify_one();
    let (segments, final_id, _) = response(&mut socket).await;
    let blocked = fixture.dir.join("memory.tmp");
    std::fs::create_dir(&blocked).unwrap();
    // Only one cumulative confirmation is required; recovery must remember all
    // three sentences, even when its very first append cannot rename.
    send(&mut socket, &protocol::played_text(segments[2])).await;
    send(&mut socket, &protocol::played_text(final_id)).await;
    barrier(&mut socket).await;
    for _ in 0..2 {
        quiet(&mut socket).await;
        assert_eq!(recorded(&fixture.dir)["sources"][0]["reply"], "");
        assert!(!fixture.dir.join("人格").exists());
        assert!(!fixture.dir.join("档案").exists());
    }
    std::fs::remove_dir(blocked).unwrap();
    quiet(&mut socket).await;
    let memory = recorded(&fixture.dir);
    assert_eq!(memory["sources"][0]["reply"], RESULT);
    assert_eq!(
        memory["sources"][0]["segments"].as_array().unwrap().len(),
        3
    );
    assert_eq!(memory["sources"][0]["state"], "completed");
    assert_eq!(
        std::fs::read_to_string(fixture.dir.join("人格")).unwrap(),
        "确认后的人格"
    );
    assert_eq!(
        std::fs::read_to_string(fixture.dir.join("档案")).unwrap(),
        "确认后的档案"
    );
    let tasks: Value =
        serde_json::from_slice(&std::fs::read(fixture.dir.join("tasks.json")).unwrap()).unwrap();
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1);
    send(&mut socket, &protocol::played_text(final_id)).await;
    send(&mut socket, &protocol::played_text(segments[2])).await;
    barrier(&mut socket).await;
    assert_eq!(
        recorded(&fixture.dir)["sources"][0]["segments"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    fixture.finish().await;
}

#[tokio::test]
async fn final_commit_retries_after_memory_or_text_failure_without_repeating_speech() {
    for name in ["memory.tmp", "人格.tmp", "tasks.json.tmp"] {
        let fixture = Fixture::with_recording(true, false, true).await;
        let mut socket = fixture.connect().await;
        say(&mut socket, 8_000).await;
        timeout(Duration::from_secs(3), fixture.started.notified())
            .await
            .unwrap();
        fixture.release.notify_one();
        let (segments, final_id, _) = response(&mut socket).await;
        send(&mut socket, &protocol::played_text(segments[2])).await;
        barrier(&mut socket).await;
        assert_eq!(recorded(&fixture.dir)["sources"][0]["reply"], RESULT);
        assert!(!fixture.dir.join("人格").exists());
        let blocked = fixture.dir.join(name);
        std::fs::create_dir(&blocked).unwrap();
        send(&mut socket, &protocol::played_text(final_id)).await;
        barrier(&mut socket).await;
        quiet(&mut socket).await;
        std::fs::remove_dir(blocked).unwrap();
        quiet(&mut socket).await;
        assert_eq!(
            recorded(&fixture.dir)["sources"][0]["state"],
            "completed",
            "{name}"
        );
        assert_eq!(
            std::fs::read_to_string(fixture.dir.join("人格")).unwrap(),
            "确认后的人格",
            "{name}"
        );
        assert_eq!(
            std::fs::read_to_string(fixture.dir.join("档案")).unwrap(),
            "确认后的档案",
            "{name}"
        );
        let tasks: Value =
            serde_json::from_slice(&std::fs::read(fixture.dir.join("tasks.json")).unwrap())
                .unwrap();
        assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1, "{name}");
        fixture.finish().await;
    }
}

#[tokio::test]
async fn disconnected_ack_recovery_preserves_heard_facts_and_discards_foreground_changes() {
    let fixture = Fixture::with_recording(true, false, true).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    fixture.release.notify_one();
    let (_, final_id, _) = response(&mut socket).await;
    let blocked = fixture.dir.join("memory.tmp");
    std::fs::create_dir(&blocked).unwrap();
    send(&mut socket, &protocol::played_text(final_id)).await;
    barrier(&mut socket).await;
    socket.close(None).await.unwrap();
    let mut other = fixture.connect().await;
    quiet(&mut other).await;
    std::fs::remove_dir(blocked).unwrap();
    quiet(&mut other).await;
    let memory = recorded(&fixture.dir);
    assert_eq!(memory["sources"][0]["reply"], RESULT);
    assert_eq!(
        memory["sources"][0]["segments"].as_array().unwrap().len(),
        3
    );
    assert_eq!(memory["sources"][0]["state"], "disconnected");
    assert!(!fixture.dir.join("人格").exists());
    assert!(!fixture.dir.join("档案").exists());
    let tasks: Value =
        serde_json::from_slice(&std::fs::read(fixture.dir.join("tasks.json")).unwrap()).unwrap();
    assert!(tasks["tasks"].as_array().unwrap().is_empty());
    fixture.finish().await;
}

#[tokio::test]
async fn repeated_spoken_text_keeps_distinct_confirmed_identities_across_cumulative_retry() {
    let fixture = Fixture::with_result(true, false, false, "好的。好的。好的。").await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    fixture.release.notify_one();
    let (segments, final_id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x1212), frame(0x1212), frame(0x1212)]);
    let blocked = fixture.dir.join("memory.tmp");
    std::fs::create_dir(&blocked).unwrap();
    send(&mut socket, &protocol::played_text(segments[2])).await;
    send(&mut socket, &protocol::played_text(final_id)).await;
    barrier(&mut socket).await;
    quiet(&mut socket).await;
    std::fs::remove_dir(blocked).unwrap();
    quiet(&mut socket).await;
    send(&mut socket, &protocol::played_text(final_id)).await;
    send(&mut socket, &protocol::played_text(segments[1])).await;
    barrier(&mut socket).await;
    let memory = recorded(&fixture.dir);
    assert_eq!(memory["sources"][0]["reply"], "好的。好的。好的。");
    assert_eq!(
        memory["sources"][0]["segments"].as_array().unwrap().len(),
        3
    );
    fixture.finish().await;
}

#[tokio::test]
async fn middle_recording_failure_then_interrupt_keeps_the_complete_ack_without_commits() {
    let _guard = crate::memory::MEMORY_SAVE_HOOK_TEST.lock().await;
    let fixture = Fixture::with_recording(true, false, true).await;
    let path = fixture.dir.join("memory.json");
    let blocked = fixture.dir.join("memory.tmp");
    let block = blocked.clone();
    let once = std::sync::atomic::AtomicBool::new(false);
    crate::set_after_memory_save(Some(Arc::new(move |saved| {
        if saved == path
            && recorded(saved.parent().unwrap())["sources"][0]["reply"] == "第一项已经查到。"
            && !once.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            std::fs::create_dir(&block).unwrap();
        }
    })));
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    fixture.release.notify_one();
    let (segments, final_id, _) = response(&mut socket).await;
    send(&mut socket, &protocol::played_text(segments[2])).await;
    send(&mut socket, &protocol::played_text(final_id)).await;
    barrier(&mut socket).await;
    quiet(&mut socket).await;
    quiet(&mut socket).await;
    assert_eq!(
        recorded(&fixture.dir)["sources"][0]["reply"],
        "第一项已经查到。"
    );
    send(&mut socket, protocol::INTERRUPT_TEXT).await;
    clear(&mut socket).await;
    send(&mut socket, &protocol::played_text(segments[2])).await;
    std::fs::remove_dir(blocked).unwrap();
    quiet(&mut socket).await;
    crate::set_after_memory_save(None);
    let source = &recorded(&fixture.dir)["sources"][0];
    assert_eq!(source["reply"], RESULT);
    assert_eq!(source["state"], "interrupted");
    assert_eq!(source["segments"].as_array().unwrap().len(), 3);
    assert!(!fixture.dir.join("人格").exists());
    assert!(!fixture.dir.join("档案").exists());
    utterance(&mut socket, 12_000).await;
    let (_, id, audio) = response(&mut socket).await;
    assert_eq!(audio, [frame(0x4444)]);
    send(&mut socket, &protocol::played_text(final_id)).await;
    send(&mut socket, &protocol::played_text(id)).await;
    quiet(&mut socket).await;
    fixture.finish().await;
}

#[tokio::test]
async fn pending_ack_forget_then_new_job_never_restores_old_text_or_advances_the_new_reply() {
    for replacement in [false, true] {
        let mut fixture = Fixture::with_recording(true, false, true).await;
        let mut socket = fixture.connect().await;
        say(&mut socket, 8_000).await;
        timeout(Duration::from_secs(3), fixture.started.notified())
            .await
            .unwrap();
        fixture.release.notify_one();
        let (_, old_final, _) = response(&mut socket).await;
        // A local interrupt may still accept an ordered late ACK. A successful
        // replacement instead retires the original ACK authority permanently.
        let mut old = Some(socket);
        let mut other = if replacement {
            fixture.connect().await
        } else {
            old.take().unwrap()
        };
        say(&mut other, 20_000).await;
        timeout(Duration::from_secs(3), fixture.started.notified())
            .await
            .unwrap();
        std::fs::create_dir(fixture.dir.join("memory.tmp")).unwrap();
        if let Some(old) = old.as_mut() {
            // A closed peer may still buffer a write, but it cannot admit it.
            let _ = old
                .send(Message::Text(protocol::played_text(old_final).into()))
                .await;
        } else {
            send(&mut other, &protocol::played_text(old_final)).await;
            barrier(&mut other).await;
            quiet(&mut other).await;
        }
        fixture.release.notify_one();
        let (_, id, _) = response(&mut other).await;
        fixture.queried.recv().await.expect("forget completed");
        send(&mut other, &protocol::played_text(id)).await;
        quiet(&mut other).await;
        assert!(
            !recorded(&fixture.dir)["sources"]
                .as_array()
                .unwrap()
                .iter()
                .any(|source| source["id"] == "source-1")
        );
        say(&mut other, 8_000).await;
        timeout(Duration::from_secs(3), fixture.started.notified())
            .await
            .unwrap();
        fixture.release.notify_one();
        let (_, new_final, audio) = response(&mut other).await;
        assert_eq!(audio.len(), 3);
        if let Some(old) = old.as_mut() {
            let _ = old
                .send(Message::Text(protocol::played_text(old_final).into()))
                .await;
        } else {
            send(&mut other, &protocol::played_text(old_final)).await;
        }
        barrier(&mut other).await;
        assert!(!fixture.dir.join("人格").exists());
        send(&mut other, &protocol::played_text(new_final)).await;
        quiet(&mut other).await;
        assert_eq!(
            std::fs::read_to_string(fixture.dir.join("人格")).unwrap(),
            "确认后的人格"
        );
        let jobs: Value =
            serde_json::from_slice(&std::fs::read(fixture.dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(jobs["jobs"][1]["result"], RESULT);
        assert_eq!(jobs["jobs"][1]["status"], "succeeded");
        fixture.finish().await;
    }
}

#[tokio::test]
async fn shutdown_cancels_disconnected_recording_retries_with_a_persistent_fault() {
    let fixture = Fixture::with_recording(true, false, true).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 8_000).await;
    timeout(Duration::from_secs(3), fixture.started.notified())
        .await
        .unwrap();
    fixture.release.notify_one();
    let (_, id, _) = response(&mut socket).await;
    std::fs::create_dir(fixture.dir.join("memory.tmp")).unwrap();
    send(&mut socket, &protocol::played_text(id)).await;
    barrier(&mut socket).await;
    socket.close(None).await.unwrap();
    timeout(Duration::from_secs(3), fixture.finish())
        .await
        .expect("shutdown must cancel recording retries rather than wait for the filesystem");
}

#[tokio::test]
async fn ordinary_reply_confirmation_recovers_without_job_attribution() {
    let fixture = Fixture::new(false, false).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 12_000).await;
    let (_, id, _) = response(&mut socket).await;
    std::fs::create_dir(fixture.dir.join("memory.tmp")).unwrap();
    send(&mut socket, &protocol::played_text(id)).await;
    barrier(&mut socket).await;
    quiet(&mut socket).await;
    std::fs::remove_dir(fixture.dir.join("memory.tmp")).unwrap();
    quiet(&mut socket).await;
    send(&mut socket, &protocol::played_text(id)).await;
    barrier(&mut socket).await;
    let source = &recorded(&fixture.dir)["sources"][0];
    assert_eq!(source["reply"], NEW_REPLY);
    assert_eq!(source["state"], "completed");
    assert_eq!(source["segments"].as_array().unwrap().len(), 1);
    fixture.finish().await;
}

#[tokio::test]
async fn ordinary_late_ack_requires_an_announced_identity_and_cannot_cross_a_new_reply() {
    let fixture = Fixture::new(false, false).await;
    let mut socket = fixture.connect().await;
    say(&mut socket, 12_000).await;
    let (segments, _, _) = response(&mut socket).await;
    send(&mut socket, protocol::INTERRUPT_TEXT).await;
    clear(&mut socket).await;
    send(&mut socket, &protocol::played_text(999)).await;
    barrier(&mut socket).await;
    assert_eq!(
        recorded(&fixture.dir)["sources"][0]["reply"],
        "",
        "an unannounced id cannot invent a cumulative range"
    );
    utterance(&mut socket, 12_000).await;
    let (_, new_final, _) = response(&mut socket).await;
    send(&mut socket, &protocol::played_text(segments[0])).await;
    barrier(&mut socket).await;
    assert_eq!(
        recorded(&fixture.dir)["sources"][0]["reply"],
        "",
        "new announced boundaries close the old ACK window"
    );
    assert_eq!(recorded(&fixture.dir)["sources"][1]["reply"], "");
    send(&mut socket, &protocol::played_text(new_final)).await;
    quiet(&mut socket).await;
    assert_eq!(recorded(&fixture.dir)["sources"][1]["reply"], NEW_REPLY);
    fixture.finish().await;
}
