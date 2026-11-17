//! Persisted scheduling exercised through a running WebSocket service.
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use server::{
    CompletionStream, PromptView, SessionDoubles, Summarize, TextTarget, WriteOutcome, sync1,
    sync3, sync4,
};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn replaced(socket: &mut Socket) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(message) = socket.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                return;
            }
        }
    })
    .await
    .expect("successful replacement closes the old transport");
}

struct Fixture {
    dir: PathBuf,
    now: Arc<AtomicU64>,
    command: Arc<Mutex<Value>>,
    observed: mpsc::UnboundedReceiver<Value>,
    effects: Arc<AtomicUsize>,
    view: Arc<Mutex<PromptView>>,
    release: Arc<tokio::sync::Semaphore>,
    complete: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
    last_audio_end: u64,
}
impl Fixture {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ursa-tasks-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let command = Arc::new(Mutex::new(json!({"action":"list"})));
        let effects = Arc::new(AtomicUsize::new(0));
        let (tx, observed) = mpsc::unbounded_channel();
        let cmd = command.clone();
        let count = effects.clone();
        let view_seen = Arc::new(Mutex::new(PromptView::default()));
        let last_view = view_seen.clone();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let wait = release.clone();
        let now = Arc::new(AtomicU64::new(1_800_000_000_000));
        let completion_clock = now.clone();
        let complete = Arc::new(move |input: String, view: PromptView| {
            let result = if view.background.is_some() {
                if input == "block" || input == "write-block" || input == "cancel-self" {
                    let wait = wait.clone();
                    if input == "write-block" {
                        assert_eq!(
                            view.write(TextTarget::Profile, "background profile"),
                            WriteOutcome::Staged
                        );
                    }
                    if input == "cancel-self" {
                        let tasks = view.tasks().call(json!({"action":"list"})).unwrap();
                        let own = tasks
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|task| task["prompt"] == "cancel-self")
                            .unwrap();
                        view.tasks()
                            .call(json!({"action":"cancel","id":own["id"]}))
                            .unwrap();
                    }
                    count.fetch_add(1, Ordering::SeqCst);
                    return Box::pin(futures::stream::once(async move {
                        let _permit = wait.acquire().await.unwrap();
                        Ok("result block".to_string().into())
                    })) as CompletionStream;
                }
                let execution = count.fetch_add(1, Ordering::SeqCst);
                if input == "finish-late" && execution == 0 {
                    // Move time within this poll so the scheduler cannot consume the overlap first.
                    completion_clock.fetch_add(5_000, Ordering::SeqCst);
                }
                if input == "write" || input == "fail" {
                    view.write(TextTarget::Profile, "background profile");
                    view.tasks()
                        .call(json!({"action":"create", "schedule":"in 100s", "prompt":"child"}))
                        .unwrap();
                }
                if input == "fail" {
                    Err("provider failed".to_string())
                } else {
                    Ok(format!("result {input}").into())
                }
            } else {
                *last_view.lock().unwrap() = view.clone();
                let command = cmd.lock().unwrap().clone();
                let value = if command["action"] == "fixture_write_profile" {
                    let text = command["text"].as_str().unwrap();
                    json!({"staged": view.write(TextTarget::Profile, text) == WriteOutcome::Staged})
                } else {
                    match view.tasks().call(command) {
                        Ok(value) => value,
                        Err(error) => json!({"error":error}),
                    }
                };
                tx.send(value).unwrap();
                Ok("Acknowledged.".to_string().into())
            };
            Box::pin(futures::stream::iter([result])) as CompletionStream
        });
        Self {
            dir,
            now,
            command,
            observed,
            effects,
            complete,
            view: view_seen,
            release,
            last_audio_end: 0,
        }
    }
    async fn bind(&self) -> server::BoundSession {
        let doubles = SessionDoubles {
            transcribe: sync1(|_| Ok("request".to_string())),
            complete: self.complete.clone(),
            synthesize: sync3(|_, _, _| Ok(vec![4000; 320])),
            summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
                Ok(
                    serde_json::json!({"observations":[],"profile":null,"reflection":""})
                        .to_string(),
                )
            })),
        };
        let now = self.now.clone();
        server::bind_with_clock(
            doubles,
            &self.dir,
            "127.0.0.1:0",
            Arc::new(move || now.load(Ordering::SeqCst)),
        )
        .await
        .unwrap()
    }
    async fn request(&mut self, socket: &mut Socket, command: Value, played: bool) -> Value {
        *self.command.lock().unwrap() = command;
        socket
            .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
            .await
            .unwrap();
        for _ in 0..16 {
            socket
                .send(Message::Binary([0x40, 0x1f].repeat(320).into()))
                .await
                .unwrap();
        }
        socket
            .send(Message::Text(protocol::FINISH_TEXT.into()))
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), self.observed.recv())
            .await
            .unwrap()
            .unwrap();
        let id = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                    && let Some(id) = protocol::parse_audio_end(&text)
                {
                    break id;
                }
            }
        })
        .await
        .unwrap();
        self.last_audio_end = id;
        if played {
            socket
                .send(Message::Text(protocol::played_text(id).into()))
                .await
                .unwrap();
            // A ping is processed after the acknowledgment and synchronizes its durable commit.
            socket.send(Message::Ping(vec![1].into())).await.unwrap();
            loop {
                if matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {
                    break;
                }
            }
        }
        result
    }
    async fn open(&self, bound: &server::BoundSession) -> Socket {
        tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
            .await
            .unwrap()
            .0
    }
    async fn wait_effects(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while self.effects.load(Ordering::SeqCst) < expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn finished(&mut self, socket: &mut Socket, id: Value) -> Value {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let result = self
                    .request(socket, json!({"action":"get","id":id}), true)
                    .await;
                if result["latest"]["status"] != "running" {
                    return result;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn played_task_executes_disconnected_and_result_survives_restart() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let staged = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 2s","prompt":"work"}),
            true,
        )
        .await;
    assert_eq!(staged["status"], "staged");
    let id = staged["id"].clone();
    socket.close(None).await.unwrap();
    f.now.fetch_add(2_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let mut query = f.open(&server).await;
    f.finished(&mut query, id.clone()).await;
    server.shutdown().await;
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(&mut socket, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(task["latest"]["status"], "succeeded");
    assert_eq!(task["latest"]["result"], "result work");
    assert!(task["next_run"].is_null());
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}

#[tokio::test]
async fn disconnected_unplayed_create_is_discarded() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    f.request(
        &mut socket,
        json!({"action":"create","schedule":"in 1s","prompt":"work"}),
        false,
    )
    .await;
    socket.close(None).await.unwrap();
    let mut socket = f.open(&server).await;
    let tasks = f.request(&mut socket, json!({"action":"list"}), true).await;
    assert_eq!(tasks, json!([]));
    server.shutdown().await;
}

#[tokio::test]
async fn background_success_commits_text_and_tasks_but_failure_discards_them() {
    for (prompt, status, profile) in [
        ("write", "succeeded", "background profile"),
        ("fail", "failed", ""),
    ] {
        let mut f = Fixture::new();
        let server = f.bind().await;
        let mut socket = f.open(&server).await;
        let task = f
            .request(
                &mut socket,
                json!({"action":"create","schedule":"in 1s","prompt":prompt}),
                true,
            )
            .await;
        f.now.fetch_add(1_000, Ordering::SeqCst);
        f.wait_effects(1).await;
        let result = f.finished(&mut socket, task["id"].clone()).await;
        assert_eq!(result["latest"]["status"], status);
        if status == "succeeded" {
            assert_eq!(result["latest"]["result"], "result write");
        } else {
            assert!(
                result["latest"]["error"]
                    .as_str()
                    .unwrap()
                    .contains("provider failed")
            );
        }
        let tasks = f.request(&mut socket, json!({"action":"list"}), true).await;
        assert_eq!(
            tasks
                .as_array()
                .unwrap()
                .iter()
                .any(|task| task["prompt"] == "child"),
            status == "succeeded"
        );
        {
            let view = f.view.lock().unwrap();
            assert_eq!(view.profile, profile);
            assert!(
                view.recent
                    .iter()
                    .all(|turn| !turn.reply.contains("result write")
                        && !turn.reply.contains("result fail"))
            );
        }
        server.shutdown().await;
    }
}

#[tokio::test]
async fn editing_waits_for_playback_and_cancellation_survives_old_completion() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let created = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 1s","prompt":"block"}),
            true,
        )
        .await;
    let id = created["id"].clone();
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let edited = f
        .request(
            &mut socket,
            json!({"action":"update","id":id,"prompt":"new","schedule":"every 1s"}),
            false,
        )
        .await;
    let playback_id = f.last_audio_end;
    assert_eq!(edited["status"], "staged");
    // Confirm the edit before replacement; replacement itself would discard
    // an unplayed edit, without waiting for another user observation.
    socket
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await
        .unwrap();
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    loop {
        if matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {
            break;
        }
    }
    // A second connection can now read the committed edit.
    let mut other = f.open(&server).await;
    let before = f
        .request(&mut other, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(before["prompt"], "new");
    let _ = socket
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await;
    replaced(&mut socket).await;
    let after = f
        .request(&mut other, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(after["prompt"], "new");
    // Even a changed revision of the same task cannot overlap its old execution.
    f.now.fetch_add(5_000, Ordering::SeqCst);
    f.request(&mut other, json!({"action":"cancel","id":id}), true)
        .await;
    f.release.add_permits(1);
    let finished = f.finished(&mut other, id.clone()).await;
    assert_eq!(finished["prompt"], "new");
    assert_eq!(finished["cancelled"], true);
    assert!(finished["next_run"].is_null());
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    server.shutdown().await;
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(&mut socket, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(task["cancelled"], true);
    assert_eq!(task["latest"]["result"], "result block");
    server.shutdown().await;
}

#[tokio::test]
async fn repeating_tasks_skip_downtime_keep_cadence_and_continue_after_failure() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 2s","prompt":"fail"}),
            true,
        )
        .await;
    let id = task["id"].clone();
    f.now.fetch_add(2_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let first = f.finished(&mut socket, id.clone()).await;
    assert_eq!(first["latest"]["status"], "failed");
    assert_eq!(first["next_run"], 1_800_000_004_000_u64);
    server.shutdown().await;
    f.now.fetch_add(7_000, Ordering::SeqCst);
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let recovered = f
        .request(&mut socket, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(recovered["next_run"], 1_800_000_010_000_u64);
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(2).await;
    let second = f.finished(&mut socket, id).await;
    assert_eq!(second["latest"]["status"], "failed");
    assert_eq!(second["latest"]["started_at"], 1_800_000_010_000_u64);
    assert_eq!(second["next_run"], 1_800_000_012_000_u64);
    server.shutdown().await;
}

#[tokio::test]
async fn future_tasks_survive_restart_and_missed_one_off_is_not_dispatched() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let missed = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 1s","prompt":"missed"}),
            true,
        )
        .await;
    let future = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 10s","prompt":"future"}),
            true,
        )
        .await;
    server.shutdown().await;
    f.now.fetch_add(5_000, Ordering::SeqCst);
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let missed = f
        .request(&mut socket, json!({"action":"get","id":missed["id"]}), true)
        .await;
    assert_eq!(missed["latest"]["status"], "missed");
    assert_eq!(f.effects.load(Ordering::SeqCst), 0);
    f.now.fetch_add(5_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let done = f.finished(&mut socket, future["id"].clone()).await;
    assert_eq!(done["latest"]["result"], "result future");
    server.shutdown().await;
}

#[tokio::test]
async fn shutdown_cancels_running_execution_and_restart_marks_interrupted_without_retry() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 2s","prompt":"block"}),
            true,
        )
        .await;
    f.now.fetch_add(2_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    tokio::time::timeout(Duration::from_secs(2), server.shutdown())
        .await
        .unwrap();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let interrupted = f
        .request(&mut socket, json!({"action":"get","id":task["id"]}), true)
        .await;
    assert_eq!(interrupted["latest"]["status"], "interrupted");
    assert_eq!(interrupted["next_run"], 1_800_000_004_000_u64);
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}

#[tokio::test]
async fn stale_tool_handles_and_invalid_arguments_cannot_create_tasks() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    f.request(&mut socket, json!({"action":"list"}), true).await;
    let stale = f.view.lock().unwrap().tasks();
    assert!(
        stale
            .call(json!({"action":"create","schedule":"in 1s","prompt":"stale"}))
            .is_err()
    );
    for args in [
        json!(null),
        json!({"action":"list","prompt":"ignored"}),
        json!({"action":"create","schedule":"in 0s","prompt":"x"}),
        json!({"action":"create","schedule":"in 1s","prompt":" "}),
        json!({"action":"update","id":"missing","prompt":null}),
    ] {
        let result = f.request(&mut socket, args, true).await;
        assert!(result["error"].is_string());
    }
    assert_eq!(
        f.request(&mut socket, json!({"action":"list"}), true).await,
        json!([])
    );
    server.shutdown().await;
}

#[tokio::test]
async fn shutdown_does_not_wait_for_an_incomplete_websocket_handshake() {
    let f = Fixture::new();
    let server = f.bind().await;
    let _raw = tokio::net::TcpStream::connect(server.local_addr)
        .await
        .unwrap();
    tokio::task::yield_now().await;
    tokio::time::timeout(Duration::from_secs(2), server.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn committed_delay_starts_at_playback_and_duplicate_confirmation_has_no_effect() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 2s","prompt":"work"}),
            false,
        )
        .await;
    let playback_id = f.last_audio_end;
    // Time passing before playback does not start the staged task. Confirm
    // before opening a replacement, which would discard unplayed staging.
    f.now.fetch_add(10_000, Ordering::SeqCst);
    assert_eq!(f.effects.load(Ordering::SeqCst), 0);
    socket
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await
        .unwrap();
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    loop {
        if matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {
            break;
        }
    }
    // Duplicates on the same live connection must be idempotent too.
    socket
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await
        .unwrap();
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    loop {
        if matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {
            break;
        }
    }
    let mut other = f.open(&server).await;
    replaced(&mut socket).await;
    let task = f
        .request(&mut other, json!({"action":"get","id":task["id"]}), true)
        .await;
    assert_eq!(task["next_run"], 1_800_000_012_000_u64);
    assert_eq!(
        f.request(&mut other, json!({"action":"list"}), true)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    server.shutdown().await;
}

#[tokio::test]
async fn replaced_staged_update_cannot_overwrite_later_committed_edit() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut first = f.open(&server).await;
    let task = f
        .request(
            &mut first,
            json!({"action":"create","schedule":"in 100s","prompt":"original"}),
            true,
        )
        .await;
    let id = task["id"].clone();
    f.request(
        &mut first,
        json!({"action":"update","id":id,"prompt":"stale"}),
        false,
    )
    .await;
    let playback_id = f.last_audio_end;
    // The old edit is still staged when the successful replacement arrives.
    // Its stale confirmation cannot overwrite the replacement's committed edit.
    let mut second = f.open(&server).await;
    f.request(
        &mut second,
        json!({"action":"update","id":id,"prompt":"fresh"}),
        true,
    )
    .await;
    let _ = first
        .send(Message::Text(protocol::played_text(playback_id).into()))
        .await;
    replaced(&mut first).await;
    let task = f
        .request(&mut second, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(task["prompt"], "fresh");
    assert!(task["commit_error"].is_null(), "{task}");
    server.shutdown().await;
}

/// A successful replacement alone stops an unconfirmed answer and discards
/// its staged 定时任务, even without speech or a press on the new connection.
#[tokio::test]
async fn replacement_stops_an_unconfirmed_reply_and_drops_its_staged_task() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut speaking = f.open(&server).await;
    let staged = f
        .request(
            &mut speaking,
            json!({"action":"create","schedule":"in 100s","prompt":"unconfirmed"}),
            false,
        )
        .await;
    assert_eq!(staged["status"], "staged");
    let id = staged["id"].clone();

    let mut other = f.open(&server).await;
    replaced(&mut speaking).await;

    let listed = f.request(&mut other, json!({"action":"list"}), true).await;
    assert_eq!(listed, json!([]));
    let missing = f
        .request(&mut other, json!({"action":"get","id":id}), true)
        .await;
    assert!(missing["error"].is_string(), "{missing}");
    server.shutdown().await;
}

#[tokio::test]
async fn cron_rule_uses_the_same_persisted_execution_path() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"*/2 * * * *","prompt":"calendar"}),
            true,
        )
        .await;
    let task = f
        .request(&mut socket, json!({"action":"get","id":task["id"]}), true)
        .await;
    let next = task["next_run"].as_u64().unwrap();
    assert!(next > f.now.load(Ordering::SeqCst));
    f.now.store(next, Ordering::SeqCst);
    f.wait_effects(1).await;
    let result = f.finished(&mut socket, task["id"].clone()).await;
    assert_eq!(result["latest"]["result"], "result calendar");
    assert!(result["next_run"].as_u64().unwrap() > next);
    server.shutdown().await;
}

#[tokio::test]
async fn background_self_cancel_is_not_reactivated_by_completion() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 1s","prompt":"cancel-self"}),
            true,
        )
        .await;
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    f.release.add_permits(1);
    let result = f.finished(&mut socket, task["id"].clone()).await;
    assert_eq!(result["cancelled"], true);
    assert!(result["next_run"].is_null());
    assert_eq!(result["latest"]["status"], "succeeded");
    server.shutdown().await;
}

fn persisted_profile(dir: &std::path::Path) -> (String, u64) {
    let conn = rusqlite::Connection::open_with_flags(
        dir.join("memory.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let body: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let row: Value = serde_json::from_str(&body).unwrap();
    let markdown = row["markdown"].as_str().unwrap();
    let start = row["legacy_facts"]["body_start"].as_u64().unwrap() as usize;
    let end = row["legacy_facts"]["body_end"].as_u64().unwrap() as usize;
    (
        markdown[start..end].to_owned(),
        row["version"].as_u64().unwrap(),
    )
}

#[tokio::test]
async fn background_text_conflict_retains_human_edit_and_records_commit_failure() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 1s","prompt":"write-block"}),
            true,
        )
        .await;
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let before = persisted_profile(&f.dir);
    let human = f
        .request(
            &mut socket,
            json!({"action":"fixture_write_profile","text":"human profile"}),
            true,
        )
        .await;
    assert_eq!(human["staged"], true);
    let saved = persisted_profile(&f.dir);
    assert_eq!(saved.0, "human profile");
    assert_eq!(saved.1, before.1 + 1);
    assert!(!f.dir.join("档案").exists());
    f.release.add_permits(1);
    let result = f.finished(&mut socket, task["id"].clone()).await;
    assert_eq!(result["latest"]["status"], "failed");
    let error = result["latest"]["error"].as_str().unwrap();
    assert!(
        error.contains("档案 changed since completion began"),
        "{error}"
    );
    assert!(error.contains("retained current version"), "{error}");
    assert_eq!(persisted_profile(&f.dir), saved);
    assert!(!f.dir.join("档案").exists());
    f.request(&mut socket, json!({"action":"list"}), true).await;
    assert_eq!(f.view.lock().unwrap().profile, "human profile");
    server.shutdown().await;
}

#[tokio::test]
async fn persistence_failure_is_exposed_and_does_not_dispatch_uncommitted_tasks() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    // Fault injection only: a directory cannot be replaced by the atomic file rename.
    std::fs::remove_file(f.dir.join("tasks.json")).unwrap();
    std::fs::create_dir(f.dir.join("tasks.json")).unwrap();
    f.request(
        &mut socket,
        json!({"action":"create","schedule":"in 1s","prompt":"lost"}),
        true,
    )
    .await;
    let result = f.request(&mut socket, json!({"action":"list"}), true).await;
    assert!(result["error"].as_str().unwrap().contains("storage"));
    assert_eq!(f.effects.load(Ordering::SeqCst), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn blocked_repeat_skips_overlaps_and_resumes_only_at_next_future_trigger() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 1s","prompt":"block"}),
            true,
        )
        .await;
    let id = task["id"].clone();
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    f.now.fetch_add(5_000, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let task = f
                .request(&mut socket, json!({"action":"get","id":id}), true)
                .await;
            if task["next_run"] == 1_800_000_007_000_u64 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    f.release.add_permits(1);
    let done = f.finished(&mut socket, id.clone()).await;
    assert_eq!(done["next_run"], 1_800_000_007_000_u64);
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(2).await;
    f.release.add_permits(1);
    f.finished(&mut socket, id).await;
    server.shutdown().await;
}

#[tokio::test]
async fn corrupt_task_storage_is_rejected_without_replacing_it() {
    let f = Fixture::new();
    std::fs::create_dir_all(&f.dir).unwrap();
    std::fs::write(f.dir.join("tasks.json"), "broken").unwrap();
    let doubles = SessionDoubles {
        transcribe: sync1(|_| Ok(String::new())),
        complete: f.complete.clone(),
        synthesize: sync3(|_, _, _| Ok(Vec::new())),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    };
    assert!(server::bind(doubles, &f.dir, "127.0.0.1:0").await.is_err());
    assert_eq!(
        std::fs::read_to_string(f.dir.join("tasks.json")).unwrap(),
        "broken"
    );
}

#[tokio::test]
async fn completion_consumes_overlaps_even_before_scheduler_observes_new_time() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"every 1s","prompt":"finish-late"}),
            true,
        )
        .await;
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let result = f.finished(&mut socket, task["id"].clone()).await;
    assert_eq!(result["latest"]["started_at"], 1_800_000_001_000_u64);
    assert_eq!(result["latest"]["finished_at"], 1_800_000_006_000_u64);
    assert_eq!(result["next_run"], 1_800_000_007_000_u64);
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(2).await;
    let result = f.finished(&mut socket, task["id"].clone()).await;
    assert_eq!(result["latest"]["started_at"], 1_800_000_007_000_u64);
    server.shutdown().await;
}

#[tokio::test]
async fn missed_rescheduled_one_off_replaces_previous_execution_result() {
    let mut f = Fixture::new();
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let task = f
        .request(
            &mut socket,
            json!({"action":"create","schedule":"in 1s","prompt":"first"}),
            true,
        )
        .await;
    let id = task["id"].clone();
    f.now.fetch_add(1_000, Ordering::SeqCst);
    f.wait_effects(1).await;
    let first = f.finished(&mut socket, id.clone()).await;
    assert_eq!(first["latest"]["result"], "result first");
    f.request(
        &mut socket,
        json!({"action":"update","id":id,"schedule":"in 10s","prompt":"second"}),
        true,
    )
    .await;
    server.shutdown().await;
    f.now.fetch_add(11_000, Ordering::SeqCst);
    let server = f.bind().await;
    let mut socket = f.open(&server).await;
    let missed = f
        .request(&mut socket, json!({"action":"get","id":id}), true)
        .await;
    assert_eq!(missed["latest"]["status"], "missed");
    assert_eq!(missed["latest"]["started_at"], 1_800_000_011_000_u64);
    assert!(missed["latest"]["result"].is_null());
    assert!(missed["next_run"].is_null());
    assert_eq!(f.effects.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}
