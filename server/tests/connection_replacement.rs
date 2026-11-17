//! Real WebSocket and cloud-adapter barriers, not registry/gate state tests.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{SessionDoubles, Summarize, sync3, sync4};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Heard/assistant texts in the selected formal-history snapshot. The current
/// combination reads turns from history, not from a document preview.
fn history_texts(view: &server::PromptView, role: &str) -> Vec<String> {
    let window = view
        .memory()
        .history()
        .selected_snapshot()
        .expect("selected history snapshot")
        .clone();
    window
        .messages
        .iter()
        .filter(|message| message["role"] == role)
        .flat_map(|message| message["parts"].as_array().cloned().unwrap_or_default())
        .filter_map(|part| part["text"].as_str().map(str::to_owned))
        .collect()
}

async fn online(socket: &mut Socket) {
    socket.send(Message::Ping(Vec::new().into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
}

async fn say(socket: &mut Socket, sample: i16) {
    socket
        .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
        .await
        .unwrap();
    let bytes: Vec<_> = (0..protocol::SAMPLES_PER_FRAME)
        .flat_map(|_| sample.to_le_bytes())
        .collect();
    for _ in 0..15 {
        socket
            .send(Message::Binary(bytes.clone().into()))
            .await
            .unwrap();
    }
    socket
        .send(Message::Text(protocol::FINISH_TEXT.into()))
        .await
        .unwrap();
}

async fn audio_end(socket: &mut Socket) -> u64 {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                && let Some(id) = protocol::parse_audio_end(&text)
            {
                return id;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retired_queued_input_and_delayed_old_cleanup_cannot_touch_the_new_owner() {
    // A deliberately slow provider destructor holds the OLD pipeline teardown.
    // It does not hold the turn authority or a store lock. This is the existing
    // transcribe adapter's actual cancellation seam, not an internal test hook.
    struct SlowCleanup {
        entered: Arc<Notify>,
        release: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
    }
    impl Drop for SlowCleanup {
        fn drop(&mut self) {
            self.entered.notify_one();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    }
    let started = Arc::new(Notify::new());
    let cleaning = Arc::new(Notify::new());
    let (release, resume) = std::sync::mpsc::channel();
    let resume = Arc::new(Mutex::new(resume));
    let (inputs, mut observed) = mpsc::unbounded_channel();
    let (transcripts, mut transcribed) = mpsc::unbounded_channel();
    let entered = started.clone();
    let cleanup = cleaning.clone();
    let doubles = SessionDoubles {
        transcribe: Arc::new(move |pcm| {
            let entered = entered.clone();
            let cleanup = cleanup.clone();
            let resume = resume.clone();
            let transcripts = transcripts.clone();
            Box::pin(async move {
                let sample = *pcm.iter().find(|sample| **sample != 0).unwrap();
                transcripts.send(sample).unwrap();
                if sample == 8000 {
                    let _cleanup = SlowCleanup {
                        entered: cleanup,
                        release: resume,
                    };
                    entered.notify_one();
                    std::future::pending().await
                } else {
                    Ok(if sample == 9000 {
                        "obsolete queued input"
                    } else {
                        "current input"
                    }
                    .into())
                }
            })
        }),
        complete: Arc::new(move |heard, view| {
            inputs.send((heard, view)).unwrap();
            Box::pin(futures::stream::iter([Ok("Current answer.".into())]))
        }),
        synthesize: sync3(|_: String, _: String, _: u64| {
            Ok(vec![4000; protocol::SAMPLES_PER_FRAME])
        }),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    };
    let dir = std::env::temp_dir().join(format!(
        "ursa-replacement-cleanup-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    // This fixture asserts the legacy document view's recent sources; the
    // public default bind is the current text combination.
    let bound = server::bind_with_options(
        doubles,
        &dir,
        "127.0.0.1:0",
        server::SessionOptions::default(),
    )
    .await
    .unwrap();
    let url = format!("ws://{}", bound.local_addr);
    let (mut old, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    say(&mut old, 8000).await;
    timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    assert_eq!(transcribed.recv().await, Some(8000));
    // Local cancellation enters the slow destructor. Further complete input is
    // queued behind it in the old processor; pong orders socket admission.
    say(&mut old, 9000).await;
    online(&mut old).await;
    timeout(Duration::from_secs(3), cleaning.notified())
        .await
        .unwrap();
    let (mut current, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    online(&mut current).await; // replacement is effective while old teardown is held
    say(&mut current, 10000).await;
    let (heard, view) = timeout(Duration::from_secs(3), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heard, "current input");
    assert!(
        !history_texts(&view, "user")
            .iter()
            .any(|text| text.contains("obsolete queued input")),
        "no obsolete final input was admitted"
    );
    assert_eq!(transcribed.recv().await, Some(10000));
    let end = audio_end(&mut current).await;
    release.send(()).unwrap();
    timeout(Duration::from_secs(3), async {
        while let Some(message) = old.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                break;
            }
        }
    })
    .await
    .unwrap();
    // The old pipeline has now unwound. Its late cleanup cannot clear the new
    // turn's presentation or confirmation/staging identity.
    current
        .send(Message::Text(protocol::played_text(end).into()))
        .await
        .unwrap();
    online(&mut current).await;
    say(&mut current, 10000).await;
    let (heard, view) = timeout(Duration::from_secs(3), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heard, "current input");
    assert!(history_texts(&view, "user").contains(&"current input".to_owned()));
    assert!(history_texts(&view, "assistant").contains(&"Current answer.".to_owned()));
    assert_eq!(transcribed.recv().await, Some(10000));
    assert!(
        transcribed.try_recv().is_err(),
        "old queued input never reached transcription"
    );
    let end = audio_end(&mut current).await;
    current
        .send(Message::Text(protocol::played_text(end).into()))
        .await
        .unwrap();
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
