use std::{fs, io::Write};

#[cfg(unix)]
use std::{os::unix::fs::PermissionsExt, path::Path};

#[cfg(unix)]
use rig_memory::Files;
use tokio::sync::mpsc;

use super::*;

#[tokio::test]
async fn uncommitted_observation_leaves_originals_in_the_next_request() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut failures = ObservationFailures::listen();
        let provider = Provider::start().await;
        let directory = tempfile::tempdir().unwrap();
        let agent = provider.agent(directory.path());
        let conversation = ConversationId::default();
        ask(&agent, &conversation, TARGET).await;
        for turn in 1..7 {
            ask(&agent, &conversation, &format!("Storage test note {turn}")).await;
        }

        pause_observer(&provider, &agent, &conversation).await;
        let root = directory.path().join("voice-sessions");
        let destination = root.join(format!("files/observations/{conversation}.json"));
        fs::create_dir_all(&destination).unwrap();
        provider.observation_gate.release.notify_one();
        failures.wait_for_write_error().await;
        fs::remove_dir(&destination).unwrap();
        assert!(agent.observations(&conversation).await.unwrap().is_empty());

        let pending = "Continue after the unsuccessful observation write";
        ask(&agent, &conversation, pending).await;
        let messages = streamed_request(&provider, pending).await["messages"].to_string();
        assert!(messages.contains(TARGET));
        assert!(!messages.contains("Falcon observation"));
        wait_for_observations(&agent, &conversation, |notes| !notes.is_empty()).await;

        let committed = "Continue after the successful observation write";
        ask(&agent, &conversation, committed).await;
        let messages = streamed_request(&provider, committed).await["messages"].to_string();
        assert!(!messages.contains(TARGET));
        assert!(messages.contains("Falcon observation"));
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn failed_replacement_keeps_the_saved_observation_and_the_uncommitted_originals() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut failures = ObservationFailures::listen();
        let provider = Provider::start().await;
        let directory = tempfile::tempdir().unwrap();
        if can_write_read_only_directory(directory.path()) {
            eprintln!("skipping failed replacement test because this process can bypass directory permissions");
            return;
        }
        let agent = provider.agent(directory.path());
        let conversation = ConversationId::default();
        for turn in 0..11 {
            match turn {
                0 => ask(&agent, &conversation, TARGET).await,
                4 => ask(&agent, &conversation, CONTROL).await,
                _ => ask(&agent, &conversation, &format!("Replacement test note {turn}")).await,
            }
        }
        let saved = wait_for_observations(&agent, &conversation, |notes| notes.len() == 1).await;
        let root = directory.path().join("voice-sessions");
        let store = DirStore::open(&root).unwrap();
        let old_bytes = store.read_file("observations/default.json").unwrap();
        pause_observer(&provider, &agent, &conversation).await;
        let observations_dir = root.join("files/observations");
        let writable = fs::metadata(&observations_dir).unwrap().permissions();
        fs::set_permissions(&observations_dir, fs::Permissions::from_mode(0o555)).unwrap();
        provider.observation_gate.release.notify_one();
        failures.wait_for_write_error().await;
        fs::set_permissions(&observations_dir, writable).unwrap();
        assert_eq!(store.read_file("observations/default.json").unwrap(), old_bytes);
        assert_eq!(agent.observations(&conversation).await.unwrap(), saved);

        let pending = "Continue after the failed replacement";
        ask(&agent, &conversation, pending).await;
        let request = streamed_request(&provider, pending).await["messages"].to_string();
        assert!(request.contains("Falcon observation"));
        assert!(!request.contains(TARGET));
        assert!(request.contains(CONTROL));
        assert!(!request.contains("Blue jar observation"));

        wait_for_observations(&agent, &conversation, |notes| notes.len() == 2).await;
        let committed = "Continue after retrying the replacement";
        ask(&agent, &conversation, committed).await;
        let request = streamed_request(&provider, committed).await["messages"].to_string();
        assert!(request.contains("Falcon observation"));
        assert!(request.contains("Blue jar observation"));
        assert!(!request.contains(TARGET));
        assert!(!request.contains(CONTROL));
    }).await.unwrap();
}

async fn pause_observer(provider: &Provider, agent: &Agent, conversation: &ConversationId) {
    provider
        .observation_gate
        .armed
        .store(true, Ordering::Relaxed);
    ask(agent, conversation, "Start the observation write test").await;
    provider.observation_gate.entered.notified().await;
}

#[cfg(unix)]
fn can_write_read_only_directory(root: &Path) -> bool {
    let probe = root.join("permission-probe");
    fs::create_dir(&probe).unwrap();
    fs::set_permissions(&probe, fs::Permissions::from_mode(0o555)).unwrap();
    let write = fs::write(probe.join("part"), b"test");
    fs::set_permissions(&probe, fs::Permissions::from_mode(0o755)).unwrap();
    match write {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => false,
        Err(error) => panic!("checking observation store permissions: {error}"),
    }
}

struct ObservationFailures {
    events: mpsc::UnboundedReceiver<String>,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl ObservationFailures {
    fn listen() -> Self {
        let (send, events) = mpsc::unbounded_channel();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || FailureWriter(Vec::new(), send.clone()))
            .finish();
        Self {
            events,
            _subscriber: tracing::subscriber::set_default(subscriber),
        }
    }

    async fn wait_for_write_error(&mut self) {
        let event = self
            .events
            .recv()
            .await
            .expect("observer logged its failed commit");
        assert!(
            event.contains("Is a directory") || event.contains("Permission denied"),
            "unexpected observer failure: {event}"
        );
    }
}

struct FailureWriter(Vec<u8>, mpsc::UnboundedSender<String>);

impl Write for FailureWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for FailureWriter {
    fn drop(&mut self) {
        let line = String::from_utf8_lossy(&self.0);
        if line.contains("Observation update failed") {
            let _ = self.1.send(line.into_owned());
        }
    }
}
