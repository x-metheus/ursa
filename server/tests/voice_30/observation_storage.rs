use super::*;

#[tokio::test]
async fn uncommitted_observation_leaves_originals_in_the_next_request() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let provider = Provider::start().await;
        let directory = tempfile::tempdir().unwrap();
        let agent = provider.agent(directory.path());
        let conversation = ConversationId::default();
        ask(&agent, &conversation, TARGET).await;
        for turn in 1..7 {
            ask(&agent, &conversation, &format!("Storage test note {turn}")).await;
        }

        provider
            .observation_gate
            .armed
            .store(true, Ordering::Relaxed);
        ask(&agent, &conversation, "Start the observation write test").await;
        provider.observation_gate.entered.notified().await;
        let root = directory.path().join("voice-sessions");
        let destination = root.join(format!("files/observations/{conversation}.json"));
        std::fs::create_dir_all(&destination).unwrap();
        provider.observation_gate.release.notify_one();
        // Take the maintenance lock after the in-flight observer has attempted its commit.
        let lock_path = root.join(format!("observation-locks/{conversation}.lock"));
        tokio::task::spawn_blocking(move || {
            let lock = std::fs::OpenOptions::new()
                .write(true)
                .open(lock_path)
                .unwrap();
            lock.lock().unwrap();
        })
        .await
        .unwrap();
        std::fs::remove_dir(&destination).unwrap();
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
