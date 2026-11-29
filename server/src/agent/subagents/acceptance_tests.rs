use std::time::Duration;

use rig::completion::Message;
use serde_json::json;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tokio_util::sync::CancellationToken;

use super::{SubagentId, SubagentOutcome, Subagents};
use crate::{
    agent::ConversationId,
    config::{Endpoint, ProviderKind},
    providers::speech,
    voice_server,
};

#[allow(dead_code)]
mod fixture {
    use crate as server;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/voice_33/fixture.rs"
    ));
}
use fixture::{Device, Fixture, HANDOFF, LOOKUP, ask, handoff, segment, tool};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_acceptance_survives_button_interrupt_during_write() {
    timeout(
        Duration::from_secs(15),
        accepts_task_after(EndTurn::ButtonDown),
    )
    .await
    .expect("interrupted task scenario timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_acceptance_survives_socket_close_during_write() {
    timeout(
        Duration::from_secs(15),
        accepts_task_after(EndTurn::SocketClose),
    )
    .await
    .expect("disconnected task scenario timed out");
}

enum EndTurn {
    ButtonDown,
    SocketClose,
}

async fn accepts_task_after(end_turn: EndTurn) {
    let mut fixture = Fixture::start().await;
    let agent = fixture.agent().await;
    let mut reports = agent.subagent_reports();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let route = |kind, path| Endpoint {
        provider: "fixture".into(),
        kind,
        base_url: format!("{}{path}", fixture.provider_url()),
        api_key: "fixture".into(),
        model: "fixture".into(),
    };
    let http = reqwest::Client::new();
    let server = tokio::spawn(voice_server::serve(
        listener,
        agent.clone(),
        ConversationId::default(),
        speech::transcribe(http.clone(), route(ProviderKind::OpenAi, "")),
        speech::synthesize_streaming(http, route(ProviderKind::VolcAgentPlan, "/tts"), None),
    ));
    let mut device = Device::connect(&address).await;
    device.ask(1).await;
    let foreground = fixture.models.recv().await.unwrap();
    foreground.offer("task");

    let subagents = Subagents::open(fixture.data()).unwrap();
    let store = subagents.clone();
    let (entered_rename, at_rename) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    // Hold the real DurableFile lock at its guarded rename seam. Declining this
    // rename leaves the store untouched for the one admission queued behind it.
    let gate = tokio::task::spawn_blocking(move || {
        let replaced = store.0.file.replace_guarded(
            b"[]",
            |_, _| {
                entered_rename.send(()).unwrap();
                let _ = blocked.blocking_recv();
                Ok(false)
            },
            |_| Ok(()),
        );
        assert!(!replaced.unwrap());
    });
    at_rename.await.unwrap();
    foreground.answer(json!({"tool_calls":[handoff()]}));
    // The foreground has reached the blocked storage call once it holds the
    // Subagents state lock, which it acquires before trying the file lock.
    while subagents.0.state.try_lock().is_ok() {
        tokio::task::yield_now().await;
    }

    let recording = match end_turn {
        EndTurn::ButtonDown => {
            device.send(json!({"type":"button_down"})).await;
            assert_eq!(
                device.receive().await,
                json!({"type":"interrupted","unconfirmed":[]})
            );
            assert_eq!(device.receive().await, json!({"type":"recording"}));
            Some(device)
        }
        EndTurn::SocketClose => {
            device.disconnect_confirmed().await;
            None
        }
    };

    // The Agent serializes foreground runs. A standalone short query can only
    // reach the model after the interrupted run drops its Rig stream.
    let mut short = ask(&agent, "What is two plus two?", CancellationToken::new()).await;
    let next = match timeout(Duration::from_secs(5), fixture.models.recv()).await {
        Ok(request) => request.unwrap(),
        Err(_) => {
            release.send(()).unwrap();
            gate.await.unwrap();
            panic!("the foreground run should release the Agent while admission stays blocked");
        }
    };
    assert_eq!(next.body["stream"], true);
    assert!(
        next.body["messages"]
            .to_string()
            .contains("What is two plus two?")
    );
    next.answer(json!({"content":"Four.\n"}));
    assert_eq!(segment(&mut short).await, "Four.");
    assert!(short.recv().await.is_none());
    assert!(fixture.calls.try_recv().is_err());
    assert!(reports.try_recv().is_err());

    release.send(()).unwrap();
    gate.await.unwrap();
    let background = fixture.models.recv().await.unwrap();
    assert_ne!(background.body["stream"], true);
    assert!(
        background.body["messages"]
            .to_string()
            .contains("Investigate the station history")
    );
    background.offer("station_reading");
    background
        .answer(json!({"tool_calls":[tool("station_reading", json!({"station":"archive"}))]}));
    let archive = fixture.calls.recv().await.unwrap();
    assert_eq!(archive.body["arguments"]["station"], "archive");
    archive.answer(json!("archive: 12"));
    let conclusion = fixture.models.recv().await.unwrap();
    assert!(
        conclusion.body["messages"]
            .to_string()
            .contains("archive: 12")
    );
    let summary = "Archived reading: 12.";
    conclusion.answer(json!({"content":json!({"kind":"success","summary":summary}).to_string()}));
    let completion = reports.recv().await.unwrap();
    assert_eq!(completion.subagent_id, SubagentId("subagent-1".into()));
    assert!(completion.origin.connection.is_some());
    let original = agent
        .original(&completion.origin.turn)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.message, Message::user(HANDOFF));
    assert_eq!(
        completion.report.outcome,
        SubagentOutcome::Success {
            summary: summary.into()
        }
    );
    agent.wait_for_subagents().await.unwrap();
    if let Some(device) = recording {
        device.disconnect_confirmed().await;
    }
    assert!(
        fixture.speech.try_recv().is_err(),
        "a released Voice turn cannot acknowledge acceptance"
    );

    let mut reconnected = Device::connect(&address).await;
    reconnected.ask(2).await;
    let lookup = fixture.models.recv().await.unwrap();
    assert!(lookup.body["messages"].to_string().contains(LOOKUP));
    lookup.offer("task_status");
    lookup.answer(
        json!({"tool_calls":[tool("task_status", json!({"subagent_id":completion.subagent_id}))]}),
    );
    let answer = fixture.models.recv().await.unwrap();
    let found = answer.tool_reply("finished");
    assert_eq!(found["id"], json!(completion.subagent_id));
    assert_eq!(found["origin"], json!(completion.origin));
    assert_eq!(found["report"], json!(completion.report));
    answer.answer(json!({"content":format!("{summary}\n")}));
    assert_eq!(fixture.speech.recv().await.unwrap(), summary);
    reconnected.finish_segment().await;
    assert!(
        fixture.models.try_recv().is_err(),
        "only one subagent model run should start"
    );
    assert!(
        fixture.calls.try_recv().is_err(),
        "only one archive MCP call should run"
    );
    assert!(
        reports.try_recv().is_err(),
        "only one Report should be published"
    );
    server.abort();
}
