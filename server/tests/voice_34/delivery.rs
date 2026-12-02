use std::sync::{Arc, Mutex};

use futures::{StreamExt, stream};
use tokio::sync::oneshot;

use super::*;

#[tokio::test]
async fn voice_turn_without_background_candidates_streams_without_classification_or_active_scans() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        begin(&mut device, 7).await;

        let reply = system.model().await;
        assert_eq!(reply.body["stream"], true, "unexpected model request");
        reply.answer(text("Four."));
        system.hear(&mut device, "Four.").await;

        let observation = system
            .classification_events
            .try_recv()
            .expect("the Voice turn should report its classification pass-through");
        assert!(
            observation.contains("Passed through background result classification")
                && observation.contains("classification_requests=0")
                && observation.contains("active_scans=0"),
            "{observation}"
        );
        assert!(system.classification_events.try_recv().is_err());
        assert!(system.fixture.models.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn report_published_to_the_inbox_before_the_voice_turn_cutoff_is_classified() {
    use server::agent::{BackgroundResultId, ConnectionId, Reply};

    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let results = system.agent.result_delivery(
            ConversationId::default(),
            ConnectionId(uuid::Uuid::new_v4()),
        );
        results.await_input();
        let mut handoff_reply = system
            .agent
            .ask_with_result_delivery(
                &results,
                fixture::HANDOFF.into(),
                Vec::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        system.model().await.answer(handoff(ARCHIVE));
        let subagent = system.enter_subagent().await;
        assert!(segment(&mut handoff_reply).await.contains("subagent-1"));

        results.await_input();
        // The durable completion is published before the next turn is submitted.
        // Only the Agent runs here, so there is no socket loop to drain the inbox.
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        let mut reply = system
            .agent
            .ask_with_result_delivery(
                &results,
                "Tell me more about that archive.".into(),
                Vec::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        system.classify(&[ARCHIVE], &["related"]).await;
        let foreground = system.model().await;
        assert!(foreground.body.to_string().contains(ARCHIVED));
        foreground.answer(text("I found the archived reading."));

        let Some(Reply::Background(report)) = reply.recv().await else {
            panic!("the pending Report should precede the foreground reply");
        };
        assert_eq!(
            report.id,
            BackgroundResultId::SubagentReport(completed.report.id)
        );
        assert_eq!(report.text, ARCHIVED);
        assert_eq!(segment(&mut reply).await, "I found the archived reading.");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn report_offered_after_the_snapshot_is_delivered_once_by_its_active_goal_decision() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let subagent = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        system.classification_event("Passed through background result classification");
        system.transcription_finished();

        begin(&mut device, 7).await;
        let classification = system.model().await;
        assert_ne!(
            classification.body["stream"], true,
            "the active goal should be classified"
        );
        let goals = classification_goals(&classification);
        system.transcription_finished();

        // The snapshot already keys the active goal by its eventual Report ID.
        // Hold that decision until the completed Report has reached the connection.
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        let offered = system.stages.recv().await.unwrap();
        assert!(
            offered.contains("Offered") && offered.contains(&completed.report.id.0),
            "{offered}"
        );
        assert_eq!(
            goals,
            json!([{"goal": ARCHIVE, "result_id": {"subagent_report": completed.report.id}}])
        );
        classification.answer(text(r#"["unrelated"]"#));

        let foreground = system.model().await;
        assert_eq!(
            foreground.body["stream"], true,
            "the late Report was classified again"
        );
        assert!(
            !foreground.body.to_string().contains(ARCHIVED),
            "an unrelated Report reached the foreground prompt"
        );
        system.full_classification_events();
        foreground.answer(text("Four."));
        system.hear(&mut device, "Four.").await;
        system.hear(&mut device, ARCHIVED).await;
        system.delivery_event(&completed, "Confirmed");

        begin(&mut device, 7).await;
        let next = system.model().await;
        assert_eq!(
            next.body["stream"], true,
            "already delivered Report was classified again"
        );
        system.classification_event("Passed through background result classification");
        next.answer(text("Still four."));
        system.hear(&mut device, "Still four.").await;
        assert!(system.delivery_events.try_recv().is_err());
        assert!(system.fixture.speech.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn report_arriving_after_the_voice_turn_passes_through_is_still_delivered() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let (subagent, acceptance) = system.submit(&mut device, 1, 1, ARCHIVE).await;
        let observation = system.classification_events.try_recv().unwrap();
        assert!(observation.contains("Passed through background result classification"));
        assert!(
            system
                .stages
                .try_recv()
                .unwrap()
                .contains("transcription finished")
        );

        // The Task request was accepted after the input was understood. Hold the
        // Subagent's response until the acceptance segment is awaiting playback acknowledgment.
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        let offered = system.stages.recv().await.unwrap();
        assert!(offered.contains("Offered") && offered.contains(&completed.report.id.0));
        ack(&mut device, acceptance, true).await;
        let report = timeout(TIMEOUT / 2, system.spoken(&mut device, ARCHIVED))
            .await
            .expect("the Report offered after input understanding should reach playback");
        ack(&mut device, report, true).await;
        system.delivery_event(&completed, "Confirmed");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interrupting_the_first_related_segment_leaves_the_second_report_pending() {
    timeout(TIMEOUT, async {
        let (end_first, end) = oneshot::channel();
        let end = Mutex::new(Some(end));
        let mut system = System::start_with_speech(None, |synthesize| {
            Arc::new(move |text, heard, utterance| {
                let gate = if text == ARCHIVED {
                    end.lock().unwrap().take()
                } else {
                    None
                };
                let speech = synthesize(text, heard, utterance);
                match gate {
                    Some(gate) => Box::pin(
                        speech.chain(
                            stream::once(async move {
                                gate.await.unwrap();
                            })
                            .filter_map(|()| async { None }),
                        ),
                    ),
                    None => speech,
                }
            })
        })
        .await;
        let mut device = system.connect().await;
        let archive = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        begin(&mut device, 1).await;
        system.classify(&[ARCHIVE], &["unrelated"]).await;
        system.model().await.answer(handoff(FORECAST));
        let forecast = system.enter_subagent().await;
        system.hear(&mut device, "subagent-2").await;

        press(&mut device).await;
        let archive = system.finish(archive, 1, ARCHIVED).await;
        let forecast = system.finish(forecast, 2, FORECASTED).await;
        device.record_sample(5).await;
        system
            .classify(&[ARCHIVE, FORECAST], &["related", "related"])
            .await;
        let foreground = system.model().await;
        let prompt = foreground.body.to_string();
        assert!(prompt.contains(ARCHIVED) && prompt.contains(FORECASTED));
        foreground.answer(text("Both stations were checked."));

        let audio = device.receive().await;
        assert_eq!(audio["type"], "audio");
        let first = audio["segment"].as_u64().unwrap();
        assert_eq!(system.fixture.speech.recv().await.unwrap(), ARCHIVED);
        ack(&mut device, first, false).await;
        assert!(system.delivery_events.try_recv().is_err());
        end_first.send(()).unwrap();
        assert_eq!(
            device.receive().await,
            json!({"type":"segment_end","segment":first})
        );
        device.send(json!({"type":"button_down"})).await;
        assert_eq!(
            device.receive().await,
            json!({"type":"interrupted","unconfirmed":[first]})
        );
        assert_eq!(device.receive().await, json!({"type":"recording"}));
        let abandoned = system.delivery_events.try_recv().unwrap();
        assert!(
            abandoned.contains(&archive.report.id.0)
                && abandoned.contains(&format!("segment={first}")),
            "{abandoned}"
        );
        ack(&mut device, first, false).await;

        device.record_sample(7).await;
        let classify = system.model().await;
        assert_ne!(classify.body["stream"], true);
        let prompt = classify.body["messages"].to_string();
        assert!(
            prompt.contains(&forecast.report.id.0) && !prompt.contains(&archive.report.id.0),
            "{prompt}"
        );
        classify.answer(text(r#"["unrelated"]"#));
        system.model().await.answer(text("Four."));
        system.hear(&mut device, "Four.").await;
        let second = system.spoken(&mut device, FORECASTED).await;
        ack(&mut device, first, false).await;
        ack(&mut device, second, true).await;
        let confirmed = system.delivery_events.try_recv().unwrap();
        assert!(
            confirmed.contains(&forecast.report.id.0)
                && confirmed.contains(&format!("segment={second}")),
            "{confirmed}"
        );
        ack(&mut device, second, false).await;
        system.query(&mut device, &archive, ARCHIVED).await;
        system.query(&mut device, &forecast, FORECASTED).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn empty_or_failed_transcription_keeps_the_report_pending_until_a_request_is_understood() {
    timeout(TIMEOUT, async {
        for (transcript, outcome) in [
            (Ok("  ".into()), "empty"),
            (Err("fixture ASR failed".into()), "failed"),
        ] {
            let (submitted, submission) = oneshot::channel();
            let (answer, transcription) = oneshot::channel();
            let gate = Arc::new(Mutex::new(Some((submitted, transcription))));
            let transcribe: voice_server::Transcribe = Arc::new(move |mut recording| {
                let gate = gate.clone();
                Box::pin(async move {
                    let pcm = recording.recv().await.expect("recorded PCM");
                    assert_eq!(pcm.len(), 1);
                    assert!(recording.recv().await.is_none());
                    match pcm[0] {
                        1 => Ok(fixture::HANDOFF.into()),
                        2 => Ok(fixture::LOOKUP.into()),
                        7 => Ok("What is two plus two?".into()),
                        21 => {
                            let (submitted, transcription) = gate.lock().unwrap().take().unwrap();
                            submitted.send(()).unwrap();
                            transcription.await.unwrap()
                        }
                        sample => panic!("unexpected PCM sample {sample}"),
                    }
                })
            });
            let mut system =
                System::start_with_speech(Some(transcribe), |synthesize| synthesize).await;
            let mut device = system.connect().await;
            let archive = system.handoff(&mut device, 1, 1, ARCHIVE).await;
            assert!(
                system
                    .stages
                    .recv()
                    .await
                    .unwrap()
                    .contains("outcome=\"ok\"")
            );

            begin(&mut device, 21).await;
            submission.await.unwrap();
            let archive = system.finish(archive, 1, ARCHIVED).await;
            let offered = system.stages.recv().await.unwrap();
            assert!(
                offered.contains("Offered") && offered.contains(&archive.report.id.0),
                "{offered}"
            );
            ack(&mut device, 90_000, false).await;
            answer.send(transcript).unwrap();
            let finished = system.stages.recv().await.unwrap();
            assert!(
                finished.contains(&format!("outcome=\"{outcome}\"")),
                "{finished}"
            );
            if outcome == "failed" {
                assert_eq!(device.receive().await, json!({"type":"turn_failed"}));
            }
            assert!(
                timeout(Duration::from_millis(50), device.receive())
                    .await
                    .is_err(),
                "the device spoke after {outcome} ASR"
            );
            assert!(system.fixture.speech.try_recv().is_err());

            begin(&mut device, 7).await;
            system.classify(&[ARCHIVE], &["unrelated"]).await;
            system.model().await.answer(text("Four."));
            system.hear(&mut device, "Four.").await;
            let result = system.spoken(&mut device, ARCHIVED).await;
            ack(&mut device, result, true).await;
            system.delivery_event(&archive, "Confirmed");
            system.query(&mut device, &archive, ARCHIVED).await;
        }
    })
    .await
    .unwrap();
}
