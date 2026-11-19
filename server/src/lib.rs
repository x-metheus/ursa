//! 服务端 for one 会话 and its effective WebSocket 连接.
//!
//! Uplink binary frames are 20 ms PCM. Flowcat's `MockVad` (volume gate, no ONNX)
//! plus `VadProcessor` marks 停说 after [`STOP_SILENCE`] of silence. The utterance
//! is then 听写, completed, split into sentences, and 合成 back down the same socket.
//!
//! Every cloud stage is a future the pipeline awaits inside a `select!` on
//! `turn::TurnGate`, so 打断 drops the wait instead of waiting for the provider
//! to answer or to send its next chunk. Frames carry the generation they were
//! produced under, so a result already queued cannot reach the next 应答.
//!
//! Final 听写 is persisted independently; each confirmed `segment_end` saves
//! spoken text. The final `audio_end` confirmation commits staged tool changes
//! only after normal completion and all preceding segments are confirmed.
//!
//! A finished 独立任务's result is said on the sole effective idle 连接 as an
//! ordinary 应答. A successful replacement permanently revokes the old input,
//! model continuation and delivery authority, not session-owned work.

mod admission;
pub mod audio;
mod connections;
pub mod context;
mod direct_calls;
mod durable;
mod execution;
pub use direct_calls::{DirectCallAction, DirectCallCapacity, DirectRun};
mod job_action;
pub mod jobs;
mod memory;
mod pipeline;
mod playback;
mod processors;
mod prompt_view;
mod response;
pub mod retry;
mod schedule;
pub mod tasks;
mod test_support;
mod transport;
mod turn;
mod turn_state;
mod types;
pub use job_action::JobAction;
pub use jobs::{AskUserTools, JobTools};
pub use memory::log as observation_log;
pub use memory::set_after_memory_save;
pub use memory::{
    HistoryBoundary, HistoryFragment, HistoryOutcome, HistoryRangeCursor, HistoryRangePage,
    HistorySelection, HistoryWindow, MemoryBudget, MemorySegment, MemorySource, MemoryTools,
    MessageHistory, RebuildSnapshot, SourceState, ToolRefs, WorkingMemoryRef,
};
pub use pipeline::{
    BoundSession, bind, bind_with_clock, bind_with_options, bind_with_options_and_clock,
};
use playback::{Confirmations, FailurePlayback, UnackedSegment};
pub use tasks::TaskTools;
pub use test_support::{ready, sync1, sync3, sync4};
pub use types::{
    BackgroundRun, BoxFuture, Complete, CompletionEvent, CompletionStream, CorrectTranscript,
    FinishedTurn, JobAfterSaveHook, JobDirectorySyncHook, MaintenanceFits, ONSET_SPEECH,
    ProfileRefresh, PromptView, STOP_SILENCE, SessionDoubles, SessionOptions, StreamingSynthesize,
    Summarize, SummarizeExtract, SynthesisStream, Synthesize, TEXT_CHAR_LIMIT, TextTarget,
    TextWrite, TextWriter, Transcribe, WriteOutcome,
};
pub mod scheduled_tasks;
pub mod voice_agent;
pub mod voice_samples;
pub mod volcengine;

use std::sync::Arc;

use flowcat_core::processor::frame::{AudioFrame, Frame};
use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use connections::{ConnectionId, Connections};
use pipeline::{Stores, build_pipeline, decode_frame, pipeline_params, protocol_frame};
use transport::{ConnectionSocket, send_presentation};
use turn::TurnGate;
use turn_state::{PendingPlayback, StagedTexts, TurnSlot};

async fn session(
    socket: TcpStream,
    doubles: SessionDoubles,
    stores: Stores,
    cancel: CancellationToken,
    options: SessionOptions,
) {
    let memory = Arc::clone(&stores.memory);
    let peer = socket.peer_addr().ok();
    let ws = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        result = tokio_tungstenite::accept_async(socket) => match result {
            Ok(ws) => ws,
            Err(_) => { tracing::warn!(?peer, "连接握手失败"); return; }
        },
    };
    tracing::info!(?peer, "连接接入");
    let (down_tx, mut down_rx) = mpsc::unbounded_channel();
    let gate = Arc::new(TurnGate::new());
    let connection = stores.connections.register(Arc::clone(&gate));
    struct ConnectionGuard(Arc<Connections>, ConnectionId);
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            self.0.unregister(self.1);
        }
    }
    let _connection_guard = ConnectionGuard(Arc::clone(&stores.connections), connection);
    let mut execution_rx = stores.jobs.execution();
    gate.set_background(stores.jobs.is_executing()).await;
    let turns = Arc::new(TurnSlot::foreground(Arc::clone(&gate)));
    let mut confirmations = Confirmations::new(&stores, Arc::clone(&turns));
    let pipeline = build_pipeline(
        doubles,
        &stores,
        down_tx,
        Arc::clone(&gate),
        Arc::clone(&turns),
        options,
    );
    let (run, queue) = response::ConnectionRun::start(
        pipeline,
        Arc::clone(&gate),
        Arc::clone(&turns),
        Arc::clone(&memory),
    );

    let (mut write, mut read) = ConnectionSocket {
        socket: ws,
        gate: Arc::clone(&gate),
    }
    .split();
    let mut cancel_rx = gate.cancelled();
    let mut presentation_rx = gate.presentation();
    let mut sent_presentation: Option<turn::Presentation> = None;
    let mut bot_playback = false;
    let mut hearing = false;
    let mut next_id = 0u64;
    let mut failure_playback: Option<FailurePlayback> = None;
    let mut admission = admission::ResultAdmission::new(&stores, Arc::clone(&turns), connection);
    let mut finished_jobs = stores.jobs.delivery_ready();
    let mut direct_ready = stores.memory.direct.ready();
    // The generation the client has been told to clear. A newer one must not
    // send PCM before its `clear`, even if the wake is still queued.
    let mut cleared = gate.generation();
    // Finish admitted recording/source bookkeeping before teardown rather than
    // dropping a reserved Job midway through its source write. Its old gate
    // already forbids new input commits, dispatch and actual output polls.
    loop {
        if confirmations.retry(&gate).await && bot_playback {
            bot_playback = false;
            let _ = queue.send(Frame::BotStoppedSpeaking);
        }
        confirmations.settle_idle(&gate, failure_playback.is_none() && !bot_playback);
        if confirmations.invalidate(&gate) {
            failure_playback = None;
            if bot_playback {
                bot_playback = false;
            }
            if write
                .send(Message::Text(protocol::clear_text().into()))
                .await
                .is_err()
            {
                break;
            }
            cleared = gate.generation();
            sent_presentation = None;
        }
        // The transport supplies only availability. Admission owns reservation,
        // source preparation, first offering and every pre-output failure.
        if confirmations.can_offer()
            && failure_playback.is_none()
            && !bot_playback
            // Onset is user priority even before VAD finishes capture.
            && !hearing
            && !admission.offer_direct(&gate, &queue).await
            && let Some(active) = admission.offer(&gate, &queue).await
        {
            confirmations.begin_delivery(active);
        }
        let direct_retry = stores.memory.direct.retry_at();
        // A test holds user-speech onset before the turn is marked. Apply a
        // job edge that is already waiting before that turn can own the gate,
        // instead of leaving the edge behind a full audio select arm.
        tokio::select! {
            _ = gate.retired() => break,
            _ = cancel.cancelled() => break,
            changed = direct_ready.changed() => {
                if changed.is_err() { break; }
            }
            _ = tokio::time::sleep_until(direct_retry.unwrap_or_else(tokio::time::Instant::now)), if direct_retry.is_some() => {}
            changed = finished_jobs.changed() => {
                if changed.is_err() { break; }
            }
            _ = tokio::time::sleep_until(confirmations.retry_at().unwrap_or_else(tokio::time::Instant::now)), if confirmations.retry_at().is_some() => {
                confirmations.retry_woke();
            }
            _ = tokio::time::sleep_until(admission.retry_at().unwrap_or_else(tokio::time::Instant::now)), if admission.retry_at().is_some() => {
                admission.retry_woke(&gate);
            }
            _ = std::future::ready(()), if failure_playback.is_some() => {
                let notice = failure_playback.as_mut().expect("失败播报");
                if notice.segment.generation != gate.generation() {
                    failure_playback = None;
                    continue;
                }
                if notice.offset < notice.pcm.len() {
                    let end = (notice.offset + protocol::SAMPLES_PER_FRAME).min(notice.pcm.len());
                    let samples = &notice.pcm[notice.offset..end];
                    let bytes = if samples.len() == protocol::SAMPLES_PER_FRAME {
                        protocol_frame(samples)
                    } else {
                        let mut frame = [0; protocol::SAMPLES_PER_FRAME];
                        frame[..samples.len()].copy_from_slice(samples);
                        protocol_frame(&frame)
                    };
                    notice.offset = end;
                    if write.send(Message::Binary(bytes.into())).await.is_err() { break; }
                } else {
                    let mut segment = failure_playback.take().expect("失败播报").segment;
                    next_id += 1;
                    segment.id = next_id;
                    confirmations.announce(segment);
                    if write.send(Message::Text(protocol::segment_end_text(next_id).into())).await.is_err() { break; }
                }
            }
            incoming = presentation_rx.recv() => {
                let Some(current) = incoming else { break; };
                if send_presentation(&mut write, &gate, &mut presentation_rx, Some(current), &mut sent_presentation).await.is_err() { break; }
            }
            changed = execution_rx.changed() => {
                if changed.is_err() { break; }
                let executing = *execution_rx.borrow_and_update();
                gate.set_background(executing).await;
            }
            changed = cancel_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                // 打断. Nothing from the old 应答 may commit or keep playing.
                tracing::info!(?peer, "清空播放");
                cleared = gate.generation();
                confirmations.cleared(&gate, cleared).await;
                failure_playback = None;
                if bot_playback {
                    bot_playback = false;
                    let _ = queue.send(Frame::BotStoppedSpeaking);
                }
                if write
                    .send(Message::Text(protocol::clear_text().into()))
                    .await
                    .is_err()
                {
                    break;
                }
                sent_presentation = None;
                if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
            }
            incoming = read.next() => {
                match incoming {
                    Some(Ok(Message::Binary(payload))) => {
                        let Some(pcm) = decode_frame(&payload) else {
                            tracing::warn!(bytes = payload.len(), "上行帧长度不对");
                            continue;
                        };
                        let speech = pcm.iter().any(|sample| sample.unsigned_abs() > 800);
                        if speech && !hearing {
                            tracing::info!(?peer, "收到语音");
                        }
                        hearing = speech;
                        let frame = Frame::InputAudio(Arc::new(AudioFrame::mono(
                            pcm,
                            protocol::SAMPLE_RATE_HZ,
                        )));
                        if queue.send(frame).is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if write.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        let trimmed = text.trim();
                        if trimmed == protocol::FINISH_TEXT {
                            if queue
                                .send(processors::utterance_wake(processors::UtteranceControl::Finish))
                                .is_err()
                            {
                                break;
                            }
                        } else if trimmed == protocol::INTERRUPT_TEXT {
                            hearing = true;
                            gate.cancel();
                            // Ahead of the PCM this press starts, so that audio
                            // is collected under the new turn.
                            if queue
                                .send(processors::utterance_press(
                                    processors::UtteranceControl::Interrupt,
                                ))
                                .is_err()
                            {
                                break;
                            }
                        } else if let Some(id) = protocol::parse_played(trimmed) {
                            if confirmations.played_event(id, &gate).await && bot_playback {
                                bot_playback = false;
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                        } else {
                            tracing::debug!(%text, "忽略上行文本");
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(other)) => {
                        tracing::debug!(?other, "忽略上行消息");
                    }
                    Some(Err(err)) => {
                        tracing::warn!(%err, "上行读取失败");
                        break;
                    }
                }
            }
            outgoing = down_rx.recv() => {
                match outgoing {
                    Some(processors::DownlinkMessage::Pcm { generation, bytes }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // Old audio was playing or awaited an ack, and a new turn
                        // is speaking: the client must drop it before this one.
                        // Nothing to clear at the start of a turn that never sent
                        // audio, so a fresh connection does not clear first.
                        if generation != cleared && (bot_playback || confirmations.has_reply()) {
                            confirmations.superseded(generation, &gate).await;
                            if bot_playback {
                                bot_playback = false;
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                            if write
                                .send(Message::Text(protocol::clear_text().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            sent_presentation = None;
                        }
                        cleared = generation;
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        if !bot_playback {
                            bot_playback = true;
                            tracing::info!(?peer, "开始播放");
                            // Arm Vad's barge-in gate before the client can answer
                            // this frame with speech. The head queue is ordered, so
                            // this lands before that speech.
                            if queue.send(Frame::BotStartedSpeaking).is_err() {
                                break;
                            }
                        }
                        if write.send(Message::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                        gate.milestone(generation, turn::LatencyStage::Sent);
                    }
                    Some(processors::DownlinkMessage::SegmentEnded { generation, text }) => {
                        if generation != gate.generation() { continue; }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        let Some(source_id) = turns.source(generation) else { continue; };
                        next_id += 1;
                        let Some(memory_epoch) = turns.source_epoch(generation) else { continue; };
                        confirmations.announce(UnackedSegment { id: next_id, generation, source_id: Some(source_id), memory_epoch, text, failure_notice: false });
                        if write.send(Message::Text(protocol::segment_end_text(next_id).into())).await.is_err() { break; }

                    }
                    Some(processors::DownlinkMessage::FailureNotice { generation, pcm, text, source_id, memory_epoch }) => {
                        if generation != gate.generation() || pcm.is_empty() { continue; }
                        // Consume the failure cancel here too: select may deliver the notice before its clear wake.
                        cancel_rx.borrow_and_update();
                        if generation != gate.generation() { continue; }
                        if cleared != generation {
                            confirmations.superseded(generation, &gate).await;
                            if bot_playback {
                                bot_playback = false;
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                            if write.send(Message::Text(protocol::clear_text().into())).await.is_err() { break; }
                            cleared = generation;
                            sent_presentation = None;
                        }
                        if generation != gate.generation() { continue; }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        bot_playback = true;
                        if queue.send(Frame::BotStartedSpeaking).is_err() { break; }
                        failure_playback = Some(FailurePlayback {
                            pcm,
                            offset: 0,
                            segment: UnackedSegment { id: 0, generation, source_id, memory_epoch, text, failure_notice: true },
                        });
                    }
                    Some(processors::DownlinkMessage::AudioEnded { generation, pending }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        // `audio_end` means the bytes were sent, not that the
                        // device finished playing them. User input can still
                        // stop this answer until the client confirms `played`.
                        next_id += 1;
                        let id = next_id;
                        tracing::info!(?peer, id, "应答已交付，等播放确认");
                        confirmations.audio_ended(id, generation, pending);
                        if write
                            .send(Message::Text(protocol::audio_end_text(id).into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::Aborted { generation }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // No `audio_end`: there is no complete 应答 to ack.
                        tracing::info!(?peer, "应答没有交付，不提交记忆");
                        confirmations.aborted(generation);
                        if bot_playback {
                            bot_playback = false;
                            let _ = queue.send(Frame::BotStoppedSpeaking);
                        }
                    }
                    None => break,
                }
            }
        }
    }

    tracing::info!(?peer, "连接结束");
    run.disconnect(&mut confirmations).await;
}

#[cfg(test)]
mod delivery_stop_tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::jobs::JobStore;
    use super::memory::{MEMORY_SAVE_HOOK_TEST as MEMORY_HOOK_TEST, MemoryStore};
    use super::tasks::system_now;

    #[tokio::test]
    async fn heard_recording_does_not_write_job_progress() {
        cumulative_played_recovers_after_write_failure("jobs.json.tmp", false).await;
    }

    #[tokio::test]
    async fn cumulative_played_keeps_every_heard_sentence_after_memory_retry() {
        cumulative_played_recovers_after_write_failure("memory.tmp", false).await;
    }

    #[tokio::test]
    async fn forgetting_a_pending_cumulative_confirmation_never_restores_its_text() {
        cumulative_played_recovers_after_write_failure("memory.tmp", true).await;
    }

    async fn cumulative_played_recovers_after_write_failure(blocked_file: &str, forget: bool) {
        let dir = std::env::temp_dir().join(format!(
            "ursa-proof-cumulative-{}-{}-{}-{}",
            blocked_file,
            forget,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let slots = super::execution::ExecutionSlots::new();
        let jobs = Arc::new(JobStore::open(&dir, Arc::clone(&clock), Arc::clone(&slots)).unwrap());
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                crate::Summarize::unmeasured(Arc::new(|_, _, _, _| noop_summary())),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        let tasks = Arc::new(super::tasks::TaskStore::open(&dir, clock, slots).unwrap());
        let accepted = jobs.start_for_test("查三个已确认事项");
        let id = accepted["id"].as_str().unwrap().to_owned();
        const ANSWER: &str = "第一句。第二句。第三句。";
        jobs.finish_for_test(&id, ANSWER);
        let claim = jobs.claim_delivery().unwrap();
        assert_eq!(claim.job, id);
        let source = memory.record_delivery(&id).await.unwrap();
        let turns = Arc::new(super::TurnSlot::new());
        turns.begin_delivery(1, memory.epoch());
        turns.set_source(1, source.clone());
        assert!(claim.reservation.offer_to(&turns, 1));
        let stores = super::Stores {
            memory: Arc::clone(&memory),
            tasks,
            jobs: Arc::clone(&jobs),
            connections: Arc::new(super::Connections::new()),
        };
        let connection = stores
            .connections
            .register(Arc::new(super::TurnGate::new()));
        let mut active = super::playback::ActiveDelivery {
            generation: 1,
            job: id.clone(),
            _owner: stores.connections.begin_delivery(connection).unwrap(),
            sentences: vec!["第一句。".into(), "第二句。".into(), "第三句。".into()],
            announced: vec![1, 2, 3],
            played: 0,
            source_id: source.clone(),
            memory_epoch: memory.epoch(),
            interrupted: true,
            interrupted_generation: 2,
            new_turn_seen: true,
        };
        let blocked = dir.join(blocked_file);
        if blocked_file == "memory.tmp" {
            let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
            conn.execute_batch("CREATE TRIGGER reject_segments BEFORE INSERT ON segments BEGIN SELECT RAISE(ABORT, 'injected memory failure'); END;").unwrap();
        } else {
            std::fs::create_dir(&blocked).unwrap();
        }
        let mut pending = Vec::new();
        let through = active.newly_heard(3, None).unwrap();
        let saved = super::playback::record_delivery_heard(
            &stores,
            &turns,
            &mut active,
            through,
            &mut pending,
        )
        .await;
        if blocked_file == "jobs.json.tmp" {
            assert!(
                saved,
                "heard-memory recording is independent of the Job file"
            );
            assert!(pending.is_empty());
        } else {
            assert!(!saved);
            assert_eq!(
                pending.len(),
                3,
                "the complete cumulative range waits for recording"
            );
        }
        let mut active = Some(active);
        let mut segments = std::collections::VecDeque::new();
        super::playback::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut active,
        )
        .await;
        if blocked_file == "memory.tmp" {
            assert!(
                !pending.is_empty(),
                "retry waits for the failed memory write"
            );
        }
        if blocked_file == "memory.tmp" {
            let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
            conn.execute_batch("DROP TRIGGER reject_segments;").unwrap();
        } else {
            std::fs::remove_dir(blocked).unwrap();
        }
        if forget {
            let source = active.as_ref().unwrap().source_id.clone();
            memory
                .view("请忘掉这个任务")
                .await
                .memory()
                .call(json!({
                    "action":"forget", "source_ids":[source], "expected_profile":"", "profile":"",
                }))
                .await
                .expect("the user-authorized forget completes before retry");
        }
        super::playback::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut active,
        )
        .await;
        assert!(pending.is_empty(), "the disk recovered");
        let recalled = memory
            .view("查询记忆")
            .await
            .memory()
            .call(json!({
                "action":"recall", "source_ids":[source]
            }))
            .await;
        if forget {
            assert!(jobs.is_invalid(&id));
            assert!(recalled.is_err(), "forgotten source cannot be recalled");
        } else {
            let recalled = recalled.unwrap();
            assert_eq!(recalled["sources"][0]["reply"], ANSWER);
            assert_eq!(
                recalled["sources"][0]["segments"].as_array().unwrap().len(),
                3
            );
            assert_eq!(jobs.list_for_test()[0]["result"], ANSWER);
        }
        turns.release_deliveries(1);
        assert!(
            jobs.claim_delivery().is_none(),
            "recording cannot restart ended speech"
        );
        memory.quiesce().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn noop_summary() -> super::BoxFuture<Result<String, String>> {
        Box::pin(async { Ok(String::new()) })
    }

    #[tokio::test]
    async fn one_final_websocket_played_records_two_job_sources_and_commits_once_without_job_writes()
     {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;

        let dir = std::env::temp_dir().join(format!(
            "ursa-websocket-final-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let executions = super::execution::ExecutionSlots::new();
        let tasks = Arc::new(
            super::tasks::TaskStore::open(&dir, Arc::clone(&clock), Arc::clone(&executions))
                .unwrap(),
        );
        let jobs = Arc::new(JobStore::open(&dir, Arc::clone(&clock), executions).unwrap());
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let completion_started = Arc::new(tokio::sync::Notify::new());
        let resume_completion = Arc::new(tokio::sync::Notify::new());
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                crate::Summarize::unmeasured(Arc::new(|_, _, _, _| noop_summary())),
                clock,
            )
            .unwrap(),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        let stores = super::Stores {
            memory: Arc::clone(&memory),
            tasks,
            jobs: Arc::clone(&jobs),
            connections: Arc::new(super::Connections::new()),
        };
        let completion_started_for_model = Arc::clone(&completion_started);
        let resume_completion_for_model = Arc::clone(&resume_completion);
        let doubles = super::SessionDoubles {
            transcribe: super::sync1(|_: Arc<[i16]>| Ok("两个任务结果怎么样？".to_owned())),
            complete: Arc::new(move |_, view| {
                let completion_started = Arc::clone(&completion_started_for_model);
                let resume_completion = Arc::clone(&resume_completion_for_model);
                Box::pin(futures::stream::once(async move {
                    completion_started.notify_one();
                    resume_completion.notified().await;
                    let job_tools = view.jobs();
                    let first = job_tools
                        .call(serde_json::json!({"action":"get","id":"job-1"}))
                        .await?;
                    let second = job_tools
                        .call(serde_json::json!({"action":"get","id":"job-2"}))
                        .await?;
                    assert!(first.to_string().contains("succeeded"), "{first}");
                    assert!(second.to_string().contains("succeeded"), "{second}");
                    assert_eq!(
                        view.write(super::TextTarget::Profile, "确认后的人格"),
                        super::WriteOutcome::Staged
                    );
                    Ok(super::CompletionEvent::Text("查到了。".to_owned()))
                }))
            }),
            synthesize: super::sync3(|_: String, _: String, _: u64| {
                Ok(vec![4000i16; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: super::Summarize::unmeasured(super::sync4(
                |_: Option<String>, _: Vec<super::FinishedTurn>, _: String, _: String| {
                    Ok(serde_json::json!({
                        "observations": [],
                        "profile": null,
                        "reflection": ""
                    })
                    .to_string())
                },
            )),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let session_cancel = cancel.clone();
        let session_task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            super::session(
                socket,
                doubles,
                stores,
                session_cancel,
                super::SessionOptions::default(),
            )
            .await;
        });
        let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{addr}"))
            .await
            .unwrap();
        for (sample, count) in [
            (8000i16, super::ONSET_SPEECH.as_millis() / 20),
            (0i16, super::STOP_SILENCE.as_millis() / 20),
        ] {
            let bytes: Vec<u8> = (0..protocol::SAMPLES_PER_FRAME)
                .flat_map(|_| sample.to_le_bytes())
                .collect();
            for _ in 0..count {
                socket
                    .send(Message::Binary(bytes.clone().into()))
                    .await
                    .unwrap();
            }
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            completion_started.notified(),
        )
        .await
        .expect("foreground completion did not start");
        jobs.finish_for_test(&job1, "查到了。甲还没说。");
        jobs.finish_for_test(&job2, "查到了。乙还没说。");
        resume_completion.notify_one();
        let (segment_id, final_id) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let mut segment_id = None;
                loop {
                    let message = socket.next().await.expect("session closed").unwrap();
                    if let Message::Text(text) = message {
                        if let Some(id) = protocol::parse_segment_end(&text) {
                            segment_id = Some(id);
                        }
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break (segment_id.expect("segment_end precedes audio_end"), id);
                        }
                    }
                }
            })
            .await
            .expect("the answer did not finish synthesis");
        assert!(final_id > segment_id);
        assert!(
            memory
                .checked_contents(super::TextTarget::Profile)
                .unwrap()
                .is_empty()
        );

        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        socket
            .send(Message::Text(protocol::played_text(segment_id).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![1].into())).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert!(
            memory
                .checked_contents(super::TextTarget::Profile)
                .unwrap()
                .is_empty(),
            "segment ACK cannot commit staged writes"
        );
        socket
            .send(Message::Text(protocol::played_text(final_id).into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(protocol::played_text(final_id).into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(protocol::played_text(segment_id).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![2].into())).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert_eq!(
            memory.checked_contents(super::TextTarget::Profile).unwrap(),
            "确认后的人格"
        );
        assert!(!dir.join("档案").exists());
        let recalled = memory
            .view("查询记忆")
            .await
            .memory()
            .call(json!({
                "action":"recall", "source_ids":["source-1"]
            }))
            .await
            .unwrap();
        let source = &recalled["sources"][0];
        assert_eq!(source["state"], "completed");
        assert_eq!(source["reply"], "查到了。");
        assert_eq!(source["segments"].as_array().unwrap().len(), 1);
        assert_eq!(source["jobs"], json!(["job-1", "job-2"]));
        assert_eq!(jobs.list_for_test()[0]["result"], "查到了。甲还没说。");
        assert_eq!(jobs.list_for_test()[1]["result"], "查到了。乙还没说。");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), async {
                loop {
                    match socket.next().await.unwrap().unwrap() {
                        Message::Binary(_) => return,
                        Message::Text(text) if protocol::parse_audio_end(&text).is_some() => return,
                        _ => {}
                    }
                }
            })
            .await
            .is_err(),
            "a confirmation never creates a second presentation"
        );
        std::fs::remove_dir(blocked).unwrap();
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(3), session_task)
            .await
            .unwrap()
            .unwrap();
        memory.quiesce().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn normal_played_commits_result_attribution_with_the_confirmed_sentence() {
        let _hook_guard = MEMORY_HOOK_TEST.lock().await;
        let dir = std::env::temp_dir().join(format!(
            "ursa-normal-result-{}-{}",
            std::process::id(),
            system_now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                crate::Summarize::unmeasured(Arc::new(|_, _, _, _| noop_summary())),
                clock,
            )
            .unwrap(),
        );
        let source = memory.record_delivery("job-1").await.unwrap();
        let epoch = memory.epoch();
        let saved_dir = dir.clone();
        super::set_after_memory_save(Some(Arc::new(move |saved: &std::path::Path| {
            if saved.parent() != Some(saved_dir.as_path()) {
                return;
            }
            let saved = crate::memory::stored_document(&saved_dir).unwrap();
            let segment = &saved["sources"][0]["segments"][0];
            if segment["text"] == "查到了。" {
                assert_eq!(
                    segment["jobs"],
                    json!(["job-1", "job-2"]),
                    "one durable confirmation includes every Job"
                );
                panic!("process exits after memory save, before jobs progress save");
            }
        })));
        let memory_for_played = Arc::clone(&memory);
        let played = tokio::spawn(async move {
            memory_for_played
                .append_result_segment(
                    epoch,
                    &source,
                    "查到了。",
                    &["job-1".into(), "job-2".into()],
                )
                .await
                .unwrap();
        })
        .await;
        super::set_after_memory_save(None);
        assert!(
            played.is_err(),
            "the save hook simulates the crash boundary"
        );
        let persisted = crate::memory::stored_document(&dir).unwrap();
        assert_eq!(
            persisted["sources"][0]["segments"][0]["jobs"],
            json!(["job-1", "job-2"])
        );
        std::fs::remove_dir_all(dir).ok();
    }
}

#[cfg(test)]
mod turn_slot_tests {
    use super::*;

    #[test]
    fn delayed_cancellation_preserves_a_newer_turn_and_its_staged_write() {
        let turns = TurnSlot::new();
        turns.begin(
            3,
            String::new(),
            String::new(),
            tasks::StagedTasks::default(),
            0,
        );
        turns.set_source(3, "new-input".into());
        turns.stage_text(3, TextTarget::Persona, "new persona".into());
        turns.cancel_older_than(2);
        assert_eq!(turns.take_source_older_than(2), None);
        assert_eq!(turns.source(3).as_deref(), Some("new-input"));
        assert_eq!(
            turns.staged_body(3, TextTarget::Persona).as_deref(),
            Some("new persona")
        );
        turns.cancel_older_than(4);
        assert_eq!(
            turns.take_source_older_than(4).as_deref(),
            Some("new-input")
        );
        assert_eq!(turns.staged_body(3, TextTarget::Persona), None);
    }
}
