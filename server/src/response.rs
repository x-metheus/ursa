//! Owners of an answer's execution and the connection pipeline that delivers it.
//!
//! Completion events describe execution facts, not playback. `AnswerRun` owns
//! their stream, accumulated text and tool presentation until generation ends;
//! `TurnSlot` retains staged writes and source/Job attribution until playback.
//! Issued direct tools belong to the session; the disposable model continuation
//! and its delivery still belong to this turn.

use std::collections::HashSet;
use std::sync::Arc;

use flowcat_core::pipeline::{Pipeline, PipelineTask};
use flowcat_core::processor::frame::Frame;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::memory::MemoryStore;
use crate::playback::Confirmations;
use crate::turn::TurnGate;
use crate::{
    Complete, CompletionEvent, CompletionStream, FinishedTurn, PendingPlayback, PromptView, Stores,
    TurnSlot,
};

/// Prepares foreground execution with the same source, write and Job ownership.
/// Processors only translate its spoken output into pipeline frames.
pub(crate) struct Answers {
    complete: Complete,
    memory: Arc<MemoryStore>,
    tasks: Arc<crate::tasks::TaskStore>,
    jobs: Arc<crate::jobs::JobStore>,
    turns: Arc<TurnSlot>,
    gate: Arc<TurnGate>,
}

impl Answers {
    pub(crate) fn new(
        complete: Complete,
        stores: &Stores,
        turns: Arc<TurnSlot>,
        gate: Arc<TurnGate>,
    ) -> Self {
        Self {
            complete,
            memory: Arc::clone(&stores.memory),
            tasks: Arc::clone(&stores.tasks),
            jobs: Arc::clone(&stores.jobs),
            turns,
            gate,
        }
    }

    pub(crate) async fn start(
        &self,
        generation: u64,
        heard: &str,
        reserved: Option<crate::DirectRun>,
    ) -> Option<AnswerRun> {
        let source_id = self.turns.source(generation);
        let view = tokio::select! {
            biased;
            _ = self.gate.stale(generation) => return None,
            view = self.memory.view_for(heard, source_id.as_deref()) => view,
        };
        if generation != self.gate.generation() {
            return None;
        }
        let view = self.turns.prepare(
            generation,
            view,
            Arc::clone(&self.memory),
            Arc::clone(&self.tasks),
        );
        // Reading a finished Job in this answer claims its delivery under the
        // same turn as its staged writes and memory source.
        let mut view = self.jobs.attach(
            view,
            crate::jobs::TurnClaim {
                generation,
                turns: Arc::clone(&self.turns),
            },
        );
        let history = view.history();
        view.memory = self
            .memory
            .tools_with_snapshot(
                Some((Arc::clone(&self.gate), generation)),
                view.working_memory_scope.clone(),
            )
            .with_history(history);
        let direct = reserved.unwrap_or_else(|| {
            self.memory.direct.foreground(
                &self.memory,
                view.memory_epoch(),
                source_id,
                Arc::clone(&self.gate),
                generation,
                false,
            )
        });
        let history = direct.history().with_selection_from(&view.history());
        view.memory = view.memory.with_history(history);
        view.direct_results = direct.facts();
        if heard.is_empty() && view.direct_results.is_none() {
            return None;
        }
        view.direct = Some(direct.clone());
        let span = tracing::info_span!(
            "voice_answer",
            connection_id = self.gate.connection_id(),
            generation
        );
        let chunks = span.in_scope(|| (self.complete)(heard.to_owned(), view));
        Some(AnswerRun {
            direct,
            chunks,
            generation,
            heard: heard.to_owned(),
            reply: String::new(),
            tools: HashSet::new(),
            turns: Arc::clone(&self.turns),
            gate: Arc::clone(&self.gate),
        })
    }
}

/// Only the output a sentence processor needs. Execution events stay in the run.
pub(crate) enum AnswerOutput {
    Text(String),
    Boundary,
}

pub(crate) struct AnswerRun {
    direct: crate::DirectRun,
    chunks: CompletionStream,
    generation: u64,
    heard: String,
    reply: String,
    tools: HashSet<String>,
    turns: Arc<TurnSlot>,
    gate: Arc<TurnGate>,
}

impl AnswerRun {
    /// Normal exhaustion stages the finished text once. Staleness and provider
    /// failure never stage it; downstream cancellation/failure still discards
    /// writes under the existing playback rules. Dropping this owner cancels the
    /// old model/delivery wait, not tools already handed to the session.
    pub(crate) async fn next(&mut self) -> Result<Option<AnswerOutput>, String> {
        loop {
            let next = tokio::select! {
                biased;
                _ = self.gate.stale(self.generation) => {
                    return Ok(None)
                },
                next = self.chunks.next() => next,
            };
            let Some(chunk) = next else {
                if self.generation == self.gate.generation() {
                    self.direct.handled();
                    let reply = spoken_reply(&self.reply);
                    if reply.is_empty() {
                        tracing::info!("应答为空");
                    } else {
                        tracing::info!(characters = reply.chars().count(), "应答结束");
                        self.turns.stage(
                            self.generation,
                            FinishedTurn {
                                heard: self.heard.clone(),
                                reply,
                            },
                        );
                    }
                }
                return Ok(None);
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    // Preparation/budget/permanent provider failures end this
                    // handling attempt. Facts remain queryable, but releasing
                    // the stream must not repeatedly announce the same error.
                    if !crate::retry::is_transient(&error) {
                        self.direct.handled();
                    }
                    return Err(error);
                }
            };
            match chunk {
                CompletionEvent::Text(text) => {
                    let text = spoken_chars(&text);
                    if !text.is_empty() {
                        self.gate
                            .milestone(self.generation, crate::turn::LatencyStage::Text);
                        if !text.trim().is_empty() {
                            self.direct.handled();
                        }
                        self.reply.push_str(&text);
                        return Ok(Some(AnswerOutput::Text(text)));
                    }
                }
                CompletionEvent::Boundary => return Ok(Some(AnswerOutput::Boundary)),
                CompletionEvent::ToolStarted { id } => {
                    self.tools.insert(id);
                    self.gate.set_working(self.generation, true);
                }
                CompletionEvent::ToolFinished { id } => {
                    self.tools.remove(&id);
                    self.gate
                        .set_working(self.generation, !self.tools.is_empty());
                }
                CompletionEvent::Retrying => self.gate.resume_processing(self.generation),
            }
        }
    }
}

/// Execute outside playback, returning staged changes to the existing Job or
/// scheduled-task commit policy. Cancellation and failure revoke late writers
/// through the same owner, rather than each scheduler maintaining a lease rule.
pub(crate) async fn background(
    complete: Complete,
    prompt: String,
    mut view: PromptView,
    memory: Arc<MemoryStore>,
    tasks: Arc<crate::tasks::TaskStore>,
    origin: crate::memory::ExecutionOrigin,
) -> Result<(String, Option<PendingPlayback>), String> {
    struct Staging(Arc<TurnSlot>);
    impl Drop for Staging {
        fn drop(&mut self) {
            self.0.cancel_older_than(1);
        }
    }
    let history = memory
        .execution_history(origin.clone(), view.memory_epoch())
        .await
        .map_err(|error| format!("background execution history failed: {error}"))?;
    let source_id = history
        .source_id()
        .or_else(|| {
            if history.is_legacy() {
                origin.parent_source_id()
            } else {
                None
            }
        })
        .map(str::to_owned);
    view.memory = view.memory.with_history(history);
    let staging = Staging(Arc::new(TurnSlot::new()));
    if let Some(id) = source_id {
        staging.0.set_source(0, id);
    }
    let view = staging.0.prepare(0, view, memory, tasks);
    let mut chunks = complete(prompt, view);
    let mut output = String::new();
    while let Some(chunk) = chunks.next().await {
        if let CompletionEvent::Text(text) = chunk? {
            output.push_str(&text);
        }
    }
    Ok((output, staging.0.take(0)))
}

/// Owns the connection's pipeline and its cancellation ordering. Normal socket
/// teardown also settles confirmation attribution and marks the source; an
/// aborted session still cannot leave a provider wait running in the pipeline.
pub(crate) struct ConnectionRun {
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl ConnectionRun {
    pub(crate) fn start(
        pipeline: Pipeline,
        gate: Arc<TurnGate>,
        turns: Arc<TurnSlot>,
        memory: Arc<MemoryStore>,
    ) -> (Self, mpsc::UnboundedSender<Frame>) {
        let task = PipelineTask::new(pipeline, crate::pipeline_params(), vec![]);
        let queue = task.queue_sender();
        let cancel = task.cancel_token();
        let task = tokio::spawn(async move {
            if let Err(err) = task.run().await {
                tracing::error!(%err, "voice pipeline");
            }
        });
        (
            Self {
                gate,
                turns,
                memory,
                cancel,
                task,
            },
            queue,
        )
    }

    pub(crate) async fn disconnect(mut self, confirmations: &mut Confirmations) {
        self.gate.retire();
        self.turns.cancel_older_than(u64::MAX);
        confirmations.disconnected();
        self.cancel.cancel();
        self.task.abort();
        let _ = (&mut self.task).await;
        if let Some(id) = self.turns.take_source_older_than(u64::MAX)
            && let Err(error) = self
                .memory
                .finish_source(&id, crate::SourceState::Disconnected)
                .await
        {
            tracing::error!(%error, "断线状态保存失败");
        }
    }
}

impl Drop for ConnectionRun {
    fn drop(&mut self) {
        self.gate.retire();
        self.turns.cancel_older_than(u64::MAX);
        self.task.abort();
    }
}

/// Letters, numbers, and spoken punctuation. Markdown marks and emoji are not read aloud.
pub(crate) fn spoken_chars(text: &str) -> String {
    text.chars()
        .filter(|ch| {
            ch.is_alphanumeric()
                || ch.is_whitespace()
                || matches!(
                    ch,
                    '，' | '。'
                        | '！'
                        | '？'
                        | '、'
                        | '；'
                        | '：'
                        | ','
                        | '.'
                        | '!'
                        | '?'
                        | '\''
                        | '"'
                        | '-'
                        | '—'
                        | '…'
                )
        })
        .collect()
}

pub(crate) fn spoken_reply(text: &str) -> String {
    spoken_chars(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::spoken_reply;

    #[test]
    fn spoken_reply_drops_markdown_and_emoji() {
        assert_eq!(spoken_reply("哈喽！👋 你好呀。"), "哈喽！ 你好呀。");
        assert_eq!(spoken_reply("**Good morning.**"), "Good morning.");
        assert_eq!(spoken_reply("### 1."), "1.");
        assert_eq!(spoken_reply("😊"), "");
    }
}
