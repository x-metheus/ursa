//! Flowcat `SttService`, `LlmService`, and `TtsService` backed by injected doubles.
//!
//! Rig's role on this path is `LlmService::run_llm`: stream a completion of the
//! new 听写. When the text ends, the 应答 is staged. 记忆 is written only after
//! playback finishes without 打断.

use std::sync::Arc;

use async_trait::async_trait;
use flowcat_core::processor::frame::{AudioFrame, Frame, LlmContext, StartParams};
use flowcat_core::service::{LlmService, SttService, Tool, TtsService};
use flowcat_core::{FlowcatError, Result};
use futures::StreamExt;
use futures::stream::{self, BoxStream};

use crate::memory::MemoryStore;
use crate::{CompletionStream, FinishedTurn, PromptView, SessionDoubles, TurnSlot, WriteOutcome};

pub(crate) struct TranscriptService {
    transcribe: Arc<dyn Fn(&[i16]) -> std::result::Result<String, String> + Send + Sync>,
    muted: bool,
}

pub(crate) struct CompletionService {
    complete: Arc<dyn Fn(&str, &PromptView) -> CompletionStream + Send + Sync>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
}

pub(crate) struct SynthesisService {
    synthesize: Arc<dyn Fn(&str) -> std::result::Result<Vec<i16>, String> + Send + Sync>,
}

impl SessionDoubles {
    pub(crate) fn transcript(&self) -> TranscriptService {
        TranscriptService {
            transcribe: Arc::clone(&self.transcribe),
            muted: false,
        }
    }

    pub(crate) fn completion(
        &self,
        turns: Arc<TurnSlot>,
        memory: Arc<MemoryStore>,
    ) -> CompletionService {
        CompletionService {
            complete: Arc::clone(&self.complete),
            turns,
            memory,
        }
    }

    pub(crate) fn synthesis(&self) -> SynthesisService {
        SynthesisService {
            synthesize: Arc::clone(&self.synthesize),
        }
    }
}

fn install_writer(view: PromptView, turns: Arc<TurnSlot>, memory: Arc<MemoryStore>) -> PromptView {
    turns.begin(
        memory.contents(crate::TextTarget::Persona),
        memory.contents(crate::TextTarget::Profile),
    );
    view.with_writer(Arc::new(move |target, body| {
        if body.chars().count() > crate::TEXT_CHAR_LIMIT {
            let current = turns
                .staged_body(target)
                .unwrap_or_else(|| memory.contents(target));
            return WriteOutcome::OverLimit { current };
        }
        turns.stage_text(target, body.to_string());
        WriteOutcome::Staged
    }))
}

fn current_transcript(ctx: &LlmContext) -> String {
    ctx.messages
        .iter()
        .rev()
        .find_map(|message| {
            if message.get("role").and_then(|role| role.as_str()) != Some("user") {
                return None;
            }
            message
                .get("content")
                .and_then(|content| content.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

#[async_trait]
impl SttService for TranscriptService {
    fn name(&self) -> &str {
        "transcript"
    }

    async fn start(&mut self, _params: &StartParams) -> Result<()> {
        Ok(())
    }

    async fn run_stt(&mut self, audio: Arc<AudioFrame>) -> Result<Vec<Frame>> {
        if self.muted {
            tracing::debug!(samples = audio.pcm.len(), "听写已静音");
            return Ok(Vec::new());
        }
        tracing::info!(samples = audio.pcm.len(), "开始听写");
        let text = (self.transcribe)(&audio.pcm).map_err(FlowcatError::Network)?;
        if text.is_empty() {
            tracing::info!("听写为空");
            return Ok(Vec::new());
        }
        tracing::info!(%text, "听写");
        Ok(vec![Frame::Transcription {
            text,
            user_id: Arc::from("user"),
            language: None,
            final_: true,
        }])
    }

    async fn set_muted(&mut self, muted: bool) {
        self.muted = muted;
    }
}

enum CompletionPhase {
    Start {
        chunks: CompletionStream,
        heard: String,
        pending: Option<String>,
    },
    Text {
        chunks: CompletionStream,
        heard: String,
        reply: String,
        pending: Option<String>,
    },
    Done,
}

/// Next spoken chunk. Empty model text is skipped. A cloud failure is `Err`.
async fn next_spoken(chunks: &mut CompletionStream) -> std::result::Result<Option<String>, String> {
    loop {
        match chunks.next().await {
            Some(Ok(text)) => {
                let text = spoken_chars(&text);
                if text.is_empty() {
                    continue;
                }
                return Ok(Some(text));
            }
            Some(Err(err)) => return Err(err),
            None => return Ok(None),
        }
    }
}

#[async_trait]
impl LlmService for CompletionService {
    fn name(&self) -> &str {
        "completion"
    }

    async fn start(&mut self, _params: &StartParams) -> Result<()> {
        Ok(())
    }

    async fn run_llm<'a>(&'a mut self, ctx: &'a LlmContext) -> Result<BoxStream<'a, Frame>> {
        let heard = current_transcript(ctx);
        tracing::info!(%heard, "开始应答");
        let view = install_writer(
            self.memory.view(&heard).await,
            Arc::clone(&self.turns),
            Arc::clone(&self.memory),
        );
        let mut chunks = (self.complete)(&heard, &view);
        // A failure before any spoken text is the caller's error. The pipeline
        // records it and keeps the session.
        let pending = match next_spoken(&mut chunks).await {
            Ok(text) => text,
            Err(err) => return Err(FlowcatError::Network(err)),
        };
        let turns = Arc::clone(&self.turns);
        let frames = stream::unfold(
            CompletionPhase::Start {
                chunks,
                heard,
                pending,
            },
            move |phase| {
                let turns = Arc::clone(&turns);
                async move {
                    match phase {
                        CompletionPhase::Start {
                            chunks,
                            heard,
                            pending,
                        } => Some((
                            Frame::LlmResponseStart,
                            CompletionPhase::Text {
                                chunks,
                                heard,
                                reply: String::new(),
                                pending,
                            },
                        )),
                        CompletionPhase::Text {
                            mut chunks,
                            heard,
                            mut reply,
                            pending,
                        } => {
                            let spoken = if let Some(text) = pending {
                                Some(text)
                            } else {
                                match next_spoken(&mut chunks).await {
                                    Ok(text) => text,
                                    Err(err) => {
                                        tracing::error!(%err, "应答中断");
                                        return Some((
                                            Frame::LlmResponseEnd,
                                            CompletionPhase::Done,
                                        ));
                                    }
                                }
                            };
                            match spoken {
                                Some(text) => {
                                    reply.push_str(&text);
                                    Some((
                                        Frame::LlmText(text),
                                        CompletionPhase::Text {
                                            chunks,
                                            heard,
                                            reply,
                                            pending: None,
                                        },
                                    ))
                                }
                                None => {
                                    let reply = spoken_reply(&reply);
                                    if reply.is_empty() {
                                        tracing::info!(%heard, "应答为空");
                                    } else {
                                        tracing::info!(%heard, %reply, "应答结束");
                                        turns.stage(FinishedTurn { heard, reply });
                                    }
                                    Some((Frame::LlmResponseEnd, CompletionPhase::Done))
                                }
                            }
                        }
                        CompletionPhase::Done => None,
                    }
                }
            },
        );
        Ok(frames.boxed())
    }

    fn set_tools(&mut self, _tools: Vec<Tool>) {}
}

#[async_trait]
impl TtsService for SynthesisService {
    fn name(&self) -> &str {
        "synthesis"
    }

    fn sample_rate(&self) -> u32 {
        protocol::SAMPLE_RATE_HZ
    }

    async fn start(&mut self, _params: &StartParams) -> Result<()> {
        Ok(())
    }

    async fn run_tts(&mut self, text: &str) -> Result<Vec<Frame>> {
        let text = spoken_reply(text);
        if text.is_empty() {
            return Ok(Vec::new());
        }
        tracing::info!(%text, "开始合成");
        let pcm = (self.synthesize)(&text).map_err(FlowcatError::Network)?;
        if pcm.is_empty() {
            tracing::info!(%text, "合成结果为空");
            return Ok(Vec::new());
        }
        tracing::info!(%text, samples = pcm.len(), "合成完成");
        let audio = Arc::new(AudioFrame::mono(pcm, protocol::SAMPLE_RATE_HZ));
        Ok(vec![
            Frame::TtsStarted { context_id: None },
            Frame::TtsAudio {
                audio,
                context_id: None,
            },
            Frame::TtsStopped { context_id: None },
        ])
    }
}

/// Letters, numbers, and spoken punctuation. Markdown marks and emoji are not read aloud.
fn spoken_chars(text: &str) -> String {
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

fn spoken_reply(text: &str) -> String {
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
