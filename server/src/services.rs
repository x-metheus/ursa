//! Flowcat `SttService`, `LlmService`, and `TtsService` backed by injected doubles.
//!
//! Rig's role on this path is `LlmService::run_llm`: stream a completion of the
//! context Flowcat already holds. Prior 听写 and 应答 stay on this service, which
//! is created once per connection. The first turn passes exactly the current
//! 听写; later turns pass the whole dialogue.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use flowcat_core::Result;
use flowcat_core::processor::frame::{AudioFrame, Frame, LlmContext, StartParams};
use flowcat_core::service::{LlmService, SttService, Tool, TtsService};
use futures::StreamExt;
use futures::stream::{self, BoxStream};

use crate::{CompletionStream, SessionDoubles};

pub(crate) struct TranscriptService {
    transcribe: Arc<dyn Fn(&[i16]) -> String + Send + Sync>,
    muted: bool,
}

pub(crate) struct CompletionService {
    complete: Arc<dyn Fn(&str) -> CompletionStream + Send + Sync>,
    /// Completed turns on this connection: (听写, 应答).
    turns: Arc<Mutex<Vec<(String, String)>>>,
}

pub(crate) struct SynthesisService {
    synthesize: Arc<dyn Fn(&str) -> Vec<i16> + Send + Sync>,
}

impl SessionDoubles {
    pub(crate) fn transcript(&self) -> TranscriptService {
        TranscriptService {
            transcribe: Arc::clone(&self.transcribe),
            muted: false,
        }
    }

    pub(crate) fn completion(&self) -> CompletionService {
        CompletionService {
            complete: Arc::clone(&self.complete),
            turns: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub(crate) fn synthesis(&self) -> SynthesisService {
        SynthesisService {
            synthesize: Arc::clone(&self.synthesize),
        }
    }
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

/// First turn is exactly `transcript`. Later turns are each prior 听写, its 应答,
/// and the current 听写, separated by newlines.
fn dialogue(turns: &[(String, String)], transcript: &str) -> String {
    if turns.is_empty() {
        return transcript.to_owned();
    }
    let mut prompt = String::new();
    for (heard, reply) in turns {
        prompt.push_str(heard);
        prompt.push('\n');
        prompt.push_str(reply);
        prompt.push('\n');
    }
    prompt.push_str(transcript);
    prompt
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
            return Ok(Vec::new());
        }
        let text = (self.transcribe)(&audio.pcm);
        if text.is_empty() {
            return Ok(Vec::new());
        }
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
        transcript: String,
        reply: String,
    },
    Text {
        chunks: CompletionStream,
        transcript: String,
        reply: String,
    },
    Done,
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
        let transcript = current_transcript(ctx);
        let prompt = {
            let turns = self.turns.lock().expect("session turns");
            dialogue(&turns, &transcript)
        };
        let chunks = (self.complete)(&prompt);
        let turns = Arc::clone(&self.turns);
        let frames = stream::unfold(
            CompletionPhase::Start {
                chunks,
                transcript,
                reply: String::new(),
            },
            move |phase| {
                let turns = Arc::clone(&turns);
                async move {
                    match phase {
                        CompletionPhase::Start {
                            chunks,
                            transcript,
                            reply,
                        } => Some((
                            Frame::LlmResponseStart,
                            CompletionPhase::Text {
                                chunks,
                                transcript,
                                reply,
                            },
                        )),
                        CompletionPhase::Text {
                            mut chunks,
                            transcript,
                            mut reply,
                        } => match chunks.next().await {
                            Some(text) => {
                                reply.push_str(&text);
                                Some((
                                    Frame::LlmText(text),
                                    CompletionPhase::Text {
                                        chunks,
                                        transcript,
                                        reply,
                                    },
                                ))
                            }
                            None => {
                                turns
                                    .lock()
                                    .expect("session turns")
                                    .push((transcript, reply));
                                Some((Frame::LlmResponseEnd, CompletionPhase::Done))
                            }
                        },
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
        let pcm = (self.synthesize)(text);
        if pcm.is_empty() {
            return Ok(Vec::new());
        }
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
