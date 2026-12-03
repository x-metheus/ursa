//! Volcengine Doubao Speech (Seed-ASR 2.0 and Seed-TTS 2.0) models for Agent Plan.
//!
//! Provides streaming WebSocket adapters for:
//! - TTS 2.0 (`seed-tts-2.0`): `wss://openspeech.bytedance.com/api/v3/plan/tts/bidirection`
//! - ASR 2.0 (`volc.seedasr.sauc.duration`): `wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_async`

pub mod asr;
pub mod protocol;
pub(super) mod transport;
pub mod tts;
