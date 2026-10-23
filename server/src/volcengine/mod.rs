//! Volcengine Doubao Speech (Seed-ASR 2.0 and Seed-TTS 2.0) models for Agent Plan.
//!
//! Provides streaming/HTTP adapters for:
//! - TTS 2.0 (`seed-tts-2.0`): `https://openspeech.bytedance.com/api/v3/plan/tts/unidirectional`
//! - ASR 2.0 (`volc.seedasr.sauc.duration`): `wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_async`

pub mod asr;
pub mod tts;
