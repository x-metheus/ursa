//! Streaming speech providers behind the Voice Server's transcription and synthesis seams.

use std::sync::Arc;

use crate::config::Endpoint;
use crate::voice_server::{OpenSynthesis, Transcribe};

mod volcengine;

use volcengine::{asr, transport::Connection, tts};

impl From<Endpoint> for Connection {
    fn from(endpoint: Endpoint) -> Self {
        Self {
            url: endpoint.base_url,
            api_key: endpoint.api_key,
            resource_id: endpoint.model,
        }
    }
}

pub fn transcribe(endpoint: Endpoint) -> Transcribe {
    let connection = Arc::new(Connection::from(endpoint));
    Arc::new(move |recording| {
        let connection = connection.clone();
        Box::pin(async move { asr::transcribe(&connection, recording).await })
    })
}

pub fn synthesize_streaming(endpoint: Endpoint, voice: Option<String>) -> OpenSynthesis {
    let endpoint = Arc::new(tts::VolcTtsEndpoint {
        connection: endpoint.into(),
        voice_type: voice.unwrap_or_else(|| tts::DEFAULT_VOLC_TTS_VOICE.to_owned()),
    });
    Arc::new(move |context| tts::open(endpoint.clone(), context, Default::default()))
}
