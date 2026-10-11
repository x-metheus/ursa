//! Operator configuration for 听写, the text model, 合成, and embedding.
//!
//! Each one needs a base URL, an API key, and a model name. The base URL is
//! the OpenAI-compatible root those calls are appended to (`/audio/transcriptions`,
//! `/chat/completions`, `/audio/speech`, `/embeddings`). No vendor hostname is built in.

use std::env;

/// One configured OpenAI-compatible endpoint.
#[derive(Clone)]
pub struct Endpoint {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}

/// Everything the server binary needs before it can open a 会话.
pub struct Config {
    pub transcribe: Endpoint,
    pub text: Endpoint,
    pub synthesize: Endpoint,
    pub embed: Endpoint,
    /// Voice name sent with 合成. Unset means the request omits it.
    pub synthesize_voice: Option<String>,
    /// Ask the text model not to spend the reply on a hidden thinking trace.
    pub disable_thinking: bool,
}

const REQUIRED: &[(&str, &str, &str)] = &[
    (
        "URSA_TRANSCRIBE_BASE_URL",
        "URSA_TRANSCRIBE_API_KEY",
        "URSA_TRANSCRIBE_MODEL",
    ),
    ("URSA_TEXT_BASE_URL", "URSA_TEXT_API_KEY", "URSA_TEXT_MODEL"),
    (
        "URSA_SYNTHESIZE_BASE_URL",
        "URSA_SYNTHESIZE_API_KEY",
        "URSA_SYNTHESIZE_MODEL",
    ),
    (
        "URSA_EMBED_BASE_URL",
        "URSA_EMBED_API_KEY",
        "URSA_EMBED_MODEL",
    ),
];

/// Read configuration from the environment.
///
/// Missing or blank variables are an error that names each one.
pub fn load() -> Result<Config, String> {
    let mut missing = Vec::new();
    let transcribe = endpoint(REQUIRED[0], &mut missing);
    let text = endpoint(REQUIRED[1], &mut missing);
    let synthesize = endpoint(REQUIRED[2], &mut missing);
    let embed = endpoint(REQUIRED[3], &mut missing);
    if !missing.is_empty() {
        return Err(format!("missing configuration: {}", missing.join(", ")));
    }
    let synthesize_voice = match env::var("URSA_SYNTHESIZE_VOICE") {
        Ok(voice) if !voice.trim().is_empty() => Some(voice.trim().to_string()),
        _ => None,
    };
    let disable_thinking = matches!(
        env::var("URSA_TEXT_DISABLE_THINKING")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("1" | "true" | "yes")
    );
    Ok(Config {
        transcribe: transcribe.unwrap(),
        text: text.unwrap(),
        synthesize: synthesize.unwrap(),
        embed: embed.unwrap(),
        synthesize_voice,
        disable_thinking,
    })
}

fn endpoint(
    names: (&'static str, &'static str, &'static str),
    missing: &mut Vec<&'static str>,
) -> Option<Endpoint> {
    let base_url = required(names.0, missing).map(|url| url.trim_end_matches('/').to_string());
    let api_key = required(names.1, missing);
    let model = required(names.2, missing);
    Some(Endpoint {
        base_url: base_url?,
        api_key: api_key?,
        model: model?,
    })
}

fn required(name: &'static str, missing: &mut Vec<&'static str>) -> Option<String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => Some(value.trim().to_string()),
        _ => {
            missing.push(name);
            None
        }
    }
}
