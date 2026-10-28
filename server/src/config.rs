//! Operator configuration for 听写, the text model, 合成, and the
//! address the 会话 listens on.
//!
//! Each model endpoint needs a base URL, an API key, and a model name. The base
//! URL is the OpenAI-compatible root those calls are appended to
//! (`/audio/transcriptions`, `/chat/completions`, `/audio/speech`).
//! No vendor hostname is built in.
//!
//! `URSA_BIND_ADDR` is the numeric `ip:port` to listen on. Unset or blank means
//! [`DEFAULT_BIND_ADDR`] (`0.0.0.0:8080`).

use std::env;

/// One configured OpenAI-compatible endpoint.
#[derive(Clone)]
pub struct Endpoint {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}
impl Endpoint {
    pub fn is_volcengine(&self) -> bool {
        self.base_url.contains("bytedance.com") || self.base_url.contains("volcengine")
    }
}

/// Everything the server binary needs before it can open a 会话.
pub struct Config {
    pub transcribe: Endpoint,
    pub text: Endpoint,
    pub synthesize: Endpoint,
    /// Voice name sent with 合成. Unset means the request omits it.
    pub synthesize_voice: Option<String>,
    /// Ask the text model not to spend the reply on a hidden thinking trace.
    pub disable_thinking: bool,
    /// Numeric `ip:port` the 会话 socket listens on.
    pub bind_addr: String,
    /// Absolute developer-owned prompt path, resolved once and read every model run.
    pub system_prompt_file: std::path::PathBuf,
    pub context_budget: server::context::ContextBudget,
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
];

/// Read configuration from the environment.
///
/// Missing or blank variables are an error that names each one.
pub fn load() -> Result<Config, String> {
    let mut missing = Vec::new();
    let transcribe = endpoint(REQUIRED[0], &mut missing);
    let text = endpoint(REQUIRED[1], &mut missing);
    let synthesize = endpoint(REQUIRED[2], &mut missing);
    if !missing.is_empty() {
        return Err(format!("missing configuration: {}", missing.join(", ")));
    }
    let bind_addr = parse_bind_addr(env::var("URSA_BIND_ADDR").ok().as_deref())?;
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
        synthesize_voice,
        disable_thinking,
        bind_addr,
        system_prompt_file: crate::cloud::prompts::configured_path()?,
        context_budget: server::context::ContextBudget::from_env()?,
    })
}

/// Listen address used when `URSA_BIND_ADDR` is unset or blank.
pub const DEFAULT_BIND_ADDR: &str = "0.0.0.0:8080";

/// Resolve `URSA_BIND_ADDR`.
///
/// Missing or blank uses [`DEFAULT_BIND_ADDR`]. Any other value must be a
/// numeric `ip:port`, such as `192.168.1.10:8080` or `[::]:8080`.
pub fn parse_bind_addr(value: Option<&str>) -> Result<String, String> {
    let Some(addr) = value.map(str::trim).filter(|addr| !addr.is_empty()) else {
        return Ok(DEFAULT_BIND_ADDR.to_string());
    };
    if addr.parse::<std::net::SocketAddr>().is_err() {
        return Err(format!("URSA_BIND_ADDR is not an ip:port address: {addr}"));
    }
    Ok(addr.to_string())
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

#[cfg(test)]
mod tests {
    use super::{DEFAULT_BIND_ADDR, parse_bind_addr};

    #[test]
    fn missing_or_blank_bind_addr_defaults_to_all_interfaces() {
        assert_eq!(parse_bind_addr(None).unwrap(), DEFAULT_BIND_ADDR);
        assert_eq!(parse_bind_addr(Some("")).unwrap(), DEFAULT_BIND_ADDR);
        assert_eq!(parse_bind_addr(Some("   ")).unwrap(), DEFAULT_BIND_ADDR);
        assert_eq!(DEFAULT_BIND_ADDR, "0.0.0.0:8080");
    }

    #[test]
    fn bind_addr_keeps_a_trimmed_socket_address() {
        assert_eq!(
            parse_bind_addr(Some(" 192.168.1.10:9000 ")).unwrap(),
            "192.168.1.10:9000"
        );
        assert_eq!(parse_bind_addr(Some("[::]:8080")).unwrap(), "[::]:8080");
    }

    #[test]
    fn bind_addr_rejects_a_value_that_is_not_ip_port() {
        let err = parse_bind_addr(Some("8080")).unwrap_err();
        assert!(err.contains("URSA_BIND_ADDR"), "{err}");
        assert!(err.contains("8080"), "{err}");
        assert!(parse_bind_addr(Some("localhost:8080")).is_err());
    }
}
