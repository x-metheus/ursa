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

/// Independent, optional 听写纠错 dependencies, resolved once at startup.
#[derive(Clone)]
pub struct Correction {
    pub endpoint: Endpoint,
    pub timeout: std::time::Duration,
    pub terms: Vec<String>,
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
    pub correction: Option<Correction>,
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
    let text = text.expect("required text endpoint checked");
    if std::env::var_os("URSA_TOKENIZER_FILE").is_none()
        && !matches!(
            text.model.as_str(),
            "deepseek-flash" | "deepseek-v4-flash" | "deepseek-v4-pro" | "deepseek-v4.1-flash"
        )
    {
        return Err(format!(
            "no verified bundled tokenizer for model {}; set URSA_TOKENIZER_FILE to its Hugging Face tokenizer.json",
            text.model
        ));
    }
    server::context::validate_tokenizer()?;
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
        text,
        synthesize: synthesize.unwrap(),
        synthesize_voice,
        disable_thinking,
        bind_addr,
        system_prompt_file: crate::cloud::prompts::configured_path()?,
        context_budget: server::context::ContextBudget::from_env()?,
        correction: load_correction(|name| env::var(name).ok())?,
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

fn load_correction(get: impl Fn(&str) -> Option<String>) -> Result<Option<Correction>, String> {
    if !matches!(get("URSA_CORRECTION_ENABLED").as_deref().map(str::trim), Some("1" | "true" | "yes")) {
        return Ok(None);
    }
    let required = |name: &str| get(name).filter(|value| !value.trim().is_empty())
        .map(|value| value.trim().to_owned())
        .ok_or_else(|| format!("missing configuration: {name}"));
    let endpoint = Endpoint {
        base_url: required("URSA_CORRECTION_BASE_URL")?.trim_end_matches('/').to_owned(),
        api_key: required("URSA_CORRECTION_API_KEY")?,
        model: required("URSA_CORRECTION_MODEL")?,
    };
    let timeout = match get("URSA_CORRECTION_TIMEOUT_MS") {
        None => 500,
        Some(value) => value.trim().parse::<u64>().ok().filter(|value| *value > 0)
            .ok_or_else(|| "URSA_CORRECTION_TIMEOUT_MS must be a positive integer in milliseconds".to_string())?,
    };
    let terms = match get("URSA_CORRECTION_TERMS_FILE") {
        None => Vec::new(),
        Some(path) => std::fs::read_to_string(path.trim())
            .map_err(|error| format!("URSA_CORRECTION_TERMS_FILE: {error}"))?
            .lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_owned).collect(),
    };
    Ok(Some(Correction { endpoint, timeout: std::time::Duration::from_millis(timeout), terms }))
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

    #[test]
    fn correction_configuration_is_independent_and_disabled_dependencies_are_untouched() {
        let disabled = super::load_correction(|name| match name {
            "URSA_CORRECTION_TIMEOUT_MS" => Some("invalid".into()),
            "URSA_CORRECTION_TERMS_FILE" => Some("/does/not/exist".into()),
            _ => None,
        }).unwrap();
        assert!(disabled.is_none());
        let configured = |name: &str| match name {
            "URSA_CORRECTION_ENABLED" => Some("yes".into()),
            "URSA_CORRECTION_BASE_URL" => Some("http://127.0.0.1:9999/v1/".into()),
            "URSA_CORRECTION_API_KEY" => Some("correction-key".into()),
            "URSA_CORRECTION_MODEL" => Some("light-text-model".into()),
            _ => None,
        };
        let correction = super::load_correction(configured).unwrap().unwrap();
        assert_eq!(correction.timeout, std::time::Duration::from_millis(500));
        assert_eq!(correction.endpoint.base_url, "http://127.0.0.1:9999/v1");
        assert!(correction.terms.is_empty());
        for value in ["0", "-1", "1.5", "invalid", "18446744073709551616"] {
            let error = super::load_correction(|name| if name == "URSA_CORRECTION_TIMEOUT_MS" {
                Some(value.into())
            } else { configured(name) }).err().unwrap();
            assert!(error.contains("URSA_CORRECTION_TIMEOUT_MS"), "{error}");
        }
        for absent in ["URSA_CORRECTION_BASE_URL", "URSA_CORRECTION_API_KEY", "URSA_CORRECTION_MODEL"] {
            let error = super::load_correction(|name| if name == absent { None } else { configured(name) }).err().unwrap();
            assert!(error.contains(absent), "{error}");
        }
        let correction = super::load_correction(|name| if name == "URSA_CORRECTION_TIMEOUT_MS" {
            Some("1250".into())
        } else { configured(name) }).unwrap().unwrap();
        assert_eq!(correction.timeout, std::time::Duration::from_millis(1250));
        let path = std::env::temp_dir().join(format!("ursa-correction-terms-{}", std::process::id()));
        let with_file = |name: &str| if name == "URSA_CORRECTION_TERMS_FILE" {
            Some(path.to_str().unwrap().to_string())
        } else { configured(name) };
        assert!(super::load_correction(with_file).err().unwrap().contains("URSA_CORRECTION_TERMS_FILE"));
        std::fs::write(&path, "  小爱音箱  \n\n 小米灯\n").unwrap();
        assert_eq!(super::load_correction(with_file).unwrap().unwrap().terms, ["小爱音箱", "小米灯"]);
        std::fs::write(&path, "").unwrap();
        assert!(super::load_correction(with_file).unwrap().unwrap().terms.is_empty());
        std::fs::write(&path, [0xff]).unwrap();
        assert!(super::load_correction(with_file).err().unwrap().contains("URSA_CORRECTION_TERMS_FILE"));
        std::fs::remove_file(path).unwrap();
    }
}
