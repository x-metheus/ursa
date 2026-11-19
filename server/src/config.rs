//! Operator configuration for 听写, the text model, 合成, and the
//! address the 会话 listens on.
//!
//! A provider is a named credential and protocol family. A route names the
//! provider, endpoint URL and model for one capability. `volc_agent_plan` is
//! the Agent Plan speech protocol; other providers are OpenAI-compatible unless
//! their `URSA_PROVIDER_<NAME>_KIND` says otherwise. No vendor hostname is
//! sniffed and no vendor credential is built in.
//!
//! `URSA_BIND_ADDR` is the numeric `ip:port` to listen on. Unset or blank means
//! [`DEFAULT_BIND_ADDR`] (`0.0.0.0:8080`). `URSA_DATA_DIR` is where memory,
//! 人格, 档案, tasks and jobs live. `URSA_HTTP_TIMEOUT_SECS` and
//! `URSA_MAX_RETRIES` bound model HTTP calls and transient retries. Optional
//! vendor knobs (`URSA_MCP_URL`, `URSA_MCP_TOKEN`) are resolved here too, so
//! nothing secret or deployment specific is built in.

use std::env;

/// Protocol family of a registered provider.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProviderKind {
    /// OpenAI-compatible HTTP: chat, multipart 听写 and `/audio/speech` 合成.
    OpenAi,
    /// 火山 Agent Plan speech protocol: custom WebSocket 听写 and 合成.
    VolcAgentPlan,
}

impl ProviderKind {
    fn parse(name: &str, value: &str) -> Result<Self, String> {
        match value.trim() {
            "openai" => Ok(Self::OpenAi),
            "volc_agent_plan" => Ok(Self::VolcAgentPlan),
            other => Err(format!(
                "{name} must be openai or volc_agent_plan, got {other}"
            )),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::VolcAgentPlan => "volc_agent_plan",
        }
    }

    fn serves(self, capability: Capability) -> bool {
        match self {
            Self::OpenAi => true,
            Self::VolcAgentPlan => {
                matches!(capability, Capability::Transcribe | Capability::Synthesize)
            }
        }
    }
}

/// One resolved model route: provider credential, protocol, URL and model.
#[derive(Clone, Debug)]
pub struct Endpoint {
    pub provider: String,
    pub kind: ProviderKind,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}

impl Endpoint {
    pub fn is_volc_agent_plan(&self) -> bool {
        matches!(self.kind, ProviderKind::VolcAgentPlan)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Capability {
    Transcribe,
    Text,
    Synthesize,
}

impl Capability {
    fn label(self) -> &'static str {
        match self {
            Self::Transcribe => "听写",
            Self::Text => "文本",
            Self::Synthesize => "合成",
        }
    }
}

/// Independent, optional 听写纠错 dependencies, resolved once at startup.
#[derive(Clone, Debug)]
pub struct Correction {
    pub endpoint: Endpoint,
    pub timeout: std::time::Duration,
    pub terms: Vec<String>,
}

#[path = "config/reasoning.rs"]
pub mod reasoning;

/// Everything the server binary needs before it can open a 会话.
pub struct Config {
    pub transcribe: Endpoint,
    pub text: Endpoint,
    pub synthesize: Endpoint,
    /// Voice name sent with 合成. Unset means the request omits it.
    pub synthesize_voice: Option<String>,
    /// Ask the text model not to spend the reply on a hidden thinking trace.
    pub disable_thinking: bool,
    pub reasoning: reasoning::Reasoning,
    /// Numeric `ip:port` the 会话 socket listens on.
    pub bind_addr: String,
    /// Absolute developer-owned prompt path, resolved once and read every model run.
    pub system_prompt_file: std::path::PathBuf,
    /// Directory for memory, 人格, 档案, tasks and jobs.
    pub data_dir: std::path::PathBuf,
    /// Timeout for each HTTP request to a model endpoint.
    pub http_timeout: std::time::Duration,
    /// Retries after the first transient failure.
    pub max_retries: usize,
    /// MCP gateway URL. Unset means no MCP tools.
    pub mcp_url: Option<String>,
    /// Bearer token for the MCP gateway. Unset means no auth header.
    pub mcp_token: Option<String>,
    pub context_budget: server::context::ContextBudget,
    /// 记忆 thresholds resolved against `context_budget.app_input_tokens`.
    pub memory_budget: server::MemoryBudget,
    pub correction: Option<Correction>,
}

pub(super) struct Route {
    provider: &'static str,
    base_url: &'static str,
    model: &'static str,
    capability: Capability,
}

pub(super) const ROUTES: [Route; 3] = [
    Route {
        provider: "URSA_TRANSCRIBE_PROVIDER",
        base_url: "URSA_TRANSCRIBE_BASE_URL",
        model: "URSA_TRANSCRIBE_MODEL",
        capability: Capability::Transcribe,
    },
    Route {
        provider: "URSA_TEXT_PROVIDER",
        base_url: "URSA_TEXT_BASE_URL",
        model: "URSA_TEXT_MODEL",
        capability: Capability::Text,
    },
    Route {
        provider: "URSA_SYNTHESIZE_PROVIDER",
        base_url: "URSA_SYNTHESIZE_BASE_URL",
        model: "URSA_SYNTHESIZE_MODEL",
        capability: Capability::Synthesize,
    },
];

/// Read configuration from the environment.
///
/// Missing or blank variables are an error that names each one.
pub(super) fn dotenv_entries(content: &str) -> impl Iterator<Item = (&str, &str)> {
    content.lines().filter_map(|line| {
        let line = line.trim();
        if line.starts_with('#') {
            return None;
        }
        let (key, value) = line.split_once('=')?;
        let key = key.trim();
        if key.is_empty() || key.contains('\0') || value.contains('\0') {
            return None;
        }
        Some((key, value.trim().trim_matches(['\'', '"'])))
    })
}

pub fn load() -> Result<Config, String> {
    let get = |name: &str| env::var(name).ok();
    let (transcribe, text, synthesize) = resolve_routes(&get)?;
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
    let reasoning = reasoning::Reasoning::resolve(&text.model, disable_thinking, &get)?;
    let data_dir = parse_data_dir(env::var("URSA_DATA_DIR").ok().as_deref());
    let http_timeout = parse_positive_seconds(
        "URSA_HTTP_TIMEOUT_SECS",
        env::var("URSA_HTTP_TIMEOUT_SECS").ok().as_deref(),
        DEFAULT_HTTP_TIMEOUT_SECS,
    )?;
    let max_retries = parse_retries(
        env::var("URSA_MAX_RETRIES").ok().as_deref(),
        server::retry::MAX_RETRIES,
    )?;
    let mcp_url = optional_trimmed(env::var("URSA_MCP_URL").ok());
    let mcp_token = optional_trimmed(env::var("URSA_MCP_TOKEN").ok());
    let correction = load_correction(&text, get)?;
    let context_budget = server::context::ContextBudget::resolve(&get)?;
    let memory_budget = server::MemoryBudget::resolve(&get, context_budget.app_input_tokens)?;
    memory_budget.validate_maintenance_reserve(context_budget.maintenance_output_tokens)?;
    Ok(Config {
        transcribe,
        text,
        synthesize,
        synthesize_voice,
        disable_thinking,
        reasoning,
        bind_addr,
        system_prompt_file: crate::prompts::configured_path()?,
        data_dir,
        http_timeout,
        max_retries,
        mcp_url,
        mcp_token,
        context_budget,
        memory_budget,
        correction,
    })
}

pub(super) fn resolve_routes(
    get: &impl Fn(&str) -> Option<String>,
) -> Result<(Endpoint, Endpoint, Endpoint), String> {
    let mut missing = Vec::new();
    for route in &ROUTES {
        for name in [route.provider, route.base_url, route.model] {
            if value(get, name).is_none() {
                missing.push(name.to_string());
            }
        }
        if let Some(provider) = value(get, route.provider) {
            collect_provider_missing(&provider, route.capability, get, &mut missing)?;
        }
    }
    missing.sort();
    missing.dedup();
    if !missing.is_empty() {
        return Err(format!("missing configuration: {}", missing.join(", ")));
    }
    Ok((
        route_endpoint(&ROUTES[0], get)?,
        route_endpoint(&ROUTES[1], get)?,
        route_endpoint(&ROUTES[2], get)?,
    ))
}

fn collect_provider_missing(
    name: &str,
    capability: Capability,
    get: &impl Fn(&str) -> Option<String>,
    missing: &mut Vec<String>,
) -> Result<(), String> {
    let suffix = provider_suffix(name, capability)?;
    let kind = provider_kind(&suffix, get)?;
    if !kind.serves(capability) {
        return Err(format!(
            "provider {name} ({}) cannot serve {}",
            kind.label(),
            capability.label()
        ));
    }
    let key = format!("URSA_PROVIDER_{suffix}_API_KEY");
    if value(get, &key).is_none() {
        missing.push(key);
    }
    Ok(())
}

pub(super) fn route_endpoint(
    route: &Route,
    get: &impl Fn(&str) -> Option<String>,
) -> Result<Endpoint, String> {
    let provider = value(get, route.provider)
        .ok_or_else(|| format!("missing configuration: {}", route.provider))?;
    let suffix = provider_suffix(&provider, route.capability)?;
    let kind = provider_kind(&suffix, get)?;
    if !kind.serves(route.capability) {
        return Err(format!(
            "provider {provider} ({}) cannot serve {}",
            kind.label(),
            route.capability.label()
        ));
    }
    let api_key = value(get, &format!("URSA_PROVIDER_{suffix}_API_KEY"))
        .ok_or_else(|| format!("missing configuration: URSA_PROVIDER_{suffix}_API_KEY"))?;
    let base_url = value(get, route.base_url)
        .ok_or_else(|| format!("missing configuration: {}", route.base_url))?
        .trim_end_matches('/')
        .to_owned();
    let model =
        value(get, route.model).ok_or_else(|| format!("missing configuration: {}", route.model))?;
    Ok(Endpoint {
        provider,
        kind,
        base_url,
        api_key,
        model,
    })
}

#[allow(dead_code)] // Used by voice; the legacy startup has its own memory routes.
pub(super) fn voice_recall_endpoint(
    text: &Endpoint,
    get: &impl Fn(&str) -> Option<String>,
) -> Result<Endpoint, String> {
    const RECALL: Route = Route {
        provider: "URSA_VOICE_RECALL_PROVIDER",
        base_url: "URSA_VOICE_RECALL_BASE_URL",
        model: "URSA_VOICE_RECALL_MODEL",
        capability: Capability::Text,
    };
    let provider = value(get, RECALL.provider).unwrap_or_else(|| text.provider.clone());
    route_endpoint(&RECALL, &|name| match name {
        "URSA_VOICE_RECALL_PROVIDER" => Some(provider.clone()),
        "URSA_VOICE_RECALL_BASE_URL" if provider == text.provider => {
            value(get, name).or_else(|| Some(text.base_url.clone()))
        }
        "URSA_VOICE_RECALL_MODEL" => {
            value(get, name).or_else(|| Some("text-embedding-3-small".into()))
        }
        _ => get(name),
    })
}

fn provider_kind(
    suffix: &str,
    get: &impl Fn(&str) -> Option<String>,
) -> Result<ProviderKind, String> {
    let name = format!("URSA_PROVIDER_{suffix}_KIND");
    match value(get, &name) {
        Some(value) => ProviderKind::parse(&name, &value),
        None => Ok(ProviderKind::OpenAi),
    }
}

fn provider_suffix(name: &str, capability: Capability) -> Result<String, String> {
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(format!(
            "{} provider {name:?} must use lowercase letters, digits or underscore",
            capability.label()
        ));
    }
    Ok(name.to_ascii_uppercase())
}

fn value(get: &impl Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    get(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// Listen address used when `URSA_BIND_ADDR` is unset or blank.
pub const DEFAULT_BIND_ADDR: &str = "0.0.0.0:8080";
/// Data directory used when `URSA_DATA_DIR` is unset or blank.
pub const DEFAULT_DATA_DIR: &str = "data";
/// HTTP timeout used when `URSA_HTTP_TIMEOUT_SECS` is unset or blank.
pub const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 60;

/// Resolve `URSA_DATA_DIR`.
///
/// Missing or blank uses [`DEFAULT_DATA_DIR`]. The path is kept as written;
/// relative paths stay relative to the process working directory.
pub fn parse_data_dir(value: Option<&str>) -> std::path::PathBuf {
    match value.map(str::trim).filter(|path| !path.is_empty()) {
        Some(path) => std::path::PathBuf::from(path),
        None => std::path::PathBuf::from(DEFAULT_DATA_DIR),
    }
}

/// Resolve a positive number of seconds such as `URSA_HTTP_TIMEOUT_SECS`.
///
/// Missing or blank uses `default`. Zero and non-integers are an error that
/// names the variable.
pub fn parse_positive_seconds(
    name: &str,
    value: Option<&str>,
    default: u64,
) -> Result<std::time::Duration, String> {
    let Some(raw) = value.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(std::time::Duration::from_secs(default));
    };
    let seconds = raw
        .parse::<u64>()
        .ok()
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| format!("{name} must be a positive integer in seconds"))?;
    Ok(std::time::Duration::from_secs(seconds))
}

/// Resolve `URSA_MAX_RETRIES`.
///
/// Missing or blank uses `default`. Zero is valid and means no retry.
pub fn parse_retries(value: Option<&str>, default: usize) -> Result<usize, String> {
    let Some(raw) = value.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(default);
    };
    raw.parse::<usize>()
        .map_err(|_| "URSA_MAX_RETRIES must be a non-negative integer".to_string())
}

pub(super) fn optional_trimmed(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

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

fn load_correction(
    text: &Endpoint,
    get: impl Fn(&str) -> Option<String>,
) -> Result<Option<Correction>, String> {
    // The optional model name is the switch. Without it the other correction
    // values are ignored, so stale tuning never turns the feature on.
    let read = |name: &str| value(&get, name);
    let Some(model) = read("URSA_CORRECTION_MODEL") else {
        return Ok(None);
    };
    // The correction route may reuse the text provider. A different provider
    // brings its own key and needs an explicit URL.
    let provider = read("URSA_CORRECTION_PROVIDER").unwrap_or_else(|| text.provider.clone());
    let same_provider = provider == text.provider;
    let (kind, api_key) = if same_provider {
        (text.kind, text.api_key.clone())
    } else {
        let suffix = provider_suffix(&provider, Capability::Text)?;
        let kind = provider_kind(&suffix, &get)?;
        if !kind.serves(Capability::Text) {
            return Err(format!(
                "provider {provider} ({}) cannot serve 文本",
                kind.label()
            ));
        }
        let api_key = read(&format!("URSA_PROVIDER_{suffix}_API_KEY"))
            .ok_or_else(|| format!("missing configuration: URSA_PROVIDER_{suffix}_API_KEY"))?;
        (kind, api_key)
    };
    let base_url = match read("URSA_CORRECTION_BASE_URL") {
        Some(url) => url,
        None if same_provider => text.base_url.clone(),
        None => {
            return Err(
                "missing configuration: URSA_CORRECTION_BASE_URL (required when \
                 URSA_CORRECTION_PROVIDER differs from the text provider)"
                    .to_string(),
            );
        }
    }
    .trim_end_matches('/')
    .to_owned();
    let timeout = match read("URSA_CORRECTION_TIMEOUT_MS") {
        None => 500,
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| {
                "URSA_CORRECTION_TIMEOUT_MS must be a positive integer in milliseconds".to_string()
            })?,
    };
    let terms = match read("URSA_CORRECTION_TERMS_FILE") {
        None => Vec::new(),
        Some(path) => std::fs::read_to_string(path)
            .map_err(|error| format!("URSA_CORRECTION_TERMS_FILE: {error}"))?
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect(),
    };
    Ok(Some(Correction {
        endpoint: Endpoint {
            provider,
            kind,
            base_url,
            api_key,
            model,
        },
        timeout: std::time::Duration::from_millis(timeout),
        terms,
    }))
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_BIND_ADDR, DEFAULT_DATA_DIR, DEFAULT_HTTP_TIMEOUT_SECS, parse_bind_addr,
        parse_data_dir, parse_positive_seconds, parse_retries,
    };

    #[test]
    fn data_dir_defaults_and_keeps_a_configured_path() {
        assert_eq!(
            parse_data_dir(None),
            std::path::PathBuf::from(DEFAULT_DATA_DIR)
        );
        assert_eq!(
            parse_data_dir(Some("  ")),
            std::path::PathBuf::from(DEFAULT_DATA_DIR)
        );
        assert_eq!(
            parse_data_dir(Some(" /var/lib/ursa ")),
            std::path::PathBuf::from("/var/lib/ursa")
        );
        assert_eq!(
            parse_data_dir(Some("run/data")),
            std::path::PathBuf::from("run/data")
        );
    }

    #[test]
    fn http_timeout_requires_a_positive_number_of_seconds() {
        assert_eq!(
            parse_positive_seconds("URSA_HTTP_TIMEOUT_SECS", None, DEFAULT_HTTP_TIMEOUT_SECS)
                .unwrap(),
            std::time::Duration::from_secs(60)
        );
        assert_eq!(
            parse_positive_seconds("URSA_HTTP_TIMEOUT_SECS", Some(" 90 "), 60).unwrap(),
            std::time::Duration::from_secs(90)
        );
        for value in ["0", "-1", "1.5", "abc"] {
            let error =
                parse_positive_seconds("URSA_HTTP_TIMEOUT_SECS", Some(value), 60).expect_err(value);
            assert!(error.contains("URSA_HTTP_TIMEOUT_SECS"), "{error}");
        }
    }

    #[test]
    fn retries_allow_zero_and_reject_non_integers() {
        assert_eq!(parse_retries(None, 2).unwrap(), 2);
        assert_eq!(parse_retries(Some(" 0 "), 2).unwrap(), 0);
        assert_eq!(parse_retries(Some("5"), 2).unwrap(), 5);
        for value in ["-1", "1.5", "abc"] {
            let error = parse_retries(Some(value), 2).expect_err(value);
            assert!(error.contains("URSA_MAX_RETRIES"), "{error}");
        }
    }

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
    fn voice_recall_inherits_the_text_route_or_uses_a_registered_embedding_provider() {
        let text = super::Endpoint {
            provider: "chat".into(),
            kind: super::ProviderKind::OpenAi,
            base_url: "https://chat.example/v1".into(),
            api_key: "chat-key".into(),
            model: "chat-model".into(),
        };
        let defaults = super::voice_recall_endpoint(&text, &|name| {
            (name == "URSA_PROVIDER_CHAT_API_KEY").then(|| "chat-key".into())
        })
        .unwrap();
        assert_eq!(defaults.base_url, text.base_url);
        assert_eq!(defaults.api_key, text.api_key);
        assert_eq!(defaults.model, "text-embedding-3-small");
        let configured = |name: &str| match name {
            "URSA_VOICE_RECALL_PROVIDER" => Some("embed".into()),
            "URSA_PROVIDER_EMBED_API_KEY" => Some("embed-key".into()),
            "URSA_VOICE_RECALL_BASE_URL" => Some("https://embed.example/v1/".into()),
            "URSA_VOICE_RECALL_MODEL" => Some("embed-model".into()),
            _ => None,
        };
        let routed = super::voice_recall_endpoint(&text, &configured).unwrap();
        assert_eq!(routed.base_url, "https://embed.example/v1");
        assert_eq!(routed.api_key, "embed-key");
        assert_eq!(routed.model, "embed-model");
        let error = super::voice_recall_endpoint(&text, &|name| {
            (name != "URSA_VOICE_RECALL_BASE_URL")
                .then(|| configured(name))
                .flatten()
        })
        .unwrap_err();
        assert!(error.contains("URSA_VOICE_RECALL_BASE_URL"));
    }

    #[test]
    fn correction_uses_the_text_endpoint_unless_overridden_and_model_is_the_switch() {
        let text = super::Endpoint {
            provider: "text-provider".into(),
            kind: super::ProviderKind::OpenAi,
            base_url: "http://127.0.0.1:9000/v1".into(),
            api_key: "text-key".into(),
            model: "text-model".into(),
        };
        // No correction model: other correction values never turn it on.
        let disabled = super::load_correction(&text, |name| match name {
            "URSA_CORRECTION_TIMEOUT_MS" => Some("invalid".into()),
            "URSA_CORRECTION_TERMS_FILE" => Some("/does/not/exist".into()),
            "URSA_CORRECTION_BASE_URL" => Some("http://127.0.0.1:9999/v1".into()),
            _ => None,
        })
        .unwrap();
        assert!(disabled.is_none());

        // A model name alone reuses the text endpoint and key.
        let minimal = super::load_correction(&text, |name| match name {
            "URSA_CORRECTION_MODEL" => Some(" light-text-model ".into()),
            _ => None,
        })
        .unwrap()
        .unwrap();
        assert_eq!(minimal.endpoint.base_url, "http://127.0.0.1:9000/v1");
        assert_eq!(minimal.endpoint.api_key, "text-key");
        assert_eq!(minimal.endpoint.model, "light-text-model");
        assert_eq!(minimal.timeout, std::time::Duration::from_millis(500));
        assert!(minimal.terms.is_empty());

        let configured = |name: &str| match name {
            "URSA_CORRECTION_MODEL" => Some("light-text-model".into()),
            "URSA_CORRECTION_BASE_URL" => Some("http://127.0.0.1:9999/v1/".into()),
            _ => None,
        };
        let correction = super::load_correction(&text, configured).unwrap().unwrap();
        assert_eq!(correction.endpoint.base_url, "http://127.0.0.1:9999/v1");
        assert_eq!(correction.endpoint.api_key, "text-key");
        for value in ["0", "-1", "1.5", "invalid", "18446744073709551616"] {
            let error = super::load_correction(&text, |name| {
                if name == "URSA_CORRECTION_TIMEOUT_MS" {
                    Some(value.into())
                } else {
                    configured(name)
                }
            })
            .err()
            .unwrap();
            assert!(error.contains("URSA_CORRECTION_TIMEOUT_MS"), "{error}");
        }
        let correction = super::load_correction(&text, |name| {
            if name == "URSA_CORRECTION_TIMEOUT_MS" {
                Some("1250".into())
            } else {
                configured(name)
            }
        })
        .unwrap()
        .unwrap();
        assert_eq!(correction.timeout, std::time::Duration::from_millis(1250));
        let path =
            std::env::temp_dir().join(format!("ursa-correction-terms-{}", std::process::id()));
        let with_file = |name: &str| {
            if name == "URSA_CORRECTION_TERMS_FILE" {
                Some(path.to_str().unwrap().to_string())
            } else {
                configured(name)
            }
        };
        assert!(
            super::load_correction(&text, with_file)
                .err()
                .unwrap()
                .contains("URSA_CORRECTION_TERMS_FILE")
        );
        std::fs::write(&path, "  专名甲  \n\n 专名乙\n").unwrap();
        assert_eq!(
            super::load_correction(&text, with_file)
                .unwrap()
                .unwrap()
                .terms,
            ["专名甲", "专名乙"]
        );
        std::fs::write(&path, "").unwrap();
        assert!(
            super::load_correction(&text, with_file)
                .unwrap()
                .unwrap()
                .terms
                .is_empty()
        );
        std::fs::write(&path, [0xff]).unwrap();
        assert!(
            super::load_correction(&text, with_file)
                .err()
                .unwrap()
                .contains("URSA_CORRECTION_TERMS_FILE")
        );
        std::fs::remove_file(path).unwrap();
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let values: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        move |name| values.get(name).cloned()
    }

    fn env_owned(pairs: &[(String, String)]) -> impl Fn(&str) -> Option<String> {
        let values: std::collections::HashMap<String, String> = pairs.iter().cloned().collect();
        move |name| values.get(name).cloned()
    }

    fn routes(transcribe: &str, text: &str, synthesize: &str) -> Vec<(String, String)> {
        vec![
            ("URSA_TRANSCRIBE_PROVIDER".into(), transcribe.into()),
            (
                "URSA_TRANSCRIBE_BASE_URL".into(),
                "http://asr.invalid/v1".into(),
            ),
            ("URSA_TRANSCRIBE_MODEL".into(), "asr-model".into()),
            ("URSA_TEXT_PROVIDER".into(), text.into()),
            (
                "URSA_TEXT_BASE_URL".into(),
                "https://text.invalid/v1".into(),
            ),
            ("URSA_TEXT_MODEL".into(), "text-model".into()),
            ("URSA_SYNTHESIZE_PROVIDER".into(), synthesize.into()),
            (
                "URSA_SYNTHESIZE_BASE_URL".into(),
                "http://tts.invalid/v1".into(),
            ),
            ("URSA_SYNTHESIZE_MODEL".into(), "tts-model".into()),
        ]
    }

    fn with_provider(
        mut pairs: Vec<(String, String)>,
        name: &str,
        kind: Option<&str>,
    ) -> Vec<(String, String)> {
        let suffix = name.to_ascii_uppercase();
        if let Some(kind) = kind {
            pairs.push((format!("URSA_PROVIDER_{suffix}_KIND"), kind.into()));
        }
        pairs.push((
            format!("URSA_PROVIDER_{suffix}_API_KEY"),
            format!("{name}-key"),
        ));
        pairs
    }

    #[test]
    fn routes_resolve_provider_credentials_and_trim_the_url() {
        let pairs = with_provider(
            with_provider(
                with_provider(routes("asr", "ark", "tts"), "asr", None),
                "ark",
                None,
            ),
            "tts",
            None,
        );
        let get = env_owned(&pairs);
        let (transcribe, text, synthesize) = super::resolve_routes(&get).unwrap();
        assert_eq!(transcribe.provider, "asr");
        assert_eq!(transcribe.kind, super::ProviderKind::OpenAi);
        assert_eq!(transcribe.base_url, "http://asr.invalid/v1");
        assert_eq!(transcribe.api_key, "asr-key");
        assert_eq!(transcribe.model, "asr-model");
        assert_eq!(text.provider, "ark");
        assert_eq!(text.api_key, "ark-key");
        assert_eq!(synthesize.provider, "tts");
        assert_eq!(synthesize.kind, super::ProviderKind::OpenAi);
    }

    #[test]
    fn volc_agent_plan_resolves_speech_routes_and_rejects_text() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            None,
        );
        let (transcribe, text, synthesize) = super::resolve_routes(&env_owned(&pairs)).unwrap();
        assert_eq!(transcribe.kind, super::ProviderKind::VolcAgentPlan);
        assert_eq!(synthesize.kind, super::ProviderKind::VolcAgentPlan);
        assert_eq!(text.kind, super::ProviderKind::OpenAi);

        let pairs = with_provider(
            with_provider(routes("asr", "volc", "tts"), "asr", None),
            "volc",
            Some("volc_agent_plan"),
        );
        let error = super::resolve_routes(&env_owned(&pairs)).unwrap_err();
        assert!(
            error.contains("cannot serve") && error.contains("文本"),
            "{error}"
        );
    }

    #[test]
    fn missing_routes_and_provider_keys_are_named_together() {
        let get = env(&[
            ("URSA_TRANSCRIBE_PROVIDER", "volc"),
            ("URSA_TEXT_PROVIDER", "ark"),
            ("URSA_SYNTHESIZE_PROVIDER", "volc"),
            ("URSA_PROVIDER_VOLC_KIND", "volc_agent_plan"),
        ]);
        let error = super::resolve_routes(&get).unwrap_err();
        for name in [
            "URSA_TRANSCRIBE_BASE_URL",
            "URSA_TRANSCRIBE_MODEL",
            "URSA_TEXT_BASE_URL",
            "URSA_TEXT_MODEL",
            "URSA_SYNTHESIZE_BASE_URL",
            "URSA_SYNTHESIZE_MODEL",
            "URSA_PROVIDER_VOLC_API_KEY",
            "URSA_PROVIDER_ARK_API_KEY",
        ] {
            assert!(error.contains(name), "missing {name} in {error}");
        }
    }

    #[test]
    fn provider_kind_and_name_are_validated() {
        let pairs = with_provider(
            with_provider(
                with_provider(routes("asr", "ark", "tts"), "asr", None),
                "ark",
                Some("bogus"),
            ),
            "tts",
            None,
        );
        let error = super::resolve_routes(&env_owned(&pairs)).unwrap_err();
        assert!(error.contains("URSA_PROVIDER_ARK_KIND"), "{error}");
        assert!(error.contains("openai or volc_agent_plan"), "{error}");

        let pairs = with_provider(
            with_provider(routes("Bad-Name", "ark", "tts"), "Bad-Name", None),
            "ark",
            None,
        );
        let error = super::resolve_routes(&env_owned(&pairs)).unwrap_err();
        assert!(error.contains("lowercase"), "{error}");
    }

    #[test]
    fn correction_on_another_provider_needs_its_key_and_url() {
        let text = super::Endpoint {
            provider: "text-provider".into(),
            kind: super::ProviderKind::OpenAi,
            base_url: "http://127.0.0.1:9000/v1".into(),
            api_key: "text-key".into(),
            model: "text-model".into(),
        };
        let configured = |name: &str| match name {
            "URSA_CORRECTION_MODEL" => Some("light-model".into()),
            "URSA_CORRECTION_PROVIDER" => Some("other".into()),
            "URSA_PROVIDER_OTHER_API_KEY" => Some("other-key".into()),
            "URSA_CORRECTION_BASE_URL" => Some("http://other.invalid/v1/".into()),
            _ => None,
        };
        let correction = super::load_correction(&text, configured).unwrap().unwrap();
        assert_eq!(correction.endpoint.provider, "other");
        assert_eq!(correction.endpoint.api_key, "other-key");
        assert_eq!(correction.endpoint.base_url, "http://other.invalid/v1");

        let missing_url = |name: &str| match name {
            "URSA_CORRECTION_MODEL" => Some("light-model".into()),
            "URSA_CORRECTION_PROVIDER" => Some("other".into()),
            "URSA_PROVIDER_OTHER_API_KEY" => Some("other-key".into()),
            _ => None,
        };
        let error = super::load_correction(&text, missing_url).unwrap_err();
        assert!(error.contains("URSA_CORRECTION_BASE_URL"), "{error}");
    }
}
