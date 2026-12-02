//! Operator configuration for the Agent and optional Voice Server.

use std::{env, fs, io, path::PathBuf, time::Duration};

/// Protocol family of a registered provider.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProviderKind {
    /// OpenAI-compatible HTTP for chat and Recall.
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
            Self::OpenAi => capability == Capability::Text,
            Self::VolcAgentPlan => {
                matches!(capability, Capability::Transcribe | Capability::Synthesize)
            }
        }
    }
}

/// One resolved model route: provider credential, protocol, URL and model.
#[derive(Clone)]
pub struct Endpoint {
    pub provider: String,
    pub kind: ProviderKind,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}

pub struct Config {
    pub text: Endpoint,
    pub recall: Endpoint,
    pub data_dir: PathBuf,
    pub persona_file: Option<PathBuf>,
    pub http_timeout: Duration,
    pub mcp_url: Option<String>,
    pub mcp_token: Option<String>,
    pub voice: Option<VoiceConfig>,
}

pub struct VoiceConfig {
    pub transcribe: Endpoint,
    pub synthesize: Endpoint,
    pub synthesis_voice: Option<String>,
    pub bind_addr: String,
}

impl Config {
    pub fn load(agent_only: bool) -> Result<Self, String> {
        let dotenv = match fs::read_to_string(".env") {
            Ok(content) => content,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(format!("read .env: {error}")),
        };
        Self::from_env(agent_only, &|name| {
            env::var(name).ok().or_else(|| {
                dotenv_entries(&dotenv)
                    .find_map(|(key, value)| (key == name).then(|| value.to_owned()))
            })
        })
    }

    fn from_env(agent_only: bool, get: &impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let (text, voice) = if agent_only {
            (route_endpoint(&TEXT, get)?, None)
        } else {
            let (transcribe, text, synthesize) = resolve_routes(get)?;
            let voice = VoiceConfig {
                transcribe,
                synthesize,
                synthesis_voice: value(get, "URSA_SYNTHESIZE_VOICE"),
                bind_addr: parse_bind_addr(get("URSA_BIND_ADDR").as_deref())?,
            };
            (text, Some(voice))
        };
        Ok(Self {
            recall: recall_endpoint(&text, get)?,
            text,
            voice,
            data_dir: parse_data_dir(get("URSA_DATA_DIR").as_deref()),
            persona_file: value(get, "URSA_PERSONA_FILE").map(PathBuf::from),
            http_timeout: parse_positive_seconds(
                "URSA_HTTP_TIMEOUT_SECS",
                get("URSA_HTTP_TIMEOUT_SECS").as_deref(),
                DEFAULT_HTTP_TIMEOUT_SECS,
            )?,
            mcp_url: value(get, "URSA_MCP_URL"),
            mcp_token: value(get, "URSA_MCP_TOKEN"),
        })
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

    fn streaming_path(self) -> Option<&'static str> {
        match self {
            Self::Transcribe => Some("/api/v3/plan/sauc/bigmodel_async"),
            Self::Synthesize => Some("/api/v3/plan/tts/bidirection"),
            Self::Text => None,
        }
    }
}

struct Route {
    provider: &'static str,
    base_url: &'static str,
    model: &'static str,
    capability: Capability,
}

const TEXT: Route = Route {
    provider: "URSA_TEXT_PROVIDER",
    base_url: "URSA_TEXT_BASE_URL",
    model: "URSA_TEXT_MODEL",
    capability: Capability::Text,
};

const ROUTES: [Route; 3] = [
    Route {
        provider: "URSA_TRANSCRIBE_PROVIDER",
        base_url: "URSA_TRANSCRIBE_BASE_URL",
        model: "URSA_TRANSCRIBE_MODEL",
        capability: Capability::Transcribe,
    },
    TEXT,
    Route {
        provider: "URSA_SYNTHESIZE_PROVIDER",
        base_url: "URSA_SYNTHESIZE_BASE_URL",
        model: "URSA_SYNTHESIZE_MODEL",
        capability: Capability::Synthesize,
    },
];

fn dotenv_entries(content: &str) -> impl Iterator<Item = (&str, &str)> {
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

fn resolve_routes(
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
            let suffix = provider_suffix(&provider, route.capability)?;
            route_provider_kind(route, &provider, &suffix, get)?;
            let key = format!("URSA_PROVIDER_{suffix}_API_KEY");
            if value(get, &key).is_none() {
                missing.push(key);
            }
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

fn route_provider_kind(
    route: &Route,
    provider: &str,
    suffix: &str,
    get: &impl Fn(&str) -> Option<String>,
) -> Result<ProviderKind, String> {
    let kind = provider_kind(suffix, get)?;
    if kind.serves(route.capability) {
        return Ok(kind);
    }
    let mut error = format!(
        "{} selects provider {provider} (URSA_PROVIDER_{suffix}_KIND={}), which cannot serve {}",
        route.provider,
        kind.label(),
        route.capability.label(),
    );
    if let Some(path) = route.capability.streaming_path() {
        error.push_str(&format!(
            "; select a volc_agent_plan provider and set {} to the streaming WebSocket route wss://openspeech.bytedance.com{path}",
            route.base_url,
        ));
    }
    Err(error)
}

fn route_endpoint(
    route: &Route,
    get: &impl Fn(&str) -> Option<String>,
) -> Result<Endpoint, String> {
    let provider = value(get, route.provider)
        .ok_or_else(|| format!("missing configuration: {}", route.provider))?;
    let suffix = provider_suffix(&provider, route.capability)?;
    let kind = route_provider_kind(route, &provider, &suffix, get)?;
    let api_key = value(get, &format!("URSA_PROVIDER_{suffix}_API_KEY"))
        .ok_or_else(|| format!("missing configuration: URSA_PROVIDER_{suffix}_API_KEY"))?;
    let base_url = value(get, route.base_url)
        .ok_or_else(|| format!("missing configuration: {}", route.base_url))?;
    let base_url = if let Some(path) = route.capability.streaming_path() {
        validate_volc_speech_url(route, &base_url, path)?;
        base_url
    } else {
        base_url.trim_end_matches('/').to_owned()
    };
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

fn validate_volc_speech_url(route: &Route, url: &str, streaming_path: &str) -> Result<(), String> {
    let invalid = |reason| {
        format!(
            "{} {reason}; use the volc_agent_plan streaming WebSocket route wss://openspeech.bytedance.com{streaming_path}",
            route.base_url,
        )
    };
    let url = reqwest::Url::parse(url).map_err(|_| invalid("must be a valid WebSocket URL"))?;
    let path = url.path().trim_end_matches('/');
    let unsupported_path = match route.capability {
        Capability::Transcribe
            if Some(path) == Capability::Synthesize.streaming_path()
                || path == "/api/v3/tts/bidirection" =>
        {
            Some("points to a synthesis route")
        }
        Capability::Synthesize
            if Some(path) == Capability::Transcribe.streaming_path()
                || path == "/api/v3/sauc/bigmodel_async" =>
        {
            Some("points to a transcription route")
        }
        Capability::Transcribe => (path.contains("/auc/")
            || (path.contains("/sauc/") && !path.ends_with("/bigmodel_async"))
            || path.ends_with("/audio/transcriptions"))
        .then_some("points to a removed transcription route"),
        Capability::Synthesize => {
            if path.contains("/unidirectional") || path.ends_with("/audio/speech") {
                Some("指向已移除的单向 HTTP 合成地址")
            } else if path.ends_with("/stream") || path.contains("/tts/stream") {
                Some("指向已移除的单向 WebSocket 合成地址")
            } else {
                None
            }
        }
        Capability::Text => None,
    };
    if let Some(reason) = unsupported_path {
        return Err(invalid(reason));
    }
    match url.scheme() {
        "ws" | "wss" => Ok(()),
        // Established HTTP(S) aliases for the streaming endpoints are upgraded at connect.
        "http" | "https" if path == streaming_path => Ok(()),
        _ => Err(invalid("must identify a streaming WebSocket endpoint")),
    }
}

fn recall_endpoint(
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
fn parse_data_dir(value: Option<&str>) -> std::path::PathBuf {
    match value.map(str::trim).filter(|path| !path.is_empty()) {
        Some(path) => std::path::PathBuf::from(path),
        None => std::path::PathBuf::from(DEFAULT_DATA_DIR),
    }
}

/// Resolve a positive number of seconds such as `URSA_HTTP_TIMEOUT_SECS`.
///
/// Missing or blank uses `default`. Zero and non-integers are an error that
/// names the variable.
fn parse_positive_seconds(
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

/// Resolve `URSA_BIND_ADDR`.
///
/// Missing or blank uses [`DEFAULT_BIND_ADDR`]. Any other value must be a
/// numeric `ip:port`, such as `192.168.1.10:8080` or `[::]:8080`.
fn parse_bind_addr(value: Option<&str>) -> Result<String, String> {
    let Some(addr) = value.map(str::trim).filter(|addr| !addr.is_empty()) else {
        return Ok(DEFAULT_BIND_ADDR.to_string());
    };
    if addr.parse::<std::net::SocketAddr>().is_err() {
        return Err(format!("URSA_BIND_ADDR is not an ip:port address: {addr}"));
    }
    Ok(addr.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_BIND_ADDR, DEFAULT_DATA_DIR, DEFAULT_HTTP_TIMEOUT_SECS, parse_bind_addr,
        parse_data_dir, parse_positive_seconds,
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
        let defaults = super::recall_endpoint(&text, &|name| {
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
        let routed = super::recall_endpoint(&text, &configured).unwrap();
        assert_eq!(routed.base_url, "https://embed.example/v1");
        assert_eq!(routed.api_key, "embed-key");
        assert_eq!(routed.model, "embed-model");
        let error = super::recall_endpoint(&text, &|name| {
            (name != "URSA_VOICE_RECALL_BASE_URL")
                .then(|| configured(name))
                .flatten()
        })
        .err()
        .expect("invalid Recall route");
        assert!(error.contains("URSA_VOICE_RECALL_BASE_URL"));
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
                "ws://asr.invalid/v1".into(),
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
                "wss://tts.invalid/v1".into(),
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
                with_provider(routes("asr", "ark", "tts"), "asr", Some("volc_agent_plan")),
                "ark",
                None,
            ),
            "tts",
            Some("volc_agent_plan"),
        );
        let get = env_owned(&pairs);
        let (transcribe, text, synthesize) = super::resolve_routes(&get).unwrap();
        assert_eq!(transcribe.provider, "asr");
        assert_eq!(transcribe.kind, super::ProviderKind::VolcAgentPlan);
        assert_eq!(transcribe.base_url, "ws://asr.invalid/v1");
        assert_eq!(transcribe.api_key, "asr-key");
        assert_eq!(transcribe.model, "asr-model");
        assert_eq!(text.provider, "ark");
        assert_eq!(text.api_key, "ark-key");
        assert_eq!(synthesize.provider, "tts");
        assert_eq!(synthesize.kind, super::ProviderKind::VolcAgentPlan);
        assert_eq!(synthesize.base_url, "wss://tts.invalid/v1");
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
            with_provider(routes("asr", "volc", "tts"), "asr", Some("volc_agent_plan")),
            "volc",
            Some("volc_agent_plan"),
        );
        let error = super::resolve_routes(&env_owned(&pairs))
            .err()
            .expect("invalid routes");
        assert!(
            error.contains("cannot serve") && error.contains("文本"),
            "{error}"
        );
    }

    #[test]
    fn volc_synthesis_rejects_removed_routes_with_a_migration_message() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            None,
        );
        let get = env_owned(&pairs);
        for (url, transport) in [
            (
                "https://tts.invalid/api/v3/plan/tts/unidirectional",
                "单向 HTTP",
            ),
            ("wss://tts.invalid/stream", "单向 WebSocket"),
            ("wss://tts.invalid/tts/stream/voice?x=1", "单向 WebSocket"),
        ] {
            let config = |name: &str| match name {
                "URSA_SYNTHESIZE_BASE_URL" => Some(url.into()),
                _ => get(name),
            };
            let error = super::Config::from_env(false, &config)
                .err()
                .expect("removed Volcengine synthesis route must fail at startup");
            assert!(error.contains("URSA_SYNTHESIZE_BASE_URL"), "{error}");
            assert!(error.contains(transport), "{error}");
            assert!(error.contains("/api/v3/plan/tts/bidirection"), "{error}");
            let agent_only = super::Config::from_env(true, &config).unwrap();
            assert!(agent_only.voice.is_none());
            assert_eq!(agent_only.recall.base_url, agent_only.text.base_url);
        }
    }

    #[test]
    fn startup_rejects_openai_speech_and_guides_migration() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            Some("openai"),
        );
        let get = env_owned(&pairs);
        for (variable, replacement) in [
            (
                "URSA_TRANSCRIBE_PROVIDER",
                "/api/v3/plan/sauc/bigmodel_async",
            ),
            ("URSA_SYNTHESIZE_PROVIDER", "/api/v3/plan/tts/bidirection"),
        ] {
            let config = |name: &str| {
                if name == variable {
                    Some("ark".into())
                } else {
                    get(name)
                }
            };
            let error = super::Config::from_env(false, &config)
                .err()
                .expect("OpenAI speech must fail at startup");
            for expected in [
                variable,
                "URSA_PROVIDER_ARK_KIND",
                "volc_agent_plan",
                replacement,
            ] {
                assert!(error.contains(expected), "missing {expected} in {error}");
            }
            assert!(
                super::Config::from_env(true, &config)
                    .unwrap()
                    .voice
                    .is_none()
            );
        }
    }

    #[test]
    fn startup_rejects_removed_volc_transcription_urls() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            None,
        );
        let get = env_owned(&pairs);
        for url in [
            "https://asr.invalid/v1",
            "https://asr.invalid/api/v3/auc/bigmodel/recognize",
            "wss://asr.invalid/api/v3/plan/sauc/bigmodel?x=1",
            "wss://asr.invalid/api/v3/sauc/bigmodel_nostream",
        ] {
            let config = |name: &str| match name {
                "URSA_TRANSCRIBE_BASE_URL" => Some(url.into()),
                _ => get(name),
            };
            let error = super::Config::from_env(false, &config)
                .err()
                .expect("removed Volcengine transcription route must fail at startup");
            for expected in [
                "URSA_TRANSCRIBE_BASE_URL",
                "volc_agent_plan",
                "/api/v3/plan/sauc/bigmodel_async",
            ] {
                assert!(error.contains(expected), "missing {expected} in {error}");
            }
        }
    }

    #[test]
    fn startup_rejects_streaming_urls_for_the_opposite_speech_capability() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            None,
        );
        let get = env_owned(&pairs);
        for (variable, wrong_path, correct_path) in [
            (
                "URSA_TRANSCRIBE_BASE_URL",
                "/api/v3/tts/bidirection",
                "/api/v3/plan/sauc/bigmodel_async",
            ),
            (
                "URSA_SYNTHESIZE_BASE_URL",
                "/api/v3/sauc/bigmodel_async",
                "/api/v3/plan/tts/bidirection",
            ),
            (
                "URSA_TRANSCRIBE_BASE_URL",
                "/api/v3/plan/tts/bidirection",
                "/api/v3/plan/sauc/bigmodel_async",
            ),
            (
                "URSA_SYNTHESIZE_BASE_URL",
                "/api/v3/plan/sauc/bigmodel_async",
                "/api/v3/plan/tts/bidirection",
            ),
        ] {
            for scheme in ["ws", "wss", "http", "https"] {
                let url = format!("{scheme}://speech.invalid{wrong_path}/?fixture=1");
                let error = super::Config::from_env(false, &|name| {
                    if name == variable {
                        Some(url.clone())
                    } else {
                        get(name)
                    }
                })
                .err()
                .expect("the opposite speech route must fail at startup");
                assert!(error.contains(variable), "{error}");
                assert!(error.contains(&format!(
                    "use the volc_agent_plan streaming WebSocket route wss://openspeech.bytedance.com{correct_path}"
                )), "{error}");
            }
        }
    }

    #[test]
    fn speech_config_accepts_streaming_websocket_and_http_aliases() {
        let pairs = with_provider(
            with_provider(
                routes("volc", "ark", "volc"),
                "volc",
                Some("volc_agent_plan"),
            ),
            "ark",
            None,
        );
        let get = env_owned(&pairs);
        for scheme in ["wss", "ws", "https", "http"] {
            let asr = format!("{scheme}://asr.invalid/api/v3/plan/sauc/bigmodel_async");
            let tts = format!("{scheme}://tts.invalid/api/v3/plan/tts/bidirection");
            let config = super::Config::from_env(false, &|name| match name {
                "URSA_TRANSCRIBE_BASE_URL" => Some(asr.clone()),
                "URSA_SYNTHESIZE_BASE_URL" => Some(tts.clone()),
                _ => get(name),
            })
            .unwrap();
            let voice = config.voice.unwrap();
            assert_eq!(voice.transcribe.base_url, asr);
            assert_eq!(voice.synthesize.base_url, tts);
            assert_eq!(config.recall.base_url, config.text.base_url);
        }
        let error = super::Config::from_env(false, &|name| match name {
            "URSA_SYNTHESIZE_BASE_URL" => Some("ftp://tts.invalid/bidirection".into()),
            _ => get(name),
        })
        .err()
        .expect("Volcengine synthesis requires a WebSocket or HTTP URL");
        assert!(error.contains("URSA_SYNTHESIZE_BASE_URL"), "{error}");
    }

    #[test]
    fn missing_routes_and_provider_keys_are_named_together() {
        let get = env(&[
            ("URSA_TRANSCRIBE_PROVIDER", "volc"),
            ("URSA_TEXT_PROVIDER", "ark"),
            ("URSA_SYNTHESIZE_PROVIDER", "volc"),
            ("URSA_PROVIDER_VOLC_KIND", "volc_agent_plan"),
        ]);
        let error = super::resolve_routes(&get).err().expect("invalid routes");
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
                with_provider(routes("asr", "ark", "tts"), "asr", Some("volc_agent_plan")),
                "ark",
                Some("bogus"),
            ),
            "tts",
            Some("volc_agent_plan"),
        );
        let error = super::resolve_routes(&env_owned(&pairs))
            .err()
            .expect("invalid routes");
        assert!(error.contains("URSA_PROVIDER_ARK_KIND"), "{error}");
        assert!(error.contains("openai or volc_agent_plan"), "{error}");

        let pairs = with_provider(
            with_provider(routes("Bad-Name", "ark", "tts"), "Bad-Name", None),
            "ark",
            None,
        );
        let error = super::resolve_routes(&env_owned(&pairs))
            .err()
            .expect("invalid routes");
        assert!(error.contains("lowercase"), "{error}");
    }
}
