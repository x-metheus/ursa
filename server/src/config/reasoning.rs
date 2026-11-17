//! Provider request policy per execution channel. Unset means provider defaults.
// DeepSeek's OpenAI interface separates the thinking toggle from low/high/max:
// https://api-docs.deepseek.com/guides/thinking_mode
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Effort {
    #[default]
    Provider,
    None,
    Low,
    High,
    Max,
}

impl Effort {
    fn parse(name: &str, value: Option<String>) -> Result<Option<Self>, String> {
        value
            .map(|value| match value.trim() {
                "default" => Ok(Self::Provider),
                "none" => Ok(Self::None),
                "low" => Ok(Self::Low),
                "high" => Ok(Self::High),
                "max" => Ok(Self::Max),
                _ => Err(format!("{name} must be default, none, low, high, or max")),
            })
            .transpose()
    }

    fn params(self) -> Option<Value> {
        match self {
            Self::Provider => None,
            Self::None => Some(json!({"thinking":{"type":"disabled"}})),
            value => Some(
                json!({"thinking":{"type":"enabled"},"reasoning_effort":match value {
                    Self::Low => "low", Self::High => "high", Self::Max => "max", _ => unreachable!(),
                }}),
            ),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Reasoning {
    pub voice: Effort,
    pub background: Effort,
    pub maintenance: Effort,
    /// Operator declaration for the configured route; unsupported/unknown routes omit temperature.
    pub maintenance_temperature_supported: bool,
    disabled: bool,
}

impl Reasoning {
    pub fn with_disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    pub fn resolve(
        model: &str,
        disabled: bool,
        get: &impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let maintenance_temperature_supported = match get("URSA_MAINTENANCE_TEMPERATURE_SUPPORTED")
            .as_deref()
            .map(str::trim)
        {
            None | Some("false" | "0") => false,
            Some("true" | "1") => true,
            Some(_) => {
                return Err("URSA_MAINTENANCE_TEMPERATURE_SUPPORTED must be true or false".into());
            }
        };
        if disabled {
            return Ok(Self {
                disabled,
                maintenance_temperature_supported,
                ..Self::default()
            });
        }
        let known = matches!(
            model,
            "deepseek-flash" | "deepseek-v4-flash" | "deepseek-v4-pro" | "deepseek-v4.1-flash"
        );
        let resolve = |name: &str, fallback| -> Result<Effort, String> {
            let effort = Effort::parse(name, get(name))?.unwrap_or(fallback);
            if !known && effort != Effort::Provider {
                return Err(format!(
                    "{name}: no verified reasoning adapter for model {model}; use default or URSA_TEXT_DISABLE_THINKING"
                ));
            }
            Ok(effort)
        };
        Ok(Self {
            voice: resolve(
                "URSA_VOICE_REASONING",
                if known { Effort::Low } else { Effort::Provider },
            )?,
            background: resolve("URSA_BACKGROUND_REASONING", Effort::Provider)?,
            maintenance: resolve("URSA_MAINTENANCE_REASONING", Effort::Provider)?,
            maintenance_temperature_supported,
            disabled,
        })
    }

    pub fn params(&self, channel: Effort) -> Option<Value> {
        if self.disabled {
            Some(
                json!({"chat_template_kwargs":{"enable_thinking":false},"reasoning_effort":"none","thinking":{"type":"disabled"}}),
            )
        } else {
            channel.params()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn maintenance_temperature_support_is_explicit_and_validated() {
        assert!(
            !Reasoning::resolve("fixture", false, &|_| None)
                .unwrap()
                .maintenance_temperature_supported
        );
        for value in ["true", "1"] {
            let config = Reasoning::resolve("fixture", true, &|name| {
                (name == "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED").then(|| value.to_owned())
            })
            .unwrap();
            assert!(config.maintenance_temperature_supported);
        }
        let error = Reasoning::resolve("fixture", false, &|name| {
            (name == "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED").then(|| "maybe".into())
        })
        .unwrap_err();
        assert!(error.contains("URSA_MAINTENANCE_TEMPERATURE_SUPPORTED"));
    }

    #[test]
    fn legacy_disable_ignores_unused_channel_values() {
        let config = Reasoning::resolve("unrecognized-model", true, &|name| {
            (name != "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED")
                .then(|| "unused-invalid-value".into())
        })
        .expect("legacy disable takes precedence over every channel setting");
        for channel in [config.voice, config.background, config.maintenance] {
            assert_eq!(
                config.params(channel).unwrap()["thinking"]["type"],
                "disabled"
            );
        }
    }

    #[test]
    fn channels_and_legacy_disable_have_explicit_precedence() {
        let config = Reasoning::resolve("deepseek-flash", false, &|_| None).unwrap();
        assert_eq!(config.voice, Effort::Low);
        assert_eq!(config.params(config.background), None);
        let config = Reasoning::resolve("deepseek-flash", true, &|name| {
            (name != "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED").then(|| "high".into())
        })
        .unwrap();
        assert_eq!(
            config.params(config.voice).unwrap()["reasoning_effort"],
            "none"
        );
        assert!(
            Reasoning::resolve("other", false, &|name| (name
                != "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED")
                .then(|| "low".into()))
            .is_err()
        );
        assert!(
            Reasoning::resolve("deepseek-flash", false, &|name| (name
                != "URSA_MAINTENANCE_TEMPERATURE_SUPPORTED")
                .then(|| "wrong".into()))
            .is_err()
        );
        assert_eq!(
            Reasoning::resolve("other", false, &|_| None).unwrap().voice,
            Effort::Provider
        );
    }
}
