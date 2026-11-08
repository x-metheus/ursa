//! Tokenizer-based text estimates shared by memory selection and cloud admission.

use std::sync::LazyLock;

use tokenizers::Tokenizer;

static TOKENIZER: LazyLock<Result<(Tokenizer, &'static str), String>> = LazyLock::new(|| {
    let (mut tokenizer, name) = match std::env::var_os("URSA_TOKENIZER_FILE") {
        Some(path) => {
            let tokenizer = Tokenizer::from_file(&path).map_err(|error| {
                format!("URSA_TOKENIZER_FILE {}: {error}", path.to_string_lossy())
            })?;
            (tokenizer, "URSA_TOKENIZER_FILE (override)")
        }
        None => {
            let tokenizer = Tokenizer::from_bytes(include_bytes!("../tokenizers/deepseek-v4.json"))
                .map_err(|error| format!("bundled DeepSeek v4 tokenizer: {error}"))?;
            (tokenizer, "deepseek-v4 (bundled official)")
        }
    };
    tokenizer.with_padding(None);
    tokenizer
        .with_truncation(None)
        .map_err(|error| format!("tokenizer configuration: {error}"))?;
    Ok((tokenizer, name))
});

/// Load once and reject an unusable override before startup mutates persistent data.
pub fn validate_tokenizer() -> Result<(), String> {
    TOKENIZER.as_ref().map(|_| ()).map_err(Clone::clone)
}

pub fn tokenizer_name() -> &'static str {
    TOKENIZER
        .as_ref()
        .expect("tokenizer must be validated during startup")
        .1
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContextBudget {
    pub app_input_tokens: usize,
    pub model_context_tokens: usize,
    /// Reserve for a spoken 应答.
    pub output_tokens: usize,
    /// Reserve for one 观察/反思 reply, separate from spoken output.
    pub maintenance_output_tokens: usize,
}

impl Default for ContextBudget {
    fn default() -> Self {
        Self {
            app_input_tokens: 131_072,
            model_context_tokens: 262_144,
            output_tokens: 4_096,
            maintenance_output_tokens: 32_768,
        }
    }
}

/// Read one positive integer budget, so every budget parser interprets the
/// same source the same way.
pub(crate) fn positive_budget(
    get: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: usize,
) -> Result<usize, String> {
    match get(name) {
        None => Ok(default),
        Some(value) => value
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
    }
}

impl ContextBudget {
    pub fn from_env() -> Result<Self, String> {
        Self::resolve(&|name| std::env::var(name).ok())
    }

    /// Resolve every limit from one source, so the startup entry and a test
    /// read the same values once instead of each parsing the environment.
    pub fn resolve(get: &impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let defaults = Self::default();
        let limits = Self {
            app_input_tokens: positive_budget(
                get,
                "URSA_APP_INPUT_TOKENS",
                defaults.app_input_tokens,
            )?,
            model_context_tokens: positive_budget(
                get,
                "URSA_MODEL_CONTEXT_TOKENS",
                defaults.model_context_tokens,
            )?,
            output_tokens: positive_budget(get, "URSA_OUTPUT_TOKENS", defaults.output_tokens)?,
            maintenance_output_tokens: positive_budget(
                get,
                "URSA_MAINTENANCE_OUTPUT_TOKENS",
                defaults.maintenance_output_tokens,
            )?,
        };
        limits.validate()?;
        Ok(limits)
    }

    /// Every request keeps room for its own output reserve, so the window must
    /// hold the complete input plus the larger of the spoken and 观察/反思
    /// reserves. A rejected combination names every setting to adjust.
    pub fn validate(self) -> Result<(), String> {
        if self.app_input_tokens == 0
            || self.output_tokens == 0
            || self.maintenance_output_tokens == 0
        {
            return Err(
                "context budget: URSA_APP_INPUT_TOKENS, URSA_OUTPUT_TOKENS and URSA_MAINTENANCE_OUTPUT_TOKENS must be positive"
                    .into(),
            );
        }
        let reserve = self.output_tokens.max(self.maintenance_output_tokens);
        if self
            .app_input_tokens
            .checked_add(reserve)
            .is_none_or(|total| total > self.model_context_tokens)
        {
            return Err(format!(
                "context budget: URSA_APP_INPUT_TOKENS ({}) + the larger output reserve (URSA_OUTPUT_TOKENS {} or URSA_MAINTENANCE_OUTPUT_TOKENS {}) must fit URSA_MODEL_CONTEXT_TOKENS ({}); lower a reserve or raise the model window",
                self.app_input_tokens,
                self.output_tokens,
                self.maintenance_output_tokens,
                self.model_context_tokens
            ));
        }
        Ok(())
    }

    /// `input_estimate` counts the wire JSON the provider receives and tracks its
    /// `prompt_tokens` within a few percent, so the measured input is the limit.
    /// `framing_allowance` only warns: charging it to the budget rejected an input
    /// of 31,574 tokens against a 32,768 budget that the provider accepts.
    pub fn check(self, input_estimate: usize, framing_allowance: usize) -> Result<(), String> {
        self.validate()?;
        if input_estimate > self.app_input_tokens {
            return Err(format!(
                "context budget exceeded: tokenizer input estimate {input_estimate} > app input budget {} (model window {}, spoken output reserve {}, maintenance output reserve {}). Reduce recalled/context data or raise URSA_APP_INPUT_TOKENS within the verified provider window; current input and developer rules are never truncated.",
                self.app_input_tokens,
                self.model_context_tokens,
                self.output_tokens,
                self.maintenance_output_tokens
            ));
        }
        if input_estimate.saturating_add(framing_allowance) > self.app_input_tokens {
            tracing::warn!(
                estimated_input_tokens = input_estimate,
                framing_allowance_tokens = framing_allowance,
                app_input_budget_tokens = self.app_input_tokens,
                "模型请求接近上下文预算：实测输入未超限，加上 framing 余量会触及上限"
            );
        }
        Ok(())
    }
}

/// Count text with the configured offline tokenizer, without added special tokens.
/// Request framing remains a separate allowance; this is not provider-exact usage.
pub fn estimate_tokens(text: &str) -> usize {
    TOKENIZER
        .as_ref()
        .expect("tokenizer must be validated during startup")
        .0
        .encode(text, false)
        .expect("validated tokenizer failed to encode text")
        .len()
}

#[cfg(test)]
mod tests {
    use super::{ContextBudget, estimate_tokens};

    fn budget() -> ContextBudget {
        ContextBudget {
            app_input_tokens: 32_768,
            model_context_tokens: 65_536,
            output_tokens: 4_096,
            maintenance_output_tokens: 4_096,
        }
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        move |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        }
    }

    #[test]
    fn the_default_input_budget_is_128k_and_keeps_room_for_the_output_reserves() {
        let budget = ContextBudget::default();
        assert_eq!(budget.app_input_tokens, 131_072);
        assert_eq!(budget.model_context_tokens, 262_144);
        assert_eq!(budget.maintenance_output_tokens, 32_768);
        assert!(budget.validate().is_ok(), "{budget:?}");
    }

    #[test]
    fn an_explicit_override_is_kept_and_checked_against_the_window() {
        let kept = ContextBudget::resolve(&env(&[("URSA_APP_INPUT_TOKENS", "49152")]))
            .expect("an app input override that fits the default window");
        assert_eq!(kept.app_input_tokens, 49_152);

        // The same override with a smaller window: the error names what to adjust
        // instead of rewriting either explicit value.
        let error = ContextBudget::resolve(&env(&[
            ("URSA_APP_INPUT_TOKENS", "49152"),
            ("URSA_MODEL_CONTEXT_TOKENS", "65536"),
        ]))
        .unwrap_err();
        assert!(error.contains("49152"), "{error}");
        assert!(error.contains("65536"), "{error}");
        assert!(error.contains("URSA_MAINTENANCE_OUTPUT_TOKENS"), "{error}");
        assert!(error.contains("URSA_APP_INPUT_TOKENS"), "{error}");
    }

    #[test]
    fn the_maintenance_output_reserve_is_resolved_and_must_fit_the_window() {
        let resolved = ContextBudget::resolve(&env(&[("URSA_MAINTENANCE_OUTPUT_TOKENS", "12000")]))
            .expect("a maintenance reserve that fits");
        assert_eq!(resolved.maintenance_output_tokens, 12_000);

        let error = ContextBudget::resolve(&env(&[
            ("URSA_APP_INPUT_TOKENS", "131072"),
            ("URSA_MAINTENANCE_OUTPUT_TOKENS", "140000"),
        ]))
        .unwrap_err();
        assert!(error.contains("URSA_MAINTENANCE_OUTPUT_TOKENS"), "{error}");
        assert!(error.contains("140000"), "{error}");

        let error =
            ContextBudget::resolve(&env(&[("URSA_MAINTENANCE_OUTPUT_TOKENS", "0")])).unwrap_err();
        assert!(error.contains("URSA_MAINTENANCE_OUTPUT_TOKENS"), "{error}");
    }

    #[test]
    fn an_input_that_fits_is_not_rejected_for_its_framing_allowance() {
        // The live request that failed: raw input 31,574, allowance 3,173, budget 32,768.
        assert!(budget().check(31_574, 3_173).is_ok());
    }

    #[test]
    fn an_input_over_the_budget_is_rejected() {
        let error = budget().check(32_769, 0).unwrap_err();
        assert!(error.contains("32769"), "{error}");
        assert!(error.contains("32768"), "{error}");
    }

    #[test]
    fn text_estimates_match_official_deepseek_v4_tokenizer() {
        // Golden counts: official tokenizer.json with Python tokenizers 0.23.3,
        // add_special_tokens=false and no padding or truncation.
        assert_eq!(estimate_tokens(""), 0);
        assert_eq!(estimate_tokens("Hello!"), 2);
        assert_eq!(estimate_tokens("你好，世界！"), 4);
        assert_eq!(
            estimate_tokens(&"The quick brown fox jumps over the lazy dog. ".repeat(100)),
            1_001
        );
    }
}
