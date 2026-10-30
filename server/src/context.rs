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
    pub output_tokens: usize,
}

impl Default for ContextBudget {
    fn default() -> Self {
        Self {
            app_input_tokens: 32_768,
            model_context_tokens: 65_536,
            output_tokens: 4_096,
        }
    }
}

impl ContextBudget {
    pub fn from_env() -> Result<Self, String> {
        let defaults = Self::default();
        let read = |name: &str, default: usize| -> Result<usize, String> {
            match std::env::var(name) {
                Err(std::env::VarError::NotPresent) => Ok(default),
                Ok(value) => value
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| format!("{name} must be a positive integer")),
                Err(error) => Err(format!("{name}: {error}")),
            }
        };
        let limits = Self {
            app_input_tokens: read("URSA_APP_INPUT_TOKENS", defaults.app_input_tokens)?,
            model_context_tokens: read("URSA_MODEL_CONTEXT_TOKENS", defaults.model_context_tokens)?,
            output_tokens: read("URSA_OUTPUT_TOKENS", defaults.output_tokens)?,
        };
        limits.validate()?;
        Ok(limits)
    }

    pub fn validate(self) -> Result<(), String> {
        if self.app_input_tokens == 0
            || self.output_tokens == 0
            || self
                .app_input_tokens
                .checked_add(self.output_tokens)
                .is_none_or(|total| total > self.model_context_tokens)
        {
            return Err("context budget: URSA_APP_INPUT_TOKENS + URSA_OUTPUT_TOKENS must fit URSA_MODEL_CONTEXT_TOKENS; all must be positive".into());
        }
        Ok(())
    }

    pub fn check(self, input_estimate: usize) -> Result<(), String> {
        self.validate()?;
        if input_estimate > self.app_input_tokens {
            return Err(format!(
                "context budget exceeded: tokenizer input estimate {input_estimate} > app input budget {} (model window {}, output reserve {}). Reduce recalled/context data or raise URSA_APP_INPUT_TOKENS within the verified provider window; current input and developer rules are never truncated.",
                self.app_input_tokens, self.model_context_tokens, self.output_tokens
            ));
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
    use super::estimate_tokens;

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
