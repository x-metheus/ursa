//! Conservative text-context admission limits shared by memory selection and cloud calls.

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
                "context budget exceeded: conservative input estimate {input_estimate} > app input budget {} (model window {}, output reserve {}). Reduce recalled/context data or raise URSA_APP_INPUT_TOKENS within the verified provider window; current input and developer rules are never truncated.",
                self.app_input_tokens, self.model_context_tokens, self.output_tokens
            ));
        }
        Ok(())
    }
}

/// Upper estimate for text tokenizers: count every UTF-8 byte, including Chinese.
/// This is deliberately conservative, not an exact provider tokenizer.
pub fn estimate_tokens(text: &str) -> usize {
    text.len()
}
