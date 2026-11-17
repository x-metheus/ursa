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
        if get("URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS").is_some() {
            let cap = positive_budget(get, "URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS", 1)?;
            if limits.maintenance_output_tokens > cap {
                return Err(format!(
                    "context budget: URSA_MAINTENANCE_OUTPUT_TOKENS ({}) exceeds URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS ({}); change the reserve or route capability",
                    limits.maintenance_output_tokens, cap
                ));
            }
        }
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
    /// Long inputs are counted in bounded chunks. A single BPE pass over a
    /// 100k-character tool result costs seconds; chunking keeps the count
    /// linear and lets repeated reads of the same stored text reuse cached
    /// chunk counts. Chunk boundaries are fixed by character position, so the
    /// same text always produces the same estimate.
    const WHOLE_LIMIT: usize = 32_768;
    const CHUNK_CHARS: usize = 1024;
    let chars: Vec<char> = text.chars().collect();
    // A range read probes many prefixes of the same stored part to find one
    // budget boundary, and the same pages are re-read across maintenance
    // passes. Memoizing the exact count keeps that repeated work cheap without
    // changing what is counted: the value is still one whole-string encode.
    // Only the count is retained, never the text.
    let key = {
        use std::hash::BuildHasher;
        std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default()
            .hash_one(text)
    };
    if let Some(tokens) = whole_cache_get(key) {
        return tokens;
    }
    if chars.len() <= WHOLE_LIMIT {
        let tokens = encode_tokens(text);
        whole_cache_put(key, tokens);
        return tokens;
    }
    // The same large request is measured several times (admission, fit,
    // failure notice). Cache the whole-string count as well as its chunks.
    let mut total = 0;
    for chunk in chars.chunks(CHUNK_CHARS) {
        let piece: String = chunk.iter().collect();
        total += cached_chunk_tokens(&piece);
    }
    whole_cache_put(key, total);
    total
}

/// Whole-string token counts, keyed by content hash. One map for both the
/// reader and the writer: two function-local statics would each own a separate
/// map, so a stored count could never be read back and every repeated
/// measurement of the same text would re-encode it.
static WHOLE_TOKEN_CACHE: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<u64, usize>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn whole_cache_get(key: u64) -> Option<usize> {
    WHOLE_TOKEN_CACHE
        .lock()
        .expect("token cache")
        .get(&key)
        .copied()
}

fn whole_cache_put(key: u64, tokens: usize) {
    let mut cache = WHOLE_TOKEN_CACHE.lock().expect("token cache");
    // Sized so a full maintenance pass over one large source does not evict
    // the probes it is about to repeat.
    if cache.len() >= 8_192 {
        cache.clear();
    }
    cache.insert(key, tokens);
}

fn encode_tokens(text: &str) -> usize {
    TOKENIZER
        .as_ref()
        .expect("tokenizer must be validated during startup")
        .0
        .encode(text, false)
        .expect("validated tokenizer failed to encode text")
        .len()
}

/// Chunk counts are keyed by content: stored history parts are immutable, so a
/// later range read of the same text only tokenizes the chunks it has not seen.
fn cached_chunk_tokens(text: &str) -> usize {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};
    static CACHE: LazyLock<Mutex<HashMap<u64, usize>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let key = {
        use std::hash::BuildHasher;
        // A fixed hasher: a random state per call would make every cache key
        // different and defeat the cache.
        std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default()
            .hash_one(text)
    };
    if let Some(tokens) = CACHE.lock().expect("token cache").get(&key) {
        return *tokens;
    }
    let tokens = encode_tokens(text);
    let mut cache = CACHE.lock().expect("token cache");
    if cache.len() >= 8192 {
        cache.clear();
    }
    cache.insert(key, tokens);
    tokens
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
    fn declared_provider_output_cap_rejects_an_oversized_maintenance_reserve() {
        let error = ContextBudget::resolve(&env(&[
            ("URSA_MAINTENANCE_OUTPUT_TOKENS", "100000"),
            ("URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS", "32000"),
        ]))
        .unwrap_err();
        assert!(error.contains("URSA_MAINTENANCE_OUTPUT_TOKENS"), "{error}");
        assert!(
            error.contains("URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS"),
            "{error}"
        );
        let kept = ContextBudget::resolve(&env(&[
            ("URSA_MAINTENANCE_OUTPUT_TOKENS", "100000"),
            ("URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS", "100000"),
        ]))
        .unwrap();
        assert_eq!(kept.maintenance_output_tokens, 100_000);
        for invalid in ["0", "unknown"] {
            let error = ContextBudget::resolve(&env(&[(
                "URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS",
                invalid,
            )]))
            .unwrap_err();
            assert!(error.contains("URSA_MAINTENANCE_PROVIDER_MAX_OUTPUT_TOKENS"));
        }
        let error = ContextBudget::resolve(&env(&[
            ("URSA_MAINTENANCE_OUTPUT_TOKENS", "100000"),
            ("URSA_MODEL_CONTEXT_TOKENS", "200000"),
        ]))
        .unwrap_err();
        assert!(error.contains("URSA_MODEL_CONTEXT_TOKENS"));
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
