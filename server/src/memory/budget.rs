//! Independent 记忆 budgets, resolved against the complete application input.
//!
//! Every value is counted with the shared tokenizer. 观察 generation, 观察
//! activation and 反思 activation are separate policies: a field that only
//! prepares background work never decides how much 原话 the model may still see.

use crate::context::{ContextBudget, positive_budget};

/// Thresholds for 记忆, independent of one model request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryBudget {
    /// The complete application input budget these thresholds are checked against.
    pub app_input_tokens: usize,
    /// Unobserved 原话 that has accumulated before 观察 is activated.
    pub raw_activation_tokens: usize,
    /// Unobserved 原话 that starts one background 观察 batch.
    pub observation_interval_tokens: usize,
    /// 原话 kept in the ordinary view after its 观察 is activated.
    pub retained_raw_tokens: usize,
    /// 原话 one 观察 request may carry.
    pub observation_batch_tokens: usize,
    /// Pending messages at which the foreground must observe synchronously.
    pub observation_block_after_tokens: usize,
    /// Active observations at which the foreground must reflect synchronously.
    pub reflection_block_after_tokens: usize,
    /// Active 观察 that starts preparing a 反思 candidate.
    pub reflection_precompute_tokens: usize,
    /// Active 观察 that activates a prepared 反思 candidate.
    pub reflection_activation_tokens: usize,
    /// Size the 反思 model aims for in the merged 观察 log.
    pub reflection_target_tokens: usize,
    /// Body one 反思 may return, in the same tokenizer unit as the request.
    pub reflection_body_tokens: usize,
}

fn block_after_default(threshold: usize) -> Result<usize, String> {
    threshold.checked_add(threshold.div_ceil(5)).ok_or_else(|| {
        "memory budget: block-after default overflows its activation threshold".into()
    })
}

impl Default for MemoryBudget {
    /// Defaults for the default [`ContextBudget`] complete input.
    fn default() -> Self {
        Self::for_app_input(ContextBudget::default().app_input_tokens)
    }
}

impl MemoryBudget {
    /// Defaults for one resolved complete application input budget.
    pub fn for_app_input(app_input_tokens: usize) -> Self {
        Self {
            app_input_tokens,
            raw_activation_tokens: 30_000,
            observation_interval_tokens: 6_000,
            retained_raw_tokens: 6_000,
            observation_batch_tokens: 10_000,
            observation_block_after_tokens: 36_000,
            reflection_block_after_tokens: 48_000,
            reflection_precompute_tokens: 20_000,
            reflection_activation_tokens: 40_000,
            reflection_target_tokens: 20_000,
            reflection_body_tokens: 2_048,
        }
    }

    /// Read every threshold from the same source as the other budgets.
    pub fn resolve(
        get: &impl Fn(&str) -> Option<String>,
        app_input_tokens: usize,
    ) -> Result<Self, String> {
        let defaults = Self::for_app_input(app_input_tokens);
        let raw_activation_tokens = positive_budget(
            get,
            "URSA_MEMORY_RAW_ACTIVATION_TOKENS",
            defaults.raw_activation_tokens,
        )?;
        let reflection_activation_tokens = positive_budget(
            get,
            "URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS",
            defaults.reflection_activation_tokens,
        )?;
        let budget = Self {
            app_input_tokens,
            raw_activation_tokens,
            observation_interval_tokens: positive_budget(
                get,
                "URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS",
                raw_activation_tokens / 5,
            )?,
            retained_raw_tokens: positive_budget(
                get,
                "URSA_MEMORY_RETAINED_RAW_TOKENS",
                raw_activation_tokens / 5,
            )?,
            observation_batch_tokens: positive_budget(
                get,
                "URSA_MEMORY_OBSERVATION_BATCH_TOKENS",
                defaults.observation_batch_tokens,
            )?,
            observation_block_after_tokens: positive_budget(
                get,
                "URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS",
                block_after_default(raw_activation_tokens)?,
            )?,
            reflection_block_after_tokens: positive_budget(
                get,
                "URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS",
                block_after_default(reflection_activation_tokens)?,
            )?,
            reflection_precompute_tokens: positive_budget(
                get,
                "URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS",
                reflection_activation_tokens / 2,
            )?,
            reflection_activation_tokens,
            reflection_target_tokens: positive_budget(
                get,
                "URSA_MEMORY_REFLECTION_TARGET_TOKENS",
                defaults.reflection_target_tokens,
            )?,
            reflection_body_tokens: positive_budget(
                get,
                "URSA_MEMORY_REFLECTION_BODY_TOKENS",
                defaults.reflection_body_tokens,
            )?,
        };
        budget.validate()?;
        Ok(budget)
    }

    /// Reject thresholds that cannot hold together. Every problem names the
    /// setting to change, so an explicit override is refused instead of being
    /// quietly rewritten.
    pub fn validate(self) -> Result<(), String> {
        let mut problems = Vec::new();
        for (name, value) in [
            (
                "URSA_MEMORY_RAW_ACTIVATION_TOKENS",
                self.raw_activation_tokens,
            ),
            (
                "URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS",
                self.observation_interval_tokens,
            ),
            ("URSA_MEMORY_RETAINED_RAW_TOKENS", self.retained_raw_tokens),
            (
                "URSA_MEMORY_OBSERVATION_BATCH_TOKENS",
                self.observation_batch_tokens,
            ),
            (
                "URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS",
                self.observation_block_after_tokens,
            ),
            (
                "URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS",
                self.reflection_block_after_tokens,
            ),
            (
                "URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS",
                self.reflection_precompute_tokens,
            ),
            (
                "URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS",
                self.reflection_activation_tokens,
            ),
            (
                "URSA_MEMORY_REFLECTION_TARGET_TOKENS",
                self.reflection_target_tokens,
            ),
            (
                "URSA_MEMORY_REFLECTION_BODY_TOKENS",
                self.reflection_body_tokens,
            ),
        ] {
            if value == 0 {
                problems.push(format!("{name} must be a positive integer"));
            }
        }
        if self.observation_block_after_tokens < self.raw_activation_tokens {
            problems.push("URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS must be at least URSA_MEMORY_RAW_ACTIVATION_TOKENS".into());
        }
        if self.reflection_block_after_tokens < self.reflection_activation_tokens {
            problems.push("URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS must be at least URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS".into());
        }
        if self.reflection_block_after_tokens >= self.app_input_tokens {
            problems.push(format!(
                "URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS ({}) must stay below URSA_APP_INPUT_TOKENS ({}); a reflection at the blocking threshold must fit one complete request",
                self.reflection_block_after_tokens, self.app_input_tokens
            ));
        }
        if self.observation_batch_tokens >= self.app_input_tokens {
            problems.push(format!(
                "URSA_MEMORY_OBSERVATION_BATCH_TOKENS ({}) must stay below URSA_APP_INPUT_TOKENS ({}); one 观察 request also carries rules, 档案 and the 观察 envelope",
                self.observation_batch_tokens, self.app_input_tokens
            ));
        }
        if self.raw_activation_tokens > self.app_input_tokens {
            problems.push(format!(
                "URSA_MEMORY_RAW_ACTIVATION_TOKENS ({}) must not exceed URSA_APP_INPUT_TOKENS ({}); the 原话 waiting for 观察 could never fit one complete request",
                self.raw_activation_tokens, self.app_input_tokens
            ));
        }
        if self.retained_raw_tokens >= self.app_input_tokens {
            problems.push(format!(
                "URSA_MEMORY_RETAINED_RAW_TOKENS ({}) must stay below URSA_APP_INPUT_TOKENS ({}); 原话 kept next to 观察 still shares the request with rules and the current input",
                self.retained_raw_tokens, self.app_input_tokens
            ));
        }
        if self.reflection_activation_tokens >= self.app_input_tokens {
            problems.push(format!(
                "URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS ({}) must stay below URSA_APP_INPUT_TOKENS ({}); the active 观察 log that triggers 反思 must fit one complete request",
                self.reflection_activation_tokens, self.app_input_tokens
            ));
        }
        if self.reflection_precompute_tokens >= self.reflection_activation_tokens {
            problems.push(format!(
                "URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS ({}) must stay below URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS ({})",
                self.reflection_precompute_tokens, self.reflection_activation_tokens
            ));
        }
        if self.reflection_target_tokens >= self.reflection_activation_tokens {
            problems.push(format!(
                "URSA_MEMORY_REFLECTION_TARGET_TOKENS ({}) must stay below URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS ({}); a merged observation log at or above the activation budget would start another reflection",
                self.reflection_target_tokens, self.reflection_activation_tokens
            ));
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(format!("memory budget: {}", problems.join("; ")))
        }
    }

    /// The reflection request also reserves the maintenance output budget. A
    /// blocking threshold that leaves no room for it can never fit, so the
    /// startup configuration is rejected instead of failing every turn.
    pub fn validate_maintenance_reserve(
        self,
        maintenance_output_tokens: usize,
    ) -> Result<(), String> {
        if self
            .reflection_block_after_tokens
            .saturating_add(maintenance_output_tokens)
            >= self.app_input_tokens
        {
            return Err(format!(
                "memory budget: URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS ({}) + URSA_MAINTENANCE_OUTPUT_TOKENS ({}) must stay below URSA_APP_INPUT_TOKENS ({}); a reflection at the blocking threshold could never fit one complete request",
                self.reflection_block_after_tokens,
                maintenance_output_tokens,
                self.app_input_tokens
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryBudget;
    use crate::context::ContextBudget;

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
    fn the_default_thresholds_are_the_planned_values() {
        let budget = MemoryBudget::default();
        assert_eq!(
            budget,
            MemoryBudget::for_app_input(ContextBudget::default().app_input_tokens)
        );
        assert!(budget.validate().is_ok(), "{budget:?}");
        assert_eq!(budget.raw_activation_tokens, 30_000);
        assert_eq!(budget.observation_interval_tokens, 6_000);
        assert_eq!(budget.retained_raw_tokens, 6_000);
        assert_eq!(budget.observation_batch_tokens, 10_000);
        assert_eq!(budget.observation_block_after_tokens, 36_000);
        assert_eq!(budget.reflection_block_after_tokens, 48_000);
        assert_eq!(budget.reflection_precompute_tokens, 20_000);
        assert_eq!(budget.reflection_activation_tokens, 40_000);
        assert_eq!(budget.reflection_target_tokens, 20_000);
        assert_eq!(budget.reflection_body_tokens, 2_048);
    }

    #[test]
    fn activation_overrides_scale_default_buffer_thresholds() {
        let budget = MemoryBudget::resolve(
            &env(&[
                ("URSA_MEMORY_RAW_ACTIVATION_TOKENS", "25000"),
                ("URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS", "50000"),
            ]),
            ContextBudget::default().app_input_tokens,
        )
        .unwrap();
        assert_eq!(budget.observation_interval_tokens, 5_000);
        assert_eq!(budget.retained_raw_tokens, 5_000);
        assert_eq!(budget.reflection_precompute_tokens, 25_000);
        assert_eq!(budget.observation_block_after_tokens, 30_000);
        assert_eq!(budget.reflection_block_after_tokens, 60_000);
    }

    #[test]
    fn explicit_buffer_overrides_survive_activation_overrides() {
        let budget = MemoryBudget::resolve(
            &env(&[
                ("URSA_MEMORY_RAW_ACTIVATION_TOKENS", "25000"),
                ("URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS", "3000"),
                ("URSA_MEMORY_RETAINED_RAW_TOKENS", "4000"),
                ("URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS", "50000"),
                ("URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS", "15000"),
            ]),
            ContextBudget::default().app_input_tokens,
        )
        .unwrap();
        assert_eq!(budget.observation_interval_tokens, 3_000);
        assert_eq!(budget.retained_raw_tokens, 4_000);
        assert_eq!(budget.reflection_precompute_tokens, 15_000);
    }

    #[test]
    fn block_after_overrides_are_preserved_and_cannot_precede_activation() {
        let get = env(&[
            ("URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS", "31000"),
            ("URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS", "41000"),
        ]);
        let budget =
            MemoryBudget::resolve(&get, ContextBudget::default().app_input_tokens).unwrap();
        assert_eq!(budget.observation_block_after_tokens, 31_000);
        assert_eq!(budget.reflection_block_after_tokens, 41_000);
        for (name, value) in [
            ("URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS", "29999"),
            ("URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS", "39999"),
        ] {
            let error = MemoryBudget::resolve(
                &env(&[(name, value)]),
                ContextBudget::default().app_input_tokens,
            )
            .unwrap_err();
            assert!(error.contains(name), "{error}");
        }
    }

    #[test]
    fn a_reflection_block_after_that_cannot_fit_the_request_is_rejected() {
        let app = ContextBudget::default().app_input_tokens;
        let error = MemoryBudget::resolve(
            &env(&[(
                "URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS",
                &app.to_string(),
            )]),
            app,
        )
        .unwrap_err();
        assert!(
            error.contains("URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS"),
            "{error}"
        );
        let budget = MemoryBudget {
            reflection_block_after_tokens: app - 1,
            ..MemoryBudget::default()
        };
        let error = budget.validate_maintenance_reserve(2).unwrap_err();
        assert!(error.contains("URSA_MAINTENANCE_OUTPUT_TOKENS"), "{error}");
        assert!(
            MemoryBudget::default()
                .validate_maintenance_reserve(ContextBudget::default().maintenance_output_tokens)
                .is_ok()
        );
    }

    #[test]
    fn an_override_replaces_only_its_own_threshold() {
        let budget = MemoryBudget::resolve(
            &env(&[("URSA_MEMORY_OBSERVATION_BATCH_TOKENS", "8000")]),
            ContextBudget::default().app_input_tokens,
        )
        .expect("one compatible override");
        assert_eq!(budget.observation_batch_tokens, 8_000);
        assert_eq!(
            budget,
            MemoryBudget {
                observation_batch_tokens: 8_000,
                ..MemoryBudget::default()
            }
        );
    }

    #[test]
    fn an_override_that_is_not_a_positive_integer_names_its_setting() {
        for value in ["0", "nope", ""] {
            let error = MemoryBudget::resolve(
                &env(&[("URSA_MEMORY_RETAINED_RAW_TOKENS", value)]),
                ContextBudget::default().app_input_tokens,
            )
            .unwrap_err();
            assert!(error.contains("URSA_MEMORY_RETAINED_RAW_TOKENS"), "{error}");
        }
    }

    #[test]
    fn a_threshold_that_cannot_fit_the_complete_input_budget_names_both_settings() {
        let error = MemoryBudget::resolve(&env(&[]), 20_000).unwrap_err();
        assert!(error.contains("URSA_APP_INPUT_TOKENS"), "{error}");
        assert!(
            error.contains("URSA_MEMORY_RAW_ACTIVATION_TOKENS"),
            "{error}"
        );
        assert!(
            error.contains("URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS"),
            "{error}"
        );
    }

    #[test]
    fn a_reflection_target_at_or_above_activation_is_rejected() {
        let budget = MemoryBudget {
            reflection_target_tokens: 40_000,
            ..MemoryBudget::default()
        };
        let error = budget.validate().unwrap_err();
        assert!(
            error.contains("URSA_MEMORY_REFLECTION_TARGET_TOKENS"),
            "{error}"
        );
        assert!(
            error.contains("URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS"),
            "{error}"
        );
    }

    #[test]
    fn precompute_must_start_before_activation() {
        let budget = MemoryBudget {
            reflection_precompute_tokens: 40_000,
            ..MemoryBudget::default()
        };
        let error = budget.validate().unwrap_err();
        assert!(
            error.contains("URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS"),
            "{error}"
        );
    }
}
