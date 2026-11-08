//! Select 记忆 for model input while keeping source and 遗忘 invariants local.
use crate::{FinishedTurn, PromptView};
use serde_json::json;

impl PromptView {
    /// The adapter renders and measures the complete provider request. This
    /// module alone changes memory selection, compacts unobserved sources and
    /// validates the epoch/profile snapshot before exposing it again.
    pub async fn fit<T>(
        mut self,
        available: usize,
        mut measure: impl FnMut(&Self) -> Result<(T, bool), String>,
    ) -> Result<(T, Self), String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let mut compacted = false;
        loop {
            let (request, fits) = measure(&self)?;
            if fits {
                return Ok((request, self));
            }
            let oldest_unobserved = self
                .recent_sources
                .first()
                .is_some_and(|source| self.unobserved_source_ids.contains(&source.id));
            if !self.recent.is_empty() && !oldest_unobserved {
                self.recent.remove(0);
                if !self.recent_sources.is_empty() {
                    self.recent_sources.remove(0);
                }
            } else if oldest_unobserved && !compacted {
                let result = self.memory().call(json!({
                    "action":"compact", "budget":available, "current_source_id":self.current_source_id,
                })).await?;
                if result["memory_epoch"].as_u64() != Some(self.memory_epoch()) {
                    return Err(
                        "memory changed during context compaction; retry the current input".into(),
                    );
                }
                let profile = result["profile"]
                    .as_str()
                    .ok_or("compact memory omitted profile snapshot")?
                    .to_owned();
                let sources: Vec<crate::MemorySource> =
                    serde_json::from_value(result["recent_sources"].clone())
                        .map_err(|error| format!("compact memory sources: {error}"))?;
                let unobserved = serde_json::from_value(result["unobserved_source_ids"].clone())
                    .map_err(|error| format!("compact pending source IDs: {error}"))?;
                self.writer().refresh_profile(&self.profile, &profile)?;
                self.summary = result["summary"].as_str().map(str::to_string);
                self.profile = profile;
                self.recent = sources
                    .iter()
                    .map(|source| FinishedTurn {
                        heard: source.heard.clone(),
                        reply: source.reply.clone(),
                    })
                    .collect();
                self.recent_sources = sources;
                self.unobserved_source_ids = unobserved;
                compacted = true;
            } else if !self.retrieved.is_empty() {
                // Retrieval is ordered highest relevance first, so trimming takes the weakest.
                self.retrieved.pop();
            } else if self.summary.is_some() {
                self.summary = None;
            } else {
                return Err("context budget: acknowledged pending source cannot fit after observation; increase URSA_APP_INPUT_TOKENS or shorten current input".into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{MemorySource, MemoryTools, PromptView, SourceState};
    use serde_json::json;

    fn source(id: &str, heard: &str) -> MemorySource {
        MemorySource {
            id: id.into(),
            at_ms: 1,
            heard: heard.into(),
            reply: String::new(),
            revision: 1,
            state: SourceState::Completed,
            segments: Vec::new(),
            job: None,
            jobs: Vec::new(),
        }
    }

    #[tokio::test]
    async fn fitting_preserves_the_paired_source_when_old_history_is_removed() {
        let first = source("source-1", "旧输入");
        let second = source("source-2", "新输入");
        let view = PromptView {
            recent: vec![
                crate::FinishedTurn {
                    heard: first.heard.clone(),
                    reply: String::new(),
                },
                crate::FinishedTurn {
                    heard: second.heard.clone(),
                    reply: String::new(),
                },
            ],
            recent_sources: vec![first, second],
            ..Default::default()
        };
        let (selected, view) = view
            .fit(100, |view| {
                Ok((
                    view.recent
                        .iter()
                        .map(|turn| turn.heard.clone())
                        .collect::<Vec<_>>(),
                    view.recent.len() <= 1,
                ))
            })
            .await
            .unwrap();
        assert_eq!(selected, ["新输入"]);
        assert_eq!(view.recent_sources[0].id, "source-2");
    }

    #[tokio::test]
    async fn fitting_drops_the_least_relevant_recall_before_the_strongest() {
        let view = PromptView {
            retrieved: vec![
                "最相关：上海到北京 CA1234".into(),
                "次相关：上海到北京".into(),
                "最弱：北京".into(),
            ],
            ..Default::default()
        };
        let (selected, view) = view
            .fit(100, |view| {
                Ok((view.retrieved.clone(), view.retrieved.len() <= 2))
            })
            .await
            .unwrap();
        assert_eq!(
            selected,
            [
                "最相关：上海到北京 CA1234".to_owned(),
                "次相关：上海到北京".to_owned()
            ],
            "预算不足时保留最高相关召回，先丢弃最弱的一条"
        );
        assert_eq!(view.retrieved, selected);
    }

    #[tokio::test]
    async fn fitting_rejects_compaction_from_another_forget_epoch() {
        let source = source("source-1", "尚未提炼的原话");
        let view = PromptView {
            recent: vec![crate::FinishedTurn {
                heard: source.heard.clone(),
                reply: String::new(),
            }],
            recent_sources: vec![source],
            unobserved_source_ids: vec!["source-1".into()],
            memory: MemoryTools::from_handler(|_| {
                Box::pin(async { Ok(json!({"memory_epoch":1})) })
            }),
            ..Default::default()
        };
        let result = view.fit(100, |_| Ok(((), false))).await;
        assert!(
            result
                .unwrap_err()
                .contains("memory changed during context compaction")
        );
    }
}
