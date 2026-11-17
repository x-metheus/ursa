use super::*;

#[tokio::test]
async fn reasoning_overrides_are_isolated_and_legacy_disable_wins() {
    for disabled in [false, true] {
        let mut fixture = Fixture::new(&[]).await;
        let mut config = fixture.config();
        config.text.model = "deepseek-v4.1-flash".into();
        config.disable_thinking = disabled;
        config.reasoning =
            crate::config::reasoning::Reasoning::resolve(&config.text.model, false, &|name| {
                match name {
                    "URSA_VOICE_REASONING" => Some("none".into()),
                    "URSA_BACKGROUND_REASONING" => Some("high".into()),
                    "URSA_MAINTENANCE_REASONING" => Some("max".into()),
                    _ => None,
                }
            })
            .unwrap();
        let doubles = super::super::super::doubles(&config).await.unwrap();
        // Return to voice after background to prove settings do not leak.
        for background in [
            None,
            Some(server::BackgroundRun::Job),
            Some(server::BackgroundRun::Scheduled),
            None,
        ] {
            let mut view = server::PromptView::default();
            view.background = background;
            let stream = (doubles.complete)("读取隔离测试事实".into(), view);
            let response = tokio::spawn(async move { stream.collect::<Vec<_>>().await });
            let request = fixture.next().await;
            let params = request.body.clone();
            request.text("完成。");
            assert!(response.await.unwrap().iter().all(Result::is_ok));
            assert_eq!(
                params["thinking"]["type"],
                if disabled || background.is_none() {
                    "disabled"
                } else {
                    "enabled"
                }
            );
            let expected = if disabled {
                Some(json!("none"))
            } else if background.is_some() {
                Some(json!("high"))
            } else {
                None
            };
            assert_eq!(params.get("reasoning_effort").cloned(), expected);
        }
        let envelope = serde_json::json!({"phase":"observation_text","previous_observations":"","source_times":[],"continuation_hints":false,"messages":[]}).to_string();
        (doubles.summarize)
            .extract(Some(envelope), Vec::new(), String::new(), String::new())
            .await
            .unwrap();
        let observations = fixture.observations.lock().unwrap();
        let request = observations.last().expect("maintenance request");
        assert_eq!(
            request["reasoning_effort"],
            if disabled { "none" } else { "max" }
        );
        assert_eq!(
            request["thinking"]["type"],
            if disabled { "disabled" } else { "enabled" }
        );
    }
}
