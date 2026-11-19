//! 服务端 binary. Configuration comes from the environment; `server::bind`
//! is the session entry.

mod cloud;
mod config;
mod correction;

use cloud::prompts;

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    load_dotenv();
    init_tracing();
    let config = match config::load() {
        Ok(config) => config,
        Err(message) => {
            tracing::error!("{message}");
            std::process::exit(1);
        }
    };
    if let Err(message) = run(config).await {
        tracing::error!("{message}");
        std::process::exit(1);
    }
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("server=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}
fn load_dotenv() {
    if let Ok(content) = std::fs::read_to_string(".env") {
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once('=') {
                let k = k.trim();
                let v = v.trim().trim_matches(|c| c == '\'' || c == '"');
                if std::env::var_os(k).is_none() {
                    // SAFETY: single-threaded startup before worker threads spawn.
                    unsafe { std::env::set_var(k, v) };
                }
            }
        }
    }
}

async fn run(config: config::Config) -> Result<(), String> {
    tracing::info!(
        provider = %config.transcribe.provider,
        kind = ?config.transcribe.kind,
        url = %config.transcribe.base_url,
        model = %config.transcribe.model,
        "听写"
    );
    tracing::info!(
        provider = %config.text.provider,
        kind = ?config.text.kind,
        url = %config.text.base_url,
        model = %config.text.model,
        "文本模型"
    );
    tracing::info!(
        tokenizer = server::context::tokenizer_name(),
        app_input_budget_tokens = config.context_budget.app_input_tokens,
        configured_model_window_tokens = config.context_budget.model_context_tokens,
        output_reserve_tokens = config.context_budget.output_tokens,
        maintenance_output_reserve_tokens = config.context_budget.maintenance_output_tokens,
        raw_activation_tokens = config.memory_budget.raw_activation_tokens,
        observation_interval_tokens = config.memory_budget.observation_interval_tokens,
        retained_raw_tokens = config.memory_budget.retained_raw_tokens,
        observation_batch_tokens = config.memory_budget.observation_batch_tokens,
        reflection_precompute_tokens = config.memory_budget.reflection_precompute_tokens,
        reflection_activation_tokens = config.memory_budget.reflection_activation_tokens,
        reflection_body_tokens = config.memory_budget.reflection_body_tokens,
        "上下文与记忆预算（tokenizer 估算，模型窗口由配置提供）"
    );
    tracing::info!(
        provider = %config.synthesize.provider,
        kind = ?config.synthesize.kind,
        url = %config.synthesize.base_url,
        model = %config.synthesize.model,
        voice = %config.synthesize_voice.as_deref().unwrap_or("未设置"),
        "合成"
    );
    let doubles = cloud::doubles(&config).await?;
    let samples = server::voice_samples::VoiceSamples::from_env()?.map(std::sync::Arc::new);
    let options = server::SessionOptions {
        correct: config
            .correction
            .clone()
            .map(|config| correction::build(reqwest::Client::new(), config)),
        voice_samples: samples,
        max_retries: Some(config.max_retries),
        synthesize_streaming: cloud::synthesize_streaming(&config)?,
        before_job_start: None,
        memory_budget: Some(config.memory_budget),
        ..Default::default()
    };
    let memory_dir = config.data_dir.clone();
    std::fs::create_dir_all(&memory_dir).map_err(|err| format!("记忆目录: {err}"))?;
    let bound = server::bind_with_options(doubles, &memory_dir, &config.bind_addr, options)
        .await
        .map_err(|err| format!("session socket failed: {err}"))?;
    tracing::info!(
        addr = %bound.local_addr,
        data_dir = %config.data_dir.display(),
        http_timeout_secs = config.http_timeout.as_secs(),
        max_retries = config.max_retries,
        "listening"
    );
    let _ = tokio::signal::ctrl_c().await;
    bound.shutdown().await;
    Ok(())
}
