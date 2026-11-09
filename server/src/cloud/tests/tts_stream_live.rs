//! Opt-in TTS comparison: fixed text, real configured TTS, temporary data.
//! No model, microphone, business tool or production-memory access.
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use super::super::speech;
use super::real_rig;

const SENTENCES: [(&str, &str); 4] = [
    ("short", "好，拜拜。"),
    ("time", "现在是上午十点整。"),
    ("weather", "十一月九日杭州晴天，最低十六度，最高二十二度。"),
    (
        "story",
        "小熊拿着一把蓝色的小伞走过森林里的小桥看见小兔子在河边等它，它们决定一起去找那朵会唱歌的小花。",
    ),
];

struct Scratch(std::path::PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn sample(group: &str, number: usize) -> Value {
    let config = crate::config::load().expect("configured project routes");
    assert!(
        config.mcp_url.is_none(),
        "TTS evaluation must never connect MCP"
    );
    assert!(
        config.synthesize.is_volc_agent_plan(),
        "this comparison verifies the configured Volc PCM adapter"
    );
    let (case, sentence) = SENTENCES[number % SENTENCES.len()];
    let http = reqwest::Client::builder()
        .timeout(config.http_timeout)
        .build()
        .unwrap();
    let old = speech::synthesize(
        http.clone(),
        config.synthesize.clone(),
        config.synthesize_voice.clone(),
    );
    let stream = speech::synthesize_streaming(
        http,
        config.synthesize.clone(),
        config.synthesize_voice.clone(),
    );
    let started = Arc::new(Mutex::new(None));
    let provider_chunks = Arc::new(Mutex::new(Vec::<(u64, usize)>::new()));
    let provider_done = Arc::new(Mutex::new(None));
    let failed = Arc::new(Mutex::new(None::<String>));
    let failure_wake = Arc::new(tokio::sync::Notify::new());
    let begin = Arc::clone(&started);
    let chunks = Arc::clone(&provider_chunks);
    let done = Arc::clone(&provider_done);
    let error = Arc::clone(&failed);
    let wake = Arc::clone(&failure_wake);
    let measured: server::StreamingSynthesize = Arc::new(move |text, heard, generation| {
        *begin.lock().unwrap() = Some(Instant::now());
        let begin = Arc::clone(&begin);
        let chunks = Arc::clone(&chunks);
        let error = Arc::clone(&error);
        let wake = Arc::clone(&wake);
        let begin_for_chunks = Arc::clone(&begin);
        let begin_for_end = Arc::clone(&begin);
        let source = stream(text, heard, generation).inspect(move |item| match item {
            Ok(pcm) if !pcm.is_empty() => chunks.lock().unwrap().push((
                begin_for_chunks
                    .lock()
                    .unwrap()
                    .unwrap()
                    .elapsed()
                    .as_millis() as u64,
                pcm.len(),
            )),
            Err(message) => {
                *error.lock().unwrap() = Some(message.clone());
                wake.notify_one();
            }
            _ => {}
        });
        let done = Arc::clone(&done);
        Box::pin(source.chain(futures::stream::once(async move {
            *done.lock().unwrap() =
                Some(begin_for_end.lock().unwrap().unwrap().elapsed().as_millis() as u64);
            Ok(Vec::new())
        })))
    });
    let collect = Arc::clone(&measured);
    let buffered_pcm: server::Synthesize = Arc::new(move |text, heard, generation| {
        let mut chunks = collect(text, heard, generation);
        Box::pin(async move {
            let mut pcm = Vec::new();
            while let Some(chunk) = chunks.next().await {
                pcm.extend(chunk?);
            }
            Ok(pcm)
        })
    });
    let buffered = if group == "buffered_mp3" {
        let begin = Arc::clone(&started);
        let done = Arc::clone(&provider_done);
        let observed = Arc::clone(&provider_chunks);
        let failed = Arc::clone(&failed);
        let wake = Arc::clone(&failure_wake);
        Arc::new(move |text, heard, generation| {
            *begin.lock().unwrap() = Some(Instant::now());
            let future = old(text, heard, generation);
            let begin = Arc::clone(&begin);
            let done = Arc::clone(&done);
            let observed = Arc::clone(&observed);
            let failed = Arc::clone(&failed);
            let wake = Arc::clone(&wake);
            Box::pin(async move {
                let result = future.await;
                *done.lock().unwrap() =
                    Some(begin.lock().unwrap().unwrap().elapsed().as_millis() as u64);
                if let Ok(pcm) = &result {
                    observed.lock().unwrap().push((
                        begin.lock().unwrap().unwrap().elapsed().as_millis() as u64,
                        pcm.len(),
                    ));
                }
                if let Err(error) = &result {
                    *failed.lock().unwrap() = Some(error.clone());
                    wake.notify_one();
                }
                result
            }) as server::BoxFuture<_>
        }) as server::Synthesize
    } else {
        buffered_pcm
    };
    let doubles = server::SessionDoubles {
        transcribe: Arc::new(|_| Box::pin(async { Ok("请朗读隔离测试文字。".into()) })),
        complete: Arc::new(move |_, _| {
            Box::pin(futures::stream::iter([Ok(server::CompletionEvent::Text(
                sentence.into(),
            ))]))
        }),
        synthesize: buffered,
        summarize: server::Summarize::unmeasured(Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        })),
    };
    let scratch = Scratch(std::env::temp_dir().join(format!(
        "ursa-tts-stream-eval-{}-{group}-{number}",
        std::process::id()
    )));
    std::fs::create_dir(&scratch.0).unwrap();
    let bound = server::bind_with_options(
        doubles,
        &scratch.0,
        "127.0.0.1:0",
        server::SessionOptions {
            synthesize_streaming: (group == "streaming_pcm").then_some(measured),
            max_retries: Some(0),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut socket = real_rig::open(bound.local_addr).await;
    real_rig::say(&mut socket).await;
    let mut first = None;
    let mut received = 0usize;
    let mut client_done = None;
    let result=tokio::time::timeout(Duration::from_secs(45),async {
        loop{
            let frame=tokio::select!{biased;
                _=failure_wake.notified()=>return Err(failed.lock().unwrap().clone().unwrap_or_else(||"TTS failed".into())),
                frame=socket.next()=>frame,
            }.ok_or_else(||"socket ended".to_owned())?.map_err(|error|error.to_string())?;
            match frame{
                Message::Binary(pcm)=>{received+=pcm.len();if first.is_none(){first=started.lock().unwrap().map(|at|at.elapsed().as_millis() as u64);}},
                Message::Text(text)=>{
                    if let Some(id)=protocol::parse_segment_end(&text){real_rig::played(&mut socket,id).await;}
                    if let Some(id)=protocol::parse_audio_end(&text){real_rig::played(&mut socket,id).await;client_done=started.lock().unwrap().map(|at|at.elapsed().as_millis() as u64);return Ok::<_,String>(());}
                },
                Message::Close(_)=>return Err("socket closed".into()),_=>{},
            }
        }
    }).await;
    let error = match result {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error),
        Err(_) => Some("sample timeout".into()),
    };
    // A final marker must still wait for the loopback played confirmation to
    // be written through the production store, not just sent by this client.
    let confirmed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let stored = rusqlite::Connection::open_with_flags(
                scratch.0.join("memory.sqlite3"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let count: i64 = stored
                .query_row(
                    "SELECT COUNT(*) FROM sources WHERE state='completed'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            if count > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    bound.shutdown().await;
    let chunks = provider_chunks.lock().unwrap().clone();
    let expected_samples: usize = chunks.iter().map(|(_, samples)| *samples).sum();
    let frame_samples = protocol::SAMPLES_PER_FRAME;
    let expected_bytes = expected_samples.div_ceil(frame_samples) * frame_samples * 2;
    let frame_count_ok = expected_bytes == received;
    json!({"group":group,"number":number,"case":case,"chars":sentence.chars().count(),"ok":error.is_none()&&confirmed&&first.is_some()&&frame_count_ok,"error":error,"played_confirmed":confirmed,"frame_count_ok":frame_count_ok,"first_client_audio_ms":first,"provider_complete_ms":*provider_done.lock().unwrap(),"client_complete_ms":client_done,"received_pcm_bytes":received,"provider_samples":expected_samples,"provider_chunks":chunks,"format":if group=="buffered_mp3"{"mp3_24k_to_pcm16k"}else{"pcm16k"}})
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "calls configured real TTS with fixed synthetic text; run isolated TTS runner"]
async fn live_tts_stream_comparison() {
    let count: usize = std::env::var("URSA_TTS_EVAL_COUNT")
        .unwrap_or_else(|_| "20".into())
        .parse()
        .unwrap();
    assert!(count >= 20);
    let path = std::env::var("URSA_TTS_EVAL_OUTPUT").expect("output path");
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let groups = ["buffered_mp3", "buffered_pcm", "streaming_pcm"];
    let mut failures = 0;
    for number in 0..count {
        for step in 0..groups.len() {
            let group = groups[(number + step) % groups.len()];
            let record = sample(group, number).await;
            failures += usize::from(record["ok"] != true);
            writeln!(output, "{record}").unwrap();
            output.flush().unwrap();
            println!(
                "TTS_EVAL group={group} sample={number} case={} ok={} first_ms={} complete_ms={}",
                record["case"],
                record["ok"],
                record["first_client_audio_ms"],
                record["client_complete_ms"]
            );
        }
    }
    assert_eq!(failures, 0, "all failing outputs retained");
}
