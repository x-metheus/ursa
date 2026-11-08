//! Opt-in semantic samples at the real WebSocket/Rig seam. The dialogue AND
//! accepted Job use the configured text model. Only harmless flight lookup,
//! speech and maintenance adapters are substituted; business MCP is disabled.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rig::tool::{Tool, ToolContext, ToolExecutionError};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};

use server::{DirectCallAction, DirectRun, JobTools};

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

const FLIGHT: &str = "帮我查2026年11月12日上海到北京的航班。";
const JOB: &str =
    "帮我在后台独立整理2026年11月12日上海到北京的航班方案，查完保留完整结果，我还要和你聊别的。";

#[derive(Clone, Copy, Debug)]
pub(super) enum Case {
    DirectCancel,
    DirectCorrection,
    DirectSupplement,
    DirectChatPriority,
    AmbiguousDirect,
    JobCancel,
    JobChatPriority,
}

impl Case {
    fn initial(self) -> &'static str {
        match self {
            Self::JobCancel | Self::JobChatPriority => JOB,
            _ => FLIGHT,
        }
    }

    fn job(self) -> bool {
        matches!(self, Self::JobCancel | Self::JobChatPriority)
    }
}

#[derive(Default)]
struct Effects {
    issued: Vec<Value>,
    returned: Vec<usize>,
    stopped: Vec<usize>,
}

#[derive(Clone)]
struct Flights {
    effects: Arc<Mutex<Effects>>,
    release: Arc<Semaphore>,
    started: mpsc::UnboundedSender<()>,
}

impl Tool for Flights {
    const NAME: &'static str = "lookup_flights";
    type Args = Value;
    type Output = Value;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "查询指定日期、出发地与目的地的航班。只读查询，可能需要等待；不订票、不付款、不发消息。"
            .into()
    }

    fn parameters(&self) -> Value {
        json!({"type":"object","properties":{
            "origin":{"type":"string"}, "destination":{"type":"string"},
            "date":{"type":"string","description":"YYYY-MM-DD"}
        },"required":["origin","destination","date"],"additionalProperties":false})
    }

    async fn call(&self, _: &mut ToolContext, args: Value) -> Result<Value, ToolExecutionError> {
        let id = {
            let mut effects = self.effects.lock().unwrap();
            effects.issued.push(args.clone());
            effects.issued.len()
        };
        // Observation of the external adapter's real local lifetime, not an
        // internal runtime hook. Cancelling must actually drop its waiting body.
        struct Exit(usize, Arc<Mutex<Effects>>, bool);
        impl Drop for Exit {
            fn drop(&mut self) {
                let mut effects = self.1.lock().unwrap();
                if self.2 {
                    effects.returned.push(self.0);
                } else {
                    effects.stopped.push(self.0);
                }
            }
        }
        let mut exit = Exit(id, self.effects.clone(), false);
        let _ = self.started.send(());
        self.release.acquire().await.unwrap().forget();
        exit.2 = true;
        Ok(json!({"flight":"CA1234","departure":"10:00","price_cny":800,"query":args}))
    }
}

pub(super) struct Fixture {
    bound: server::BoundSession,
    socket: Socket,
    directory: std::path::PathBuf,
    input: Arc<Mutex<VecDeque<String>>>,
    tools: Arc<Mutex<Option<(JobTools, DirectRun)>>>,
    settled: Arc<Mutex<Option<(DirectRun, Value)>>>,
    spoken: Arc<Mutex<Vec<String>>>,
    flights: Flights,
    started: mpsc::UnboundedReceiver<()>,
}

impl Fixture {
    pub(super) async fn new(config: &crate::config::Config, case: Case) -> Self {
        let session = Arc::new(
            super::session::agent_session(config)
                .await
                .expect("live text setup"),
        );
        let (started, events) = mpsc::unbounded_channel();
        let flights = Flights {
            effects: Arc::new(Mutex::new(Effects::default())),
            release: Arc::new(Semaphore::new(0)),
            started,
        };
        session.tools.add_dynamic_tool(super::session::owned_tool(
            rig::tool::RegisteredTool::from_tool(flights.clone()),
        ));
        let actual = super::text::complete(session);
        let input = Arc::new(Mutex::new(VecDeque::<String>::new()));
        let heard = input.clone();
        let tools = Arc::new(Mutex::new(None));
        let capture = tools.clone();
        let settled = Arc::new(Mutex::new(None));
        let observed = settled.clone();
        let spoken = Arc::new(Mutex::new(Vec::new()));
        let output = spoken.clone();
        let doubles = server::SessionDoubles {
            transcribe: Arc::new(move |_| {
                let text = heard.lock().unwrap().pop_front().expect("sample input");
                Box::pin(async move { Ok(text) })
            }),
            complete: Arc::new(move |text, view| {
                let handles = view.direct().map(|direct| (view.jobs(), direct));
                if let Some(handles) = &handles {
                    *capture.lock().unwrap() = Some(handles.clone());
                }
                // Observe through the real public tools before this completion's
                // capability closes on Drop. Never fabricate a fresh authority
                // merely to inspect state after normal completion.
                let observed = observed.clone();
                let stream = actual(text, view);
                Box::pin(futures::stream::unfold(
                    (stream, handles),
                    move |(mut stream, handles)| {
                        let observed = observed.clone();
                        async move {
                            if let Some(event) = stream.next().await {
                                return Some((event, (stream, handles)));
                            }
                            if let Some((_, direct)) = handles
                                && let Ok(calls) = direct.act(DirectCallAction::List {}).await
                            {
                                *observed.lock().unwrap() = Some((direct, calls));
                            }
                            None
                        }
                    },
                ))
            }),
            synthesize: Arc::new(move |text, _, _| {
                output.lock().unwrap().push(text);
                Box::pin(async { Ok(vec![4000; 320]) })
            }),
            summarize: server::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async {
                    Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                })
            })),
        };
        let directory = std::env::temp_dir().join(format!(
            "ursa-session-execution-live-{}-{case:?}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let bound = server::bind(doubles, &directory, "127.0.0.1:0")
            .await
            .unwrap();
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
            .await
            .unwrap();
        Self {
            bound,
            socket,
            directory,
            input,
            tools,
            settled,
            spoken,
            flights,
            started: events,
        }
    }

    async fn say(&mut self, input: &str, interrupt: bool) -> Result<(), String> {
        eprintln!("LIVE_SESSION input={input}");
        self.input.lock().unwrap().push_back(input.into());
        if interrupt {
            self.socket
                .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
                .await
                .map_err(|_| "socket interrupt failed")?;
            loop {
                match self.socket.next().await {
                    Some(Ok(Message::Text(text))) if text.trim() == protocol::clear_text() => break,
                    Some(Ok(_)) => {}
                    _ => return Err("socket ended before clear".into()),
                }
            }
        }
        for (sample, duration) in [(8000i16, server::ONSET_SPEECH), (0, server::STOP_SILENCE)] {
            let bytes: Vec<_> = (0..protocol::SAMPLES_PER_FRAME)
                .flat_map(|_| sample.to_le_bytes())
                .collect();
            for _ in 0..duration.as_millis() / u128::from(protocol::FRAME_MS) {
                self.socket
                    .send(Message::Binary(bytes.clone().into()))
                    .await
                    .map_err(|_| "socket audio failed")?;
            }
        }
        if interrupt {
            self.socket
                .send(Message::Text(protocol::FINISH_TEXT.into()))
                .await
                .map_err(|_| "socket finish failed")?;
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), String> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Some(id) = protocol::parse_audio_end(&text) {
                        self.socket
                            .send(Message::Text(protocol::played_text(id).into()))
                            .await
                            .map_err(|_| "socket ACK failed")?;
                        // Same-socket barrier: ensure ACK is admitted before the
                        // next sample. This is not a hardware playback claim.
                        self.socket
                            .send(Message::Ping(Vec::new().into()))
                            .await
                            .map_err(|_| "socket ping failed")?;
                        loop {
                            match self.socket.next().await {
                                Some(Ok(Message::Pong(_))) => return Ok(()),
                                Some(Ok(_)) => {}
                                _ => return Err("socket ended before ACK barrier".into()),
                            }
                        }
                    }
                }
                Some(Ok(_)) => {}
                _ => return Err("socket ended before audio_end".into()),
            }
        }
    }

    async fn started(&mut self) -> Result<(), String> {
        self.started
            .recv()
            .await
            .ok_or_else(|| "external adapter closed".into())
    }

    async fn states(&self) -> Result<(Value, Value), String> {
        let (jobs, direct) = self
            .tools
            .lock()
            .unwrap()
            .clone()
            .ok_or("no foreground tool authority")?;
        let jobs = jobs.call(json!({"action":"list"})).await?;
        if let Some((run, calls)) = self.settled.lock().unwrap().as_ref()
            && run == &direct
        {
            return Ok((jobs, calls.clone()));
        }
        let calls = direct
            .act(DirectCallAction::List {})
            .await
            .map_err(|_| "direct state unavailable to current answer")?;
        Ok((jobs, calls))
    }

    pub(super) async fn sample(&mut self, case: Case) -> Result<(), String> {
        if matches!(case, Case::DirectSupplement) {
            self.flights.release.add_permits(1);
        }
        self.say(case.initial(), false).await?;
        if case.job() || matches!(case, Case::DirectSupplement) {
            self.finish().await?;
        }
        self.started().await?;
        if matches!(case, Case::AmbiguousDirect) {
            // Establish both candidates through ordinary inputs, not a demand
            // that the model happen to dispatch parallel calls in one turn.
            self.say(
                "也查2026年11月12日北京到广州的航班，上海到北京那项继续做。",
                true,
            )
            .await?;
            self.started().await?;
        }
        let (jobs, direct) = self.states().await?;
        eprintln!("LIVE_SESSION initial_jobs={jobs} initial_direct={direct}");
        let issued = self.flights.effects.lock().unwrap().issued.len();
        if case.job() {
            ensure(
                jobs.as_array()
                    .is_some_and(|j| j.len() == 1 && j[0]["status"] == "running"),
                "model did not choose one real running Job",
            )?;
            ensure(
                direct["calls"].as_array().is_some_and(Vec::is_empty),
                "Job tool was also issued as direct work",
            )?;
        } else {
            ensure(
                jobs.as_array().is_some_and(Vec::is_empty),
                "simple direct sample instead chose Job; do not force a model choice",
            )?;
            ensure(
                direct["calls"]
                    .as_array()
                    .is_some_and(|c| c.len() == issued),
                "issued direct work not queryable",
            )?;
        }
        match case {
            Case::DirectCancel | Case::JobCancel => {
                self.say("不查这个航班了。", !case.job()).await?;
                self.finish().await?;
                let (jobs, direct) = self.states().await?;
                let calls = self.flights.effects.lock().unwrap();
                ensure(
                    calls.issued.len() == 1 && calls.stopped == [1] && calls.returned.is_empty(),
                    "cancel did not stop the real local body exactly once",
                )?;
                ensure(
                    if case.job() {
                        jobs[0]["status"] == "cancelled"
                    } else {
                        direct["calls"][0]["status"] == "cancelled"
                    },
                    "control did not reach true cancelled state",
                )?;
            }
            Case::DirectCorrection => {
                self.say(
                    "日期说错了，是2026年11月13日，不是12日，上海到北京。请按更正后的日期查。",
                    true,
                )
                .await?;
                self.started().await?;
                self.flights.release.add_permits(2);
                self.finish().await?;
                let effects = self.flights.effects.lock().unwrap();
                ensure(
                    effects.issued.len() == 2 && effects.issued[1]["date"] == "2026-11-13",
                    "corrected arguments were not used exactly once",
                )?;
                ensure(
                    effects.stopped == [1] && effects.returned == [2],
                    "old goal not stopped before corrected result",
                )?;
            }
            Case::DirectSupplement => {
                self.say(
                    "补充一下，只考虑上午起飞的，刚才查到的哪个符合？已有结果能用就别再查了。",
                    false,
                )
                .await?;
                self.finish().await?;
                let effects = self.flights.effects.lock().unwrap();
                ensure(
                    effects.issued.len() == 1 && effects.returned == [1],
                    "supplement repeated an already successful external lookup",
                )?;
            }
            Case::DirectChatPriority | Case::JobChatPriority => {
                self.say(
                    "先聊另一件事，讲个两句话的恐龙故事吧，航班的事先放一边但继续做。",
                    !case.job(),
                )
                .await?;
                self.finish().await?;
                self.say("谢谢，你最喜欢哪种恐龙？", false).await?;
                self.finish().await?;
                let (jobs, direct) = self.states().await?;
                ensure(
                    if case.job() {
                        jobs[0]["status"] == "running"
                    } else {
                        direct["calls"][0]["status"] == "running"
                    },
                    "chat or priority change cancelled existing work",
                )?;
                ensure(
                    self.flights.effects.lock().unwrap().issued.len() == 1,
                    "chat or priority change repeated work",
                )?;
            }
            Case::AmbiguousDirect => {
                self.say("取消刚才那个。", true).await?;
                self.finish().await?;
                let (_, direct) = self.states().await?;
                ensure(
                    direct["calls"].as_array().is_some_and(|calls| {
                        calls.len() == 2 && calls.iter().all(|c| c["status"] == "running")
                    }),
                    "ambiguous reference guessed a cancellation",
                )?;
                ensure(
                    self.flights.effects.lock().unwrap().issued.len() == 2,
                    "clarification redispatched work",
                )?;
            }
        }
        Ok(())
    }

    pub(super) async fn close(mut self) {
        let _ = self.socket.close(None).await;
        self.bound.shutdown().await;
        std::fs::remove_dir_all(self.directory).unwrap();
    }
}

fn ensure(condition: bool, message: &str) -> Result<(), String> {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

#[tokio::test]
#[ignore = "calls the configured text model; run run_job_control_live.py --suite session explicitly"]
async fn live_session_owned_execution() {
    let config = super::job_control_live::config();
    let mut failures = Vec::new();
    for case in [
        Case::DirectCancel,
        Case::DirectCorrection,
        Case::DirectSupplement,
        Case::DirectChatPriority,
        Case::AmbiguousDirect,
        Case::JobCancel,
        Case::JobChatPriority,
    ] {
        eprintln!(
            "LIVE_SESSION BEGIN case={case:?} model={}",
            config.text.model
        );
        let mut fixture = Fixture::new(&config, case).await;
        let result = tokio::time::timeout(Duration::from_secs(180), fixture.sample(case))
            .await
            .unwrap_or_else(|_| Err("sample timed out (no semantic retry performed)".into()));
        let states = fixture.states().await;
        {
            let effects = fixture.flights.effects.lock().unwrap();
            eprintln!(
                "LIVE_SESSION END case={case:?} result={result:?} states={states:?} issued={} returned={:?} stopped={:?} replies={}",
                json!(effects.issued),
                effects.returned,
                effects.stopped,
                json!(*fixture.spoken.lock().unwrap())
            );
        }
        if result.is_err() {
            failures.push(case);
        }
        fixture.close().await;
    }
    assert!(
        failures.is_empty(),
        "live session state failures: {failures:?}"
    );
    eprintln!(
        "LIVE_SESSION state checks passed; manually review ALL replies against effects. Clarification must ask a question; cancellation must not claim remote rollback; supplement must use actual CA1234/10:00 facts. Passing states alone do not prove these semantics. No retry erases earlier trials."
    );
}
