#[allow(dead_code)]
#[path = "voice_33/fixture.rs"]
mod fixture;

use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use server::agent::{Agent, scheduled_tasks::ScheduleClock};
use tokio::{runtime, sync::watch, time::timeout};
use tokio_util::sync::CancellationToken;

use fixture::{Fixture, HANDOFF, LOOKUP, Request, ask, handoff, segment, tool};

const TIMEOUT: Duration = Duration::from_secs(15);
const STATION_TOOL: &str = "station_reading";
const CLAIMED_SUCCESS: &str = "The archive was checked successfully.";
const CASES: [(Receipt, ModelReport); 7] = [
    (Receipt::Success, ModelReport::Success),
    (Receipt::Failure, ModelReport::Success),
    (Receipt::Failure, ModelReport::Malformed),
    (Receipt::Failure, ModelReport::InsufficientInformation),
    (Receipt::InvalidArguments, ModelReport::Success),
    (Receipt::UnavailableTool, ModelReport::Success),
    (Receipt::Missing, ModelReport::Success),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ModelReport {
    Success,
    Malformed,
    InsufficientInformation,
}

impl ModelReport {
    fn subagent(self) -> String {
        match self {
            Self::Success => json!({"kind":"success","summary":CLAIMED_SUCCESS}).to_string(),
            Self::Malformed => "The report was not JSON.".into(),
            Self::InsufficientInformation => json!({
                "kind":"insufficient_information","summary":"The reading is unavailable."
            })
            .to_string(),
        }
    }

    fn scheduled(self) -> String {
        match self {
            Self::Success => json!({"success":true,"summary":CLAIMED_SUCCESS}).to_string(),
            Self::Malformed => "The report was not JSON.".into(),
            Self::InsufficientInformation => {
                json!({"success":false,"summary":"The reading is unavailable."}).to_string()
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Receipt {
    Success,
    Failure,
    InvalidArguments,
    UnavailableTool,
    Missing,
}

impl Receipt {
    fn tool_call(self) -> Value {
        match self {
            Self::InvalidArguments => tool(STATION_TOOL, json!(["archive"])),
            Self::UnavailableTool => tool("unavailable_station", station_args()),
            _ => tool(STATION_TOOL, station_args()),
        }
    }

    async fn respond_to_dispatch(self, fixture: &mut Fixture) {
        let response = match self {
            Self::Success => json!({
                "content": [],
                "structuredContent": {"reading":17},
                "_meta": {"fixture-receipt-id":"archive-17"},
            }),
            Self::Failure => {
                json!({"content":[],"structuredContent":{"error":"Archive unavailable"},"isError":true})
            }
            Self::Missing => Value::Null, // HTTP failure after the server receives tools/call.
            Self::InvalidArguments | Self::UnavailableTool => return,
        };
        let call = fixture.calls.recv().await.unwrap();
        assert_eq!(call.body["name"], STATION_TOOL);
        assert_eq!(call.body["arguments"], station_args());
        call.answer(response);
    }

    fn check_projection(self, request: &Request) {
        match self {
            Self::Success => {
                assert_eq!(request.tool_reply("reading"), json!({"reading":17}));
                assert!(!request.body["messages"].to_string().contains("archive-17"));
            }
            Self::Failure => assert_eq!(
                request.tool_reply("Archive unavailable"),
                json!({"error":"Archive unavailable"})
            ),
            Self::InvalidArguments => {
                let last = request.body["messages"].as_array().unwrap().last().unwrap();
                assert_eq!(last["role"], "tool");
                assert!(last["content"].to_string().contains("arguments"), "{last}");
            }
            _ => {}
        }
    }

    fn check_summary(self, outcome: &Value) {
        let summary = outcome["summary"].as_str().unwrap();
        match self {
            Self::Success => assert_eq!(summary, CLAIMED_SUCCESS),
            Self::Failure => assert!(summary.contains("MCP tool reported a failure"), "{summary}"),
            Self::InvalidArguments | Self::UnavailableTool => {
                assert!(summary.contains("rejected before it ran"), "{summary}");
            }
            Self::Missing => {}
        }
    }

    fn expected_mcp_calls(self) -> usize {
        match self {
            Self::Success | Self::Failure | Self::Missing => 1,
            Self::InvalidArguments | Self::UnavailableTool => 0,
        }
    }
}

#[test]
fn subagent_reports_distinguish_mcp_receipts_and_survive_restart_without_replay() {
    let loopback = runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    for (receipt, report) in CASES {
        let mut fixture = loopback.block_on(Fixture::start());
        let saved = standalone(async {
            let agent = fixture.agent().await;
            let mut completed = agent.subagent_reports();
            let mut replies = ask(&agent, HANDOFF, CancellationToken::new()).await;
            fixture
                .models
                .recv()
                .await
                .unwrap()
                .answer(json!({"tool_calls":[handoff()]}));
            assert!(segment(&mut replies).await.contains("subagent-1"));
            assert!(replies.recv().await.is_none());

            let background = fixture.models.recv().await.unwrap();
            background.offer(STATION_TOOL);
            background.answer(json!({"tool_calls":[receipt.tool_call()]}));
            receipt.respond_to_dispatch(&mut fixture).await;
            if receipt != Receipt::UnavailableTool {
                let mut next = fixture.models.recv().await.unwrap();
                receipt.check_projection(&next);
                if receipt == Receipt::Missing {
                    next.answer(json!({"tool_calls":[tool(STATION_TOOL, json!({"station":"archive-again"}))]}));
                    next = fixture.models.recv().await.unwrap();
                    assert!(
                        next.body["messages"]
                            .to_string()
                            .contains("unknown earlier outcome")
                    );
                }
                next.answer(json!({"content":report.subagent()}));
            }
            let completion = completed.recv().await.unwrap();
            let queried = subagent_report(&mut fixture, &agent).await;
            assert_eq!(queried, json!(completion.report));
            assert_eq!(
                queried["outcome"]["kind"],
                match (receipt, report) {
                    (Receipt::Success, _) => "success",
                    (Receipt::Missing, _) => "uncertain_external_outcome",
                    (_, ModelReport::InsufficientInformation) => "insufficient_information",
                    _ => "failed",
                },
                "{receipt:?}, {report:?}: {queried}"
            );
            receipt.check_summary(&queried["outcome"]);
            let unknown = if receipt == Receipt::Missing {
                json!([{"tool":STATION_TOOL,"arguments":station_args()}])
            } else {
                json!([])
            };
            assert_eq!(queried["unknown_operations"], unknown, "{receipt:?}");
            assert_eq!(
                fixture.mcp_call_count(),
                receipt.expected_mcp_calls(),
                "before restart for {receipt:?}"
            );
            queried
        });
        standalone(async {
            let agent = fixture.agent().await;
            assert_eq!(
                subagent_report(&mut fixture, &agent).await,
                saved,
                "{receipt:?}"
            );
            agent.wait_for_subagents().await.unwrap();
            assert!(agent.subagent_reports().try_recv().is_err(), "{receipt:?}");
            assert_eq!(
                fixture.mcp_call_count(),
                receipt.expected_mcp_calls(),
                "after restart for {receipt:?}"
            );
        });
    }
}

#[test]
fn scheduled_executions_distinguish_mcp_receipts_and_survive_restart_without_replay() {
    let loopback = runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    for (receipt, report) in CASES {
        let mut fixture = loopback.block_on(Fixture::start());
        let saved = standalone(async {
            let clock = Arc::new(Clock(watch::channel(at(0)).0));
            let agent = fixture.start_agent(Some(clock.clone())).await;
            let mut completed = agent.subscribe_scheduled_executions();
            let task = query(
                &mut fixture,
                &agent,
                "Save a station reading in five seconds.",
                tool("manage_scheduled_tasks", json!({"action":"create","instruction":"Read the archive station","rule":{"kind":"delay","seconds":5}})),
                "Read the archive station",
            ).await;
            assert_eq!(task["id"], 1);
            clock.0.send_replace(at(5));

            let background = fixture.models.recv().await.unwrap();
            background.offer(STATION_TOOL);
            background.answer(json!({"tool_calls":[receipt.tool_call()]}));
            receipt.respond_to_dispatch(&mut fixture).await;
            if !matches!(receipt, Receipt::Missing | Receipt::UnavailableTool) {
                let next = fixture.models.recv().await.unwrap();
                receipt.check_projection(&next);
                next.answer(json!({"content":report.scheduled()}));
            }
            let completion = completed.recv().await.unwrap();
            assert_eq!(completion.scheduled_at, at(5));
            let queried = scheduled_results(&mut fixture, &agent).await;
            assert_eq!(queried, json!([completion]));
            assert_eq!(
                queried[0]["outcome"]["status"],
                match receipt {
                    Receipt::Success => "succeeded",
                    Receipt::Missing => "unknown",
                    _ => "failed",
                },
                "{receipt:?}: {queried}"
            );
            receipt.check_summary(&queried[0]["outcome"]);
            assert_eq!(
                fixture.mcp_call_count(),
                receipt.expected_mcp_calls(),
                "before restart for {receipt:?}"
            );
            queried
        });
        standalone(async {
            let clock = Arc::new(Clock(watch::channel(at(10)).0));
            let agent = fixture.start_agent(Some(clock)).await;
            assert_eq!(
                scheduled_results(&mut fixture, &agent).await,
                saved,
                "{receipt:?}"
            );
            assert!(
                agent.subscribe_scheduled_executions().try_recv().is_err(),
                "{receipt:?}"
            );
            assert_eq!(
                fixture.mcp_call_count(),
                receipt.expected_mcp_calls(),
                "after restart for {receipt:?}"
            );
        });
    }
}

fn station_args() -> Value {
    json!({"station":"archive"})
}

async fn subagent_report(fixture: &mut Fixture, agent: &Agent) -> Value {
    query(
        fixture,
        agent,
        LOOKUP,
        tool("task_status", json!({"subagent_id":"subagent-1"})),
        "subagent-1-result",
    )
    .await["report"]
        .clone()
}

async fn scheduled_results(fixture: &mut Fixture, agent: &Agent) -> Value {
    query(
        fixture,
        agent,
        "Look up scheduled task one's results.",
        tool("manage_scheduled_tasks", json!({"action":"results","id":1})),
        "outcome",
    )
    .await
}

async fn query(
    fixture: &mut Fixture,
    agent: &Agent,
    input: &str,
    call: Value,
    expected: &str,
) -> Value {
    let mut replies = ask(agent, input, CancellationToken::new()).await;
    fixture
        .models
        .recv()
        .await
        .unwrap()
        .answer(json!({"tool_calls":[call]}));
    let lookup = fixture.models.recv().await.unwrap();
    let result = lookup.tool_reply(expected);
    lookup.answer(json!({"content":"The saved record is available."}));
    assert_eq!(
        segment(&mut replies).await,
        "The saved record is available."
    );
    assert!(replies.recv().await.is_none());
    result
}

fn standalone<T>(test: impl Future<Output = T>) -> T {
    runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { timeout(TIMEOUT, test).await.unwrap() })
}

fn at(seconds: i64) -> DateTime<Utc> {
    "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::seconds(seconds)
}

struct Clock(watch::Sender<DateTime<Utc>>);

impl ScheduleClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.borrow()
    }

    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0
                .subscribe()
                .wait_for(|now| *now >= deadline)
                .await
                .unwrap();
        })
    }
}
