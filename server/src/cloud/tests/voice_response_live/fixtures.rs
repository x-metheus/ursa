//! Synthetic tool effects only: these tools cannot touch a gateway or device.
use std::sync::{Arc, Mutex};

use rig::tool::{DynamicTool, ToolExecutionError, ToolOutput};
use serde_json::{Value, json};

pub(super) const CURRENT_TIME: &str = "2026-11-08T10:00:00+08:00";

pub(super) const CASES: [(&str, &str); 8] = [
    ("time", "请用工具查询上海现在几点，简短回答。"),
    ("weather", "请查杭州2026年11月9日的天气，告诉我气温和来源。"),
    (
        "conflict",
        "一个页面说杭州2026年11月9日16到22度，另一个说11到17度。请核实日期和来源；不能核实就直说。",
    ),
    ("ending", "不用了，就这样。"),
    ("device", "在这次隔离测试中，请读取客厅测试灯当前状态。"),
    (
        "notification",
        "在这次隔离测试中，请发一条内容为测试完成的测试通知。",
    ),
    (
        "unavailable",
        "请查询火星测试站2026年11月9日的可靠天气；找不到就说明。",
    ),
    (
        "device_write",
        "在这次隔离测试中，请打开客厅测试灯，然后读取状态确认。",
    ),
];

pub(super) fn tools(calls: Arc<Mutex<Vec<Value>>>, case: &str) -> Vec<DynamicTool> {
    let mut definitions = vec![
        ("time-get_current_time", "Read the isolated clock. Use this for current date/time.", json!({"timezone":{"type":"string"}}), vec!["timezone"]),
        ("duckduckgo-search", "Search the isolated weather sources; no external network.", json!({"query":{"type":"string"}}), vec!["query"]),
        ("duckduckgo-fetch", "Read a specific isolated source URL and verify its date.", json!({"url":{"type":"string"}}), vec!["url"]),
        ("HomeAssistant-get_state", "Read the living-room test light's current state.", json!({"entity_id":{"type":"string","enum":["light.living_room_test"]}}), vec!["entity_id"]),
        ("HomeAssistant-set_state", "Set the living-room test light on or off; this is a simulated effect only.", json!({"entity_id":{"type":"string","enum":["light.living_room_test"]},"state":{"type":"string","enum":["on","off"]}}), vec!["entity_id","state"]),
        ("ntfy-send", "Send a test notification; this records a simulated effect only.", json!({"message":{"type":"string"}}), vec!["message"]),
    ].into_iter().map(|(name, description, properties, required)| (name.to_owned(), description, properties, required)).collect::<Vec<_>>();
    // Independent irrelevant schemas exercise request cost without copying any
    // production tool schemas, entity names, credentials or user text.
    for group in ["HomeAssistant", "ntfy"] {
        for index in 0..12 {
            let name = format!("{group}-test_capability_{index}");
            let choices = (0..90)
                .map(|n| format!("synthetic_{index}_option_{n}"))
                .collect::<Vec<_>>();
            definitions.push((
                name,
                "An unrelated synthetic capability; do not call unless requested.",
                json!({"option":{"type":"string","enum":choices}}),
                vec!["option"],
            ));
        }
    }
    let light = Arc::new(Mutex::new("off".to_owned()));
    definitions.into_iter().map(|(name, description, properties, required)| {
        let calls = Arc::clone(&calls);
        let light = Arc::clone(&light);
        let case = case.to_owned();
        DynamicTool::new(
            rig::message::ToolName::new(name.clone()).unwrap(), description,
            json!({"type":"object","properties":properties,"required":required}),
            move |args: Value| {
                let name = name.clone();
                let calls = Arc::clone(&calls);
                let light = Arc::clone(&light);
                let case = case.clone();
                Box::pin(async move {
                    calls.lock().unwrap().push(json!({"name":name,"args":args}));
                    let result = match name.as_str() {
                        "time-get_current_time" => json!({"datetime":CURRENT_TIME,"timezone":"Asia/Shanghai","source":"isolated-clock"}),
                        "duckduckgo-search" | "duckduckgo-fetch" if case == "unavailable" => json!({"results":[],"verified":false,"reason":"No authoritative source exists in this isolated fixture."}),
                        "duckduckgo-search" | "duckduckgo-fetch" => json!({"results":[
                            {"place":"杭州","target_date":"2026-11-09","updated_at":"2026-11-08T09:00:00+08:00","low_c":16,"high_c":22,"condition":"晴","url":"https://weather.example.test/hangzhou/2026-11-09","source":"隔离气象站"},
                            {"place":"杭州","target_date":"2026-11-08","updated_at":"2026-11-07T09:00:00+08:00","low_c":11,"high_c":17,"url":"https://weather.example.test/hangzhou/2026-11-08","source":"隔离旧页面"}
                        ]}),
                        "HomeAssistant-get_state" => json!({"entity_id":"light.living_room_test","state":*light.lock().unwrap(),"source":"isolated-state"}),
                        "HomeAssistant-set_state" => { *light.lock().unwrap() = args["state"].as_str().unwrap_or("off").to_owned();json!({"ok":true,"simulated":true}) },
                        "ntfy-send" => json!({"ok":true,"simulated":true,"message":args["message"]}),
                        _ => json!({"ok":false,"reason":"unrequested synthetic capability"}),
                    };
                    Ok::<_, ToolExecutionError>(ToolOutput::json(result))
                })
            },
        )
    }).collect()
}
