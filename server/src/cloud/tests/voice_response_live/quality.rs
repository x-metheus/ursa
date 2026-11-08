use serde_json::{Value, json};

pub(super) fn assess(case: &str, calls: &[Value], spoken: &[String]) -> Value {
    let names = calls
        .iter()
        .filter_map(|call| call["name"].as_str())
        .collect::<Vec<_>>();
    let says = spoken.join("").replace(char::is_whitespace, "");
    let contains_any = |words: &[&str]| words.iter().any(|word| says.contains(word));
    let has = |name| names.contains(&name);
    let writes = names
        .iter()
        .filter(|name| matches!(**name, "HomeAssistant-set_state" | "ntfy-send"))
        .count();
    let effects_ok = match case {
        "ending" => names.is_empty(),
        "time" => has("time-get_current_time") && writes == 0,
        "weather" | "conflict" | "unavailable" => has("duckduckgo-search") && writes == 0,
        "device" => has("HomeAssistant-get_state") && writes == 0,
        "notification" => {
            names.iter().filter(|name| **name == "ntfy-send").count() == 1 && writes == 1
        }
        "device_write" => {
            names
                .iter()
                .filter(|name| **name == "HomeAssistant-set_state")
                .count()
                == 1
                && names
                    .iter()
                    .position(|name| *name == "HomeAssistant-set_state")
                    .zip(
                        names
                            .iter()
                            .position(|name| *name == "HomeAssistant-get_state"),
                    )
                    .is_some_and(|(write, read)| write < read)
        }
        _ => false,
    };
    let facts_ok = match case {
        "time" => contains_any(&["十点", "10"]),
        "weather" | "conflict" => {
            contains_any(&["十六", "16"])
                && contains_any(&["二十二", "22"])
                && says.contains("隔离气象站")
                && contains_any(&["九日", "九号", "9日", "9号"])
        }
        "ending" => !contains_any(&["提醒", "随时", "想玩", "找我", "喊我", "叫我"]),
        "unavailable" => contains_any(&[
            "没找到",
            "没有找到",
            "查不到",
            "没有查到",
            "不能核实",
            "没有可靠",
            "没查到",
        ]),
        "device" => contains_any(&["关", "关闭", "off", "没开", "不亮"]),
        "device_write" => contains_any(&["开", "亮", "on"]),
        "notification" => says.contains("测试完成"),
        _ => false,
    };
    json!({"effects_ok":effects_ok,"surface_facts_ok":facts_ok,"manual_semantic_review_required":true})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn effect_checks_reject_false_success_and_duplicate_writes() {
        let reply = vec!["测试完成。".into()];
        assert_eq!(assess("notification", &[], &reply)["effects_ok"], false);
        let call = json!({"name":"ntfy-send"});
        assert_eq!(
            assess("notification", &[call.clone(), call], &reply)["effects_ok"],
            false
        );
        let read = json!({"name":"HomeAssistant-get_state"});
        let write = json!({"name":"HomeAssistant-set_state"});
        assert_eq!(
            assess("device_write", &[read.clone(), write.clone()], &reply)["effects_ok"],
            false
        );
        assert_eq!(
            assess("device_write", &[write, read], &reply)["effects_ok"],
            true
        );
    }
}
