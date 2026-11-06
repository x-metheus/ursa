//! The model-visible 独立任务 actions and their schema share one definition.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobAction {
    Start {
        /// 用户已说清的外部工作目标。
        #[schemars(length(min = 1))]
        goal: String,
    },
    Get {
        #[schemars(length(min = 1))]
        id: String,
    },
    List {},
    Cancel {
        #[schemars(length(min = 1))]
        id: String,
    },
    Replace {
        #[schemars(length(min = 1))]
        id: String,
        /// 保留原目标并加上用户更改后的完整目标。
        #[schemars(length(min = 1))]
        goal: String,
    },
    Progress {
        /// 正在执行的任务已经取得的真实事实；准备语和工具事件不算。
        #[schemars(length(min = 1))]
        facts: String,
    },
}
impl JobAction {
    pub fn decode(value: Value) -> Result<Self, String> {
        serde_json::from_value(value).map_err(|error| format!("invalid job arguments: {error}"))
    }

    pub fn schema() -> Value {
        action_schema::<Self>()
    }

    pub fn is_progress(&self) -> bool {
        matches!(self, Self::Progress { .. })
    }
}

/// Keep Rig's flat tool-property map and the tagged variants in agreement for
/// server-owned action tools, without repeating their names or argument shapes.
pub(crate) fn action_schema<T: schemars::JsonSchema>() -> Value {
    let mut schema = serde_json::to_value(schemars::schema_for!(T)).expect("action schema is JSON");
    // Keep the flat tool-property map expected by the model adapter,
    // deriving it from the same variants rather than repeating action names.
    let mut properties = serde_json::Map::new();
    let mut actions = Vec::new();
    for variant in schema["oneOf"].as_array().expect("tagged action variants") {
        for (name, definition) in variant["properties"].as_object().expect("action fields") {
            if name == "action" {
                actions.push(definition["const"].clone());
            } else {
                properties
                    .entry(name.clone())
                    .or_insert_with(|| definition.clone());
            }
        }
    }
    properties.insert(
        "action".into(),
        serde_json::json!({"type":"string","enum":actions}),
    );
    schema["type"] = Value::String("object".into());
    schema["properties"] = Value::Object(properties);
    schema["required"] = serde_json::json!(["action"]);
    schema["additionalProperties"] = Value::Bool(false);
    schema
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn list_is_an_object_action_in_both_decoder_and_model_schema() {
        assert!(matches!(
            JobAction::decode(json!({"action":"list"})).unwrap(),
            JobAction::List {}
        ));
        let schema = JobAction::schema();
        assert_eq!(schema["type"], "object");
        assert!(
            schema["properties"]["action"]["enum"]
                .as_array()
                .unwrap()
                .contains(&json!("list"))
        );
        let list = schema["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .find(|variant| variant["properties"]["action"]["const"] == "list")
            .expect("the model can select list");
        assert_eq!(list["type"], "object");
        assert_eq!(list["additionalProperties"], false);
        assert_eq!(list["required"], json!(["action"]));
    }

    #[test]
    fn job_arguments_reject_unknown_actions_fields_and_missing_inputs() {
        for invalid in [
            json!({"action":"start","goal":"查航班","id":"job-9"}),
            json!({"action":"list","goal":"查航班"}),
            json!({"action":"get"}),
            json!({"action":"replace","id":"job-1"}),
            json!({"action":"progress","facts":42}),
            json!({"action":"purchase","goal":"查航班"}),
        ] {
            assert!(JobAction::decode(invalid.clone()).is_err(), "{invalid}");
        }
        assert!(
            matches!(JobAction::decode(json!({"action":"progress","facts":"晚点"})).unwrap(),
            JobAction::Progress { facts } if facts == "晚点")
        );
        assert!(
            matches!(JobAction::decode(json!({"action":"replace","id":"job-1","goal":"查周五的航班"})).unwrap(),
            JobAction::Replace { id, goal } if id == "job-1" && goal == "查周五的航班")
        );
    }
}
