use std::{
    io,
    sync::{Arc, Mutex, Weak},
};

use rig::tool::{Tool, ToolContext};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::{Rule, ScheduleClock, Store, TaskType, access};

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Request {
    Create {
        instruction: String,
        rule: Rule,
        #[serde(default)]
        task_type: TaskType,
    },
    List,
    Edit {
        id: i64,
        instruction: Option<String>,
        rule: Option<Rule>,
    },
    Cancel {
        id: i64,
    },
    Results {
        id: i64,
    },
}

#[derive(Clone)]
pub(crate) struct Management {
    store: Weak<Mutex<Option<Store>>>,
    clock: Arc<dyn ScheduleClock>,
    changed: Arc<Notify>,
}

impl Management {
    pub(super) fn new(
        store: Weak<Mutex<Option<Store>>>,
        clock: Arc<dyn ScheduleClock>,
        changed: Arc<Notify>,
    ) -> Self {
        Self {
            store,
            clock,
            changed,
        }
    }
}

impl Tool for Management {
    const NAME: &'static str = "manage_scheduled_tasks";
    type Error = io::Error;
    type Args = Value;
    type Output = Value;

    fn description(&self) -> String {
        "Manage Scheduled Tasks requested in the current user message. Create with a self-contained \
        instruction and timing rule. Confirm changes only after a successful tool result. \
        Tasks run in the background and record results quietly. Spoken reminders are unavailable. \
        List to find task IDs and next times. Edit with an ID and new instruction or rule. \
        An instruction change keeps the next time. A timing change starts a new schedule. \
        Cancel with an ID to stop future occurrences. A claimed execution can still finish. \
        Use results with an ID to look up recent completed executions."
            .into()
    }

    fn parameters(&self) -> Value {
        let mut rule = schemars::schema_for!(Rule).to_value();
        rule.as_object_mut()
            .expect("rule schema object")
            .remove("$schema");
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "action": {"type": "string", "enum": ["create", "list", "edit", "cancel", "results"]},
                "id": {"type": "integer", "minimum": 1, "description": "Task ID for edit, cancel or results."},
                "instruction": {"type": "string", "description": "Self-contained work to do when due."},
                "rule": rule,
                "task_type": {"type": "string", "enum": ["record_only"], "description": "Optional on creation. Defaults to record_only."}
            },
            "required": ["action"]
        })
    }

    async fn call(&self, _: &mut ToolContext, args: Value) -> io::Result<Value> {
        let request: Request = serde_json::from_value(args)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let writes = matches!(
            request,
            Request::Create { .. } | Request::Edit { .. } | Request::Cancel { .. }
        );
        let store = self
            .store
            .upgrade()
            .ok_or_else(|| io::Error::other("Scheduler is unavailable"))?;
        let clock = self.clock.clone();
        let changed = self.changed.clone();
        // In Rig an interrupted turn can drop the call future while its blocking
        // commit is in progress. Deliver the wakeup from the commit's owner.
        access(&store, move |store| {
            let result = store.manage(request, clock.now());
            if writes && result.is_ok() {
                changed.notify_one();
            }
            result
        })
        .await
        .map_err(|error| match error.kind() {
            io::ErrorKind::InvalidInput | io::ErrorKind::NotFound => error,
            _ => {
                tracing::warn!(%error, "Scheduled Task management failed");
                io::Error::other("Scheduled Task storage is unavailable")
            }
        })
    }
}
