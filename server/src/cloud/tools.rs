//! Server-owned tool registrations the model may call in a 会话.
//!
//! Each registration is a thin seam over an owner that already has one write
//! path: `memory` and `write_text` forward to the 记忆 and 人格/档案 owners.

use std::time::Duration;

use rig::tool::{Tool, ToolContext};
use serde_json::Value;

use server::{
    AskUserTools, CompletionEvent, JobTools, MemoryTools, TaskTools, TextTarget, TextWriter,
    WriteOutcome,
};

/// The tool name of the job dispatch and read tool.
pub(super) const JOBS_TOOL: &str = "jobs";

/// The tool name a 独立任务 execution asks the user with.
pub(super) const ASK_USER_TOOL: &str = "ask_user";

pub(super) struct WriteText;

#[derive(Debug)]
pub(super) struct WriteTextError(String);

impl std::fmt::Display for WriteTextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WriteTextError {}

pub(super) struct ChannelPolicy {
    pub(super) background: bool,
}

pub(super) struct CompletionNotifications(
    pub(super) tokio::sync::mpsc::UnboundedSender<Result<CompletionEvent, String>>,
);
/// Transient retry budget for read-only tool calls in this run.
pub(super) struct RetryLimit(pub(super) usize);
pub(super) struct Memory;

impl Tool for Memory {
    const NAME: &'static str = "memory";
    type Args = Value;
    type Output = Value;
    type Error = std::io::Error;

    fn description(&self) -> String {
        "回忆有来源和时间的原文，或按用户本次明确要求立即永久忘记。先 recall 得到真实 source_ids；档案非空时 forget 必须带 expected_profile 原样快照和移除相关事实后的 profile。offset/max_chars 支持分页回看长原文。".into()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({"type":"object","properties":{
            "action":{"type":"string","enum":["recall","forget"]},
            "query":{"type":"string"},
            "source_ids":{"type":"array","items":{"type":"string"},"maxItems":10000},
            "limit":{"type":"integer","minimum":1,"maximum":5},
            "page_offset":{"type":"integer","minimum":0},
            "include_all_ids":{"type":"boolean"},
            "offset":{"type":"integer","minimum":0},
            "max_chars":{"type":"integer","minimum":1,"maximum":4000},
            "expected_profile":{"type":"string"},"profile":{"type":"string"}
        },"required":["action"],"additionalProperties":false})
    }

    async fn call(&self, context: &mut ToolContext, args: Value) -> Result<Value, Self::Error> {
        let action = args.get("action").and_then(Value::as_str);
        if !matches!(action, Some("recall" | "forget")) {
            return Err(std::io::Error::other(
                "memory action must be recall or forget",
            ));
        }
        if action == Some("forget")
            && context
                .scope::<ChannelPolicy>()
                .is_some_and(|policy| policy.background)
        {
            return Err(std::io::Error::other(
                "background tasks cannot authorize forgetting",
            ));
        }
        let memory = context
            .scope::<MemoryTools>()
            .ok_or_else(|| std::io::Error::other("memory unavailable for this run"))?;
        let max_retries = context
            .scope::<RetryLimit>()
            .map_or(server::retry::MAX_RETRIES, |limit| limit.0);
        if action != Some("recall") {
            let result = memory.call(args).await;
            if let Ok(value) = &result
                && let Some(epoch) = value["memory_epoch"].as_u64()
                && let Some(run) = context.scope::<server::DirectRun>()
            {
                run.finish_forget(epoch);
            }
            return result.map_err(std::io::Error::other);
        }
        let mut retries = 0;
        loop {
            match memory.call(args.clone()).await {
                Err(error) if server::retry::is_transient(&error) && retries < max_retries => {
                    retries += 1;
                    tracing::warn!(attempt = retries, %error, "retrying memory recall");
                    if let Some(events) = context.scope::<CompletionNotifications>() {
                        let _ = events.0.send(Ok(CompletionEvent::Retrying));
                    }
                    tokio::time::sleep(Duration::from_millis(100 * retries as u64)).await;
                }
                result => return result.map_err(std::io::Error::other),
            }
        }
    }
}

impl Tool for WriteText {
    const NAME: &'static str = "write_text";
    type Args = Value;
    type Output = Value;
    type Error = WriteTextError;

    fn description(&self) -> String {
        "整份替换人格或档案。超过字数上限则不写入，并返回当前正文。".to_string()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "target": { "type": "string", "enum": ["人格", "档案"] },
                "text": { "type": "string" }
            },
            "required": ["target", "text"]
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let Some(writer) = context.scope::<TextWriter>() else {
            return Err(WriteTextError("这次调用不能写人格或档案".into()));
        };
        let Some(target) = args
            .get("target")
            .and_then(Value::as_str)
            .and_then(TextTarget::parse)
        else {
            return Err(WriteTextError("目标只能是人格或档案".into()));
        };
        if target == TextTarget::Persona
            && context
                .scope::<ChannelPolicy>()
                .is_some_and(|policy| policy.background)
        {
            return Err(WriteTextError("后台任务不能授权修改人格".into()));
        }
        let Some(text) = args.get("text").and_then(Value::as_str) else {
            return Err(WriteTextError("缺少正文".into()));
        };
        Ok(match writer.write(target, text) {
            WriteOutcome::Staged => serde_json::json!({ "ok": true }),
            WriteOutcome::OverLimit { current } => {
                serde_json::json!({ "ok": false, "current": current })
            }
            WriteOutcome::Stale => {
                serde_json::json!({"ok":false,"error":"memory changed after this turn began; reload current context before writing"})
            }
        })
    }
}

pub(super) struct ScheduledTasks;

impl Tool for ScheduledTasks {
    const NAME: &'static str = "scheduled_tasks";
    type Args = Value;
    type Output = Value;
    type Error = std::io::Error;

    fn description(&self) -> String {
        "Create, list, get, update, or cancel this server's scheduled tasks and query their latest saved results. Changes are staged until voice playback or successful background completion. A due trigger that waits for the busy background execution resource reads waiting: true and has not run yet. Times use the server's local timezone.".into()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["create", "list", "get", "update", "cancel"]},
                "id": {"type": "string", "minLength": 1},
                "schedule": {"type": "string", "minLength": 1, "description": "in 10m, every 30m, or five-field local-time cron"},
                "prompt": {"type": "string", "minLength": 1, "description": "Instruction to execute in the background using available tools"}
            },
            "required": ["action"],
            "additionalProperties": false,
            "oneOf": [
                {"properties": {"action": {"const": "create"}}, "required": ["schedule", "prompt"]},
                {"properties": {"action": {"const": "list"}}},
                {"properties": {"action": {"enum": ["get", "cancel"]}}, "required": ["id"]},
                {"properties": {"action": {"const": "update"}}, "required": ["id"], "anyOf": [{"required": ["schedule"]}, {"required": ["prompt"]}]}
            ]
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let tasks = context
            .scope::<TaskTools>()
            .ok_or_else(|| std::io::Error::other("scheduled tasks are unavailable in this run"))?;
        let max_retries = context
            .scope::<RetryLimit>()
            .map_or(server::retry::MAX_RETRIES, |limit| limit.0);
        if !matches!(
            args.get("action").and_then(Value::as_str),
            Some("list" | "get")
        ) {
            return tasks.call(args).map_err(std::io::Error::other);
        }
        let mut retries = 0;
        loop {
            match tasks.call(args.clone()) {
                Err(error) if server::retry::is_transient(&error) && retries < max_retries => {
                    retries += 1;
                    tracing::warn!(attempt = retries, %error, "retrying scheduled task read");
                    if let Some(events) = context.scope::<CompletionNotifications>() {
                        let _ = events.0.send(Ok(CompletionEvent::Retrying));
                    }
                    tokio::time::sleep(Duration::from_millis(100 * retries as u64)).await;
                }
                result => return result.map_err(std::io::Error::other),
            }
        }
    }
}

pub(super) struct Jobs;

impl Tool for Jobs {
    const NAME: &'static str = JOBS_TOOL;
    type Args = server::JobAction;
    type Output = Value;
    type Error = rig::tool::ToolExecutionError;

    fn description(&self) -> String {
        "派发、查看、列出、取消或更改独立任务（Job）。由 agent 自行判断直接调用工具或派发 Job，外部工具、MCP 和查询不强制派发。选择 Job 时成功 start 后才能说任务已经接纳，然后继续和用户聊别的；直接调用的真实状态与结果用 direct_calls 查询，不能把它当作 Job。目标里写清要查什么；缺少只有用户才能提供的城市、日期、收件人或授权时先问，不要猜着派发。用 get 或 list 看真实等待、执行、结果或错误；没有本轮实际查询或控制返回，不得声称已查列表、没有运行任务或已取消，信息不足可以直接澄清而不编造状态。因缺信息停下的任务显示 needs_input 和 needed 原因，用户补充后用 replace 提交保留原目标并加上新信息的完整目标，新旧任务因此关联。用户明确取消时用 cancel 停止那个任务的本地执行，已经发生的外部效果不能撤回；指代不清先问，不要猜着取消。依据对话和真实状态理解自然表达，无需用户说编号或口令；仅停说或换话题不取消，按键或开口打断也不取消。“停一下”无法区分停说与停止工作时先澄清，多任务对象不明也先问。“刚才那个”有多个合理对象时必须先澄清，不按编号、列表顺序或猜测挑选；猜测不是授权，不能边猜边取消。继续查不重新 start 或 replace；跨轮已有任务保持执行，需要确认先 get/list，不因改写目标重复派发。明确控制在当前对话立即调用，不另派任务、不等待播放确认；取得返回后才确认成功，失败或持久性不确定须照实说明，不盲目重派。用户改需求时也用 replace 提交新目标，接纳成功后才让旧执行失效，接纳失败则旧任务保持原样。取消或更改返回真实终态：旧任务已经完成就照实说完成，没有仍可停止的执行，不能再许诺停止它或撤销已有外部效果。正在执行的独立任务只在确实拿到有用事实时用 progress 上报，准备语和工具事件不算。任务目标不是用户听写。".into()
    }

    fn parameters(&self) -> Value {
        server::JobAction::schema()
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let jobs = context.scope::<JobTools>().ok_or_else(|| {
            rig::tool::ToolExecutionError::other("jobs are unavailable in this run")
        })?;
        jobs.execute(args)
            .await
            .map_err(rig::tool::ToolExecutionError::other)
    }
}

pub(super) struct AskUser;

impl Tool for AskUser {
    const NAME: &'static str = ASK_USER_TOOL;
    type Args = Value;
    type Output = Value;
    type Error = rig::tool::ToolExecutionError;

    fn description(&self) -> String {
        "只有正在执行的独立任务用这个工具向用户要只有用户才能提供的信息（出发城市、日期、收件人、授权等）。question 是这样事要对用户说的话，needed 是缺的是什么，供用户事后查询。调用成功后本次执行就结束，不会留着等你回答；用户补充后会有新的任务接着做。普通应答里直接问用户，不用这个工具。".into()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "question": {"type": "string", "minLength": 1, "description": "要自然说给用户听的问句"},
                "needed": {"type": "string", "minLength": 1, "description": "缺少的、只有用户能提供的信息"}
            },
            "required": ["question", "needed"],
            "additionalProperties": false
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let ask = context.scope::<AskUserTools>().ok_or_else(|| {
            rig::tool::ToolExecutionError::other("only a running 独立任务 can ask the user")
        })?;
        ask.call(args).map_err(rig::tool::ToolExecutionError::other)
    }
}
