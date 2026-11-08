//! Selective MCP tool advertisement.
//!
//! Compact MCP groups stay in every request. Larger groups are registered as
//! Rig retrievable tools: the model loads a group through `discover_tools`, the
//! run-scoped selection becomes a retrieval filter, and Rig's own
//! `snapshot_with_dynamic` pins the resulting `ToolCatalog` for the turn. The
//! registry still owns execution, liveness and generation leases; this module
//! only chooses which of its existing registrations a request advertises.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use rig::core::tool::{ManagedToolSink, ManagedToolToken};
use rig::effect::{
    EffectKind, FamilyDescriptor, HandlerDescriptor, HandlerKey, Outcome, RetrieveQuery, family,
};
use rig::serve::{Dispatch, Reply, Serve};
use rig::tool::server::ToolServerHandle;
use rig::tool::{DynamicTool, RegisteredTool, Tool, ToolContext, ToolExecutionError, ToolSet};
use rig::vector_store::request::{Filter, VectorSearchRequest};
use serde::Deserialize;
use serde_json::{Value, json};

use server::context::estimate_tokens;

use super::session::owned_tool;

/// The model-facing name of the per-run discovery tool.
pub(super) const DISCOVER_TOOLS: &str = "discover_tools";

/// Retrieval filter slot carrying the groups this run selected.
const GROUPS_FILTER: &str = "tool_groups";

/// One retrieval request per completion turn; the handler answers this index.
pub(super) const RETRIEVAL_SAMPLE: usize = 32;

/// A group whose definitions cost at most this many tokens is small enough to
/// advertise on every request. Measured on the deployed gateway: time 551,
/// search/fetch 1035, notifications 3059, Home Assistant 11009.
const COMPACT_GROUP_TOKENS: usize = 1_500;

/// One tool line inside a group summary.
const MAX_TOOL_DESCRIPTION_CHARS: usize = 72;

/// The whole group list a discovery listing or the developer preamble carries.
const MAX_GROUP_SUMMARY_CHARS: usize = 400;

/// The most tool records one discovery result names; the next request already
/// advertises every definition the group loaded.
const MAX_LISTED_TOOLS: usize = 12;

/// The MCP server segment of a gateway tool name (`time-get_current_time`).
fn group_of(name: &str) -> &str {
    name.split_once('-').map_or(name, |(group, _)| group)
}

fn bounded(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(limit).collect();
    out.push('…');
    out
}

/// One selectable MCP group and its currently registered tools.
pub(super) struct McpGroup {
    name: String,
    tools: Vec<String>,
}

/// The live MCP catalog: bounded descriptions for discovery listings plus the
/// registry handle that decides which registrations are currently live.
#[derive(Default)]
pub(super) struct McpCatalog {
    tools: OnceLock<ToolServerHandle>,
    descriptions: Mutex<BTreeMap<String, String>>,
}

impl McpCatalog {
    /// Point the catalog at the registry the MCP sink installs into.
    pub(super) fn attach(&self, tools: ToolServerHandle) {
        self.tools.set(tools).ok();
    }

    /// Keep concise, bounded descriptions for the discovery listing.
    fn record(&self, tools: &[DynamicTool]) {
        let mut descriptions = self.descriptions.lock().expect("tool catalog descriptions");
        for tool in tools {
            let definition = tool.definition();
            descriptions.insert(
                definition.name.to_string(),
                bounded(&definition.description, MAX_TOOL_DESCRIPTION_CHARS),
            );
        }
    }

    fn live_names(&self) -> Vec<(String, bool)> {
        let Some(tools) = self.tools.get() else {
            return Vec::new();
        };
        let toolset = tools.toolset();
        let exposed: HashSet<String> = toolset.always_exposed_names().map(str::to_owned).collect();
        toolset
            .names()
            .map(|name| (name.to_owned(), exposed.contains(name)))
            .collect()
    }

    /// Groups that a regular request does not advertise yet.
    fn selectable(&self) -> Vec<McpGroup> {
        let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (name, exposed) in self.live_names() {
            if exposed {
                continue;
            }
            groups
                .entry(group_of(&name).to_owned())
                .or_default()
                .push(name);
        }
        groups
            .into_iter()
            .map(|(name, tools)| McpGroup { name, tools })
            .collect()
    }

    /// Whether `group` is already visible without discovery.
    fn is_visible(&self, group: &str) -> bool {
        self.live_names()
            .into_iter()
            .any(|(name, exposed)| exposed && group_of(&name) == group)
    }

    /// The live tools of the selected groups, resolved against the registry so
    /// a refresh or disconnect between turns is reflected, not remembered.
    pub(super) fn resolve(&self, groups: &[String]) -> Vec<String> {
        let wanted: HashSet<&str> = groups.iter().map(String::as_str).collect();
        self.selectable()
            .into_iter()
            .filter(|group| wanted.contains(group.name.as_str()))
            .flat_map(|group| group.tools)
            .collect()
    }

    fn description(&self, name: &str) -> String {
        self.descriptions
            .lock()
            .expect("tool catalog descriptions")
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    fn group_line(&self, group: &McpGroup) -> String {
        let tools = group
            .tools
            .iter()
            .take(3)
            .map(|name| {
                let description = self.description(name);
                if description.is_empty() {
                    name.clone()
                } else {
                    format!("{name}（{description}）")
                }
            })
            .collect::<Vec<_>>()
            .join("、");
        bounded(
            &format!("{}: {} 个工具：{tools}", group.name, group.tools.len()),
            MAX_GROUP_SUMMARY_CHARS,
        )
    }

    /// The bounded catalog record a request preamble carries, or `None` when
    /// every connected group is already advertised.
    pub(super) fn preamble_line(&self) -> Option<String> {
        let groups = self.selectable();
        if groups.is_empty() {
            return None;
        }
        let mut parts = Vec::new();
        let mut chars = 0;
        for group in &groups {
            let part = format!("{}（{} 个工具）", group.name, group.tools.len());
            if chars + part.chars().count() > MAX_GROUP_SUMMARY_CHARS && !parts.is_empty() {
                parts.push("等".to_owned());
                break;
            }
            chars += part.chars().count() + 1;
            parts.push(part);
        }
        Some(format!(
            "按需加载的工具组：{}。需要这些能力时调用 {DISCOVER_TOOLS} 按组加载；加载从下一次模型请求起生效，只影响本轮对话，不要凭名字直接调用未加载的工具。",
            parts.join("、")
        ))
    }
}

/// Compact MCP groups advertised on every request; larger groups stay
/// retrievable until the model loads them.
fn compact_groups(tools: &[DynamicTool]) -> HashSet<String> {
    let mut costs: BTreeMap<String, usize> = BTreeMap::new();
    for tool in tools {
        let definition = tool.definition();
        let tokens = serde_json::to_string(&definition)
            .map(|json| estimate_tokens(&json))
            .unwrap_or(0);
        *costs
            .entry(group_of(definition.name.as_str()).to_owned())
            .or_default() += tokens;
    }
    costs
        .into_iter()
        .filter(|(_, tokens)| *tokens <= COMPACT_GROUP_TOKENS)
        .map(|(group, _)| group)
        .collect()
}

/// The MCP sink: installs registrations into the shared registry, exposing
/// compact groups and hiding larger ones behind the retrieval index.
///
/// `ToolServerHandle::add_managed_tools` always marks a registration exposed,
/// so hidden groups are installed through `add_tools` with their exposure
/// cleared. The returned tokens remain the sink's refresh bookkeeping; the
/// registry keeps owning keys, liveness and generation leases either way.
#[derive(Clone)]
pub(super) struct OwnedTools {
    pub(super) tools: ToolServerHandle,
    pub(super) catalog: Arc<McpCatalog>,
}

impl OwnedTools {
    pub(super) fn new(tools: ToolServerHandle, catalog: Arc<McpCatalog>) -> Self {
        Self { tools, catalog }
    }

    fn install(&self, tools: Vec<DynamicTool>) -> HashMap<String, ManagedToolToken> {
        self.catalog.record(&tools);
        let compact = compact_groups(&tools);
        let mut exposed = Vec::new();
        let mut hidden = Vec::new();
        for tool in tools {
            if compact.contains(group_of(tool.name().as_str())) {
                exposed.push(tool);
            } else {
                hidden.push(tool);
            }
        }
        let mut tokens = HashMap::new();
        if !exposed.is_empty() {
            tokens.extend(self.tools.add_managed_tools(exposed));
        }
        let mut retrievable = ToolSet::default();
        for tool in hidden {
            let registered = RegisteredTool::from_dynamic(tool);
            if !registered.is_live() {
                continue;
            }
            retrievable.add_dynamic_tool(owned_tool(registered));
        }
        if !retrievable.is_empty() {
            let mut hidden = ToolSet::default();
            hidden.add_retrievable_tools(retrievable);
            for name in hidden.names().map(str::to_owned).collect::<Vec<_>>() {
                tokens.insert(name, ManagedToolToken::new());
            }
            self.tools.add_tools(hidden);
        }
        tokens
    }
}

impl ManagedToolSink for OwnedTools {
    fn add_managed_tools(&self, tools: Vec<DynamicTool>) -> HashMap<String, ManagedToolToken> {
        self.install(tools)
    }

    fn reconcile_managed_tools(
        &self,
        expected: HashMap<String, ManagedToolToken>,
        tools: Vec<DynamicTool>,
    ) -> HashMap<String, ManagedToolToken> {
        let live: HashSet<&str> = tools.iter().map(|tool| tool.name().as_str()).collect();
        for name in expected.keys() {
            if !live.contains(name.as_str()) {
                self.tools.remove_tool(name);
            }
        }
        self.install(tools)
    }
}

/// The group names one run has loaded. Created per completion run, so a
/// selection cannot survive into another run or 会话.
#[derive(Clone, Default)]
pub(super) struct ToolSelection(Arc<Mutex<HashSet<String>>>);

impl ToolSelection {
    fn selected(&self) -> Vec<String> {
        let mut groups: Vec<String> = self
            .0
            .lock()
            .expect("tool selection")
            .iter()
            .cloned()
            .collect();
        groups.sort();
        groups
    }

    fn select(&self, group: &str) {
        self.0
            .lock()
            .expect("tool selection")
            .insert(group.to_owned());
    }

    /// The retrieval query this run would dispatch, extended with its selected
    /// groups. `None` leaves the canonical query untouched.
    pub(super) fn retrieval_patch(
        &self,
        request: &VectorSearchRequest<Filter<Value>>,
    ) -> Option<VectorSearchRequest<Filter<Value>>> {
        let groups = self.selected();
        if groups.is_empty() {
            return None;
        }
        let filter = Filter::Eq(
            GROUPS_FILTER.to_owned(),
            Value::Array(groups.into_iter().map(Value::String).collect()),
        );
        let mut patched = VectorSearchRequest::builder()
            .query(request.query().to_owned())
            .samples(request.samples())
            .filter(filter);
        if let Some(threshold) = request.threshold() {
            patched = patched.threshold(threshold);
        }
        Some(patched.build())
    }
}

/// Rig retrieval index that turns the run's selected groups into advertised
/// tool names. It reads the live catalog, so refresh and disconnect apply.
pub(super) struct ToolRetriever {
    catalog: Arc<McpCatalog>,
}

impl ToolRetriever {
    pub(super) fn new(catalog: Arc<McpCatalog>) -> Self {
        Self { catalog }
    }

    fn groups(&self, request: &VectorSearchRequest<Filter<Value>>) -> Vec<String> {
        match request.filter() {
            Some(Filter::Eq(key, Value::Array(values))) if key == GROUPS_FILTER => values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
            _ => Vec::new(),
        }
    }
}

impl Serve for ToolRetriever {
    type Family = family::Retrieve;

    fn descriptor(&self) -> HandlerDescriptor {
        HandlerDescriptor {
            key: HandlerKey::new("tool-selection/retrieve"),
            family: FamilyDescriptor::Retrieve {},
            layers: Vec::new(),
        }
    }

    async fn serve(&self, kind: EffectKind, _dispatch: Dispatch) -> Reply {
        let EffectKind::Retrieve {
            query: RetrieveQuery::TopNIds { req },
        } = kind
        else {
            return Reply::Outcome(Err(rig::ErrorReport::new(
                rig::ErrorKind::Internal,
                "tool selection expected a tool-id retrieval",
            )));
        };
        let groups = self.groups(&req);
        let tools = self.catalog.resolve(&groups);
        tracing::info!(
            event = "tool_selection",
            groups = %groups.join(","),
            tools = tools.len(),
            "本轮工具目录"
        );
        Reply::Outcome(Ok(Outcome::Documents(
            rig::effect::RetrievedDocuments::Ids(
                tools.into_iter().map(|name| (1.0, name)).collect(),
            ),
        )))
    }
}

#[derive(Deserialize)]
pub(super) struct DiscoverArgs {
    /// Gateway server groups to load; empty lists what can be loaded.
    #[serde(default)]
    groups: Vec<String>,
}

/// Loads large MCP groups for the rest of the current run.
pub(super) struct DiscoverTools {
    catalog: Arc<McpCatalog>,
}

impl DiscoverTools {
    pub(super) fn new(catalog: Arc<McpCatalog>) -> Self {
        Self { catalog }
    }
}

impl Tool for DiscoverTools {
    const NAME: &'static str = DISCOVER_TOOLS;
    type Args = DiscoverArgs;
    type Output = Value;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "按 MCP 网关分组加载未随常规请求提供的工具（例如控制家居或通知）。不带 groups 时列出当前可加载分组及各自工具；带 groups 时只加载这些分组，从下一次模型请求起可用，只影响本轮对话。分组名必须来自本工具返回的列表；未知分组会说明原因，工具本身不能被本工具调用或执行。".to_owned()
    }

    fn parameters(&self) -> Value {
        json!({"type":"object","properties":{
            "groups":{"type":"array","items":{"type":"string"},"maxItems":16,
                "description":"要加载的 MCP 服务分组名；省略或空数组时只列出可加载分组"}
        }})
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Value, ToolExecutionError> {
        let selection = context.scope::<ToolSelection>().ok_or_else(|| {
            ToolExecutionError::permission_denied(
                "tool discovery is only available to the current dialogue",
            )
        })?;
        let selectable = self.catalog.selectable();
        let known: HashSet<&str> = selectable.iter().map(|group| group.name.as_str()).collect();
        let mut requested = Vec::new();
        let mut unknown = Vec::new();
        let mut visible = Vec::new();
        for group in args.groups.iter().map(|group| group.trim()) {
            if group.is_empty() || requested.iter().any(|seen| seen == group) {
                continue;
            }
            if known.contains(group) {
                selection.select(group);
                requested.push(group.to_owned());
            } else if self.catalog.is_visible(group) {
                visible.push(group.to_owned());
            } else {
                unknown.push(group.to_owned());
            }
        }
        let tools = self
            .catalog
            .resolve(&requested)
            .into_iter()
            .map(|name| json!({"name": name, "description": self.catalog.description(&name)}))
            .take(MAX_LISTED_TOOLS)
            .collect::<Vec<_>>();
        let mut groups = selectable
            .iter()
            .map(|group| self.catalog.group_line(group))
            .collect::<Vec<_>>();
        if groups.len() > 8 {
            groups.truncate(8);
            groups.push("等".to_owned());
        }
        let mut result = json!({
            "loaded": requested,
            "tools": tools,
            "groups": groups,
        });
        if selectable.is_empty() {
            result["note"] = json!("当前没有需要加载的 MCP 分组；常规工具已可用。");
        }
        if !visible.is_empty() {
            result["already_available"] = json!(visible);
        }
        if !unknown.is_empty() {
            result["unknown_groups"] = json!(unknown);
            result["error"] = json!(format!(
                "没有找到分组：{}。只能按本结果 groups 中的分组名加载；未加载的工具不能调用。",
                unknown.join("、")
            ));
        }
        tracing::info!(
            event = "tool_discovery",
            loaded = requested.len(),
            unknown = unknown.len(),
            listed = tools.len(),
            "模型加载工具分组"
        );
        Ok(result)
    }
}
