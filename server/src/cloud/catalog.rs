//! Selective MCP tool advertisement.
//!
//! Every MCP tool is installed through Rig's canonical managed sink with the
//! same `owned_tool` wrappers a direct call already used, so registration
//! tokens, liveness, generation leases, direct-call retention and result
//! paging all stay canonical. A request only narrows which of those
//! registrations the model may see and call this turn, through
//! `RequestPatch::active_tools`.
//!
//! Compact groups stay advertised on every turn. Larger groups are hidden
//! until the model loads one with `discover_tools`; the selection lives in the
//! run's [`ToolSelection`], and admission measures the same initial filtered
//! definitions the first request advertises.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use rig::completion::ToolDefinition;
use rig::core::tool::{ManagedToolSink, ManagedToolToken};
use rig::tool::server::ToolServerHandle;
use rig::tool::{DynamicTool, RegisteredTool, Tool, ToolContext, ToolExecutionError};
use serde::Deserialize;
use serde_json::{Value, json};

use server::context::estimate_tokens;

use super::session::owned_tool;

/// The model-facing name of the per-run discovery tool.
pub(super) const DISCOVER_TOOLS: &str = "discover_tools";

/// A group whose definitions cost at most this many tokens is small enough to
/// advertise on every request. Measured on the deployed gateway: time 551,
/// search/fetch 1035, notifications 3059, Home Assistant 11009.
const COMPACT_GROUP_TOKENS: usize = 1_500;

/// Bounds on every catalog record a model or the developer prompt carries.
const MAX_TOOL_DESCRIPTION_CHARS: usize = 72;
const MAX_TOOL_NAME_CHARS: usize = 96;
const MAX_GROUP_SUMMARY_CHARS: usize = 400;

/// The most tool records one discovery result names; the next request already
/// advertises every definition the loaded group contains.
const MAX_LISTED_TOOLS: usize = 12;

/// A discovery listing page. `offset` walks later pages, so no group becomes
/// permanently undiscoverable.
const GROUPS_PER_PAGE: usize = 8;

/// The most group names one discovery call processes, and how many unknown
/// names it echoes back.
const MAX_REQUESTED_GROUPS: usize = 16;
const MAX_UNKNOWN_ECHOES: usize = 8;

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

/// What the MCP sink knows about its gateway: bounded descriptions, the tool
/// names it installed, and which gateway groups are small enough to stay
/// visible on every request.
#[derive(Default)]
struct CatalogRecords {
    descriptions: BTreeMap<String, String>,
    managed: BTreeSet<String>,
    compact: BTreeSet<String>,
}

/// The live MCP catalog: records from the managed sink plus the registry that
/// decides which registrations are currently live.
#[derive(Default)]
pub(super) struct McpCatalog {
    tools: OnceLock<ToolServerHandle>,
    records: Mutex<CatalogRecords>,
}

impl McpCatalog {
    /// Point the catalog at the registry the MCP sink installs into.
    pub(super) fn attach(&self, tools: ToolServerHandle) {
        self.tools.set(tools).ok();
    }

    /// Re-read the records that describe the gateway's live registrations.
    ///
    /// This runs after the canonical sink accepted (or rejected) a list, so a
    /// rejected stale update never supplies the newer registration's metadata
    /// or exposure: descriptions and the compact classification come from the
    /// live definitions in the one registry, not from the refresh payload.
    fn refresh_records(&self, installed: &[String]) {
        let Some(tools) = self.tools.get() else {
            return;
        };
        let snapshot = tools.snapshot();
        let definitions: BTreeMap<&str, &ToolDefinition> = snapshot
            .definitions()
            .iter()
            .map(|definition| (definition.name.as_str(), definition))
            .collect();
        let mut records = self.records.lock().expect("tool catalog records");
        records.managed.extend(installed.iter().cloned());
        records
            .managed
            .retain(|name| definitions.contains_key(name.as_str()));
        records.descriptions.clear();
        let managed: Vec<&ToolDefinition> = records
            .managed
            .iter()
            .filter_map(|name| definitions.get(name.as_str()).copied())
            .collect();
        records.compact = compact_groups(managed.iter().copied());
        let descriptions: Vec<(String, String)> = managed
            .iter()
            .map(|definition| {
                (
                    definition.name.to_string(),
                    bounded(&definition.description, MAX_TOOL_DESCRIPTION_CHARS),
                )
            })
            .collect();
        records.descriptions.extend(descriptions);
    }

    fn live_names(&self) -> Vec<String> {
        let Some(tools) = self.tools.get() else {
            return Vec::new();
        };
        tools.toolset().names().map(str::to_owned).collect()
    }

    fn live_managed_names(&self) -> Vec<String> {
        let managed = self
            .records
            .lock()
            .expect("tool catalog records")
            .managed
            .clone();
        self.live_names()
            .into_iter()
            .filter(|name| managed.contains(name))
            .collect()
    }

    /// Groups that a regular request does not advertise yet.
    fn selectable(&self) -> Vec<McpGroup> {
        let compact = self
            .records
            .lock()
            .expect("tool catalog records")
            .compact
            .clone();
        let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for name in self.live_managed_names() {
            let group = group_of(&name).to_owned();
            if compact.contains(&group) {
                continue;
            }
            groups.entry(group).or_default().push(name);
        }
        groups
            .into_iter()
            .map(|(name, tools)| McpGroup { name, tools })
            .collect()
    }

    /// Whether `group` is already visible without discovery.
    fn is_visible(&self, group: &str) -> bool {
        // Drop the guard before `live_managed_names` locks the records again;
        // a guard held through the `&&` would self-deadlock.
        let compact = self
            .records
            .lock()
            .expect("tool catalog records")
            .compact
            .contains(group);
        compact
            && self
                .live_managed_names()
                .iter()
                .any(|name| group_of(name) == group)
    }

    /// The live tools of the selected groups, resolved against the registry so
    /// a refresh or disconnect between turns is reflected, not remembered.
    fn resolve(&self, groups: &[String]) -> Vec<String> {
        let wanted: HashSet<&str> = groups.iter().map(String::as_str).collect();
        self.selectable()
            .into_iter()
            .filter(|group| wanted.contains(group.name.as_str()))
            .flat_map(|group| group.tools)
            .collect()
    }

    /// Every tool the model may see and call this turn: the whole live registry
    /// minus the large groups this run has not loaded. This is the same set the
    /// admission estimate uses before the first request, and the same set a
    /// later `RequestPatch::active_tools` advertises.
    pub(super) fn allowed_names(&self, selected: &[String]) -> Vec<String> {
        let loaded: HashSet<&str> = selected.iter().map(String::as_str).collect();
        let hidden: HashSet<String> = self
            .selectable()
            .into_iter()
            .filter(|group| !loaded.contains(group.name.as_str()))
            .flat_map(|group| group.tools)
            .collect();
        let mut names: Vec<String> = self
            .live_names()
            .into_iter()
            .filter(|name| !hidden.contains(name))
            .collect();
        names.sort();
        names
    }

    /// The initial request's definitions, filtered exactly like its
    /// `active_tools` patch, for admission and history fitting.
    pub(super) fn initial_definitions(&self, defs: Vec<ToolDefinition>) -> Vec<ToolDefinition> {
        let allowed: HashSet<String> = self.allowed_names(&[]).into_iter().collect();
        defs.into_iter()
            .filter(|definition| allowed.contains(definition.name.as_str()))
            .collect()
    }

    fn description(&self, name: &str) -> String {
        self.records
            .lock()
            .expect("tool catalog records")
            .descriptions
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
                let shown = bounded(name, MAX_TOOL_NAME_CHARS);
                if description.is_empty() {
                    shown
                } else {
                    format!("{shown}（{description}）")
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
        for group in groups.iter().take(GROUPS_PER_PAGE) {
            let part = format!("{}（{} 个工具）", group.name, group.tools.len());
            if chars + part.chars().count() > MAX_GROUP_SUMMARY_CHARS && !parts.is_empty() {
                parts.push("等".to_owned());
                break;
            }
            chars += part.chars().count() + 1;
            parts.push(part);
        }
        if groups.len() > GROUPS_PER_PAGE {
            parts.push(format!("等 {} 个分组", groups.len()));
        }
        Some(format!(
            "按需加载的工具组：{}。需要这些能力时调用 {DISCOVER_TOOLS} 按组加载；加载从下一次模型请求起生效，只影响本轮对话，不要凭名字直接调用未加载的工具。",
            parts.join("、")
        ))
    }
}

/// Compact MCP groups advertised on every request; larger groups stay hidden
/// behind the run's active-tool set until the model loads them.
fn compact_groups<'a>(definitions: impl Iterator<Item = &'a ToolDefinition>) -> BTreeSet<String> {
    let mut costs: BTreeMap<String, usize> = BTreeMap::new();
    for definition in definitions {
        let tokens = serde_json::to_string(definition)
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
/// The MCP sink: the canonical managed sink with the existing `owned_tool`
/// wrappers around every gateway registration.
#[derive(Clone)]
pub(super) struct OwnedTools {
    pub(super) tools: ToolServerHandle,
    pub(super) catalog: Arc<McpCatalog>,
}

impl OwnedTools {
    pub(super) fn new(tools: ToolServerHandle, catalog: Arc<McpCatalog>) -> Self {
        Self { tools, catalog }
    }

    fn own(tools: Vec<DynamicTool>) -> Vec<DynamicTool> {
        tools
            .into_iter()
            .map(|tool| owned_tool(RegisteredTool::from_dynamic(tool)))
            .collect()
    }
}

impl ManagedToolSink for OwnedTools {
    fn add_managed_tools(&self, tools: Vec<DynamicTool>) -> HashMap<String, ManagedToolToken> {
        let installed: Vec<String> = tools
            .iter()
            .map(|tool| tool.name().as_str().to_owned())
            .collect();
        let tokens = self.tools.add_managed_tools(Self::own(tools));
        self.catalog.refresh_records(&installed);
        tokens
    }

    fn reconcile_managed_tools(
        &self,
        expected: HashMap<String, ManagedToolToken>,
        tools: Vec<DynamicTool>,
    ) -> HashMap<String, ManagedToolToken> {
        let installed: Vec<String> = tools
            .iter()
            .map(|tool| tool.name().as_str().to_owned())
            .collect();
        // The canonical sink keeps a newer same-name registration; the record
        // refresh reads whatever registrations survived, not this payload.
        let tokens = self
            .tools
            .reconcile_managed_tools(expected, Self::own(tools));
        self.catalog.refresh_records(&installed);
        tokens
    }
}
/// The group names one run has loaded. Created per completion run, so a
/// selection cannot survive into another run or 会话.
#[derive(Clone, Default)]
pub(super) struct ToolSelection(Arc<Mutex<HashSet<String>>>);

impl ToolSelection {
    pub(super) fn selected(&self) -> Vec<String> {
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
}

#[derive(Deserialize)]
pub(super) struct DiscoverArgs {
    /// Gateway server groups to load; empty lists what can be loaded.
    #[serde(default)]
    groups: Vec<String>,
    /// Listing page offset; later groups remain discoverable.
    #[serde(default)]
    offset: usize,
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
        "按 MCP 网关分组加载未随常规请求提供的工具（例如控制家居或通知）。不带 groups 时列出当前可加载分组及各自工具；用 offset 读取后续分页。带 groups 时只加载这些分组，从下一次模型请求起可用，只影响本轮对话。分组名必须来自本工具返回的列表；未知分组会说明原因，工具本身不能被本工具调用或执行。".to_owned()
    }

    fn parameters(&self) -> Value {
        json!({"type":"object","properties":{
            "groups":{"type":"array","items":{"type":"string"},"maxItems":16,
                "description":"要加载的 MCP 服务分组名；省略或空数组时只列出可加载分组"},
            "offset":{"type":"integer","minimum":0,
                "description":"分组列表分页偏移；返回 next_offset 时继续读取"}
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
        for group in args
            .groups
            .iter()
            .map(|group| group.trim())
            .take(MAX_REQUESTED_GROUPS)
        {
            if group.is_empty() || requested.iter().any(|seen| seen == group) {
                continue;
            }
            if known.contains(group) {
                selection.select(group);
                requested.push(group.to_owned());
            } else if self.catalog.is_visible(group) {
                visible.push(bounded(group, MAX_TOOL_NAME_CHARS));
            } else {
                unknown.push(bounded(group, MAX_TOOL_NAME_CHARS));
            }
        }
        let tools = self
            .catalog
            .resolve(&requested)
            .into_iter()
            .map(|name| {
                let description = self.catalog.description(&name);
                json!({
                    "name": bounded(&name, MAX_TOOL_NAME_CHARS),
                    "description": description,
                })
            })
            .take(MAX_LISTED_TOOLS)
            .collect::<Vec<_>>();

        let offset = args.offset.min(selectable.len());
        let page = selectable
            .iter()
            .skip(offset)
            .take(GROUPS_PER_PAGE)
            .map(|group| self.catalog.group_line(group))
            .collect::<Vec<_>>();
        let next_offset = (offset + page.len() < selectable.len()).then_some(offset + page.len());

        let mut result = json!({
            "loaded": requested,
            "tools": tools,
            "groups": page,
            "offset": offset,
            "total_groups": selectable.len(),
        });
        if let Some(next) = next_offset {
            result["next_offset"] = json!(next);
        }
        if selectable.is_empty() {
            result["note"] = json!("当前没有需要加载的 MCP 分组；常规工具已可用。");
        }
        if !visible.is_empty() {
            result["already_available"] = json!(visible);
        }
        if !unknown.is_empty() {
            let shown = unknown.len().min(MAX_UNKNOWN_ECHOES);
            result["unknown_groups"] = json!(&unknown[..shown]);
            let omitted = unknown.len().saturating_sub(shown);
            result["error"] = json!(format!(
                "没有找到分组：{}{}。只能按本结果 groups 中的分组名加载；未加载的工具不能调用。",
                unknown[..shown].join("、"),
                if omitted == 0 {
                    String::new()
                } else {
                    format!(" 等 {omitted} 个")
                }
            ));
        }
        tracing::info!(
            event = "tool_discovery",
            loaded = requested.len(),
            unknown = unknown.len(),
            listed = page.len(),
            "模型加载工具分组"
        );
        Ok(result)
    }
}
