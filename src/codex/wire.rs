//! The subset of the native Codex JSON-RPC protocol used by the source runner.
use std::{fmt, path::Path};

use serde::{Deserialize, Serialize};

#[derive(Serialize)]
pub(super) struct Empty {}

#[derive(Deserialize)]
pub(super) struct ServerDiagnostics {
    pub process: ServerProcess,
}

#[derive(Deserialize)]
pub(super) struct ServerProcess {
    pub id: std::num::NonZeroU32,
}

#[derive(Serialize)]
pub(super) struct Request<'a, P> {
    pub id: u64,
    pub method: &'a str,
    pub params: P,
}

#[derive(Deserialize)]
pub(super) struct Reply<R> {
    pub id: u64,
    #[serde(flatten)]
    pub body: ReplyBody<R>,
}
#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum ReplyBody<R> {
    Error { error: RpcError },
    Result { result: R },
}

#[derive(Debug, Deserialize)]
pub(super) struct RpcError {
    pub code: i64,
    pub message: String,
}
impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}
impl std::error::Error for RpcError {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Initialize {
    client_info: ClientInfo,
    capabilities: Capabilities,
}
impl Initialize {
    pub fn new() -> Self {
        Self {
            client_info: ClientInfo {
                name: "beep_boop",
                version: env!("CARGO_PKG_VERSION"),
            },
            capabilities: Capabilities {
                experimental_api: true,
            },
        }
    }
}
#[derive(Serialize)]
struct ClientInfo {
    name: &'static str,
    version: &'static str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Capabilities {
    experimental_api: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Approval {
    Never,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Sandbox {
    DangerFullAccess,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum SandboxPolicy {
    DangerFullAccess,
}

#[derive(Serialize)]
pub(super) struct ThreadConfig {
    pub thread_unload_delay_secs: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StartThread<'a> {
    pub config: ThreadConfig,
    pub approval_policy: Approval,
    pub sandbox: Sandbox,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<&'a str>,
    pub cwd: &'a Path,
    pub ephemeral: bool,
    pub history_mode: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadId<'a> {
    pub thread_id: &'a str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadName<'a> {
    pub thread_id: &'a str,
    pub name: &'a str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Resume<'a> {
    pub config: ThreadConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<&'a str>,
    pub thread_id: &'a str,
    pub exclude_turns: bool,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListThreads<'a> {
    pub archived: bool,
    pub cursor: Option<&'a str>,
    pub limit: usize,
    pub sort_key: &'static str,
    pub sort_direction: &'static str,
    pub source_kinds: &'static [&'static str],
    pub model_providers: &'static [&'static str],
}
#[derive(Deserialize)]
pub(super) struct ListedThread {
    pub id: String,
    pub name: Option<String>,
    pub preview: String,
    pub cwd: String,
}
#[derive(Deserialize)]
pub(super) struct ThreadReply {
    pub thread: Thread,
}
#[derive(Deserialize)]
pub(super) struct Thread {
    pub id: String,
    pub status: ThreadStatus,
}
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum ThreadStatus {
    NotLoaded,
    Active,
    Idle,
    SystemError,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StartTurn<'a> {
    pub approval_policy: Approval,
    pub sandbox_policy: SandboxPolicy,
    pub thread_id: &'a str,
    pub client_user_message_id: &'a str,
    pub input: [Input<'a>; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<&'a str>,
}
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum Input<'a> {
    Text { text: &'a str },
}
#[derive(Deserialize)]
pub(super) struct TurnReply {
    pub turn: Turn,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Turn {
    pub id: String,
    pub completed_at: Option<i64>,
    pub status: Status,
    pub error: Option<TurnError>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Status {
    InProgress,
    Completed,
    Interrupted,
    Failed,
}
#[derive(Deserialize)]
pub(super) struct TurnError {
    pub message: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnId<'a> {
    pub thread_id: &'a str,
    pub turn_id: &'a str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListTurns<'a> {
    pub thread_id: &'a str,
    pub cursor: Option<&'a str>,
    pub limit: usize,
    pub items_view: &'static str,
    pub sort_direction: &'static str,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Page<T> {
    pub data: Vec<T>,
    pub next_cursor: Option<String>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListItems<'a> {
    pub thread_id: &'a str,
    pub turn_id: Option<&'a str>,
    pub cursor: Option<&'a str>,
    pub limit: usize,
    pub sort_direction: &'static str,
    pub defer_output: Option<Defer>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Defer {
    pub command_execution: bool,
    pub mcp_tool_call: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HistoryItem {
    pub turn_id: String,
    pub item: Item,
}
#[derive(Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(super) enum Item {
    UserMessage {
        client_id: Option<String>,
    },
    AgentMessage {
        text: String,
        phase: Option<String>,
    },
    #[serde(other)]
    Other,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AttachmentOwners {
    pub attachment_type: &'static str,
    pub identity_key: String,
    pub archived: bool,
    pub limit: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AttachmentOwner {
    pub thread_id: String,
}
