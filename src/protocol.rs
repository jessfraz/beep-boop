use crate::embeddings::{EmbeddingBatch, EmbeddingPurpose};
use crate::history::{HistoryGap, HistoryItem, HistoryRequest, HistoryResponse, HistoryThread};
use crate::instructions::{GuidanceSnapshot, GuidanceSource};
use crate::machines::MachineSnapshot;
use crate::models::{ModelProvider, ModelSelection, Reasoning};
use crate::resources::{CleanupPlan, ResourceRecord, ResourceReport, WorktreeAllocation};
use crate::sources::{
    SourceBatch, SourceCheckpoint, SourceConfig, SourceCoverage, SourceKey, SourceScanProgress,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use ts_rs::TS;
use uuid::Uuid;

pub const PROTOCOL_VERSION: u32 = 1;
/// Shared across all Pi callers, including private background work.
pub const MAX_PENDING_HOST_CALLS: usize = 128;

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TelemetryStatus {
    pub available: bool,
    #[ts(type = "number")]
    pub dropped_spans: u64,
    #[ts(type = "number")]
    pub dropped_measurements: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ContextRepository {
    pub id: String,
    pub root: String,
    pub instructions: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct CoordinatorSettings {
    pub model: ModelSelection,
    pub instructions: String,
    pub context_repositories: Vec<ContextRepository>,
    pub sources: Vec<SourceConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS, Default)]
pub struct WorkerCapabilities {
    #[serde(default)]
    pub inspect_legacy_worker: bool,
    #[serde(default)]
    pub browser: bool,
    #[serde(default)]
    pub browser_user_tabs: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct AgentNode {
    pub host_id: String,
    pub name: String,
    pub rex_server: Option<String>,
    pub agent_program: String,
    pub home_directory: String,
    pub coordinator: Option<String>,
    pub launch: WorkerLaunch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub capabilities: Option<WorkerCapabilities>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct CoordinatorBootstrap {
    pub settings: CoordinatorSettings,
    pub node: Option<AgentNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub background: Option<crate::background::BackgroundSettings>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum InferenceClass {
    Foreground,
    Critical,
    Email,
    Review,
    Fresh,
    Cron,
    Backfill,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum TaskExecution {
    Coordinator,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SourceReviewDecision {
    Dismiss {
        groups: Vec<String>,
        keys: Vec<String>,
        reason: String,
    },
    Task {
        groups: Vec<String>,
        keys: Vec<String>,
        task_id: Option<TaskId>,
        job_id: Option<crate::jobs::JobId>,
        work_url: Option<String>,
        /// A concrete reason this work needs a user-facing Codex conversation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        surface_reason: Option<String>,
        title: String,
        outcome: String,
        input: String,
    },
    Notify {
        groups: Vec<String>,
        keys: Vec<String>,
        task_id: Option<TaskId>,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        after_notice: Option<String>,
        /// This update corrects the owning task's previous user-facing notice.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        correction: Option<bool>,
        /// Why a resolved outcome still warrants interrupting the user now.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        impact: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourcePipelineMetrics {
    #[ts(type = "number")]
    pub admitted_events: u64,
    #[ts(type = "number")]
    pub decided_events: u64,
    #[ts(type = "number")]
    pub claimed_events: u64,
    #[ts(type = "number")]
    pub completed_reviews: u64,
    #[ts(type = "number")]
    pub failed_reviews: u64,
    #[ts(type = "number")]
    pub input_bytes: u64,
    pub claim_milliseconds: f64,
    pub review_milliseconds: f64,
    #[serde(default)]
    #[ts(type = "number")]
    pub expired_events: u64,
    #[serde(default)]
    #[ts(type = "number")]
    pub coalesced_events: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceReviewStatistics {
    #[ts(type = "number")]
    pub reviewed_events: u64,
    #[ts(type = "number")]
    pub routed_events: u64,
    #[ts(type = "number")]
    pub notified_events: u64,
    #[ts(type = "number")]
    pub completed_reviews: u64,
    #[ts(type = "number")]
    pub expired_events: u64,
    #[ts(type = "number")]
    pub coalesced_events: u64,
    #[ts(type = "number")]
    pub input_tokens: u64,
    #[ts(type = "number")]
    pub output_tokens: u64,
    #[ts(type = "number")]
    pub cache_read_tokens: u64,
    pub review_milliseconds: f64,
    pub sampled_model_milliseconds: f64,
    #[ts(type = "number")]
    pub sampled_model_requests: u64,
    #[ts(type = "number")]
    pub complete_entry_timing_samples: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum SourcePolicyDecision {
    Expired {
        at: crate::jobs::UtcMillis,
    },
    Coalesced {
        at: crate::jobs::UtcMillis,
        replacement: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceStreamDiagnostics {
    pub source: SourceKey,
    #[ts(type = "number")]
    pub retained: u64,
    #[ts(type = "number")]
    pub pending: u64,
    #[ts(type = "number")]
    pub dirty_entities: u64,
    pub oldest_pending_at: Option<crate::jobs::UtcMillis>,
    #[serde(default)]
    pub review: SourceReviewStatistics,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceReviewDiagnostics {
    pub id: String,
    pub conversation_id: String,
    pub class: InferenceClass,
    pub events: u32,
    pub entities: u32,
    #[ts(type = "number")]
    pub input_bytes: u64,
    pub attempt: u32,
    pub started_at: crate::jobs::UtcMillis,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceCollectorDiagnostics {
    pub source: SourceKey,
    pub enabled: bool,
    #[ts(type = "number")]
    pub pages: u64,
    #[ts(type = "number")]
    pub events: u64,
    #[ts(type = "number")]
    pub admitted_events: u64,
    pub wait_ms: Option<f64>,
    pub poll_ms: Option<f64>,
    pub admit_ms: Option<f64>,
    pub started_at: Option<crate::jobs::UtcMillis>,
    pub finished_at: Option<crate::jobs::UtcMillis>,
    pub next_at: Option<crate::jobs::UtcMillis>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourcePipelineDiagnostics {
    pub schema_version: u32,
    pub migration_ready: bool,
    #[ts(type = "number")]
    pub migrated_events: u64,
    #[ts(type = "number")]
    pub retained_events: u64,
    #[ts(type = "number")]
    pub pending_events: u64,
    #[ts(type = "number")]
    pub dirty_entities: u64,
    pub streams: Vec<SourceStreamDiagnostics>,
    pub collectors: Vec<SourceCollectorDiagnostics>,
    pub active_reviews: Vec<SourceReviewDiagnostics>,
    pub metrics: SourcePipelineMetrics,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub noise_policy_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub noise_policy_last_at: Option<crate::jobs::UtcMillis>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, JsonSchema, TS)]
pub struct TaskId(#[ts(type = "string")] Uuid);

impl Serialize for TaskId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TaskId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::try_from(Uuid::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl TaskId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl TryFrom<Uuid> for TaskId {
    type Error = &'static str;
    fn try_from(value: Uuid) -> Result<Self, Self::Error> {
        if value.is_nil() {
            Err("Task ID cannot be nil")
        } else {
            Ok(Self(value))
        }
    }
}

impl From<TaskId> for Uuid {
    fn from(value: TaskId) -> Self {
        value.0
    }
}

impl std::fmt::Display for TaskId {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(output)
    }
}

impl std::str::FromStr for TaskId {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(Uuid::parse_str(value)?).map_err(anyhow::Error::msg)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct AccountIdentity {
    pub issuer: String,
    pub subject: String,
    pub email: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AuthStatus {
    SignedOut,
    Connected {
        account: AccountIdentity,
        #[ts(type = "number")]
        expires_at: u64,
    },
    NeedsSignIn {
        account: Option<AccountIdentity>,
    },
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Deserialize,
    Serialize,
    JsonSchema,
    TS,
    clap::ValueEnum,
    PartialEq,
    Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum FastMode {
    #[default]
    Toggle,
    On,
    Off,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConversationChange {
    SetSelection {
        model: ModelSelection,
    },
    SetModel {
        provider: Option<ModelProvider>,
        model_id: String,
    },
    SetReasoning {
        reasoning: Option<Reasoning>,
    },
    SetFast {
        mode: FastMode,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ModelOption {
    pub provider: ModelProvider,
    pub model_id: String,
    pub name: String,
    pub reasoning: Vec<Reasoning>,
    pub fast: bool,
}

/// Trusted direct-input transport metadata, never inferred from text or host.
/// Omission is unknown, including legacy clients and non-human work.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum InputOrigin {
    Cli,
    Ios,
}

/// The native conversation that supplied cross-task coordination context.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TaskMessageSender {
    Coordinator {
        conversation_id: String,
    },
    Task {
        task_id: TaskId,
        conversation_id: String,
        title: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct RuntimeRequest {
    pub version: u32,
    pub id: u32,
    pub command: RuntimeCommand,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct RetiredPeerTurn {
    pub turn_id: String,
    pub client_id: String,
    pub sender_task: TaskId,
    #[ts(type = "number")]
    pub sender_entry: u64,
    #[ts(type = "number")]
    pub result_entry: u64,
    pub call_id: String,
}

/// The complete native turns verified as private before this chat was deleted.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(deny_unknown_fields)]
pub struct RetiredPrivateChat {
    pub task_id: TaskId,
    pub host_id: String,
    pub thread_id: String,
    pub turn_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub peer_turns: Option<Vec<RetiredPeerTurn>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeCommand {
    RetirePrivateCodexChats {
        chats: Vec<RetiredPrivateChat>,
    },
    ReconcileLegacyWorker {
        task_id: TaskId,
    },
    CodexThreads {
        host_id: String,
        cursor: Option<String>,
        archived: bool,
    },
    BindCodexThread {
        task_id: TaskId,
        host_id: String,
        thread_id: String,
    },
    RunBackground {
        settings: crate::background::BackgroundSettings,
    },
    SyncJobs {
        jobs: Vec<crate::jobs::ScheduledJob>,
    },
    JobStatus,
    ListJobs,
    ReadJob {
        job_id: crate::jobs::JobId,
    },
    RetryJob {
        job_id: crate::jobs::JobId,
    },
    RunJob {
        job_id: crate::jobs::JobId,
        schedule_id: Option<crate::jobs::ScheduleId>,
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        input: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        notify: Option<bool>,
    },
    ConfigureCoordinator {
        bootstrap: CoordinatorBootstrap,
    },
    RegisterNode {
        node: AgentNode,
    },
    SetConnectedNodes {
        host_ids: Vec<String>,
    },
    Environment {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        telemetry: bool,
    },
    ConnectWorker {
        node: AgentNode,
    },
    SourceStates,
    SourceDiagnostics,
    IngestSource {
        batch: SourceBatch,
        expected_checkpoint: Option<SourceCheckpoint>,
    },
    #[serde(rename = "oauth_callback")]
    OAuthCallback {
        target: String,
    },
    TriageSources {
        instructions: String,
        model: ModelSelection,
        cwd: String,
        hosts: Vec<WorkerHost>,
    },
    Login,
    Status,
    Usage {
        provider: crate::models::ModelProvider,
    },
    Logout,
    SearchTasks {
        query: String,
    },
    ListTasks {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        cursor: Option<String>,
    },
    ListResources,
    CollectResources {
        host_id: String,
    },
    ReadTask {
        task_id: TaskId,
    },
    StopTask {
        task_id: TaskId,
    },
    ImportCodex {
        hosts: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        embedding_host: Option<String>,
    },
    ImportStatus,
    RetryHistoryIndex,
    ListNotices {
        cursor: Option<String>,
    },
    SearchHistory {
        query: String,
        limit: u32,
        #[serde(default)]
        mode: SearchMode,
    },
    RevokeAllocation {
        task_id: TaskId,
        allocation_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        agent_id: Option<String>,
    },
    HostReply {
        call_id: String,
        result: HostResult,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct WorkerHost {
    #[serde(default)]
    pub host_id: Option<String>,
    pub name: String,
    pub rex_server: Option<String>,
    pub coordinator: Option<String>,
    pub cwd: String,
    pub agent_program: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub launch: Option<WorkerLaunch>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct WorkerLaunch {
    pub state_dir: Option<String>,
    pub runtime: Option<String>,
    pub config: Option<String>,
    pub instructions: Option<String>,
    #[serde(default)]
    pub model: Option<ModelSelection>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceNotice {
    pub id: String,
    pub task_id: Option<String>,
    pub text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash, JsonSchema, TS)]
pub struct SourceRef {
    pub provider: String,
    pub account: String,
    pub thread_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct DelegationCandidate {
    pub conversation_id: String,
    pub task_id: Option<TaskId>,
    pub score: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DelegationSelection {
    Considered,
    Reuse {
        task_id: TaskId,
        conversation_id: String,
    },
    Adopt {
        task_id: TaskId,
        conversation_id: String,
    },
    Create {
        task_id: TaskId,
        conversation_id: String,
        reason: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct DelegationDecision {
    pub actor_conversation_id: String,
    pub tool_call_id: String,
    pub query: Option<String>,
    pub candidates: Vec<DelegationCandidate>,
    pub gaps: Vec<String>,
    pub selection: DelegationSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub input_mode: Option<InputMode>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct WorkerRef {
    pub host_id: String,
    pub session_id: String,
    pub window_id: String,
    pub block_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkerState {
    Unassigned,
    Allocating {
        allocation_id: String,
        host: WorkerHost,
    },
    Bound {
        allocation_id: String,
        host: WorkerHost,
        binding: WorkerRef,
    },
    Resuming {
        allocation_id: String,
        host: WorkerHost,
        binding: WorkerRef,
    },
    ResumeUncertain {
        allocation_id: String,
        host: WorkerHost,
        binding: WorkerRef,
    },
    Uncertain {
        allocation_id: String,
        host: WorkerHost,
        session_id: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum AllocationOperation {
    Create,
    Resume,
    Reconcile,
    Revoke,
    Reopen,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AllocationResult {
    Pending,
    Written,
    Spawned { binding: WorkerRef },
    Presence { presence: WorkerPresence },
    CreationUncertain { session_id: Option<String> },
    Failed { message: String },
    Rejected,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct AllocationDecision {
    pub task_id: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
    pub operation: AllocationOperation,
    pub previous: WorkerState,
    pub current: WorkerState,
    pub result: AllocationResult,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskState {
    Open,
    Waiting {
        actor: String,
        next_check: Option<String>,
    },
    Resolved {
        evidence: String,
    },
}

/// A work item's captured authorization, separate from the canonical job's
/// source ownership and execution history.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkflow {
    pub job: crate::jobs::ScheduledJob,
    pub owner_task_id: TaskId,
    pub work_key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskRecord {
    pub id: TaskId,
    pub conversation_id: String,
    pub title: String,
    pub outcome: String,
    pub summary: String,
    #[serde(default)]
    pub model: Option<ModelSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub scheduled_run: Option<crate::background::JobRunReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub execution: Option<TaskExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub workflow: Option<TaskWorkflow>,
    pub state: TaskState,
    pub worker: WorkerState,
    pub sources: Vec<SourceRef>,
    pub pending: Vec<TaskInput>,
    pub agents: Vec<TaskAgentRecord>,
    #[ts(type = "number")]
    pub updated_at: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskAgentRecord {
    pub id: String,
    pub conversation_id: String,
    pub title: String,
    pub outcome: String,
    pub summary: String,
    #[serde(default)]
    pub model: Option<ModelSelection>,
    pub state: TaskAgentState,
    pub worker: WorkerState,
    pub pending: Vec<TaskInput>,
    #[ts(type = "number")]
    pub updated_at: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskAgentState {
    Open,
    Done,
    Failed { reason: String },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskInput {
    /// Root journal entry admitted for delivery to the native inbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub notice_entry: Option<String>,
    /// Direct transport metadata retained in the durable task outbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub origin: Option<InputOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub sender: Option<TaskMessageSender>,
    pub id: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub mode: Option<InputMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub attachments: Option<Vec<crate::attachments::AttachmentRef>>,
    // The admitted file snapshot belongs to this exact occurrence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub scheduled: Option<crate::background::ScheduledOccurrence>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskOutcome {
    pub task_id: TaskId,
    pub conversation_id: String,
    pub entry_id: Option<String>,
    pub tool_call_id: Option<String>,
    pub summary: String,
    pub sources: Vec<SourceRef>,
    pub state: TaskOutcomeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub reconciliation: Option<TaskInputReconciliation>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskInputReceipt {
    pub request_id: String,
    pub submission_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TaskInputReconciliation {
    pub original: TaskInputReceipt,
    pub recovery_inputs: Vec<TaskInputReceipt>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskOutcomeState {
    Progress,
    Waiting {
        actor: String,
        next_check: Option<String>,
    },
    Resolved {
        evidence: String,
    },
    Failed {
        reason: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SourceState {
    pub source: SourceKey,
    pub checkpoint: Option<SourceCheckpoint>,
    pub coverage: SourceCoverage,
    #[ts(type = "number")]
    pub checked_at: u64,
    /// Last fully admitted scan, in Unix milliseconds. Older journals cannot
    /// infer this from a successful page read and leave it unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional, type = "number")]
    pub last_completed_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub progress: Option<SourceScanProgress>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostCommand {
    InspectLegacyWorker {
        binding: WorkerRef,
    },
    Codex {
        request: crate::codex_work::CodexRequest,
    },
    AttachmentWrite {
        attachment: crate::attachments::AttachmentRef,
        offset: u32,
        data_base64: String,
        complete: bool,
    },
    Browser {
        host_id: String,
        request: crate::browser::BrowserRequest,
    },
    Background {
        request: crate::background::BackgroundRequest,
    },
    MachineSnapshot,
    ReadUsage {
        expected_email: String,
    },
    ReloadGuidance,
    ProjectGuidance {
        cwd: String,
    },
    History {
        request: HistoryRequest,
    },
    Embed {
        texts: Vec<String>,
        purpose: EmbeddingPurpose,
    },
    OnNode {
        host_id: String,
        command: Box<HostCommand>,
    },
    ReadContext {
        repository_id: String,
        path: String,
        offset: u32,
        limit: u32,
    },
    SearchContext {
        repository_id: String,
        path: Option<String>,
        query: String,
        limit: u32,
    },
    ResourceAllocate {
        request: WorktreeAllocation,
    },
    ResourceInspect {
        record: Box<ResourceRecord>,
    },
    ResourcePlanCleanup {
        record: Box<ResourceRecord>,
    },
    ResourceCollect {
        record: Box<ResourceRecord>,
        plan: CleanupPlan,
    },
    Exec {
        program: String,
        args: Vec<String>,
        cwd: String,
        timeout_seconds: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        sender_conversation_id: Option<String>,
    },
    ReadFile {
        path: String,
        offset: u32,
        limit: u32,
    },
    WriteFile {
        path: String,
        content: String,
    },
    EditFile {
        path: String,
        old: String,
        new: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostResult {
    LegacyWorkerAbsent {
        absent: bool,
    },
    Codex {
        response: crate::codex_work::CodexResponse,
    },
    AttachmentWritten {
        next_offset: u32,
        path: Option<String>,
    },
    Browser {
        response: crate::browser::BrowserResponse,
    },
    Background {
        response: crate::background::BackgroundResponse,
    },
    MachineSnapshot {
        snapshot: MachineSnapshot,
    },
    Usage {
        usage: crate::usage::UsageAvailability,
    },
    SharedGuidance {
        global: GuidanceSnapshot,
        workflow_policy: String,
        context_repositories: Vec<ContextRepository>,
        context_sources: Vec<GuidanceSource>,
    },
    ProjectGuidance {
        snapshot: GuidanceSnapshot,
    },
    History {
        response: HistoryResponse,
    },
    Embeddings {
        batch: EmbeddingBatch,
    },
    ContextMatches {
        matches: Vec<ContextMatch>,
        truncated: bool,
    },
    Resource {
        report: ResourceReport,
    },
    Process {
        exit_code: i32,
        stdout: String,
        stderr: String,
        truncated: bool,
    },
    File {
        content: String,
        truncated: bool,
    },
    Written,
    Failed {
        message: String,
        /// Missing on older workers; absence makes no claim about execution.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        delivery: Option<HostDelivery>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HostDelivery {
    NotStarted,
    OutcomeUncertain,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ContextMatch {
    pub path: String,
    pub line: u32,
    pub text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct RuntimeEvent {
    pub version: u32,
    pub id: u32,
    pub event: RuntimeEventKind,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeEventKind {
    CodexThreads {
        page: crate::codex_work::CodexThreadPage,
    },
    JobRun {
        run: crate::background::JobRunReceipt,
    },
    JobsSynced {
        report: crate::background::JobSyncReport,
    },
    JobStatus {
        status: crate::background::BackgroundStatus,
    },
    ScheduledJobs {
        jobs: Vec<crate::background::ScheduledJobStatus>,
    },
    ScheduledJob {
        job: Box<crate::background::ScheduledJobStatus>,
    },
    Usage {
        usage: crate::usage::UsageAvailability,
    },
    ImportProgress {
        progress: ImportProgress,
    },
    SavedMatches {
        matches: Vec<SavedMatch>,
        gaps: Vec<String>,
    },
    Configured,
    Notices {
        notices: Vec<SourceNotice>,
        cursor: Option<String>,
    },
    NodeRegistered {
        host_id: String,
    },
    WorkerReady {
        connection_id: String,
    },
    Environment {
        settings: CoordinatorSettings,
        nodes: Vec<AgentNode>,
        online_host_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unavailable_host_ids: Option<Vec<String>>,
    },
    Resources {
        resources: Vec<ResourceRecord>,
    },
    Sources {
        sources: Vec<SourceState>,
    },
    SourceDiagnostics {
        diagnostics: SourcePipelineDiagnostics,
    },
    SourceAdmitted {
        new_events: u32,
        checkpoint_advanced: bool,
        state: SourceState,
    },
    Notice {
        task_id: Option<TaskId>,
        text: String,
    },
    HostCall {
        call_id: String,
        command: Box<HostCommand>,
    },
    Tasks {
        tasks: Vec<TaskRecord>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        cursor: Option<String>,
    },
    Task {
        task: Box<TaskRecord>,
        history: String,
    },
    AuthorizationUrl {
        url: String,
    },
    AuthStatus {
        status: AuthStatus,
    },
    HostCancel {
        call_id: String,
    },
    Failure {
        code: ErrorCode,
        message: String,
    },
    Done,
}

/// Immutable scheduled-run lineage copied onto the published notice.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq)]
pub struct NoticeOrigin {
    pub job_id: crate::jobs::JobId,
    pub title: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct HistoryMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub notice_origin: Option<NoticeOrigin>,
    pub entry_id: String,
    pub role: HistoryRole,
    pub text: String,
    pub continuation: bool,
    #[serde(default)]
    pub final_chunk: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub presentation: Option<Box<MessagePresentation>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub tool: Option<ToolHistory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub attachments: Option<Vec<crate::attachments::AttachmentRef>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq)]
pub struct ToolHistory {
    pub call_id: String,
    pub name: String,
    pub status: ToolStatus,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolDetails {
    Available {
        call_id: String,
        name: String,
        status: ToolStatus,
        input: ToolDetailContent,
        output: ToolDetailContent,
    },
    Unavailable {
        call_id: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolDetailContent {
    Text { text: String, truncated: bool },
    Unavailable { reason: ToolDetailUnavailable },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum ToolDetailUnavailable {
    NotRecorded,
    Pending,
    LookupLimit,
    Unsupported,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    Running,
    Finished,
    Failed,
    Declined,
    Interrupted,
    Unknown,
}

/// Source-independent display semantics; native originals are retained separately.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessagePresentation {
    Command {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        command: Option<String>,
        exit_code: Option<i32>,
        #[ts(type = "number | null")]
        duration_ms: Option<u64>,
    },
    FileChanges {
        changes: Vec<FileChangePresentation>,
    },
    Tool {
        namespace: Option<String>,
    },
    AgentCoordination {
        action: Option<AgentAction>,
        sender_thread_id: Option<String>,
        receiver_thread_ids: Vec<String>,
        agents: Vec<AgentStatePresentation>,
    },
    AgentActivity {
        agent_path: String,
        agent_thread_id: String,
        state: Option<AgentActivityState>,
    },
    WebSearch {
        query: String,
        action: Option<WebSearchAction>,
    },
    Media {
        operation: MediaOperation,
        status: Option<String>,
        path: Option<String>,
    },
    Sleep {
        #[ts(type = "number | null")]
        duration_ms: Option<u64>,
    },
    Plan,
    Review {
        stage: ReviewStage,
    },
    HookPrompt,
    Compaction,
    Unknown {
        kind: String,
    },
    Unavailable {
        kind: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct FileChangePresentation {
    pub path: String,
    pub operation: Option<FileOperation>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum FileOperation {
    Add,
    Delete,
    Update,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum AgentAction {
    Spawn,
    SendInput,
    Resume,
    Wait,
    Close,
    SendMessage,
    Followup,
    Interrupt,
    List,
    Report,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum AgentActivityState {
    Started,
    Interacted,
    Interrupted,
    Completed,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Pending,
    Running,
    Interrupted,
    Completed,
    Failed,
    Shutdown,
    NotFound,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct AgentStatePresentation {
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub name: Option<String>,
    pub state: Option<AgentState>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum WebSearchAction {
    Search,
    OpenPage,
    FindInPage,
    Other,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum MediaOperation {
    View,
    Generate,
    Attachment,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum ReviewStage {
    Started,
    Finished,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum HistoryRole {
    User,
    /// Assistant text whose source did not identify a semantic phase.
    Assistant,
    Commentary,
    PartialAnswer,
    Final,
    Notice,
    Thinking,
    Tool,
}

#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq, clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptClassification {
    Visible,
    InternalReceipt,
    MaintenanceControl,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct TranscriptAnnotation {
    pub entry_id: String,
    pub classification: TranscriptClassification,
}

#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq, clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum InputMode {
    Steer,
    #[value(name = "queue", aliases = ["follow_up", "follow-up"])]
    FollowUp,
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Deserialize,
    Serialize,
    JsonSchema,
    TS,
    clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    #[default]
    Semantic,
    Keyword,
    Literal,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum HistoryProvider {
    Codex,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ImportedConversation {
    pub source: HistoryProvider,
    pub thread: HistoryThread,
    pub conversation_id: String,
    pub adopted_task_id: Option<TaskId>,
    pub complete: bool,
    pub gaps: Vec<HistoryGap>,
}

/// Coverage metadata for discovery and status reads, never an import record.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ImportedConversationSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub host_id: Option<String>,
    pub source: HistoryProvider,
    pub thread: HistoryThread,
    pub conversation_id: String,
    pub adopted_task_id: Option<TaskId>,
    pub complete: bool,
    /// Bounded diagnostic examples. Full diagnostics remain in the import record.
    #[ts(type = "ReadonlyArray<import(\"./HistoryGap.js\").HistoryGap>")]
    pub gaps: Vec<HistoryGap>,
    /// Total retained diagnostics. Older producers omit this and send all gaps,
    /// so absence means the supplied array length is the full count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub gap_count: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct HistoryImportBatch {
    pub host_id: String,
    pub thread: HistoryThread,
    pub items: Vec<HistoryItem>,
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub resume_cursor: Option<String>,
    pub gaps: Vec<HistoryGap>,
    pub complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub source_exhausted: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub retry_pages: Option<Vec<HistoryRetryPage>>,
}

/// An opaque native page locator and the unresolved asset items on that page.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct HistoryRetryPage {
    pub cursor: Option<String>,
    pub gaps: Vec<HistoryGap>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct HistoryImportReceipt {
    pub conversation: ImportedConversation,
    pub added_items: u32,
    pub existing_items: u32,
    pub entry_ids: Vec<String>,
    pub watermark: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum ImportPhase {
    Discovering,
    Importing,
    Indexing,
    Complete,
    Partial,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct ImportProgress {
    pub phase: ImportPhase,
    pub host_id: Option<String>,
    pub threads_seen: u32,
    pub threads_imported: u32,
    pub threads_unchanged: u32,
    pub items_added: u32,
    pub items_unchanged: u32,
    pub assets_saved: u32,
    pub gap_count: u32,
    pub gaps: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct SavedMatch {
    pub conversation_id: String,
    pub title: String,
    pub excerpt: String,
    pub entry_ids: Vec<String>,
    pub score: f64,
    pub task_id: Option<TaskId>,
    pub imported: Option<ImportedConversationSummary>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkerPresence {
    Pending,
    Present { running: bool },
    MissingSession,
    MissingTerminal,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ModelActivity {
    Thinking { text: String },
    ToolStarted { call_id: String, name: String },
    ToolFinished { call_id: String, name: String },
    Compaction { active: bool, failed: bool },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    AuthenticationRequired,
    AuthenticationFailed,
    ProviderUnavailable,
    CoordinatorUnavailable,
    StorageUnavailable,
    Internal,
}

#[cfg(test)]
mod tests {
    use crate::protocol::{
        HistoryMessage, HistoryProvider, HistoryRole, ImportedConversation,
        ImportedConversationSummary, RuntimeCommand, SearchMode, TaskRecord, TaskWorkflow,
        ToolHistory, ToolStatus,
    };

    fn retained_task() -> TaskRecord {
        serde_json::from_str(
            r#"{
                "id":"11111111-1111-4111-8111-111111111111",
                "conversation_id":"retained",
                "title":"Parcel work",
                "outcome":"Reconcile one parcel",
                "summary":"",
                "state":{"state":"open"},
                "worker":{"state":"unassigned"},
                "sources":[{"provider":"google","account":"mailbox","thread_id":"parcel-mail"}],
                "pending":[],
                "agents":[],
                "updated_at":1
            }"#,
        )
        .unwrap()
    }

    #[test]
    fn retained_tasks_without_workflow_provenance_remain_readable() {
        let task = retained_task();
        assert!(task.workflow.is_none());
        let restored: TaskRecord =
            serde_json::from_slice(&serde_json::to_vec(&task).unwrap()).unwrap();
        assert!(restored.workflow.is_none());
        assert_eq!(restored.id, task.id);
        assert_eq!(restored.sources[0].thread_id, "parcel-mail");
    }

    #[test]
    fn direct_job_requests_preserve_optional_current_input() {
        let legacy: RuntimeCommand = serde_json::from_str(
            r#"{"type":"run_job","job_id":"example-review","schedule_id":null,"request_id":"legacy"}"#,
        )
        .unwrap();
        assert!(matches!(legacy, RuntimeCommand::RunJob { input: None, .. }));
        let requested: RuntimeCommand = serde_json::from_str(
            r#"{"type":"run_job","job_id":"example-review","schedule_id":null,
                "request_id":"direct","input":"Review only the newly arrived mail."}"#,
        )
        .unwrap();
        let restored: RuntimeCommand =
            serde_json::from_slice(&serde_json::to_vec(&requested).unwrap()).unwrap();
        assert!(
            matches!(restored, RuntimeCommand::RunJob { input: Some(input), .. }
            if input == "Review only the newly arrived mail.")
        );
    }

    #[test]
    fn workflow_work_preserves_its_job_snapshot_without_claiming_job_source_ownership() {
        let mut task = retained_task();
        let job = serde_json::from_str(
            r#"{
                "id":"delivery-review",
                "title":"Delivery review",
                "prompt":"Reconcile the captured parcel only.",
                "model":{"provider":"openai","model_id":"fixture","reasoning":"high","fast":false},
                "priority":"critical",
                "timezone":"Etc/UTC",
                "schedules":[],
                "revision":"captured-revision",
                "cwd":"/workspace/example"
            }"#,
        )
        .unwrap();
        let owner_task_id = "22222222-2222-4222-8222-222222222222".parse().unwrap();
        task.workflow = Some(TaskWorkflow {
            job,
            owner_task_id,
            work_key: "parcel:carrier:tracking".into(),
        });
        let restored: TaskRecord =
            serde_json::from_slice(&serde_json::to_vec(&task).unwrap()).unwrap();
        let workflow = restored.workflow.unwrap();
        assert_eq!(
            workflow.owner_task_id.to_string(),
            "22222222-2222-4222-8222-222222222222"
        );
        assert_eq!(workflow.work_key, "parcel:carrier:tracking");
        assert_eq!(workflow.job.id.as_str(), "delivery-review");
        assert_eq!(workflow.job.prompt, "Reconcile the captured parcel only.");
        assert_eq!(workflow.job.model.model_id, "fixture");
        assert_eq!(
            workflow.job.model.reasoning,
            Some(crate::models::Reasoning::High)
        );
        assert_eq!(workflow.job.priority, crate::jobs::JobPriority::Critical);
        assert_eq!(workflow.job.revision, "captured-revision");
        assert_eq!(workflow.job.cwd, "/workspace/example");
        assert_eq!(restored.sources.len(), 1);
        assert_eq!(restored.sources[0].provider, "google");
        assert_eq!(restored.sources[0].thread_id, "parcel-mail");
    }

    #[test]
    fn import_coverage_summary_preserves_legacy_fields_and_accepts_absent_counts() {
        let record = ImportedConversation {
            source: HistoryProvider::Codex,
            thread: crate::history::HistoryThread {
                id: "retained-thread".into(),
                title: "Retained discussion".into(),
                cwd: "/example".into(),
                created_at: 1,
                updated_at: 2,
                forked_from_id: None,
                parent_thread_id: None,
                version: "one".into(),
                version_reliable: true,
                archived: true,
            },
            conversation_id: "retained-conversation".into(),
            adopted_task_id: None,
            complete: false,
            gaps: vec![crate::history::HistoryGap {
                code: crate::history::HistoryGapCode::Missing,
                item_id: Some("retained-item".into()),
                message: "Original evidence is unavailable".into(),
            }],
        };
        let mut summary: ImportedConversationSummary =
            serde_json::from_slice(&serde_json::to_vec(&record).unwrap()).unwrap();
        assert_eq!(
            summary.gap_count, None,
            "Legacy producers sent every gap without a count"
        );
        assert_eq!(summary.gaps.len(), record.gaps.len());
        summary.gap_count = Some(2500);
        let legacy: ImportedConversation =
            serde_json::from_slice(&serde_json::to_vec(&summary).unwrap()).unwrap();
        assert_eq!(legacy.thread.id, record.thread.id);
        assert_eq!(legacy.conversation_id, record.conversation_id);
        assert!(!legacy.complete);
        assert_eq!(legacy.gaps[0].item_id, record.gaps[0].item_id);
    }

    #[test]
    fn import_embedding_host_is_optional_and_round_trips() {
        let old: RuntimeCommand =
            serde_json::from_str(r#"{"type":"import_codex","hosts":[]}"#).unwrap();
        assert!(matches!(
            old,
            RuntimeCommand::ImportCodex {
                embedding_host: None,
                ..
            }
        ));
        let command = RuntimeCommand::ImportCodex {
            hosts: vec!["archive".into()],
            embedding_host: Some("workstation".into()),
        };
        let decoded: RuntimeCommand =
            serde_json::from_slice(&serde_json::to_vec(&command).unwrap()).unwrap();
        assert!(
            matches!(decoded, RuntimeCommand::ImportCodex { hosts, embedding_host: Some(host) }
            if hosts == ["archive"] && host == "workstation")
        );
    }

    #[test]
    fn existing_environment_reads_do_not_request_machine_probes() {
        let command: RuntimeCommand = serde_json::from_str(r#"{"type":"environment"}"#).unwrap();
        assert!(matches!(
            command,
            RuntimeCommand::Environment { telemetry: false }
        ));
        assert_eq!(
            serde_json::to_string(&command).unwrap(),
            r#"{"type":"environment"}"#
        );
        let command: RuntimeCommand =
            serde_json::from_str(r#"{"type":"environment","telemetry":true}"#).unwrap();
        assert!(matches!(
            command,
            RuntimeCommand::Environment { telemetry: true }
        ));
    }

    #[test]
    fn old_history_without_tool_metadata_and_new_tool_identity_share_the_wire_contract() {
        let legacy: HistoryMessage = serde_json::from_str(
            r#"{"entry_id":"saved","role":"assistant","text":"Older response","continuation":false}"#,
        ).unwrap();
        assert!(matches!(legacy.role, HistoryRole::Assistant));
        assert!(legacy.tool.is_none());
        assert!(!legacy.final_chunk);
        let message = HistoryMessage {
            notice_origin: None,
            presentation: None,
            attachments: None,
            entry_id: "result".into(),
            role: HistoryRole::Tool,
            text: "check failed".into(),
            continuation: false,
            final_chunk: true,
            tool: Some(ToolHistory {
                call_id: "native-call".into(),
                name: "check".into(),
                status: ToolStatus::Failed,
            }),
        };
        let decoded: HistoryMessage =
            serde_json::from_slice(&serde_json::to_vec(&message).unwrap()).unwrap();
        assert_eq!(decoded.tool, message.tool);
        assert!(matches!(decoded.role, HistoryRole::Tool));
        assert!(decoded.final_chunk);
    }

    #[test]
    fn history_search_mode_defaults_and_rejects_unknown_values() {
        let command: RuntimeCommand =
            serde_json::from_str(r#"{"type":"search_history","query":"saved context","limit":8}"#)
                .unwrap();
        assert!(matches!(
            command,
            RuntimeCommand::SearchHistory {
                mode: SearchMode::Semantic,
                ..
            }
        ));
        let command: RuntimeCommand = serde_json::from_str(
            r#"{"type":"search_history","query":"ERR_FIXTURE","limit":8,"mode":"keyword"}"#,
        )
        .unwrap();
        assert!(matches!(
            command,
            RuntimeCommand::SearchHistory {
                mode: SearchMode::Keyword,
                ..
            }
        ));
        let literal: RuntimeCommand = serde_json::from_str(
            r#"{"type":"search_history","query":"distinct name","limit":8,"mode":"literal"}"#,
        )
        .unwrap();
        assert!(matches!(
            literal,
            RuntimeCommand::SearchHistory {
                mode: SearchMode::Literal,
                ..
            }
        ));
        assert!(
            serde_json::from_str::<RuntimeCommand>(
                r#"{"type":"search_history","query":"saved context","limit":8,"mode":"unknown"}"#,
            )
            .is_err()
        );
    }
}
