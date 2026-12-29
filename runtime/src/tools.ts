import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { MAX_PENDING_HOST_CALLS } from "./generated/host-limits.js";
import { MAX_ATTACHMENTS } from "./generated/attachment-limits.js";
import { awaitWithContext, BACKGROUND_CONTEXT, type Context } from "@earendil-works/chord/context";
import { Type } from "typebox";
import { Check } from "typebox/value";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID, type Extension, type Harness, type ToolExecutionResult } from "@earendil-works/pi-durable";
import { DEFAULT_MODEL } from "./models.js";
import { agentPresentation, commandPresentation, outputPreview, type MessageContent } from "./message-presentation.js";
import type { ToolCall } from "@earendil-works/pi-ai";
import type { TaskRecord } from "./generated/TaskRecord.js";
import type { SourceRef } from "./generated/SourceRef.js";
import type { TaskOutcomeState } from "./generated/TaskOutcomeState.js";
import type { TaskAgentRecord } from "./generated/TaskAgentRecord.js";
import { recordDelegation } from "./delegation.js";
import type { ModelSelection } from "./generated/ModelSelection.js";
import type { HostCommand } from "./generated/HostCommand.js";
import type { HostResult } from "./generated/HostResult.js";
import type { WorkerHost } from "./generated/WorkerHost.js";
import type { SearchMode } from "./generated/SearchMode.js";
import type { DelegationDecision } from "./generated/DelegationDecision.js";
import type { InputMode } from "./generated/InputMode.js";
import type { TaskMessageSender } from "./generated/TaskMessageSender.js";
import { TaskError, TaskStore, type HostCall, type SearchQuery } from "./tasks.js";
import { importedSummary } from "./history.js";
import { withHistoryLookup } from "./history-lookup.js";
import type { BackgroundScheduler } from "./background.js";

export type Execution = { browserAccess?: import("./browser-traffic.js").BrowserAccess; model?: ModelSelection; cwd: string; hosts: WorkerHost[]; default_host?: WorkerHost | null; call: HostCall; role?: "worker" | "triage" | "review";
  origin_host_id?: string | null; connectedHosts?: () => Promise<WorkerHost[]>;
  search?: SearchQuery;
  project?: () => Promise<HostResult>;
  notify?: (task: string | null, text: string) => void };
/** A conversation can execute only through its currently attached CLI client. */
export class Executions {
  private readonly attached = new Map<string, Execution>();
  private readonly recovering = new Map<string, { ready: Promise<void>; attached(): void }>();
  /** Reserve live native inputs before any API can resume the reopened Harness. */
  async prepareRecovery(session: Harness): Promise<void> {
    const inspection = await session.inspect(BACKGROUND_CONTEXT);
    for (const submission of inspection.submissions) {
      if (submission.type === "input" && (submission.status === "queued" || submission.status === "placed")) {
        this.expect(submission.conversationId.toString());
      }
    }
  }
  expect(id: string): void {
    if (this.attached.has(id) || this.recovering.has(id)) return;
    let attached = () => {};
    const ready = new Promise<void>((resolve) => { attached = resolve; });
    this.recovering.set(id, { ready, attached });
  }
  async ready(id: string, context: Context): Promise<Execution> {
    const recovering = this.recovering.get(id);
    if (recovering !== undefined) await awaitWithContext(recovering.ready, context);
    return this.get(id);
  }
  bind(id: string, execution: Execution): () => void {
    if (this.attached.has(id)) throw new TaskError("This conversation already has an execution client");
    this.attached.set(id, execution);
    const recovering = this.recovering.get(id);
    this.recovering.delete(id); recovering?.attached();
    return () => { if (this.attached.get(id) === execution) this.attached.delete(id); };
  }
  get(id: string): Execution {
    const execution = this.attached.get(id);
    if (execution === undefined) throw new TaskError("The execution client is disconnected; attach the task to continue");
    return execution;
  }
  async sender(tasks: TaskStore, id: string): Promise<TaskMessageSender> {
    // Source triage is coordinator-owned, but has its own native conversation.
    return this.get(id).role === "triage" ? { type: "coordinator", conversation_id: id } : tasks.messageSender(id);
  }
  async hosts(id: string): Promise<WorkerHost[]> {
    const execution = this.get(id);
    execution.hosts = await execution.connectedHosts?.() ?? execution.hosts;
    return execution.hosts;
  }
  search(id: string): SearchQuery | undefined { return this.attached.get(id)?.search; }
  async searchWhenReady(id: string, context: Context): Promise<SearchQuery | undefined> {
    const search = this.search(id);
    if (search || !this.recovering.has(id)) return search;
    return (await this.ready(id, context)).search;
  }
  role(id: string): Execution["role"] { return this.attached.get(id)?.role; }
  model(id: string): ModelSelection | undefined { return this.attached.get(id)?.model; }
  setModel(id: string, model: ModelSelection): void {
    const execution = this.attached.get(id);
    if (execution !== undefined) execution.model = { ...model };
  }
}

function output(value: unknown, isError = false): ToolExecutionResult {
  return { output: [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value) ?? "" }], isError };
}

/** Review context is a bounded view; canonical source identities stay complete. */
export function reviewSourceReferences(sources: readonly SourceRef[]) {
  const selected: SourceRef[] = []; let bytes = 0;
  for (const source of sources) {
    const size = Buffer.byteLength(JSON.stringify(source));
    if (selected.length >= 64 || bytes + size > 8192) break;
    selected.push({ ...source }); bytes += size;
  }
  return { sources: selected, source_count: sources.length, sources_complete: selected.length === sources.length };
}

export function reviewTaskState(state: TaskOutcomeState): { state: TaskOutcomeState; state_complete: boolean };
export function reviewTaskState(state: TaskRecord["state"]): { state: TaskRecord["state"]; state_complete: boolean };
export function reviewTaskState(state: TaskRecord["state"] | TaskOutcomeState): { state: TaskRecord["state"] | TaskOutcomeState; state_complete: boolean };
export function reviewTaskState(state: TaskRecord["state"] | TaskOutcomeState): { state: TaskRecord["state"] | TaskOutcomeState; state_complete: boolean } {
  if (state.state === "waiting") return { state: { ...state, actor: state.actor.slice(0, 4000),
    next_check: state.next_check?.slice(0, 4000) ?? null }, state_complete: state.actor.length <= 4000 && (state.next_check?.length ?? 0) <= 4000 };
  if (state.state === "resolved") return { state: { ...state, evidence: state.evidence.slice(0, 4000) }, state_complete: state.evidence.length <= 4000 };
  if (state.state === "failed") return { state: { ...state, reason: state.reason.slice(0, 4000) }, state_complete: state.reason.length <= 4000 };
  return { state, state_complete: true };
}

export function reviewTaskStatus(task: TaskRecord) {
  return { id: task.id, conversation_id: task.conversation_id, title: task.title.slice(0, 4000), title_complete: task.title.length <= 4000,
    ...reviewTaskState(task.state),
    outcome: task.outcome.slice(0, 4000), outcome_complete: task.outcome.length <= 4000,
    summary: task.summary.slice(-4000), summary_complete: task.summary.length <= 4000,
    worker: { state: task.worker.state }, ...reviewSourceReferences(task.sources),
    pending: task.pending.slice(0, 32).map(input => ({ id: input.id })),
    pending_count: task.pending.length, pending_complete: task.pending.length <= 32, agent_count: task.agents.length };
}
function conversationTaskStatus(task: TaskRecord | TaskAgentRecord) {
  const state = task.state;
  return { id: task.id, conversation_id: task.conversation_id, title: task.title.slice(0, 4000), title_complete: task.title.length <= 4000,
    summary: task.summary.slice(-4000), summary_complete: task.summary.length <= 4000,
    ...(state.state === "done" ? { state, state_complete: true } : reviewTaskState(state)), updated_at: task.updated_at };
}
function agentOutput(name: string, args: ToolCall["arguments"], sender: string, value: TaskRecord | TaskAgentRecord[], targetAgentId?: string): ToolExecutionResult {
  const details: MessageContent = { role: "tool", text: "", presentation: agentPresentation({ name, arguments: args }, sender, value, targetAgentId) };
  return { ...output(value), details };
}
function hostOutput(result: HostResult) {
  return output(result, result.type === "failed" ||
    (result.type === "process" && result.exit_code !== 0));
}
const source = Type.Object({ provider: Type.String(), account: Type.String(), thread_id: Type.String() });
const attachmentIds = Type.Optional(Type.Array(Type.String(), { maxItems: MAX_ATTACHMENTS }));
const inputModes = { steer: "steer", follow_up: "follow_up" } satisfies Record<InputMode, InputMode>;
const taskState = Type.Union([
  Type.Object({ state: Type.Literal("open") }),
  Type.Object({ state: Type.Literal("waiting"), actor: Type.String({ minLength: 1 }),
    next_check: Type.Union([Type.String(), Type.Null()]) }),
  Type.Object({ state: Type.Literal("resolved"), evidence: Type.String({ minLength: 1 }) }),
]);

export class HostRequests {
  private readonly cancelled = new Set<number>();
  private readonly pending = new Map<string, {
    request: number; resolve: (value: HostResult) => void; reject: (error: Error) => void;
    timer: ReturnType<typeof setTimeout>; cancelled: boolean; cancellable: boolean; dispose(): void;
  }>();
  constructor(private readonly emit: (request: number, call: string, command: HostCommand) => void,
    private readonly cancel: (request: number, call: string) => void = () => {}) {}
  call(request: number, command: HostCommand, signal?: AbortSignal): Promise<HostResult> {
    if (signal?.aborted) return Promise.reject(new TaskError("This actor stopped before the host operation started"));
    if (this.cancelled.has(request)) return Promise.reject(new TaskError("This turn was interrupted before the host operation started"));
    if (this.pending.size >= MAX_PENDING_HOST_CALLS) return Promise.reject(new TaskError("Too many pending host operations"));
    const call = randomUUID();
    return new Promise<HostResult>((resolve, reject) => {
      const aborted = () => this.cancelCall(call);
      const dispose = () => signal?.removeEventListener("abort", aborted);
      let operation = command;
      while (operation.type === "on_node") operation = operation.command;
      const timeout = operation.type === "exec" ? operation.timeout_seconds * 1000 + 10_000
        : operation.type === "browser" ? 170_000
        : operation.type === "background" && operation.request.type === "poll_sources" ? 930_000
        : operation.type === "history" ? 930_000 : operation.type === "embed" ? 330_000
        : operation.type.startsWith("resource_") ? 310_000 : 30_000;
      const timer = setTimeout(() => {
        this.pending.delete(call); dispose();
        reject(new TaskError("The execution client did not confirm the operation; inspect its state before retrying"));
      }, timeout);
      this.pending.set(call, { request, resolve, reject, timer, cancelled: false, cancellable: operation.type === "embed", dispose });
      signal?.addEventListener("abort", aborted, { once: true });
      try { this.emit(request, call, command); }
      catch {
        clearTimeout(timer);
        this.pending.delete(call); dispose();
        reject(new TaskError("The execution client could not be reached"));
      }
    });
  }
  reply(request: number, call: string, result: HostResult): boolean {
    const pending = this.pending.get(call);
    if (pending === undefined || pending.request !== request) return false;
    clearTimeout(pending.timer);
    this.pending.delete(call); pending.dispose();
    pending.resolve(result);
    return true;
  }
  cancelRequest(request: number): void {
    this.cancelled.add(request);
    for (const [call, pending] of this.pending) {
      if (pending.request === request) this.cancelCall(call);
    }
  }
  private cancelCall(call: string): void {
    const pending = this.pending.get(call);
    if (pending === undefined || pending.cancelled) return;
    pending.cancelled = true;
    this.cancel(pending.request, call);
    // External effects retain their pending receipt until the host drains them.
    // Embedding is read-only and can release its caller immediately.
    if (pending.cancellable) {
      clearTimeout(pending.timer); this.pending.delete(call); pending.dispose();
      pending.reject(new TaskError("History embedding was interrupted"));
    }
  }
  resumeRequest(request: number): void { this.cancelled.delete(request); }
  finish(request: number): void {
    this.cancelled.delete(request);
    for (const [call, pending] of this.pending) {
      if (pending.request !== request) continue;
      clearTimeout(pending.timer);
      this.pending.delete(call); pending.dispose();
      pending.reject(new TaskError("The execution request ended before the host operation completed"));
    }
  }
}

/** Job definitions stay in the scheduler; tools only expose its typed control API. */
export function createJobTools(jobs: BackgroundScheduler, executions: Executions): Extension {
  function control(id: string): void {
    const execution = executions.get(id);
    if (execution.role === "worker" || (id !== ROOT_CONVERSATION_ID.toString() && execution.role !== "triage")) {
      throw new TaskError("Job control belongs to the main conversation or coordinator triage");
    }
  }
  return defineExtension({ name: "job-control", tools: [
    defineTool({ name: "list_jobs", replay: "safe", description: "List configured jobs by readable ID, schedule IDs, next times and errors. Read one job for its full instructions.",
      parameters: Type.Object({}), async execute(_args, api) {
        control(api.conversationId.toString());
        return output((await jobs.listJobs()).map(({ job, schedules }) => ({ id: job.id, title: job.title,
          schedules: schedules.map((schedule) => ({ id: schedule.schedule_id, next_at: schedule.next_at, error: schedule.error })) })));
      } }),
    defineTool({ name: "read_job", replay: "safe", description: "Read one configured job's full instructions, model, schedules and current timing.",
      parameters: Type.Object({ job_id: Type.String({ minLength: 1 }) }), async execute(args, api) {
        control(api.conversationId.toString()); return output(await jobs.getJob(args.job_id));
      } }),
    defineTool({ name: "run_job", replay: "safe", description: "Admit one immediate run of a configured job and return its durable task ID. Choose a schedule when the job has several. Read the task to follow progress; admission is not completion.",
      parameters: Type.Object({ job_id: Type.String({ minLength: 1 }), schedule_id: Type.Optional(Type.String({ minLength: 1 })),
        input: Type.Optional(Type.String({ maxLength: 16000 })),
        notify: Type.Optional(Type.Boolean({ description: "Forward the final result only if the user specifically asked for a report. Runs are private by default." })) }),
      async execute(args, api, context) {
        control(api.conversationId.toString());
        const request_id = await api.memo("job_run_request", randomUUID(), context);
        return output(await jobs.runJob({ type: "run_job", job_id: args.job_id, schedule_id: args.schedule_id ?? null, request_id,
          ...(args.input === undefined ? {} : { input: args.input }), ...(args.notify ? { notify: true } : {}) }));
      } }),
  ] });
}

export function createAppTools(tasks: TaskStore, executions: Executions, jobs?: () => BackgroundScheduler): {
  host: Extension; main: Extension; worker: Extension;
} {
  async function workflowRequest(task: TaskRecord, input: string, requestId: string, attachments: string[] | undefined) {
    const owners = task.sources.filter(source => source.provider === "scheduled_jobs" && source.account === "local");
    if (owners.length === 0) return undefined;
    const job = owners[0];
    if (owners.length !== 1 || job === undefined) throw new TaskError("Choose the exact configured workflow");
    if (attachments !== undefined && attachments.length > 0) throw new TaskError("Use a separate task for attachment work; workflow requests need current text evidence");
    if (jobs === undefined) throw new TaskError("Run this workflow through the coordinator's run_job control");
    return jobs().runJob({ type: "run_job", job_id: job.thread_id, schedule_id: null, request_id: requestId, input });
  }
  const host = defineExtension({ name: "host-tools", tools: [
    defineTool({ name: "read_attachment", replay: "safe", description: "Read a user attachment by its stable attachment ID. Images use native image content; original files are materialized privately on this actor's execution host. Pass attachment IDs with delegation when another agent needs the files.",
      parameters: Type.Object({ id: Type.String() }), async execute(args, api) {
        const prepared = await tasks.openAttachment(args.id, executions.get(api.conversationId.toString()).call);
        return { output: typeof prepared.content === "string" ? [{ type: "text", text: prepared.content }] : prepared.content };
      } }),
    defineTool({ name: "exec", description: "Run a program and literal arguments. Main defaults to the coordinator; workers default to their owning host. Name a connected host for another machine.",
      parameters: Type.Object({ program: Type.String({ minLength: 1 }), args: Type.Array(Type.String()),
        cwd: Type.Optional(Type.String()), host: Type.Optional(Type.String()), timeout_seconds: Type.Optional(Type.Integer({ minimum: 1, maximum: 65535 })) }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString());
        const hosts = await executions.hosts(api.conversationId.toString());
        const chosen = args.host === undefined ? undefined : hosts.find((host) => host.host_id === args.host || host.name === args.host);
        if (args.host !== undefined && chosen === undefined) throw new TaskError("Choose a connected worker host.");
        const command: HostCommand = { type: "exec", program: args.program, args: args.args,
          sender_conversation_id: api.conversationId.toString(),
          cwd: args.cwd ?? chosen?.cwd ?? execution.default_host?.cwd ?? execution.cwd, timeout_seconds: args.timeout_seconds ?? 900 };
        const result = await execution.call(chosen?.host_id === null || chosen?.host_id === undefined ? command
          : { type: "on_node", host_id: chosen.host_id, command });
        const body = result.type === "process" ? [result.stdout, result.stderr, ...(result.truncated ? ["[Output truncated by host]"] : [])]
          .filter((part) => part.length > 0).join("\n") : result.type === "failed" ? result.message : "";
        // Pi bounds model output before persisting it. UI details keep a safe,
        // self-contained preview even when that truncates the legacy JSON.
        const details: MessageContent = { role: "tool", text: outputPreview(body),
          presentation: { ...commandPresentation(args.program, args.args), exit_code: result.type === "process" ? result.exit_code : null } };
        return { ...hostOutput(result), details };
      } }),
    defineTool({ name: "read_context", replay: "safe", description: "Read a bounded file from a named shared context repository on the coordinator.",
      parameters: Type.Object({ repository_id: Type.String(), path: Type.String(),
        offset: Type.Optional(Type.Integer({ minimum: 0, maximum: 0xffff_ffff })),
        limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 262_144 })) }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString()); await tasks.context(args.repository_id);
        return hostOutput(await execution.call({ type: "read_context", repository_id: args.repository_id, path: args.path,
          offset: args.offset ?? 0, limit: args.limit ?? 64_000 }));
      } }),
    defineTool({ name: "search_context", replay: "safe", description: "Search a named shared context repository on the coordinator; returns bounded file paths and matching lines.",
      parameters: Type.Object({ repository_id: Type.String(), query: Type.String({ minLength: 1 }),
        path: Type.Optional(Type.String()), limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 100 })) }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString()); await tasks.context(args.repository_id);
        return hostOutput(await execution.call({ type: "search_context", repository_id: args.repository_id, path: args.path ?? null,
          query: args.query, limit: args.limit ?? 20 }));
      } }),
    defineTool({ name: "read_file", description: "Read a bounded part of a file on the attached host; offset and limit are bytes.",
      replay: "safe", parameters: Type.Object({ path: Type.String(),
        offset: Type.Optional(Type.Integer({ minimum: 0, maximum: 0xffff_ffff })),
        limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 262_144 })) }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString());
        return hostOutput(await execution.call({
          type: "read_file", path: resolve(execution.default_host?.cwd ?? execution.cwd, args.path), offset: args.offset ?? 0, limit: args.limit ?? 64_000,
        }));
      } }),
    defineTool({ name: "write_file", description: "Write a UTF-8 file on the attached host.",
      parameters: Type.Object({ path: Type.String(), content: Type.String() }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString());
        return hostOutput(await execution.call({ type: "write_file", ...args, path: resolve(execution.default_host?.cwd ?? execution.cwd, args.path) }));
      } }),
    defineTool({ name: "edit_file", description: "Replace one exact occurrence in a UTF-8 file on the attached host.",
      parameters: Type.Object({ path: Type.String(), old: Type.String({ minLength: 1 }), new: Type.String() }),
      async execute(args, api) {
        const execution = executions.get(api.conversationId.toString());
        return hostOutput(await execution.call({ type: "edit_file", ...args, path: resolve(execution.default_host?.cwd ?? execution.cwd, args.path) }));
      } }),
  ] });
  const record = defineTool({ name: "record_task", description: "Save verified progress and the next actor/check or concrete resolution evidence. A recurring job owns its routine passes; use next_check:null rather than scheduling the same pass again.",
    parameters: Type.Object({ task_id: Type.Optional(Type.String()), summary: Type.String(), state: taskState,
      independent_check: Type.Optional(Type.Boolean({ description: "True only for a separate case-specific deadline that needs its own check even when a regular pass is scheduled at the same time." })),
      sources: Type.Optional(Type.Array(source)),
      remove_sources: Type.Optional(Type.Array(source, { description: "Remove only exact source references verified stale. Other references and history stay intact. First relink or dismiss every event/version still linked to this task; never add and remove the same reference." })),
      reconciles_input: Type.Optional(Type.String({ minLength: 1,
        description: "Exact unanswered input request ID reconciled by this recovery turn. Verify prior effects first; this does not resolve ongoing work." })) }),
    async execute(args, api) {
      const execution = executions.get(api.conversationId.toString());
      const task = args.task_id === undefined
        ? (await tasks.list()).find((task) => task.conversation_id === api.conversationId.toString())
        : await tasks.get(args.task_id);
      if (task === undefined) throw new TaskError("No task owns this conversation");
      if (task.conversation_id !== api.conversationId.toString() && api.conversationId !== ROOT_CONVERSATION_ID && execution.role !== "triage") {
        throw new TaskError("A worker can update only its own task");
      }
      if (args.state.state === "waiting" && args.state.next_check !== null && !Number.isFinite(Date.parse(args.state.next_check))) {
        throw new TaskError("The next check must be an ISO timestamp or null");
      }
      const recorded = await tasks.record(task.id, args, { conversation_id: api.conversationId.toString(),
        call_id: api.callId, native_task_id: api.taskId,
        settled: api.conversationId === ROOT_CONVERSATION_ID || execution.role === "triage" });
      return output({ id: recorded.id, conversation_id: recorded.conversation_id, state: recorded.state,
        updated_at: recorded.updated_at } satisfies Pick<TaskRecord, "id" | "conversation_id" | "state" | "updated_at">);
    } });
  const findOwners = defineTool({ name: "find_task_owners", replay: "safe",
    description: "Find existing tasks by exact original provider, account and thread ID without searching history. Prefer this for relayed alerts. Read the owner's decisions and verify current replies at the original service. No match does not prove no reply.",
    parameters: Type.Object({ source }),
    async execute(args) {
      const matches = await tasks.findBySources([args.source], 7);
      return output({ tasks: matches.slice(0, 6).map(conversationTaskStatus), more: matches.length > 6 });
    } });
  const searchModes = { semantic: "semantic", keyword: "keyword", literal: "literal" } satisfies Record<SearchMode, SearchMode>;
  const searchTask = defineTool({ name: "search_tasks", description: "Read-only search for related tasks and imported conversations. For a distinctive place, name, identifier or wording from a source, try literal mode first. It matches all terms without waiting for embeddings. Use semantic for related meaning or keyword for broader word matches. Semantic is the default. Read matching originals for evidence. Gaps indicate partial coverage.",
      replay: "safe", parameters: Type.Object({ query: Type.String(), sources: Type.Optional(Type.Array(source)), mode: Type.Optional(Type.Enum(searchModes)) }),
      async execute(args, api, context) {
        return output(await withHistoryLookup(api, context, async lookupContext => {
          const search = await executions.searchWhenReady(api.conversationId.toString(), lookupContext);
          return tasks.find(args.query, args.sources ?? [], 8, search, args.mode, lookupContext.abortSignal);
        }));
      } });
  const readTaskParameters = Type.Object({ task_id: Type.Optional(Type.String()), conversation_id: Type.Optional(Type.String()), agent_id: Type.Optional(Type.String()),
    include_history: Type.Boolean({ description: "False for task or conversation status; true to include history or exact entry evidence." }),
    entry_ids: Type.Optional(Type.Array(Type.String(), { minItems: 1, maxItems: 16 })), offset: Type.Optional(Type.Integer({ minimum: 0 })) });
  const readTask = defineTool({ name: "read_task", description: "Read task or conversation state. Set include_history:false for status checks; true for original turns or exact entry_ids before acting on their evidence.",
      replay: "safe", parameters: readTaskParameters,
      prepareArguments(value) {
        // Saved calls predate the explicit history choice and requested history.
        const prepared = typeof value === "object" && value !== null && !Array.isArray(value) && !("include_history" in value)
          ? { ...value, include_history: true } : value;
        if (!Check(readTaskParameters, prepared)) throw new TaskError("Invalid task read arguments");
        return prepared;
      },
      async execute(args, api) {
        if ((args.task_id === undefined) === (args.conversation_id === undefined)) throw new TaskError("Choose a task_id or conversation_id");
        // An already checkpointed call resumes without prepareArguments.
        const includeHistory = args.include_history !== false;
        if (args.conversation_id !== undefined) {
          if (args.agent_id !== undefined) throw new TaskError("A conversation already identifies its exact history");
          const owner = await tasks.findOwner(args.conversation_id);
          const imported = await tasks.saved(args.conversation_id);
          return output({ conversation_id: args.conversation_id, imported: imported === undefined ? null : importedSummary(imported),
            task: owner === undefined ? undefined : conversationTaskStatus(owner.task),
            agent: owner?.agent === undefined ? undefined : conversationTaskStatus(owner.agent),
            history: includeHistory && args.entry_ids === undefined ? await tasks.readConversation(args.conversation_id) : undefined,
            originals: includeHistory && args.entry_ids !== undefined ? await tasks.originals(args.conversation_id, args.entry_ids, args.offset) : undefined });
        }
        if (args.task_id === undefined) throw new TaskError("Choose a task");
        const task = await tasks.get(args.task_id), role = executions.role(api.conversationId.toString());
        return output({ task: role === "triage" || role === "review" ? reviewTaskStatus(task) : task,
          history: includeHistory ? await tasks.history(args.task_id, 120_000, args.agent_id) : undefined });
      } });
  const main = defineExtension({ name: "task-main", tools: [findOwners, searchTask, readTask,
    defineTool({ name: "revoke_allocation", description: "Cancel one exact unresolved new allocation with no known Rex session. Preserves input and history; known sessions must be reconciled.",
      parameters: Type.Object({ task_id: Type.String(), allocation_id: Type.String(), agent_id: Type.Optional(Type.String()) }),
      async execute(args) { return output(await tasks.revokeAllocation(args.task_id, args.allocation_id, args.agent_id)); } }),
    defineTool({ name: "delegate_task", description: "Queue an input on the existing native task by task_id or conversation_id. A separate outcome needs new_task:true and new_task_reason when related work exists.",
      parameters: Type.Object({ task_id: Type.Optional(Type.String()), conversation_id: Type.Optional(Type.String()), input: Type.String({ maxLength: 65536 }), attachments: attachmentIds,
        mode: Type.Optional(Type.Enum(inputModes)),
        title: Type.Optional(Type.String()), outcome: Type.Optional(Type.String()), new_task: Type.Optional(Type.Boolean()),
        new_task_reason: Type.Optional(Type.String({ minLength: 1, maxLength: 500 })), sources: Type.Optional(Type.Array(source)) }),
      async execute(args, api, context) {
        const execution = executions.get(api.conversationId.toString());
        let query: string | null = null;
        let related: Awaited<ReturnType<TaskStore["find"]>> = { matches: [], gaps: [] };
        let action: "reuse" | "create" | "adopt" = "reuse";
        const reason = args.new_task_reason?.trim() || null;
        const mode = args.mode ?? "steer";
        const record = (selection: DelegationDecision["selection"]) => api.commit((tx) => recordDelegation(tx, api.conversationId, {
          actor_conversation_id: api.conversationId.toString(), tool_call_id: api.callId, query,
          candidates: related.matches.map((match) => ({ conversation_id: match.conversation_id, task_id: match.task_id, score: match.score })),
          gaps: related.gaps, selection, input_mode: mode,
        }), context);
        let task;
        if (args.task_id !== undefined && args.conversation_id !== undefined) throw new TaskError("Choose a task_id or conversation_id");
        if (args.conversation_id !== undefined) {
          const saved = await tasks.saved(args.conversation_id);
          if (saved === undefined) throw new TaskError("Choose an imported conversation or existing task");
          if (saved.adopted_task_id !== null) task = await tasks.get(saved.adopted_task_id);
          else {
            const model = execution.default_host?.launch?.model ?? execution.model ?? DEFAULT_MODEL;
            await tasks.inference.preflight(model);
            const id = await api.memo("task_id", randomUUID(), context);
            query = args.input; related = await tasks.find(query, args.sources ?? [], 8, execution.search);
            const evidence = related.matches.find((match) => match.conversation_id === args.conversation_id)?.excerpt ?? await tasks.readConversation(args.conversation_id, 24_000);
            task = await tasks.adopt(args.conversation_id, { id, ...(args.title === undefined ? {} : { title: args.title }),
              outcome: args.outcome ?? args.input, evidence, model, ...(args.sources === undefined ? {} : { sources: args.sources }) });
            action = "adopt";
          }
        } else if (args.task_id === undefined) {
          query = args.input + " " + (args.title ?? ""); related = await tasks.find(query, args.sources ?? [], 8, execution.search);
          if (related.matches.length > 0 && (args.new_task !== true || reason === null)) {
            await record({ kind: "considered" });
            return output({ related_conversations: related.matches, gaps: related.gaps,
              instruction: "Read and continue matching work. For a separate outcome, retry with new_task:true and a concise new_task_reason." });
          }
          if (args.title === undefined || args.outcome === undefined) throw new TaskError("A new task needs a concise title and outcome");
          const model = execution.default_host?.launch?.model ?? execution.model ?? DEFAULT_MODEL;
          await tasks.inference.preflight(model);
          const id = await api.memo("task_id", randomUUID(), context);
          task = await tasks.create({ id, title: args.title, outcome: args.outcome, sources: args.sources ?? [], model });
          action = "create";
        } else task = await tasks.get(args.task_id);
        const workflow = await workflowRequest(task, args.input, await api.memo("workflow_request", randomUUID(), context), args.attachments);
        if (workflow !== undefined) return output(workflow);
        if (task.model === null) { await tasks.selection(task.id, execution.model ?? DEFAULT_MODEL); task = await tasks.get(task.id); }
        if (task.worker.state !== "unassigned") throw new TaskError("This task retains its previous execution owner");
        await record(action === "create" ? { kind: "create", task_id: task.id, conversation_id: task.conversation_id, reason }
          : { kind: action, task_id: task.id, conversation_id: task.conversation_id });
        const inputId = await api.memo("input_id", randomUUID(), context);
        const attachments = await tasks.attachmentRefs(args.attachments);
        const input = { id: inputId, content: args.input, mode, ...(attachments === undefined ? {} : { attachments }),
          sender: await executions.sender(tasks, api.conversationId.toString()) };
        if (execution.role === "triage") await tasks.enqueuePrivate(task.id, input);
        else await tasks.enqueueNative(task.id, input);
        return agentOutput("delegate_task", args, api.conversationId.toString(), await tasks.wakeBackground(task.id));
      } }),
    record,
  ] });
  return { host, main, worker: defineExtension({ name: "background-task-tools", tools: [findOwners, searchTask, readTask, record] }) };
}
