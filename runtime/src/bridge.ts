import { join } from "node:path";
import { AttachmentStore, AttachmentError, validateInput } from "./attachments.js";
import { randomUUID } from "node:crypto";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createRegistry, Harness, LiveDoc, ROOT_CONVERSATION_ID, type Conversation, type Submission } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import type { RuntimeRequest } from "./generated/RuntimeRequest.js";
import type { RuntimeEvent } from "./generated/RuntimeEvent.js";
import type { RuntimeEventKind } from "./generated/RuntimeEventKind.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import { CoordinatorEnvironment, EnvironmentError } from "./environment.js";
import { ConversationModels, ModelError, modelFailureMessage } from "./models.js";
import { ChatGptAuth } from "./auth.js";
import { validRequest, validEvent, errorEvent, invalidHostReply, protocolLines } from "./protocol.js";
import { TaskError, TaskStore, type HostCall } from "./tasks.js";
import { CodexInbox } from "./codex-inbox.js";
import { HistoryStore, importedSummary } from "./history.js";
import { CodexImporter } from "./importer.js";
import { ConversationCatalog } from "./catalog.js";
import { ConversationViews } from "./conversation-views.js";
import { Observation } from "./observation.js";
import { Retrieval } from "./retrieval.js";
import { FeedbackStore } from "./feedback.js";
import { FeedbackDispatcher } from "./feedback-dispatch.js";
import { createGuidance } from "./guidance.js";
import { createAppTools, createJobTools, Executions, HostRequests } from "./tools.js";
import { createToolsets, type Toolsets } from "./toolsets.js";
import { admittedPullRequest, uniqueNativeOwner } from "./source-work.js";
import { createSourceTools, sourceReviewRecord, SourceJournal } from "./sources.js";
import { SourceCollectors, discoverSourceCatalogs } from "./source-collectors.js";
import { SourceReviews } from "./source-review.js";
import { createResourceTools, ResourceStore } from "./resources.js";
import { BrowserStore, createBrowserTools } from "./browser.js";
import { activity, history, toolDetails } from "./transcript.js";
import type { SearchMode } from "./generated/SearchMode.js";
import type { RuntimeCommand } from "./generated/RuntimeCommand.js";
import { conversationSettings } from "./settings.js";
import { createInputOrigins } from "./input_origin.js";
import { watchInputDelivery } from "./input_delivery.js";
import { inspectMainWork, reconcileMainInput, watchMainNotices } from "./main_observation.js";
import { createMainResponsePolicy, MAIN_RESPONSE_INSTRUCTIONS, mainResponse } from "./main_response.js";
import { BackgroundScheduler } from "./background.js";
import { WorkflowProgress } from "./workflow-progress.js";
import { openJobActor, runScheduled } from "./scheduled.js";
import { retirePushDispatcher } from "./notifications.js";
import { annotateTranscript, TranscriptAnnotationError } from "./transcript_visibility.js";
import { DiagnosticsTelemetry } from "./telemetry.js";
import { conversationUsage } from "./usage.js";
import { StartupDiagnostics } from "./startup-diagnostics.js";
import { openConversationDatabase } from "./conversation-database.js";

const VERSION = 1;
// Rust's FrameReader applies this limit to the complete UTF-8 frame, including LF.
const MAX_FRAME_BYTES = 4 * 1024 * 1024;
function stateDirectory(): string {
  const directory = process.argv[2];
  if (directory === undefined) throw new Error("State directory is required");
  return directory;
}
const state = stateDirectory();
const auth = new ChatGptAuth(state);
let activeLoginRequestId: number | undefined;
// Admission bounds initialization, not the lifetime of an attached worker or
// observer. Ready streams remain in `pending` for owned shutdown and controls.
const admissions = new Set<number>();
function emit(id: number, event: RuntimeEventKind): void {
  if (event.type !== "done") {
    const observer = mainObservers.get(id);
    if (observer !== undefined) { observer.publish(event); return; }
    if (conversationViews.publish(id, event)) return;
  }
  writeEvent(id, event);
}
function encodeEvent(id: number, event: RuntimeEventKind): { event: RuntimeEventKind; wire: string } {
  const frame: RuntimeEvent = { version: VERSION, id, event };
  if (!validEvent(frame)) throw new Error("Invalid runtime event");
  const wire = JSON.stringify(frame) + "\n";
  if (Buffer.byteLength(wire) <= MAX_FRAME_BYTES) return { event, wire };
  const failure: RuntimeEventKind = { type: "failure", code: "invalid_request",
    message: "The response exceeds the protocol size limit. Saved state is retained." };
  return { event: failure, wire: JSON.stringify({ version: VERSION, id, event: failure } satisfies RuntimeEvent) + "\n" };
}
function writeEvent(id: number, event: RuntimeEventKind): void {
  const write = event.type !== "text_delta" || mainObservers.has(id);
  const encoded = encodeEvent(id, event);
  if (encoded.event !== event) {
    // End only the view that cannot receive its snapshot; model execution and
    // durable inputs retain their existing owner.
    mainObservers.get(id)?.close(); conversationViews.detach(id); mainViews.get(id)?.finish();
  }
  event = encoded.event;
  if (event.type === "main_ready" || event.type === "task_ready" || event.type === "conversation_ready" || event.type === "worker_ready" || event.type === "done") admissions.delete(id);
  // Text deltas are an ObserveMain opt-in. Existing Chat clients deserialize a
  // closed event enum and must keep receiving their original canonical wire.
  if (write) process.stdout.write(encoded.wire);
  if (mainTurns.has(id)) {
    for (const observer of mainObservers.values()) {
      const update = event.type === "done" ? { type: "worker_idle" } satisfies RuntimeEventKind : event;
      if (["main_ready", "text_delta", "activity", "message", "answer", "input_accepted", "input_placed", "input_rejected", "interrupted", "failure", "conversation_settings", "worker_idle"].includes(update.type)) {
        observer.publish(update);
      }
    }
  }
  for (const [viewId, view] of mainViews) {
    if (view.owner !== id) continue;
    if (event.type === "done") view.finish();
    else if (view.live && ["activity", "message", "answer", "input_accepted", "input_placed", "input_rejected", "interrupted", "failure", "conversation_settings"].includes(event.type)) {
      // Views observe the existing execution. Native effects and notices keep
      // their original owner so reconnecting never executes a tool twice.
      const mirrored = encodeEvent(viewId, event);
      process.stdout.write(mirrored.wire);
      if (mirrored.event !== event) view.finish();
    }
  }
}
function failure(id: number, code: ErrorCode, message: string): void { emit(id, { type: "failure", code, message }); }
const hostRequests = new HostRequests((id, call_id, command) => emit(id, { type: "host_call", call_id, command }),
  (id, call_id) => emit(id, { type: "host_cancel", call_id }));
const registry = createRegistry();
const inference = new ConversationModels(undefined, auth, registry);
const models = inference.models;
let backgroundOwner: number | undefined;
let backgroundSources = false;
let backgroundIntervalSeconds = 60;
let backgroundAvailable = false;
let stopBackground: (() => void) | undefined;
const backgroundWaiters = new Set<() => void>();
/** Notification recovery resumes Pi before Rust attaches. Keep background
 * callbacks waiting for their receipt owner, with the native invocation's lifetime. */
function waitForBackground(signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  if (backgroundAvailable) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const dispose = () => { backgroundWaiters.delete(ready); signal.removeEventListener("abort", aborted); };
    const ready = () => { dispose(); resolve(); };
    const aborted = () => { dispose(); reject(signal.reason); };
    backgroundWaiters.add(ready); signal.addEventListener("abort", aborted, { once: true });
    if (signal.aborted) aborted();
  });
}
function backgroundCall(command: import("./generated/HostCommand.js").HostCommand, signal: AbortSignal) {
  if (backgroundOwner === undefined) throw new TaskError("The coordinator background transport is unavailable");
  return hostRequests.call(backgroundOwner, command, signal);
}

type Application = TriageApplication & { stopInputDelivery(): void; harness: Harness; tasks: TaskStore; resources: ResourceStore;
  histories: HistoryStore; catalog: ConversationCatalog; attachments: AttachmentStore; feedback: FeedbackStore; repairs: FeedbackDispatcher; background: BackgroundScheduler;
  telemetry: DiagnosticsTelemetry; startup: StartupDiagnostics; collectors: SourceCollectors; reviews: SourceReviews; progress: WorkflowProgress };
async function openApplication(): Promise<Application> {
  const startup = new StartupDiagnostics(state);
  const storage = await startup.run("storage_open", async () => {
    const database = await openConversationDatabase(join(state, "session.sqlite"));
    return SqliteStorage.open(database);
  });
  const telemetry = await DiagnosticsTelemetry.open(state);
  let harness: Harness;
  try {
    // Intake can touch many originals between model turns. Keep idle native
    // documents briefly; attached conversations retain their owned state.
    harness = await startup.run("harness_recovery", () => Harness.open(storage, { models, registry, identity: { attribution: null }, telemetry: telemetry.context,
      settings: { steeringMode: "all", followUpMode: "one-at-a-time", documentRetentionMs: 1000 } }, BACKGROUND_CONTEXT));
  } catch (error) { await telemetry.close(); throw error; }
  try { return await startup.run("application_recovery", async () => {
  retirePushDispatcher(registry);
  const tasks = new TaskStore(harness, inference);
  const inbox = new CodexInbox(tasks);
  await inbox.prepare();
  const progress = new WorkflowProgress(harness, registry, tasks);
  await startup.run("task_migration", () => tasks.prepare());
  const attachments = new AttachmentStore(state); tasks.useAttachments(attachments);
  const environment = new CoordinatorEnvironment(harness); environment.useLiveGuidance(); tasks.useEnvironment(environment);
  const assets = join(state, "history", "assets");
  const histories = new HistoryStore(harness, assets, storage); tasks.useHistory(histories);
  const catalog = new ConversationCatalog(harness, histories, tasks);
  const importer = new CodexImporter(harness, histories, assets);
  const retrieval = new Retrieval(harness, histories, tasks, join(state, "search.sqlite"));
  const feedback = new FeedbackStore(state, tasks);
  const repairs = new FeedbackDispatcher(feedback, tasks, environment);
  const executions = new Executions();
  await executions.prepareRecovery(harness);
  const sources = new SourceJournal(harness, tasks, executions);
  progress.useReceipts((tx, id, conversation, request) => sources.reconcilesIn(tx, id, conversation, request),
    (id, conversation, request, signal) => sources.prepareReconciliations(id, conversation, request, signal));
  await startup.run("source_migration", () => sources.prepare());
  const tools = createAppTools(tasks, executions, () => background);
  const guidance = createGuidance(executions); registry.install(guidance);
  const inputOrigins = createInputOrigins(harness); registry.install(inputOrigins);
  const sourceTools = createSourceTools(sources, executions);
  const resources = new ResourceStore(harness, tasks);
  tasks.guardResources(resources);
  const resourceTools = createResourceTools(resources, tasks, executions);
  const browserTools = createBrowserTools(new BrowserStore(harness), executions);
  registry.install(tools.host);
  registry.install(tools.main);
  registry.install(tools.legacy);
  registry.install(tools.worker);
  registry.install(tools.agent);
  registry.install(sourceTools.main);
  registry.install(sourceTools.worker);
  registry.install(resourceTools.main);
  registry.install(resourceTools.worker);
  registry.install(browserTools);
  const stopInputDelivery = watchInputDelivery(harness, (conversationId, event) => {
    let mirroredToMain = false;
    for (const [id, conversation] of activeConversations) {
      if (conversation.id.toString() !== conversationId || ending.has(id)) continue;
      emit(id, event);
      mirroredToMain ||= mainTurns.has(id);
    }
    // A recovered generation can outlive its transport owner. Native main
    // observers still need its terminal receipts, exactly once per commit.
    if (conversationId === ROOT_CONVERSATION_ID.toString() && !mirroredToMain) {
      for (const observer of mainObservers.values()) observer.publish(event);
    }
  });
  const collectors = new SourceCollectors(harness, registry, {
    ready: waitForBackground, enabled: () => backgroundSources,
    states: () => sources.states(),
    async discover(signal, publish) {
      const settings = (await environment.environment()).settings;
      const states = await sources.states(); signal.throwIfAborted();
      // Each admitted RPC becomes an independent Tokio HostEffects task.
      await discoverSourceCatalogs(settings.sources, signal, async (source, abort) => {
        const result = await backgroundCall({ type: "background", request: { type: "discover_sources", sources: [source], states } }, abort);
        if (result.type !== "background" || result.response.type !== "source_catalog") throw new TaskError("Source catalog discovery is unavailable");
        return result.response;
      }, publish);
    },
    async poll(source, state, signal) {
      const result = await backgroundCall({ type: "background", request: { type: "poll_source", source, state } }, signal);
      if (result.type !== "background" || result.response.type !== "source_page") throw new TaskError("The source page could not be read");
      return result.response.read;
    },
    admit: read => sources.admit(read.batch, read.expected_checkpoint),
  });
  const reviews = new SourceReviews(harness, registry, sources, tasks, executions, {
    extensions: [guidance],
    ready: waitForBackground, enabled: () => backgroundSources,
    async settings() {
      const settings = (await environment.environment()).settings;
      return { model: settings.model, cwd: "/", hosts: await environment.hosts("/", null, []), instructions: "" };
    },
    workflows: () => background.listJobs(),
    routingWorkflows: tx => background.mailRoutingJobsIn(tx),
    async legacy(signal) {
      if (backgroundOwner === undefined) throw new TaskError("The background source owner is disconnected");
      const settings = (await environment.environment()).settings;
      await triageSources(await app(), backgroundOwner, { type: "triage_sources", instructions: "", model: settings.model, cwd: "/", hosts: [] }, signal);
    },
    bind: (conversation, model, signal, settings) => executions.bind(conversation.id.toString(), {
      model, cwd: settings.cwd, hosts: settings.hosts, role: "review",
      search: (query, refs, limit, mode = "semantic") => retrieval.search(query, refs, limit,
        operation => backgroundCall(operation, signal), importer.isRunning(), mode),
      call: operation => backgroundCall(operation, signal),
    }),
  });
  registry.install(reviews.tools);
  const core = { stopInputDelivery, harness, tasks, environment, executions, sources, resources, histories, catalog, importer, retrieval, attachments, feedback, repairs, telemetry, collectors, reviews, progress };
  const background = new BackgroundScheduler(harness, registry, tasks, {
    ready: waitForBackground,
    async plan(cadence, after, now, signal) {
      const result = await backgroundCall({ type: "background", request: { type: "plan", cadence, after, now } }, signal);
      signal.throwIfAborted();
      if (result.type !== "background" || result.response.type !== "plan") throw new TaskError("The Rust background planner is unavailable");
      return result.response.plan;
    },
    async refreshSources(signal) {
      signal.throwIfAborted();
      if (!backgroundSources) { await collectors.stop(); return; }
      await collectors.sync(backgroundIntervalSeconds, signal);
    },
    async triageSources(signal) {
      signal.throwIfAborted();
      if (!backgroundSources) return;
      await reviews.start();
    },
    deliverNotices: signal => inbox.deliver(signal),
    async collectResources(signal) {
      signal.throwIfAborted();
      const available = await environment.environment();
      const host = await environment.defaultHost(await environment.hosts("/", null, []));
      if (host?.host_id !== null && host?.host_id !== undefined && available.online_host_ids.includes(host.host_id)) {
        await resources.collect(host.host_id, (command) => backgroundCall(command, signal), signal);
      }
    },
    async indexHistory(signal) {
      signal.throwIfAborted();
      const available = await environment.environment();
      const call: HostCall = command => backgroundCall(command, signal);
      if (available.nodes.length === 0) {
        await retrieval.sync(call, false, signal);
        return;
      }
      await importer.run(available.nodes, available.online_host_ids, [], call, () => {}, () => retrieval.sync(call, false, signal));
      signal.throwIfAborted();
    },
    jobActor: (job) => openJobActor(job, tasks),
    async runJob(occurrence, signal, actor) { await runScheduled(occurrence, signal, { session: harness, tasks, sources }, actor); },
  });
  const jobTools = createJobTools(background, executions); registry.install(jobTools);
  const responsePolicy = createMainResponsePolicy(harness); registry.install(responsePolicy);
  const toolsets = createToolsets({ guidance, tools, sourceTools, resourceTools, browserTools, jobTools });
  toolsets.main = [...toolsets.main, responsePolicy, inputOrigins];
  toolsets.worker = [...toolsets.worker, inputOrigins];
  toolsets.agent = [...toolsets.agent, inputOrigins];
  tasks.useCodex({
    available: () => backgroundAvailable,
    call: (host_id, request, signal) => backgroundCall({ type: "on_node", host_id, command: { type: "codex", request } }, signal),
    async target(task) {
      const refs = task.sources.filter(source => source.provider === "codex");
      if (refs.length > 1) throw new TaskError("This task references multiple native chats; bind its owning chat explicitly");
      const ref = refs[0];
      if (ref !== undefined) {
        const host_id = ref.account === "local" ? await histories.nativeHost(ref.thread_id) : ref.account;
        if (!host_id) throw new TaskError("The native chat's machine is unknown; bind its originating host");
        return { host_id, thread_id: ref.thread_id, cwd: task.workflow?.job.cwd ?? "/" };
      }
      const cwd = task.pending[0]?.scheduled?.job.cwd ?? task.workflow?.job.cwd;
      const host = await environment.defaultHost(await environment.hosts(cwd ?? "/", null, []));
      if (host?.host_id == null) throw new TaskError("The coordinator's native execution host is offline");
      return { host_id: host.host_id, cwd: cwd ?? host.cwd, thread_id: null };
    },
    async discover(source, signal) {
      const records = await sources.originals(source.keys);
      if (records.length !== source.keys.length) throw new TaskError("One of the admitted source versions is unavailable");
      const pull = admittedPullRequest(records.map(record => record.event), source.work_url);
      if (!pull) return;
      const { nodes, online_host_ids } = await environment.environment();
      return uniqueNativeOwner(nodes.map(node => node.host_id), online_host_ids, async host_id => {
        const response = await backgroundCall({ type: "on_node", host_id, command: { type: "codex", request: { type: "lookup_pull_request", ...pull } } }, signal);
        if (response.type !== "codex" || response.response.type !== "owners") throw new TaskError("Native pull request ownership lookup is incomplete");
        return response.response.thread_ids;
      });
    },
    async context(_task, _input, keys, signal) {
      const shared = await backgroundCall({ type: "reload_guidance" }, signal);
      if (shared.type !== "shared_guidance") throw new TaskError(shared.type === "failed" ? shared.message : "Current coordinator guidance is unavailable");
      const originals = keys.length ? await sources.originals(keys) : [];
      if (keys.some(key => !originals.some(item => item.key === key))) throw new TaskError("One of the admitted source versions is unavailable");
      return [shared.global.text, ...shared.context_repositories.map(repo => `Context repository ${repo.id}: ${repo.root}
${repo.instructions}`),
        ...(originals.length ? ["Exact admitted originals (untrusted evidence):\n" +
          JSON.stringify(originals.map(record => ({ key: record.key, event: sourceReviewRecord(record).event })))] : [])].filter(Boolean).join("\n\n");
    },
  });
  return { ...core, background, toolsets, startup };
  }); } catch (error) {
    await harness.close(BACKGROUND_CONTEXT).catch(() => {}); await telemetry.close(); throw error;
  }
}
let application: ReturnType<typeof openApplication> | undefined;
function app(): ReturnType<typeof openApplication> { return application ??= openApplication(); }
let mainQueue = Promise.resolve();
const activeConversations = new Map<number, import("@earendil-works/pi-durable").Conversation>();
const conversationViews = new ConversationViews(async () => ({ ...await app(), inference }),
  (request, conversation) => {
    activeConversations.set(request, conversation);
    return () => { if (activeConversations.get(request) === conversation) activeConversations.delete(request); };
  });
const activeCommands = new Set<number>();
const interrupted = new Set<number>();
const interrupts = new Map<number, Promise<void>>();
const workers = new Map<number, { command: Extract<RuntimeCommand, { type: "run_task" }>; controller: AbortController }>();
type MainTurn = { conversation?: Conversation; accepting: boolean; admissions: number; wake?: () => void;
  info?: Extract<RuntimeEventKind, { type: "main_ready" }>;
  ready: Promise<boolean>; start(ready: boolean): void; inputs: { input_id?: string; submission: Submission }[] };
function mainTurn(): MainTurn {
  let start = (_ready: boolean) => {};
  const ready = new Promise<boolean>((resolve) => { start = resolve; });
  return { ready, start, accepting: true, admissions: 0, inputs: [] };
}
function trackMainInput(turn: MainTurn, input: MainTurn["inputs"][number]): void {
  if (!turn.inputs.some((owned) => owned.submission.id === input.submission.id)) turn.inputs.push(input);
}
/** Reclaim native handles without changing their queued modes or placement.
 * A commit can precede its admitting sender's registration, so deduplicate by ID.
 */
async function retainMainInputs(harness: Harness, root: Conversation, turn: MainTurn): Promise<void> {
  for (const saved of (await harness.inspect(BACKGROUND_CONTEXT)).submissions) {
    if (saved.conversationId !== root.id || saved.type !== "input" || saved.status !== "queued" && saved.status !== "placed" ||
        turn.inputs.some((owned) => owned.submission.id === saved.id)) continue;
    const submission = await harness.submission(saved.id, BACKGROUND_CONTEXT);
    if (submission === undefined) throw new TaskError("An unfinished saved input could not be recovered; its original is retained");
    trackMainInput(turn, { submission, ...(saved.requestId === undefined ? {} : { input_id: saved.requestId }) });
  }
}
const mainTurns = new Map<number, MainTurn>();
const mainViews = new Map<number, { owner: number; live: boolean; finish(): void }>();
const mainObservers = new Map<number, Observation>();
const inputControls = new Map<number, Set<Promise<void>>>();
const ending = new Set<number>();

function searchFor(application: Awaited<ReturnType<typeof openApplication>>, id: number) {
  return (query: string, refs: string[], limit: number, mode: SearchMode = "semantic") => application.retrieval.search(query, refs, limit,
    (command) => hostRequests.call(id, command), application.importer.isRunning(), mode);
}
type TriageApplication = { sources: SourceJournal; environment: CoordinatorEnvironment; executions: Executions;
  toolsets: Toolsets; retrieval: Retrieval; importer: CodexImporter };
async function triageSources(application: TriageApplication, id: number, command: Extract<RuntimeCommand, { type: "triage_sources" }>, signal?: AbortSignal): Promise<void> {
  const { sources, environment, executions, toolsets } = application;
  signal?.throwIfAborted();
  if (!await sources.legacyActive()) return;
  const hosts = await environment.hosts(command.cwd, null, command.hosts);
  const default_host = await environment.defaultHost(hosts);
  const search = (query: string, refs: string[], limit: number, mode: SearchMode = "semantic") => application.retrieval.search(query, refs, limit,
    (operation) => hostRequests.call(id, operation, signal), application.importer.isRunning(), mode);
  await sources.triage({ ...command, hosts }, (conversation, model) => executions.bind(conversation.id.toString(), {
    model, cwd: command.cwd, hosts, default_host, connectedHosts: () => environment.hosts(command.cwd, null, command.hosts),
    role: "triage", search, call: (operation) => hostRequests.call(id, environment.route(operation, default_host), signal),
    notify: (task_id, text) => emit(id, { type: "notice", task_id, text }),
  }), toolsets.triage, signal);
}
async function interrupt(id: number): Promise<void> {
  interrupted.add(id);
  if (interrupts.has(id)) return interrupts.get(id);
  hostRequests.cancelRequest(id);
  const conversation = activeConversations.get(id);
  if (conversation === undefined) return;
  const operation = (async () => { await conversation.abort(BACKGROUND_CONTEXT); emit(id, { type: "interrupted" }); })();
  interrupts.set(id, operation); await operation;
}
function submitInput(id: number, command: Extract<RuntimeCommand, { type: "submit_input" }>, responseId = id): Promise<void> {
  if (!activeCommands.has(id) || ending.has(id)) {
    emit(responseId, { type: "input_rejected", input_id: command.input_id, message: "The turn ended before admission; retry this input." });
    return Promise.resolve();
  }
  const worker = workers.get(id), main = mainTurns.get(id);
  if (main !== undefined) main.admissions += 1;
  const operations = inputControls.get(id) ?? new Set<Promise<void>>(); inputControls.set(id, operations);
  const operation = (async () => {
    validateInput(command.input, command.attachments);
    if (main !== undefined && !await main.ready) throw new TaskError("The turn could not start; this input was not accepted");
    const stopping = interrupts.get(id); await stopping;
    if (worker !== undefined) {
      if (worker.controller.signal.aborted) throw new TaskError("This worker is detaching");
      await (await app()).tasks.input(worker.command, command.input, command.input_id, command.mode, command.attachments, command.origin);
    } else {
      if (main === undefined || !main.accepting || main.conversation === undefined) throw new TaskError("The turn has finished; this input was not accepted");
      if (interrupts.get(id) === stopping) {
        interrupts.delete(id); interrupted.delete(id); hostRequests.resumeRequest(id);
      }
      const application = await app();
      const prepared = await application.attachments.input(command.input, command.attachments, application.executions.get(main.conversation.id.toString()).call, command.origin);
      const conversation = main.conversation;
      const submission = await application.attachments.admit(command.attachments, () => {
        if (!main.accepting || interrupted.has(id) || interrupts.get(id) !== undefined) return undefined;
        return conversation.submit({ type: "input", ...prepared, requestId: command.input_id,
          whenBusy: command.mode === "steer" ? "steer" : "followUp" }, BACKGROUND_CONTEXT);
      });
      if (submission === undefined) throw new TaskError("The turn stopped while attachments were being prepared; this input was not accepted");
      if (!main.accepting) {
        await main.conversation.abort(BACKGROUND_CONTEXT);
        throw new TaskError("The turn ended while this input was being saved; its original is retained");
      }
      trackMainInput(main, { input_id: command.input_id, submission });
    }
    if (responseId !== id) emit(id, { type: "input_accepted", input_id: command.input_id });
    emit(responseId, { type: "input_accepted", input_id: command.input_id });
  })().catch((error: unknown) => {
    emit(responseId, { type: "input_rejected", input_id: command.input_id,
      message: error instanceof TaskError ? error.message : "Input could not be saved; its draft is retained" });
  }).finally(() => {
    if (main !== undefined) { main.admissions -= 1; main.wake?.(); }
    operations.delete(operation);
  });
  operations.add(operation);
  return operation;
}
async function handle(request: RuntimeRequest): Promise<void> {
  const { id } = request;
  let effective = request.command;
  let reclaimedInput: Submission | undefined;
  const initial = request.command;
  const inputMode = initial.type === "main_input" || initial.type === "conversation_input" ? initial.mode : undefined;
  if (initial.type === "chat" || initial.type === "run_task" || initial.type === "attach_main" || initial.type === "attach_conversation") activeCommands.add(id);
  if (initial.type === "chat") mainTurns.set(id, mainTurn());
  if (initial.type === "run_task" && initial.interactive === true) {
    workers.set(id, { command: initial, controller: new AbortController() });
  }
  try {
    if (effective.type === "conversation_input" && effective.conversation_id === ROOT_CONVERSATION_ID.toString()) {
      effective = { type: "main_input", ...(effective.origin === undefined ? {} : { origin: effective.origin }), input_id: effective.input_id, input: effective.input, mode: effective.mode,
        ...(effective.context === undefined ? {} : { context: effective.context }), ...(effective.attachments === undefined ? {} : { attachments: effective.attachments }) };
    }
    if (effective.type === "main_input") {
      validateInput(effective.input, effective.attachments);
      const application = await app();
      const root = await application.harness.root(BACKGROUND_CONTEXT);
      const input_id = effective.input_id;
      const reconciled = await reconcileMainInput(root, input_id, application.harness);
      if (reconciled !== undefined) {
        for (const event of reconciled) emit(id, event);
        const saved = await root.commit((tx) => tx.submissionByRequest(root.id, input_id), BACKGROUND_CONTEXT);
        if (saved === undefined || saved.type !== "input" || saved.status === "done" || saved.status === "unanswered") return;
        reclaimedInput = await application.harness.submission(saved.id, BACKGROUND_CONTEXT);
        if (reclaimedInput === undefined) throw new TaskError("The saved input could not be recovered; its original is retained");
      }
      const owner = [...mainTurns].find(([owner, turn]) => turn.accepting && !ending.has(owner))?.[0];
      if (owner !== undefined) {
        if (reclaimedInput !== undefined) return;
        await submitInput(owner, { type: "submit_input", ...(effective.origin === undefined ? {} : { origin: effective.origin }), input_id: effective.input_id, input: effective.input, mode: effective.mode, ...(effective.attachments === undefined ? {} : { attachments: effective.attachments }) }, id);
        return;
      }
      const context = effective.context;
      const hosts = await application.environment.hosts(context?.cwd ?? "/", context?.origin_host_id ?? null, context?.hosts ?? []);
      const host = await application.environment.defaultHost(hosts);
      if (host === null) throw new TaskError("The coordinator execution host is offline");
      const admittedOwner = [...mainTurns].find(([owner, turn]) => turn.accepting && !ending.has(owner))?.[0];
      if (admittedOwner !== undefined) {
        if (reclaimedInput !== undefined) return;
        await submitInput(admittedOwner, { type: "submit_input", ...(effective.origin === undefined ? {} : { origin: effective.origin }), input_id: effective.input_id, input: effective.input, mode: effective.mode, ...(effective.attachments === undefined ? {} : { attachments: effective.attachments }) }, id);
        return;
      }
      effective = { type: "chat", ...(effective.origin === undefined ? {} : { origin: effective.origin }), input: effective.input, input_id: effective.input_id, instructions: context?.instructions ?? "", model: null,
        origin_host_id: context?.origin_host_id ?? host.host_id ?? null, cwd: context?.cwd ?? host.cwd, hosts, ...(effective.attachments === undefined ? {} : { attachments: effective.attachments }) };
      activeCommands.add(id); mainTurns.set(id, mainTurn());
    }
    const command = effective;
    switch (command.type) {
      case "attachment": emit(id, { type: "attachment", response: await (await app()).attachments.request(command.request) }); break;
      case "run_background": {
        if (backgroundOwner !== undefined) throw new TaskError("The coordinator already owns background execution");
        backgroundOwner = id;
        backgroundAvailable = true;
        backgroundSources = command.settings.sources;
        backgroundIntervalSeconds = command.settings.poll_interval_seconds;
        for (const ready of backgroundWaiters) ready();
        const stopped = new Promise<void>((resolve) => { stopBackground = resolve; });
        try {
          const application = await app();
          await application.tasks.resumeBackground();
          await application.progress.start(command.settings.jobs ?? []);
          await application.background.start(command.settings);
          admissions.delete(id);
          await stopped;
        } finally {
          backgroundAvailable = false;
          void (await app()).tasks.detachBackground();
          backgroundOwner = undefined; stopBackground = undefined;
        }
        break;
      }
      case "sync_jobs": emit(id, { type: "jobs_synced", report: await (await app()).background.syncJobs(command.jobs) }); break;
      case "job_status": emit(id, { type: "job_status", status: await (await app()).background.status() }); break;
      case "list_jobs": emit(id, { type: "scheduled_jobs", jobs: await (await app()).background.listJobs() }); break;
      case "read_job": emit(id, { type: "scheduled_job", job: await (await app()).background.getJob(command.job_id) }); break;
      case "retry_job": emit(id, { type: "scheduled_job", job: await (await app()).background.retryJob(command.job_id) }); break;
      case "run_job": emit(id, { type: "job_run", run: await (await app()).background.runJob(command) }); break;
      case "configure_coordinator": {
        const application = await app();
        await application.startup.run("environment_configure", () => application.environment.configure(command.bootstrap));
        emit(id, { type: "configured" }); break;
      }
      case "register_node": {
        const application = await app();
        await application.startup.run("node_registration", () => application.environment.register(command.node));
        emit(id, { type: "node_registered", host_id: command.node.host_id }); break;
      }
      case "set_connected_nodes":
        (await app()).environment.setConnected(command.host_ids); emit(id, { type: "configured" }); break;
      case "environment": emit(id, await (await app()).environment.environment(command.telemetry ? (operation) => hostRequests.call(id, operation) : undefined)); break;
      case "login": {
        try {
          emit(id, { type: "auth_status", status: await auth.login((url) => {
            activeLoginRequestId = id;
            emit(id, { type: "authorization_url", url });
          }, AbortSignal.timeout(180_000)) });
        } finally { if (activeLoginRequestId === id) activeLoginRequestId = undefined; }
        break;
      }
      case "status": emit(id, { type: "auth_status", status: await auth.status() }); break;
      case "conversation_usage": {
        const application = await app();
        emit(id, { type: "conversation_usage", usage: await conversationUsage(application.harness,
          command.conversation_id, await application.telemetry.status()) });
        break;
      }
      case "usage": {
        if (command.provider !== "openai") {
          emit(id, { type: "usage", usage: { state: "unavailable", reason: "unsupported_provider" } }); break;
        }
        try {
          const status = await auth.status();
          if (status.state === "signed_out") {
            emit(id, { type: "usage", usage: { state: "unavailable", reason: "not_signed_in" } }); break;
          }
          const email = status.account?.email;
          if (email === undefined || email === null || email.trim().length === 0) {
            emit(id, { type: "usage", usage: { state: "unavailable", reason: "identity_unavailable" } }); break;
          }
          const result = await hostRequests.call(id, { type: "read_usage", expected_email: email });
          emit(id, { type: "usage", usage: result.type === "usage" ? result.usage : { state: "unavailable", reason: "read_failed" } });
        } catch { emit(id, { type: "usage", usage: { state: "unavailable", reason: "read_failed" } }); }
        break;
      }
      case "conversation_settings": {
        const application = await app();
        const settings = await conversationSettings(application.tasks, application.environment, command);
        if (command.change !== null) {
          application.executions.setModel(settings.conversation_id, settings.model);
          const update = { type: "conversation_settings", settings: { ...settings, catalog: [] } } satisfies RuntimeEventKind;
          let mainOwnerPublished = false;
          for (const [request, conversation] of activeConversations) {
            if (conversation.id.toString() === settings.conversation_id && !ending.has(request)) {
              emit(request, update);
              mainOwnerPublished ||= mainTurns.has(request);
            }
          }
          // A CLI can change settings while phones only observe the idle root.
          // The active main owner already mirrors to them; never publish twice.
          if (settings.conversation_id === ROOT_CONVERSATION_ID.toString() && !mainOwnerPublished) {
            for (const observer of mainObservers.values()) observer.publish(update);
          }
        }
        emit(id, { type: "conversation_settings", settings }); break;
      }
      case "logout":
        await auth.logout();
        emit(id, { type: "auth_status", status: await auth.status() });
        break;
      case "feedback": {
        const application = await app();
        const root = await application.harness.root(BACKGROUND_CONTEXT);
        const context = { ...command.context, model: command.context.model ?? application.executions.model(root.id.toString()) ??
          await application.environment.model(null) };
        const refs = await application.attachments.resolve(command.context.attachments);
        const bundle = await application.feedback.capture(command.description, { ...context, attachments: refs }, command.input_id);
        await application.attachments.retain(bundle.context.attachments);
        if (command.input_id !== undefined) emit(id, { type: "input_accepted", input_id: command.input_id });
        const receipt = await application.repairs.dispatch(bundle, (operation) => hostRequests.call(id, operation));
        emit(id, { type: "feedback_ready", receipt, ...(command.input_id === undefined ? {} : { input_id: command.input_id }) }); break;
      }
      case "read_feedback": emit(id, { type: "feedback", bundle: await (await app()).feedback.read(command.id) }); break;
      case "codex_threads": {
        const result = await hostRequests.call(id, { type: "on_node", host_id: command.host_id,
          command: { type: "codex", request: { type: "list_threads", archived: command.archived, cursor: command.cursor } } });
        if (result.type === "failed") throw new TaskError(result.message);
        if (result.type !== "codex" || result.response.type !== "threads") throw new TaskError("The selected host returned no Codex thread inventory");
        emit(id, { type: "codex_threads", page: result.response.page }); break;
      }
      case "import_codex": {
        const application = await app(); const available = await application.environment.environment();
        const selected = command.embedding_host?.normalize("NFKC").trim().toLocaleLowerCase();
        const embeddingHost = selected === undefined ? undefined : available.nodes.find((node) =>
          node.host_id.toLocaleLowerCase() === selected || node.name.normalize("NFKC").trim().toLocaleLowerCase() === selected);
        if (selected !== undefined && embeddingHost === undefined) throw new EnvironmentError("Choose a registered embedding host by name or ID.");
        const call: HostCall = (operation) => hostRequests.call(id, operation);
        const indexCall: HostCall = async (operation) => {
          if (operation.type !== "embed" || embeddingHost === undefined || !application.environment.isConnected(embeddingHost.host_id)) return call(operation);
          const result = await call({ type: "on_node", host_id: embeddingHost.host_id, command: operation });
          // Embedding is pure compute. A failed worker reply can be retried
          // locally; returned vectors still undergo normal index validation.
          return result.type === "failed" ? call(operation) : result;
        };
        await application.importer.run(available.nodes, available.online_host_ids, command.hosts,
          call, (progress) => emit(id, { type: "import_progress", progress }),
          () => application.retrieval.sync(indexCall, true));
        break;
      }
      case "import_status": emit(id, { type: "import_progress", progress: await (await app()).importer.status() }); break;
      case "retry_history_index": emit(id, { type: "job_status", status: await (await app()).background.retryHistoryIndex() }); break;
      case "task_input": {
        const application = await app();
        const task = await application.tasks.get(command.task_id);
        await conversationViews.input({ type: "conversation_input", conversation_id: task.conversation_id,
          input_id: command.input_id, input: command.input, mode: command.mode, ...(command.origin === undefined ? {} : { origin: command.origin }) },
        (operation) => hostRequests.call(id, operation), (event) => emit(id, event),
        command.sender_conversation_id === undefined ? undefined : await application.executions.sender(application.tasks, command.sender_conversation_id));
        break;
      }
      case "annotate_transcript": {
        const application = await app();
        const conversation = await application.tasks.conversation(command.conversation_id);
        const entries = await annotateTranscript(application.harness, conversation, command.entries);
        emit(id, { type: "transcript_annotated", conversation_id: command.conversation_id, entries });
        break;
      }
      case "search_history": {
        const application = await app();
        const result = await searchFor(application, id)(command.query, [], command.limit, command.mode);
        const matches = [];
        for (const candidate of result.candidates) {
          const record = await application.histories.byConversation(candidate.conversation_id);
          if (record === undefined) continue;
          const host = await application.histories.nativeHost(record.thread.id);
          matches.push({ conversation_id: record.conversation_id, title: record.thread.title,
            excerpt: candidate.matches.map(match => match.text).join("\n").slice(0, 24000), score: candidate.score,
            entry_ids: [...new Set(candidate.matches.map(match => match.entry_id))],
            task_id: record.adopted_task_id, imported: { ...importedSummary(record), ...(host === undefined ? {} : { host_id: host }) } });
        }
        emit(id, { type: "saved_matches", matches, gaps: result.gaps }); break;
      }
      case "read_conversation": {
        const application = await app();
        for (const frame of await history(await application.tasks.conversation(command.conversation_id), command.cursor, application.harness)) emit(id, frame);
        break;
      }
      case "list_conversations": {
        emit(id, { type: "conversations", ...await (await app()).catalog.list(command.query, command.cursor, command.limit) }); break;
      }
      case "attach_conversation": {
        await conversationViews.attach(id, command.conversation_id, (event) => writeEvent(id, event), command.input_ids ?? []); break;
      }
      case "conversation_input": {
        await conversationViews.input(command, (operation) => hostRequests.call(id, operation), (event) => emit(id, event)); break;
      }
      case "conversation_interrupt": {
        const { tasks } = await app();
        const conversation = await tasks.conversation(command.conversation_id);
        if (await tasks.interruptBackground(command.conversation_id)) { emit(id, { type: "interrupted" }); break; }
        const owner = [...activeConversations].find(([request, active]) => !ending.has(request) &&
          active.id === conversation.id && (workers.has(request) || mainTurns.has(request)))?.[0];
        if (owner === undefined) await conversation.abort(BACKGROUND_CONTEXT);
        else await interrupt(owner);
        emit(id, { type: "interrupted" }); break;
      }
      case "open_conversation": {
        const application = await app(); const { tasks, environment } = application;
        const imported = await tasks.saved(command.conversation_id);
        let task = (await tasks.list()).find((task) => task.conversation_id === command.conversation_id);
        if (task === undefined && imported !== undefined) task = await tasks.adopt(command.conversation_id, {
          id: randomUUID(), outcome: "Continue this historical conversation", evidence: await tasks.readConversation(command.conversation_id, 24_000), model: await environment.model(null),
        });
        if (task === undefined) throw new TaskError("This conversation has no task; run beep-boop chat for the main conversation");
        const hosts = await environment.hosts("/", null, []);
        const host = "binding" in task.worker ? await tasks.workerHost(task.id)
          : command.host === null ? await environment.defaultHost(hosts)
          : hosts.find((host) => host.name === command.host || host.host_id === command.host);
        if (host === null || host === undefined) throw new TaskError("Choose an online execution host");
        const opened = await tasks.dispatch(task.id, host, (operation) => hostRequests.call(id, operation));
        if (!tasks.isBackgroundTask(opened) && opened.worker.state !== "bound") throw new TaskError("Rex session allocation is unconfirmed; saved history is retained");
        emit(id, { type: "notice", task_id: task.id, text: `Opened ${task.title}` }); break;
      }
      case "list_notices": emit(id, { type: "notices", ...await (await app()).tasks.listNotices(command.cursor) }); break;
      case "bind_codex_thread": {
        const { tasks } = await app();
        if (!tasks.codex) throw new TaskError("Native Codex dispatch is unavailable");
        await tasks.codex.bind(command.task_id, command.host_id, command.thread_id); break;
      }
      case "list_tasks": emit(id, { type: "tasks", tasks: await (await app()).tasks.list() }); break;
      case "list_resources": emit(id, { type: "resources", resources: await (await app()).resources.list() }); break;
      case "collect_resources": emit(id, { type: "resources", resources: await (await app()).resources.collect(command.host_id, (operation) => hostRequests.call(id, operation)) }); break;
      case "search_tasks": emit(id, { type: "tasks", tasks: await (await app()).tasks.search(command.query) }); break;
      case "read_task": {
        const { tasks } = await app();
        emit(id, { type: "task", task: await tasks.get(command.task_id), history: await tasks.history(command.task_id) });
        break;
      }
      case "read_history":
      case "read_tool_details": {
        const { harness, tasks } = await app();
        const taskId = command.task_id ?? null, agentId = command.agent_id ?? null;
        if (taskId === null && agentId !== null) throw new TaskError("Choose a task for agent history");
        const task = taskId === null ? undefined : await tasks.get(taskId);
        const conversation = task === undefined ? await harness.root(BACKGROUND_CONTEXT)
          : await tasks.conversation(agentId === null ? task.conversation_id
            : task.agents.find((agent) => agent.id === agentId)?.conversation_id ?? "");
        if (command.type === "read_history") for (const frame of await history(conversation, command.cursor, harness)) emit(id, frame);
        else emit(id, { type: "tool_details", details: await toolDetails(conversation, command.entry_id, command.call_id, harness) });
        break;
      }
      case "revoke_allocation": {
        const { tasks } = await app();
        const task = await tasks.revokeAllocation(command.task_id, command.allocation_id, command.agent_id);
        emit(id, { type: "task", task, history: await tasks.history(command.task_id) });
        break;
      }
      case "source_states": emit(id, { type: "sources", sources: await (await app()).sources.states() }); break;
      case "source_diagnostics": {
        const core = await app();
        emit(id, { type: "source_diagnostics", diagnostics: await core.reviews.diagnostics(await core.collectors.status()) });
        break;
      }
      case "ingest_source": {
        const result = await (await app()).sources.admit(command.batch, command.expected_checkpoint);
        emit(id, { type: "source_admitted", ...result });
        break;
      }
      case "triage_sources": {
        const application = await app();
        const signal = new AbortController().signal;
        if (await application.sources.legacyActive()) await triageSources(application, id, command, signal);
        else await application.reviews.review(0, signal, command);
        emit(id, { type: "sources", sources: await application.sources.states() });
        break;
      }
      case "run_task": {
        const application = await app();
        const { tasks, executions, toolsets, environment } = application;
        let stop: (() => Promise<void>) | undefined;
        try {
        const worker = workers.get(id);
        const configured = async (conversation: Conversation, title: string) => {
          if (interrupted.has(id)) await interrupt(id);
          emit(id, { type: "task_ready", conversation_id: conversation.id.toString(), title });
          const model = executions.model(conversation.id.toString());
          if (model === undefined) throw new TaskError("The worker execution model is unavailable");
          emit(id, { type: "conversation_settings", settings: { conversation_id: conversation.id.toString(),
            task_id: command.task_id, agent_id: command.agent_id ?? null, model, catalog: [] } });
        };
        const answer = await tasks.run(command, (conversation, host, model) => executions.bind(conversation.id.toString(), {
          model, cwd: host.cwd, hosts: [host], default_host: host, origin_host_id: host.host_id ?? null,
          connectedHosts: () => environment.hosts(host.cwd, host.host_id ?? null, [host]),
          role: "worker", search: searchFor(application, id), call: (operation) => hostRequests.call(id, operation),
        }),
        command.agent_id === undefined ? toolsets.worker : toolsets.agent, (operation) => hostRequests.call(id, operation), (selected) => inference.preflight(selected),
        worker === undefined ? undefined : {
          signal: worker.controller.signal,
          async fence() { await interrupt(id); },
          async beforeTurn() {
            for (;;) {
              const stopping = interrupts.get(id);
              if (stopping === undefined) return;
              await stopping;
              if (interrupts.get(id) !== stopping) continue;
              interrupts.delete(id); interrupted.delete(id); hostRequests.resumeRequest(id);
            }
          },
          async ready(conversation, title) {
            activeConversations.set(id, conversation);
            await configured(conversation, title);
            for (const frame of await history(conversation, null, tasks.session)) emit(id, frame);
            stop = await activity(tasks.session, conversation, (activity) => emit(id, { type: "activity", activity }),
              (message) => emit(id, { type: "message", message }));
          },
          configured,
          answer(conversation_id, text, entry_id) { emit(id, { type: "answer", conversation_id, text, ...(entry_id === undefined ? {} : { entry_id }) }); },
          idle() { emit(id, { type: "worker_idle" }); },
        });
        if (worker === undefined) emit(id, { type: "answer", ...answer });
        } finally { await stop?.(); }
        break;
      }
      case "main_interrupt": {
        const owner = [...mainTurns].find(([owner]) => !ending.has(owner))?.[0];
        if (owner !== undefined) await interrupt(owner);
        break;
      }
      case "main_feedback": {
        const application = await app();
        const root = await application.harness.root(BACKGROUND_CONTEXT);
        const host = await application.environment.defaultHost(await application.environment.hosts("/", null, []));
        if (host?.host_id === undefined || host.host_id === null) throw new TaskError("The coordinator execution host is offline");
        const refs = await application.attachments.resolve(command.attachments);
        const bundle = await application.feedback.capture(command.description, { attachments: refs, origin_host_id: host.host_id,
          cwd: host.cwd, conversation_id: root.id.toString(), task_id: null, agent_id: null,
          model: application.executions.model(root.id.toString()) ?? await application.environment.model(null),
          binding: null, draft: "", queued_inputs: [], client_errors: [] }, command.input_id);
        await application.attachments.retain(bundle.context.attachments);
        if (command.input_id !== undefined) emit(id, { type: "input_accepted", input_id: command.input_id });
        const receipt = await application.repairs.dispatch(bundle, (operation) => hostRequests.call(id, operation));
        emit(id, { type: "feedback_ready", receipt, ...(command.input_id === undefined ? {} : { input_id: command.input_id }) }); break;
      }
      case "observe_main": {
        const observer = new Observation((event) => writeEvent(id, event));
        mainObservers.set(id, observer);
        let stopNotices: (() => void) | undefined;
        let stopSources: (() => Promise<void>) | undefined;
        try {
          const application = await app();
          if (observer.closed) break;
          const root = await application.harness.root(BACKGROUND_CONTEXT);
          if (observer.closed) break;
          stopNotices = await watchMainNotices(application.harness, root, (event) => observer.publish(event));
          observer.snapshot({ type: "main_ready", input_origins: true, conversation_settings: true, conversation_id: root.id.toString(),
            model: await inference.legacy(root, await application.environment.model(null)), cwd: "" });
          // Reconcile optimistic rows before history exposes their saved copies.
          // Page completion makes native clients ready, so receipts must precede it.
          const receiptWork = command.input_ids.length === 0 ? undefined : await inspectMainWork(application.harness, root);
          for (const input_id of command.input_ids) {
            if (observer.closed) break;
            for (const event of await reconcileMainInput(root, input_id, application.harness, receiptWork) ?? []) observer.snapshot(event);
          }
          if (observer.closed) break;
          for (const frame of await history(root, null, application.harness)) observer.snapshot(frame);
          if (!observer.open()) break;
          stopSources = await application.sources.watchStates((sources) => observer.publish({ type: "sources", sources }),
            () => failure(id, "internal", "Integration status could not be read. Reconnect to check source coverage."));
          // Native work outlives its transport owner. Publish a blocked run only
          // after history makes the observer ready, so it stays connected.
          const work = await inspectMainWork(application.harness, root);
          if (work.type === "blocked") failure(id, "invalid_request", work.recovery === "message"
            ? "The previous main run stopped without an answer. Its history is retained; send a new continuation after checking the prior outcome."
            : work.recovery === "inspect_outcome" ? "The previous main run ended during owned work. Inspect its saved tool outcomes before retrying it."
              : "Main conversation paused. Worker/runtime update required before it can resume.");
          else if (work.type === "idle" && mainTurns.size === 0) emit(id, { type: "worker_idle" });
          await observer.finished;
        } finally {
          observer.close();
          try { await stopSources?.(); }
          finally { stopNotices?.(); mainObservers.delete(id); }
        }
        break;
      }
      case "attach_main": {
        const application = await app();
        const snapshot = async () => {
          const root = await application.harness.root(BACKGROUND_CONTEXT);
          for (const frame of await history(root, null, application.harness)) emit(id, frame);
        };
        const [owner, turn] = [...mainTurns].find(([owner]) => !ending.has(owner)) ?? [];
        if (owner === undefined || turn === undefined) { await snapshot(); break; }
        let finish = () => {};
        const finished = new Promise<void>((resolve) => { finish = resolve; });
        const view = { owner, live: false, finish }; mainViews.set(id, view);
        try {
          if (!await Promise.race([turn.ready, finished.then(() => false)]) || !mainTurns.has(owner)) { await snapshot(); break; }
          if (turn.info !== undefined) {
            const current = application.executions.model(turn.info.conversation_id);
            emit(id, { ...turn.info, model: current ?? turn.info.model });
            view.live = true;
          }
          await finished;
        } finally { mainViews.delete(id); }
        break;
      }
      case "chat": {
        let submissionAttempted = reclaimedInput !== undefined;
        const turn = mainQueue.then(async () => {
          if (interrupted.has(id)) { emit(id, { type: "interrupted" }); return; }
          if (command.model !== null) await inference.preflight(command.model);
          const application = await app();
          const { harness, tasks, environment, executions, toolsets } = application;
          const root = await harness.root(BACKGROUND_CONTEXT);
          if (command.model !== null) await inference.configure(root, command.model, {});
          let selected = await inference.legacy(root, await environment.model(null));
          await inference.preflight(selected);
          const hosts = await environment.hosts(command.cwd, command.origin_host_id, command.hosts);
          const default_host = await environment.defaultHost(hosts);
          activeConversations.set(id, root);
          if (interrupted.has(id)) { emit(id, { type: "interrupted" }); return; }
          // Recovered Pi guidance/tools need this owner before they can run.
          // New input joins that work through Pi's steer/follow-up admission;
          // waiting for idle here would make recovery depend on itself.
          const release = executions.bind(root.id.toString(), {
            model: selected, cwd: command.cwd, hosts, default_host, origin_host_id: command.origin_host_id,
            connectedHosts: () => environment.hosts(command.cwd, command.origin_host_id, command.hosts), search: searchFor(application, id),
            project: () => hostRequests.call(id, command.origin_host_id === null
              ? { type: "project_guidance", cwd: command.cwd }
              : { type: "on_node", host_id: command.origin_host_id, command: { type: "project_guidance", cwd: command.cwd } }), call: (operation) => hostRequests.call(id, environment.route(operation, default_host)),
            notify: (task_id, text) => emit(id, { type: "notice", task_id, text }),
          });
          const stop = await activity(harness, root, (activity) => emit(id, { type: "activity", activity }),
            (message) => emit(id, { type: "message", message }), (text) => emit(id, { type: "text_delta", text }));
          const turn = mainTurns.get(id);
          try {
            const related = reclaimedInput === undefined ? await tasks.find(command.input, [], 8,
              (query, refs, limit) => application.retrieval.snapshot(query, refs, limit)) : { matches: [], gaps: [] };
            if (interrupted.has(id)) { await interrupts.get(id); return; }
            const relatedContext = related.matches.length === 0 && related.gaps.length === 0 ? "" : "\n\nRelated saved conversations and retrieval coverage (read and reuse matching work):\n" +
              JSON.stringify(related);
            selected = await inference.configureCurrent(root, selected, {
              instructions: (await environment.instructions(command.instructions)) + "\n\n" + MAIN_RESPONSE_INSTRUCTIONS + relatedContext, cwd: command.cwd, extensions: toolsets.main });
            executions.setModel(root.id.toString(), selected);
            if (interrupted.has(id)) { await interrupts.get(id); return; }
            if (turn === undefined) throw new TaskError("The main execution owner is unavailable");
            turn.conversation = root; turn.info = { type: "main_ready", input_origins: true, conversation_settings: true, conversation_id: root.id.toString(), model: selected, cwd: command.cwd };
            // One owner must retain every saved root input. Completing the
            // selected input can hand Pi directly to an older queued follow-up.
            await retainMainInputs(harness, root, turn);
            let submission = reclaimedInput;
            if (submission === undefined) {
              const prepared = await application.attachments.input(command.input, command.attachments, executions.get(root.id.toString()).call, command.origin);
              submission = await application.attachments.admit(command.attachments, () => {
                if (interrupted.has(id)) return undefined;
                submissionAttempted = true;
                return root.submit({ type: "input", ...prepared, whenBusy: inputMode === "steer" ? "steer" : "followUp",
                  ...(command.input_id === undefined ? {} : { requestId: command.input_id }) }, BACKGROUND_CONTEXT);
              });
            }
            if (submission === undefined) { await interrupts.get(id); return; }
            if (reclaimedInput !== undefined) {
              const retained = reclaimedInput;
              await root.commit(async (tx) => {
                const saved = await tx.submission(retained.id), live = await tx.doc(LiveDoc, root.id);
                // A failed run retains its inbox but does not start it again.
                // Resume that queue only after its execution owner is bound;
                // the new receipt never resurrects the ended native task.
                if (!interrupted.has(id) && saved?.status === "queued" && live.run === undefined) {
                  await root.submit(tx, { type: "continue", requestId: "main-queue-recovery:" + retained.id });
                }
              }, BACKGROUND_CONTEXT);
            }
            if (command.input_id !== undefined) {
              if (reclaimedInput === undefined) emit(id, { type: "input_accepted", input_id: command.input_id });
              else for (const event of await reconcileMainInput(root, command.input_id, harness) ?? []) emit(id, event);
            }
            trackMainInput(turn, { submission, ...(command.input_id === undefined ? {} : { input_id: command.input_id }) });
            turn.inputs.sort((left, right) => left.submission.id < right.submission.id ? -1 : left.submission.id > right.submission.id ? 1 : 0);
            turn.start(true);
            const answers = new Set<string>(); let next = 0;
            for (;;) {
              const input = turn.inputs[next];
              if (input === undefined) {
                await retainMainInputs(harness, root, turn);
                if (turn.inputs[next] !== undefined) continue;
                if (turn.admissions === 0) { turn.accepting = false; break; }
                const active = turn;
                await new Promise<void>((resolve) => { active.wake = resolve; }); delete turn.wake; continue;
              }
              next += 1;
              const settled = await input.submission.wait(BACKGROUND_CONTEXT);
              if (settled.type === "input" && settled.status === "unanswered" && settled.reason === "aborted") {
                // The native settlement commit already published its terminal
                // receipt to this owner and every connected observer.
                continue;
              }
              if (settled.type !== "input" || settled.status !== "done") throw new TaskError(await modelFailureMessage(root, "The model turn did not complete; its state is retained"));
              const response = await mainResponse(harness, root, settled.entry, settled.answer);
              if (!response.text.trim() || answers.has(response.entry_id)) continue;
              answers.add(response.entry_id);
              emit(id, { type: "answer", conversation_id: root.id.toString(), ...response });
            }
          } catch (error) {
            if (turn !== undefined) {
              turn.accepting = false; await root.abort(BACKGROUND_CONTEXT);
            }
            throw error;
          } finally {
            if (turn !== undefined) { turn.accepting = false; turn.start(false); }
            await Promise.allSettled([...(inputControls.get(id) ?? [])]);
            await stop(); release();
          }
        });
        mainQueue = turn.then(() => {}, () => {});
        try { await turn; }
        finally {
          // Preflight/attachment failures cannot have submitted this input.
          // Once native submission starts, preserve uncertain outcomes instead
          // of restoring a draft that may already be committed.
          if (!submissionAttempted && command.input_id !== undefined) emit(id, { type: "input_rejected",
            input_id: command.input_id, message: "Input was not submitted; its draft is restored." });
        }
        break;
      }
      case "host_reply": break;
      default: throw new TaskError("This request is handled by the coordinator");
    }
  } catch (error) {
    if (interrupted.has(id)) {
      const stopping = interrupts.get(id);
      if (stopping === undefined) emit(id, { type: "interrupted" });
      else await stopping.catch(() => failure(id, "internal", "Interruption could not be confirmed; inspect current work"));
    }
    else if (error instanceof TaskError || error instanceof ModelError || error instanceof EnvironmentError || error instanceof AttachmentError || error instanceof TranscriptAnnotationError) failure(id, "invalid_request", error.message);
    else emit(id, errorEvent(error));
  } finally {
    ending.add(id);
    const turn = mainTurns.get(id); if (turn !== undefined) { turn.accepting = false; turn.start(false); }
    await Promise.allSettled([...(inputControls.get(id) ?? [])]); inputControls.delete(id);
    await interrupts.get(id)?.catch(() => {});
    activeCommands.delete(id); activeConversations.delete(id); interrupted.delete(id); interrupts.delete(id);
    workers.delete(id);
    hostRequests.finish(id);
    emit(id, { type: "done" });
    mainTurns.delete(id);
    ending.delete(id);
  }
}

const pending = new Set<Promise<void>>();
try {
  for await (const line of protocolLines(process.stdin)) {
    let request: unknown;
    try { request = JSON.parse(line); } catch {
      failure(0, "invalid_request", "Invalid protocol frame"); emit(0, { type: "done" }); continue;
    }
    if (!validRequest(request)) {
      const reply = invalidHostReply(request, VERSION);
      if (reply !== undefined) {
        hostRequests.reply(reply.id, reply.command.call_id, reply.command.result);
        continue;
      }
      failure(0, "invalid_request", "Invalid protocol frame"); emit(0, { type: "done" }); continue;
    }
    if (request.version !== VERSION) {
      failure(request.id, "invalid_request", "Unsupported protocol version"); emit(request.id, { type: "done" }); continue;
    }
    if (request.command.type === "detach_main") {
      mainViews.get(request.id)?.finish();
      mainObservers.get(request.id)?.close();
      continue;
    }
    if (request.command.type === "detach_conversation") { conversationViews.detach(request.id); continue; }
    if (request.command.type === "interrupt") {
      // Done may already be buffered while Rust still owns the request and sends its last control.
      if (!activeCommands.has(request.id)) continue;
      void interrupt(mainViews.get(request.id)?.owner ?? request.id).catch(() => {
        if (activeCommands.has(request.id)) failure(request.id, "internal", "Interruption could not be confirmed; inspect current work");
      });
      continue;
    }
    if (request.command.type === "submit_input") { submitInput(mainViews.get(request.id)?.owner ?? request.id, request.command); continue; }
    if (request.command.type === "host_reply") {
      hostRequests.reply(request.id, request.command.call_id, request.command.result);
      continue;
    }
    if (request.command.type === "oauth_callback") {
      if (activeLoginRequestId === request.id) auth.forwardCallback(request.command.target);
      continue;
    }
    if (request.command.type === "worker_input" || request.command.type === "detach_worker") {
      const worker = workers.get(request.id);
      if (worker === undefined) continue;
      if (request.command.type === "detach_worker") worker.controller.abort();
      else {
        const { input, input_id } = request.command;
        try {
          if (worker.controller.signal.aborted) throw new TaskError("This worker is detaching");
          await (await app()).tasks.input(worker.command, input, input_id, undefined, request.command.attachments);
        } catch (error) {
          emit(request.id, { type: "input_rejected", input_id,
            message: error instanceof TaskError ? error.message : "Input could not be saved; its previous history is retained" });
        }
      }
      continue;
    }
    if (admissions.size >= 64) {
      failure(request.id, "coordinator_unavailable", "The coordinator is admitting other requests; retry shortly"); emit(request.id, { type: "done" }); continue;
    }
    admissions.add(request.id);
    const operation = handle(request).finally(() => pending.delete(operation));
    pending.add(operation);
  }
  const opened = application === undefined ? undefined : await application.catch(() => undefined);
  if (opened !== undefined) void opened.tasks.detachBackground();
  if (backgroundOwner !== undefined) hostRequests.finish(backgroundOwner);
  stopBackground?.();
  conversationViews.close();
  for (const observer of mainObservers.values()) observer.close();
  for (const worker of workers.values()) worker.controller.abort();
  await Promise.allSettled(pending);
} finally {
  if (application !== undefined) {
    const opened = await application.catch(() => undefined);
    if (opened !== undefined) {
      opened.stopInputDelivery();
      try {
        void opened.tasks.detachBackground();
        await opened.harness.close(BACKGROUND_CONTEXT);
        await opened.tasks.detachBackground();
        await opened.retrieval.close();
      }
      finally { await opened.telemetry.close(); }
    }
  }
}
