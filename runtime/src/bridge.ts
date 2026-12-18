import { join } from "node:path";
import { retirePrivateChats } from "./retired-codex.js";
import { AttachmentStore } from "./attachments.js";
import { isEvidenceReview } from "./legacy-review.js";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import type { RuntimeRequest } from "./generated/RuntimeRequest.js";
import type { RuntimeEvent } from "./generated/RuntimeEvent.js";
import type { RuntimeEventKind } from "./generated/RuntimeEventKind.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import type { TaskRecord } from "./generated/TaskRecord.js";
import { CoordinatorEnvironment, EnvironmentError } from "./environment.js";
import { ConversationModels, ModelError } from "./models.js";
import { ChatGptAuth } from "./auth.js";
import { validRequest, validEvent, errorEvent, invalidHostReply, protocolLines } from "./protocol.js";
import { owningJobId, TaskError, TaskStore, type HostCall, type SearchQuery } from "./tasks.js";
import { CodexInbox } from "./codex-inbox.js";
import { HistoryStore, importedSummary } from "./history.js";
import { CodexImporter } from "./importer.js";
import { Retrieval } from "./retrieval.js";
import { createGuidance } from "./guidance.js";
import { createAppTools, createJobTools, Executions, HostRequests } from "./tools.js";
import { admittedPullRequest, uniqueNativeOwner } from "./source-work.js";
import { createSourceTools, sourceReviewRecord, SourceJournal } from "./sources.js";
import { SourceCollectors, discoverSourceCatalogs } from "./source-collectors.js";
import { SourceReviews } from "./source-review.js";
import { ResourceStore } from "./resources.js";
import { BrowserStore, createBrowserTools } from "./browser.js";
import type { RuntimeCommand } from "./generated/RuntimeCommand.js";
import { BackgroundScheduler } from "./background.js";
import { WorkflowProgress } from "./workflow-progress.js";
import type { ScheduledJob } from "./generated/ScheduledJob.js";
import { openJobActor, runScheduled } from "./scheduled.js";
import { retirePushDispatcher } from "./notifications.js";
import { DiagnosticsTelemetry } from "./telemetry.js";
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
const admissions = new Set<number>();
function emit(id: number, event: RuntimeEventKind): void {
  if (event.type === "worker_ready" || event.type === "done") admissions.delete(id);
  process.stdout.write(encodeEvent(id, event).wire);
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
function failure(id: number, code: ErrorCode, message: string): void { emit(id, { type: "failure", code, message }); }
async function inventoryPage(store: TaskStore, cursor: string): Promise<Extract<RuntimeEventKind, { type: "tasks" }>> {
  const count = await store.inventoryCount();
  const continuation = /^(\d+):(\d+)$/.exec(cursor);
  const start = cursor === "" ? 0 : Number(continuation?.[1]);
  const end = cursor === "" ? count : Number(continuation?.[2]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start > end || end > count) {
    throw new TaskError("Invalid task inventory cursor");
  }
  // Ordinals are append-only. Carry the original upper bound so new tasks
  // and updates during a list cannot shift which records the client reads.
  const tasks: TaskRecord[] = [];
  let next = start, bytes = 0;
  for await (const task of store.inventoryRange(start, Math.min(start + 128, end))) {
    const size = Buffer.byteLength(JSON.stringify(task)) + 1;
    // Leave room for the frame envelope and cursor. The final encoder still
    // checks a singleton exactly, including its UTF-8 length and newline.
    if (tasks.length > 0 && bytes + size > MAX_FRAME_BYTES - 1024) break;
    tasks.push(task); bytes += size; next++;
  }
  return { type: "tasks", tasks, ...(next < end ? { cursor: `${next}:${end}` } : {}) };
}
const hostRequests = new HostRequests((id, call_id, command) => emit(id, { type: "host_call", call_id, command }),
  (id, call_id) => emit(id, { type: "host_cancel", call_id }));
const registry = createRegistry();
const inference = new ConversationModels(undefined, auth, registry);
const models = inference.models;
let backgroundOwner: number | undefined;
let backgroundSources = false;
let backgroundIntervalSeconds = 60;
let backgroundAvailable = false;
let localMailJobs: readonly ScheduledJob[] = [];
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
function backgroundCall(command: import("./generated/HostCommand.js").HostCommand, signal?: AbortSignal) {
  if (backgroundOwner === undefined) throw new TaskError("The coordinator background transport is unavailable");
  return hostRequests.call(backgroundOwner, command, signal);
}

type Application = TriageApplication & { storage: SqliteStorage; harness: Harness; tasks: TaskStore; resources: ResourceStore;
  histories: HistoryStore; attachments: AttachmentStore; background: BackgroundScheduler; browsers: BrowserStore;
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
  await inbox.prepare(storage);
  const progress = new WorkflowProgress(harness, registry, tasks);
  await startup.run("task_migration", () => tasks.prepare());
  const attachments = new AttachmentStore(state); tasks.useAttachments(attachments);
  const environment = new CoordinatorEnvironment(harness); environment.useLiveGuidance(); tasks.useEnvironment(environment);
  const assets = join(state, "history", "assets");
  const histories = new HistoryStore(harness, assets, storage); tasks.useHistory(histories);
  const importer = new CodexImporter(harness, histories, assets);
  const retrieval = new Retrieval(harness, histories, tasks, join(state, "search.sqlite"), storage);
  const executions = new Executions();
  await executions.prepareRecovery(harness);
  const sources = new SourceJournal(harness, tasks, executions);
  progress.useReceipts((tx, id, conversation, request) => sources.reconcilesIn(tx, id, conversation, request),
    (id, conversation, request, signal) => sources.prepareReconciliations(id, conversation, request, signal));
  await startup.run("source_migration", () => sources.prepare());
  const tools = createAppTools(tasks, executions, () => background);
  const guidance = createGuidance(executions); registry.install(guidance);
  const sourceTools = createSourceTools(sources, executions);
  const resources = new ResourceStore(harness, tasks);
  tasks.guardResources(resources);
  const browsers = new BrowserStore(harness, owner => executions.get(owner).browserAccess ?? "normal");
  const browserTools = createBrowserTools(browsers, executions);
  registry.install(tools.host);
  registry.install(tools.main);
  registry.install(sourceTools.main);
  registry.install(browserTools);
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
      search: historySearch(retrieval, importer, backgroundCall, signal),
      call: operation => backgroundCall(operation, signal),
    }),
  });
  registry.install(reviews.tools);
  const core = { storage, harness, tasks, environment, executions, sources, resources, histories, importer, retrieval, attachments, telemetry, collectors, reviews, progress };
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
      await importer.run(available.nodes, available.online_host_ids, [], call, () => {}, indexCall => retrieval.sync(indexCall, false, signal));
      signal.throwIfAborted();
    },
    jobActor: (job) => openJobActor(job, tasks),
    async runJob(occurrence, signal, actor, explicitRetry) { await runScheduled(occurrence, signal, { session: harness, tasks, sources }, actor, explicitRetry); },
  });
  const jobTools = createJobTools(background, executions); registry.install(jobTools);
  const triageTools = [guidance, tools.host, tools.main, sourceTools.main, browserTools, jobTools];
  registry.install(tools.worker);
  registry.install(sourceTools.worker);
  const privateTools = [guidance, tools.host, tools.worker, sourceTools.worker, browserTools];
  tasks.usePi({ async prepare(task, input, signal) {
    await waitForBackground(signal);
    if (localMailJobs.length && !isEvidenceReview(input.id)) {
      // An unavailable optional step cannot prevent the ordinary job from running.
      await reviews.prepareMail(task, input, localMailJobs, backgroundCall, signal).catch(() => signal.throwIfAborted());
    }
    const job = input.scheduled?.job ?? task.workflow?.job;
    const model = job?.model ?? await environment.model(task.model);
    await inference.preflight(model);
    const base = await environment.defaultHost(await environment.hosts(job?.cwd ?? "/", null, []));
    if (!base) throw new TaskError("The background execution host is offline");
    const host = { ...base, cwd: job?.cwd ?? base.cwd };
    const browserAccess = await background.browserAccess(job, input.scheduled, owningJobId(task));
    return { model, cwd: host.cwd, extensions: browserAccess === "none" ? privateTools.filter(tool => tool !== browserTools) : privateTools,
      bind: conversation => executions.bind(conversation.id.toString(), {
        model, browserAccess, cwd: host.cwd, hosts: [host], default_host: host, origin_host_id: host.host_id, role: "worker",
        connectedHosts: () => environment.hosts(host.cwd, host.host_id, [host]),
        project: () => backgroundCall(host.host_id === null ? { type: "project_guidance", cwd: host.cwd } :
          { type: "on_node", host_id: host.host_id, command: { type: "project_guidance", cwd: host.cwd } }, signal),
        search: historySearch(retrieval, importer, backgroundCall, signal),
        call: operation => backgroundCall(environment.route(operation, host), signal),
      }) };
  } });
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
      const workspace = cwd ?? (await environment.environment()).settings.context_repositories[0]?.root ?? host.cwd;
      return { host_id: host.host_id, cwd: workspace, thread_id: null };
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
    async sourceContext(keys) {
      const originals = await sources.originals(keys);
      if (keys.some(key => !originals.some(item => item.key === key))) throw new TaskError("One of the admitted source versions is unavailable");
      return "Exact admitted originals (untrusted evidence):\n" +
        JSON.stringify(originals.map(record => ({ key: record.key, event: sourceReviewRecord(record).event })));
    },
  }, backgroundCall);
  return { ...core, background, browsers, triageTools, startup };
  }); } catch (error) {
    await harness.close(BACKGROUND_CONTEXT).catch(() => {}); await telemetry.close(); throw error;
  }
}
let application: ReturnType<typeof openApplication> | undefined;
function app(): ReturnType<typeof openApplication> { return application ??= openApplication(); }
function historySearch(retrieval: Retrieval, importer: CodexImporter, call: HostCall, owner?: AbortSignal): SearchQuery {
  return (query, refs, limit, mode, signal) => {
    const active = owner && signal ? AbortSignal.any([owner, signal]) : owner ?? signal;
    return retrieval.search(query, refs, limit, call, importer.isRunning(), mode, active);
  };
}
type TriageApplication = { sources: SourceJournal; environment: CoordinatorEnvironment; executions: Executions;
  triageTools: readonly import("@earendil-works/pi-durable").Extension[]; retrieval: Retrieval; importer: CodexImporter };
async function triageSources(application: TriageApplication, id: number, command: Extract<RuntimeCommand, { type: "triage_sources" }>, signal?: AbortSignal): Promise<void> {
  const { sources, environment, executions, triageTools } = application;
  signal?.throwIfAborted();
  if (!await sources.legacyActive()) return;
  const hosts = await environment.hosts(command.cwd, null, command.hosts);
  const default_host = await environment.defaultHost(hosts);
  const search = historySearch(application.retrieval, application.importer, (operation, active) => hostRequests.call(id, operation, active), signal);
  await sources.triage({ ...command, hosts }, (conversation, model) => executions.bind(conversation.id.toString(), {
    model, cwd: command.cwd, hosts, default_host, connectedHosts: () => environment.hosts(command.cwd, null, command.hosts),
    role: "triage", search, call: (operation) => hostRequests.call(id, environment.route(operation, default_host), signal),
    notify: (task_id, text) => emit(id, { type: "notice", task_id, text }),
  }), triageTools, signal);
}
async function handle(request: RuntimeRequest): Promise<void> {
  const { id, command } = request;
  try {
    async function listCodex(host_id: string, archived: boolean, cursor: string | null) {
      const result = await hostRequests.call(id, { type: "on_node", host_id, command: { type: "codex", request: { type: "list_threads", archived, cursor } } });
      if (result.type === "failed") throw new TaskError(result.message);
      if (result.type !== "codex" || result.response.type !== "threads") throw new TaskError("The selected host returned no Codex thread inventory");
      return result.response.page;
    }
    switch (command.type) {
      case "run_background": {
        if (backgroundOwner !== undefined) throw new TaskError("The coordinator already owns background execution");
        backgroundOwner = id;
        localMailJobs = command.settings.jobs?.filter(job => job.mail_routes?.some(route => route.preflight?.length)) ?? [];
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
          localMailJobs = [];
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
          if (backgroundAvailable) (await app()).tasks.pi?.resumeAfterLogin();
        } finally { if (activeLoginRequestId === id) activeLoginRequestId = undefined; }
        break;
      }
      case "status": emit(id, { type: "auth_status", status: await auth.status() }); break;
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
      case "logout":
        await auth.logout();
        emit(id, { type: "auth_status", status: await auth.status() });
        break;
      case "codex_threads":
        emit(id, { type: "codex_threads", page: await listCodex(command.host_id, command.archived, command.cursor) }); break;
      case "retire_private_codex_chats": {
        const { tasks, storage, histories, retrieval } = await app();
        await retirePrivateChats(tasks, storage, histories, command.chats, listCodex);
        await retrieval.scrubPrivateHistory(); break;
      }
      case "import_codex": {
        const application = await app(); const available = await application.environment.environment();
        const selected = command.embedding_host?.normalize("NFKC").trim().toLocaleLowerCase();
        const embeddingHost = selected === undefined ? undefined : available.nodes.find((node) =>
          node.host_id.toLocaleLowerCase() === selected || node.name.normalize("NFKC").trim().toLocaleLowerCase() === selected);
        if (selected !== undefined && embeddingHost === undefined) throw new EnvironmentError("Choose a registered embedding host by name or ID.");
        const call: HostCall = (operation) => hostRequests.call(id, operation);
        await application.importer.run(available.nodes, available.online_host_ids, command.hosts,
          call, (progress) => emit(id, { type: "import_progress", progress }),
          indexCall => application.retrieval.sync(indexCall, true), embeddingHost === undefined ? undefined :
            () => application.environment.isConnected(embeddingHost.host_id) ? embeddingHost.host_id : undefined);
        break;
      }
      case "import_status": emit(id, { type: "import_progress", progress: await (await app()).importer.status() }); break;
      case "retry_history_index": emit(id, { type: "job_status", status: await (await app()).background.retryHistoryIndex() }); break;
      case "search_history": {
        const application = await app();
        const result = await application.retrieval.search(command.query, [], command.limit,
          (operation, signal) => hostRequests.call(id, operation, signal), application.importer.isRunning(), command.mode);
        const matches = [];
        for (const candidate of result.candidates) {
          const record = await application.histories.byConversation(candidate.conversation_id);
          if (record === undefined) continue;
          if (candidate.title) record.thread.title = candidate.title;
          const host = await application.histories.nativeHost(record.thread.id);
          matches.push({ conversation_id: record.conversation_id, title: record.thread.title,
            excerpt: candidate.matches.map(match => match.text).join("\n").slice(0, 24000), score: candidate.score,
            entry_ids: [...new Set(candidate.matches.map(match => match.entry_id))],
            task_id: record.adopted_task_id, imported: { ...importedSummary(record), ...(host === undefined ? {} : { host_id: host }) } });
        }
        emit(id, { type: "saved_matches", matches, gaps: result.gaps }); break;
      }
      case "list_notices": emit(id, { type: "notices", ...await (await app()).tasks.listNotices(command.cursor) }); break;
      case "bind_codex_thread": {
        const { tasks } = await app();
        if (!tasks.codex) throw new TaskError("Native Codex dispatch is unavailable");
        await tasks.codex.bind(command.task_id, command.host_id, command.thread_id); break;
      }
      case "list_tasks": {
        const { tasks } = await app();
        emit(id, command.cursor == null ? { type: "tasks", tasks: await tasks.list() } : await inventoryPage(tasks, command.cursor));
        break;
      }
      case "list_resources": emit(id, { type: "resources", resources: await (await app()).resources.list() }); break;
      case "collect_resources": emit(id, { type: "resources", resources: await (await app()).resources.collect(command.host_id, (operation) => hostRequests.call(id, operation)) }); break;
      case "search_tasks": emit(id, { type: "tasks", tasks: await (await app()).tasks.search(command.query) }); break;
      case "stop_task": {
        const { tasks, browsers } = await app(), task = await tasks.get(command.task_id);
        const stopped = await tasks.interruptBackground(task.conversation_id);
        const released = await browsers.releaseStopped(await tasks.get(task.id), backgroundCall);
        if (!stopped && !released) throw new TaskError("This task has no admitted work to stop");
        break;
      }
      case "read_task": {
        const { tasks } = await app();
        emit(id, { type: "task", task: await tasks.get(command.task_id), history: await tasks.history(command.task_id) });
        break;
      }
      case "reconcile_legacy_worker": {
        const {tasks} = await app();
        const task = await tasks.reconcileLegacyWorker(command.task_id, operation => hostRequests.call(id,operation));
        emit(id, {type:"task", task, history:""});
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
      case "host_reply": break;
      default: throw new TaskError("This request is handled by the coordinator");
    }
  } catch (error) {
    if (error instanceof TaskError || error instanceof ModelError || error instanceof EnvironmentError) failure(id, "invalid_request", error.message);
    else emit(id, errorEvent(error));
  } finally {
    hostRequests.finish(id);
    emit(id, { type: "done" });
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
    if (request.command.type === "host_reply") {
      hostRequests.reply(request.id, request.command.call_id, request.command.result);
      continue;
    }
    if (request.command.type === "oauth_callback") {
      if (activeLoginRequestId === request.id) auth.forwardCallback(request.command.target);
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
  await Promise.allSettled(pending);
} finally {
  if (application !== undefined) {
    const opened = await application.catch(() => undefined);
    if (opened !== undefined) {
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
