import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxProvider, fauxAssistantMessage, fauxToolCall, type JsonObject } from "@earendil-works/pi-ai";
import { createRegistry, Harness, ProviderDoc } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { CoordinatorEnvironment } from "../../src/environment.js";
import { HistoryStore } from "../../src/history.js";
import { createGuidance } from "../../src/guidance.js";
import { ConversationModels } from "../../src/models.js";
import { SourceJournal, createSourceTools } from "../../src/sources.js";
import { TaskStore } from "../../src/tasks.js";
import { createAppTools, Executions } from "../../src/tools.js";
import type { AgentNode } from "../../src/generated/AgentNode.js";
import type { HostCommand } from "../../src/generated/HostCommand.js";
import type { HostResult } from "../../src/generated/HostResult.js";
import type { ScheduledOccurrence } from "../../src/generated/ScheduledOccurrence.js";
import type { WorkerRef } from "../../src/generated/WorkerRef.js";
import { exampleJob, START, type FakeClock } from "./background-runtime.js";
import { fixtureModel } from "../model.js";

export const scheduledOccurrence: ScheduledOccurrence = { id: "example-occurrence", job: exampleJob(), schedule_id: "daily", scheduled_at: START };
export const node: AgentNode = { host_id: "11111111-1111-4111-8111-111111111111", name: "fixture",
  rex_server: null, agent_program: "/fixture/agent", home_directory: "/workspace/example", coordinator: null,
  launch: { state_dir: null, runtime: null, config: null, instructions: null, model: fixtureModel } };
export const binding: WorkerRef = { host_id: node.host_id, session_id: "session:22222222-2222-4222-8222-222222222222",
  window_id: "window:33333333-3333-4333-8333-333333333333", block_id: "block:44444444-4444-4444-8444-444444444444" };

export async function openScheduled(directory: string, guidanceVersion = "original", clock?: FakeClock) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite"));
  await database.exec("PRAGMA synchronous = FULL");
  const models = createModels(), faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }, { id: "fixture-updated" }], tokensPerSecond: 1_000_000 });
  models.setProvider(faux.provider);
  const registry = createRegistry();
  const storage = await SqliteStorage.open(database);
  const session = await Harness.open(storage, { models, registry,
    ...(clock === undefined ? {} : { now: clock.now, setTimer: clock.setTimer }),
    identity: { attribution: null }, settings: { retry: { enabled: false } } }, BACKGROUND_CONTEXT);
  const inference = new ConversationModels(models), tasks = new TaskStore(session, inference);
  const histories = new HistoryStore(session); tasks.useHistory(histories);
  const environment = new CoordinatorEnvironment(session); environment.useLiveGuidance(); tasks.useEnvironment(environment);
  await environment.configure({ node, settings: { model: fixtureModel, instructions: "Current global policy.", context_repositories: [], sources: [] } });
  environment.setConnected([node.host_id]);
  const executions = new Executions(), tools = createAppTools(tasks, executions), guidance = createGuidance(executions);
  await executions.prepareRecovery(session);
  registry.install(guidance); registry.install(tools.host); registry.install(tools.main); registry.install(tools.worker);
  const sources = new SourceJournal(session, tasks, executions);
  const sourceTools = createSourceTools(sources, executions); registry.install(sourceTools.main); registry.install(sourceTools.worker);
  const commands: HostCommand[] = [];
  const call = async (request: HostCommand): Promise<HostResult> => {
    let command = request;
    while (command.type === "on_node") command = command.command;
    commands.push(command);
    if (command.type === "reload_guidance") return { type: "shared_guidance", global: { text: "FRESH_GLOBAL_POLICY", sources: [] },
      workflow_policy: "Current execution policy.", context_repositories: [], context_sources: [] };
    if (command.type === "project_guidance") return { type: "project_guidance", snapshot: { text: `FRESH_PROJECT_POLICY_${guidanceVersion}`, sources: [] } };
    if (command.type === "exec") return { type: "process", exit_code: 0, stdout: "owned host tool output", stderr: "", truncated: false };
    if (command.type === "read_file") return { type: "file", content: await readFile(command.path, "utf8"), truncated: false };
    return { type: "failed", message: "The fixture received an unsupported host command" };
  };
  tasks.usePi({ async prepare(task,input) {
    const job = input.scheduled?.job ?? task.workflow?.job, model = job?.model ?? task.model ?? fixtureModel;
    return { model, cwd: job?.cwd ?? node.home_directory, extensions: [guidance,tools.host,tools.worker,sourceTools.worker],
      bind: conversation => executions.bind(conversation.id.toString(),{ model,cwd: job?.cwd ?? node.home_directory,hosts: [],role:"worker",call }) };
  } });
  const close = async () => {
    const detached = tasks.detachBackground();
    await session.close(BACKGROUND_CONTEXT); await detached;
  };
  return { session, storage, tasks, sources, environment, call, commands, faux, executions, registry, sourceTools, tools, guidance, close };
}

type Start = Extract<Extract<HostCommand, { type: "codex" }>["request"], { type: "start_turn" }>;

/** Only the remote Codex boundary is synthetic; scheduling, receipts and task state use SQLite. */
export function nativeJobs(app: Awaited<ReturnType<typeof openScheduled>>) {
  const starts: Start[] = [], turns = new Map<string, string | Error | Promise<string | Error>>();
  const native = {
    starts, online: true,
    answer: (_request: Start): string | Error | Promise<string | Error> => new Error("Unexpected native turn"),
  };
  app.tasks.useCodex({
    available: () => native.online,
    target: async task => {
      if (!native.online) throw new Error("The native execution host is offline");
      return { host_id: node.host_id, thread_id: null, cwd: task.workflow?.job.cwd ?? node.home_directory };
    },
    sourceContext: async () => "",
    async call(host, request) {
      if (!native.online || host !== node.host_id) throw new Error("The native execution host is offline");
      switch (request.type) {
        case "create_thread": return { type: "codex", response: { type: "thread", thread_id: crypto.randomUUID() } };
        case "start_turn": {
          const turn = crypto.randomUUID();
          starts.push(request); turns.set(turn, native.answer(request));
          return { type: "codex", response: { type: "accepted", turn_id: turn } };
        }
        case "turn_state": {
          const result = await turns.get(request.turn_id);
          if (result === undefined) throw new Error("Unknown fixture turn");
          return { type: "codex", response: result instanceof Error ? { type: "failed", message: result.message } : { type: "completed", text: result } };
        }
        default: throw new Error("Unexpected native request: " + request.type);
      }
    },
  });
  return native;
}

type PiRequest = { prompt: string; model: string; conversation_id: string; input_id: string };
export function piJobs(app: Awaited<ReturnType<typeof openScheduled>>) {
  const starts: PiRequest[] = [], inputs = new Map<string, { conversation_id: string; input_id: string }>();
  const backend = { starts, online: true, beforePrepare: async (_inputId: string): Promise<void> => {},
    answer: (_input: PiRequest): string | Error | Promise<string | Error> => new Error("Unexpected Pi input") };
  app.tasks.usePi({ async prepare(task, input) {
    if (!backend.online) throw new Error("The Pi fixture host is offline");
    await backend.beforePrepare(input.id);
    const model = input.scheduled?.job.model ?? task.workflow?.job.model ?? task.model ?? fixtureModel;
    const conversation = await app.tasks.conversation(task.conversation_id);
    const provider = await app.session.commit(tx => tx.doc(ProviderDoc,conversation.id).then(doc => doc.sessionId), BACKGROUND_CONTEXT);
    inputs.set(provider,{ conversation_id: task.conversation_id,input_id:input.id });
    return { model, cwd: input.scheduled?.job.cwd ?? task.workflow?.job.cwd ?? node.home_directory,
      extensions: [app.guidance,app.tools.host,app.tools.worker,app.sourceTools.worker],
      bind: conversation => app.executions.bind(conversation.id.toString(), { model, cwd: node.home_directory, hosts: [], role: "worker", call: app.call }) };
  } });
  const respond: Parameters<typeof app.faux.setResponses>[0][number] = async (context,options,_state,model) => {
    const last = context.messages.at(-1);
    if (last?.role === "toolResult" && last.toolName === "record_task") {
      if (last.isError) throw new Error(JSON.stringify(last.content));
      return fauxAssistantMessage("");
    }
    const owned = inputs.get(options?.sessionId ?? "");
    if (!owned) throw new Error("Unknown Pi fixture conversation");
    const request = { ...owned, prompt: JSON.stringify(context.messages), model: model.id };
    starts.push(request);
    const output = await backend.answer(request);
    if (output instanceof Error) return fauxAssistantMessage("",{ stopReason: "error", errorMessage: output.message });
    if (output.startsWith("{")) {
      const record: JsonObject = JSON.parse(output);
      return fauxAssistantMessage(fauxToolCall("record_task",record),{ stopReason: "toolUse" });
    }
    return fauxAssistantMessage(output);
  };
  app.faux.setResponses(Array.from({ length: 80 }, () => respond));
  return backend;
}
