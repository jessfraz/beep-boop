import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxAssistantMessage, fauxProvider, fauxToolCall, type FauxResponseStep } from "@earendil-works/pi-ai";
import { createRegistry, defineEntry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { HistoryStore } from "../src/history.js";
import { ConversationModels } from "../src/models.js";
import { TaskStore } from "../src/tasks.js";
import { createAppTools, Executions } from "../src/tools.js";
import { transcript } from "../src/transcript.js";
import type { DelegationDecision } from "../src/generated/DelegationDecision.js";
import type { HostCommand } from "../src/generated/HostCommand.js";
import type { SearchResult } from "../src/search.js";
import type { WorkerHost } from "../src/generated/WorkerHost.js";
import { fixtureModel } from "./model.js";

const Decision = defineEntry<DelegationDecision>("agent.delegation");
const host: WorkerHost = { host_id: null, name: "fixture", rex_server: null, coordinator: null, cwd: "/example/project", agent_program: "/example/agent" };
const tool = (args: Parameters<typeof fauxToolCall>[1], id: string) => fauxAssistantMessage(fauxToolCall("delegate_task", args, { id }), { stopReason: "toolUse" });
async function open(directory: string) {
  const models = createModels(), registry = createRegistry();
  const faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 }); models.setProvider(faux.provider);
  const session = await Harness.open(await SqliteStorage.open(await openNodeSqliteDatabase(join(directory, "session.sqlite"))),
    { models, registry, identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const tasks = new TaskStore(session, new ConversationModels(models)), imported = new HistoryStore(session); tasks.useHistory(imported);
  const executions = new Executions(), tools = createAppTools(tasks, executions); registry.install(tools.main);
  const root = await session.root(BACKGROUND_CONTEXT), effects: HostCommand[] = [];
  let found: SearchResult = { candidates: [], gaps: [] };
  const release = executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], model: fixtureModel,
    search: async () => found, async call(command) {
      effects.push(command);
      throw new Error("Unexpected host effect");
    } });
  await tasks.inference.configure(root, fixtureModel, { extensions: [tools.main] });
  async function turn(steps: FauxResponseStep[]) {
    faux.setResponses(steps);
    assert.equal((await (await root.submit({ type: "input", content: "Refine the same cleanup effort." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
    assert.equal(faux.getPendingResponseCount(), 0);
  }
  async function decisions() { return (await root.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT)).items.filter(Decision.is); }
  return { session, tasks, imported, root, faux, effects, turn, decisions, related(result: SearchResult) { found = result; },
    async close() { release(); await session.close(BACKGROUND_CONTEXT); } };
}

test("forced new delegation requires a separate-outcome reason when related work exists", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-delegation-")); let app = await open(directory);
  try {
    const old = await app.tasks.create({ title: "Organize device playbooks", outcome: "Finish the broader cleanup", model: fixtureModel });
    app.related({ candidates: [{ conversation_id: old.conversation_id, score: 0.91, matches: [{ entry_id: "old-evidence", text: "The same cleanup effort", source_refs: [] }] }],
      gaps: ["Synthetic import indexing is incomplete"] });
    await app.turn([tool({ title: "Retire obsolete orchestration", outcome: "Clean up more", input: "Continue cleanup", new_task: true }, "forced-without-reason"),
      fauxAssistantMessage("The existing cleanup remains available for continuation.")]);
    assert.equal(app.effects.length, 0, "Related work must not be bypassed into a new allocation without a separate-outcome reason");
    assert.deepEqual((await app.tasks.list()).map((task) => task.id), [old.id]);
    const [entry] = await app.decisions(); assert.ok(entry);
    assert.equal(entry.data.actor_conversation_id, app.root.id.toString()); assert.equal(entry.data.tool_call_id, "forced-without-reason");
    assert.equal(entry.data.query, "Continue cleanup Retire obsolete orchestration");
    assert.deepEqual(entry.data.selection, { kind: "considered" });
    assert.deepEqual(entry.data.candidates.map(({ conversation_id, task_id }) => ({ conversation_id, task_id })),
      [{ conversation_id: old.conversation_id, task_id: old.id }]);
    assert.ok(entry.data.candidates.every((candidate) => Number.isFinite(candidate.score) && candidate.score > 0));
    assert.deepEqual(entry.data.gaps, ["Synthetic import indexing is incomplete"]);
    assert.equal(entry.model, undefined); assert.deepEqual(transcript(entry), []);
    const indexed = []; for await (const record of app.tasks.records(app.root.id.toString())) indexed.push(record.entry_id);
    assert.equal(indexed.includes(entry.id.toString()), false, "Private decision metadata must not become search text");
    assert.equal(app.faux.state.callCount, 2);
    const decision = entry.data;
    await app.close(); app = await open(directory);
    const { recordDelegation } = await import("../src/delegation.js");
    await Promise.all([0, 1].map(() => app.session.commit((tx) => recordDelegation(tx, app.root.id, decision), BACKGROUND_CONTEXT)));
    assert.deepEqual((await app.decisions()).map((entry) => entry.data), [decision], "Reopen and replay must not duplicate decision receipts");
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
