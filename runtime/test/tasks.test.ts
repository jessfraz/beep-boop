import { ConversationModels } from "../src/models.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxProvider } from "@earendil-works/pi-ai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { TaskStore } from "../src/tasks.js";
import { createAppTools, Executions, HostRequests } from "../src/tools.js";
import type { HostCommand } from "../src/generated/HostCommand.js";
import { history } from "../src/transcript.js";
async function open(directory: string) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite"));
  await database.exec("PRAGMA synchronous = FULL");
  const storage = await SqliteStorage.open(database);
  const faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 });
  const models = createModels(); models.setProvider(faux.provider);
  const registry = createRegistry();
  const session = await Harness.open(storage, { models, registry, identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const tasks = new TaskStore(session, new ConversationModels(models));
  const executions = new Executions();
  const tools = createAppTools(tasks, executions);
  registry.install(tools.host); registry.install(tools.main);
  return { session, tasks, executions, tools, faux };
}

test("task creation is idempotent and source links/full history survive SQLite reopen", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-task-"));
  let app = await open(directory);
  try {
    const id = randomUUID();
    const source = { provider: "mail", account: "alpha", thread_id: "thread-one" };
    const created = await app.tasks.create({ id, title: "Supplier quote", outcome: "Resolve the quote", sources: [source] });
    const duplicate = await app.tasks.create({ id, title: "Ignored duplicate", outcome: "Not another conversation" });
    assert.equal(duplicate.conversation_id, created.conversation_id);
    assert.equal((await app.tasks.list()).length, 1);
    const conversation = await app.tasks.conversation(created.conversation_id);
    await conversation.submit({ type: "write", entry: { kind: "fixture.evidence", model: [
      { role: "user", content: "The original message names the violet capacitor.", timestamp: Date.now() },
    ] } }, BACKGROUND_CONTEXT);
    await conversation.submit({ type: "write", entry: { kind: "fixture.later_context", model: [
      { role: "user", content: "Later unrelated context. ".repeat(6000), timestamp: Date.now() },
    ] } }, BACKGROUND_CONTEXT);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await open(directory);
    assert.equal((await app.tasks.search("violet capacitor"))[0]?.id, id);
    assert.equal((await app.tasks.search("", [source]))[0]?.id, id);
    assert.equal((await app.tasks.search("", [{ ...source, account: "beta" }])).length, 0);
    assert.doesNotMatch(await app.tasks.history(id), /violet capacitor/, "Read context is bounded while lookup still searches original history");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("several relevant conversations remain distinct and searchable", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-task-")); const app = await open(directory);
  try {
    const source = { provider: "mail", account: "alpha", thread_id: "offer" };
    const listing = await app.tasks.create({ title: "Marketplace listing", outcome: "Price the jacket", sources: [source] });
    const offer = await app.tasks.create({ title: "Marketplace offer", outcome: "Resolve the jacket offer", sources: [source] });
    assert.notEqual(listing.conversation_id, offer.conversation_id);
    assert.deepEqual(new Set((await app.tasks.search("jacket", [source])).map((task) => task.id)), new Set([listing.id, offer.id]));
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("task input bytes are bounded and stable input IDs cannot change content", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-task-")); const app = await open(directory);
  try {
    const task = await app.tasks.create({ title: "Bounded work", outcome: "Drain a bounded instruction queue" });
    const id = randomUUID();
    await app.tasks.enqueue(task.id, "First instruction", id); await app.tasks.enqueue(task.id, "First instruction", id);
    await assert.rejects(app.tasks.enqueue(task.id, "Changed instruction", id), /different content/);
    await assert.rejects(app.tasks.enqueue(task.id, "🧪".repeat(20_000)), /UTF-8 bytes/);
    assert.equal((await app.tasks.get(task.id)).pending.length, 1);
    assert.equal((await app.tasks.get(task.id)).pending[0]?.content, "First instruction");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("host replies are correlated to their request and release resources when a request ends", async () => {
  const emitted: { request: number; call: string; command: HostCommand }[] = [];
  const requests = new HostRequests((request, call, command) => emitted.push({ request, call, command }));
  const pending = requests.call(7, { type: "read_file", path: "example", offset: 0, limit: 10 });
  const call = emitted[0]; assert.ok(call);
  assert.equal(requests.reply(8, call.call, { type: "file", content: "wrong", truncated: false }), false);
  assert.equal(requests.reply(7, call.call, { type: "file", content: "right", truncated: false }), true);
  assert.deepEqual(await pending, { type: "file", content: "right", truncated: false });
  assert.equal(requests.reply(7, call.call, { type: "written" }), false);
  const abandoned = requests.call(9, { type: "read_file", path: "example", offset: 0, limit: 10 });
  const rejected = assert.rejects(abandoned, /ended before/); requests.finish(9); await rejected;
});

test("an actor stop cancels only its calls and retains an external write until its actual receipt", async () => {
  const emitted: { request: number; call: string }[] = [], cancelled: string[] = [];
  const requests = new HostRequests((request, call) => emitted.push({ request, call }), (_request, call) => cancelled.push(call));
  const controller = new AbortController(); let settled = false;
  const write = requests.call(7, { type: "write_file", path: "/example/owned-write", content: "Verified content" }, controller.signal)
    .finally(() => { settled = true; });
  const other = requests.call(7, { type: "read_file", path: "/example/other-actor", offset: 0, limit: 10 });
  const first = emitted[0], second = emitted[1]; assert.ok(first && second);
  controller.abort(); await Promise.resolve();
  assert.deepEqual(cancelled, [first.call]); assert.equal(settled, false);
  assert.equal(requests.reply(7, second.call, { type: "file", content: "Unaffected", truncated: false }), true);
  assert.deepEqual(await other, { type: "file", content: "Unaffected", truncated: false });
  assert.equal(settled, false, "Cancellation cannot infer whether an external write committed");
  assert.equal(requests.reply(7, first.call, { type: "written" }), true); assert.deepEqual(await write, { type: "written" });
  await assert.rejects(requests.call(7, { type: "write_file", path: "/example/late-write", content: "Must not run" }, controller.signal), /actor stopped/);
  assert.equal(emitted.length, 2);
});
