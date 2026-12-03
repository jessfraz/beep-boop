import { retainedChild } from "./fixtures/retained-task.js";
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { scheduledTaskId } from "../src/scheduled.js";
import { Type } from "typebox";
import { exampleJob } from "./fixtures/background-runtime.js";
import { Owners } from "../src/codex-work.js";
import { retirePrivateChats } from "../src/retired-codex.js";
import { Retrieval } from "../src/retrieval.js";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxAssistantMessage, fauxProvider, fauxThinking, fauxToolCall } from "@earendil-works/pi-ai";
import { createRegistry, defineDocFamily, defineExtension, defineTool, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { CoordinatorEnvironment } from "../src/environment.js";
import { HistoryStore, ImportedItemEntry, ImportedThreadEntry, importedText } from "../src/history.js";
import { HistoryObservation } from "../src/history-revisions.js";
import { ConversationModels } from "../src/models.js";
import { TaskStore } from "../src/tasks.js";
import { createAppTools, Executions } from "../src/tools.js";
import { createSourceTools, SourceJournal } from "../src/sources.js";
import { SearchIndex, type Embed, type SearchRecord } from "../src/search.js";
import { history } from "../src/transcript.js";
import { fixtureModel } from "./model.js";
import type { EmbeddingSpace } from "../src/generated/EmbeddingSpace.js";
import type { HostCall } from "../src/tasks.js";
import type { HistoryImportBatch } from "../src/generated/HistoryImportBatch.js";
import type { HistoryItem } from "../src/generated/HistoryItem.js";
import type { HistoryAssetRef } from "../src/generated/HistoryAssetRef.js";
import type { WorkerHost } from "../src/generated/WorkerHost.js";

const host: WorkerHost = { host_id: null, name: "fixture", rex_server: null, coordinator: null, cwd: "/workspace/current", agent_program: "/example/agent" };
function item(id: string, text: string, role: HistoryItem["role"] = "user", version = "v1"): HistoryItem {
  return { id, turn_id: "turn-one", kind: role === "user" ? "userMessage" : "agentMessage", role, text, version, order: Number(id.slice(-1)) || 0,
    timestamp_ms: 1, data: { type: role === "user" ? "userMessage" : "agentMessage", text }, assets: [] };
}
function batch(items: HistoryItem[], extra: Partial<HistoryImportBatch> = {}): HistoryImportBatch {
  return { host_id: "host-one", thread: { id: "native-one", title: "Resolve the old quote", cwd: "/old/source/directory", created_at: 1, updated_at: 2,
    version: "thread-v1", version_reliable: true, archived: true, forked_from_id: null, parent_thread_id: null }, items, next_cursor: null, gaps: [], complete: true, ...extra };
}
async function open(directory: string) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite")); const storage = await SqliteStorage.open(database);
  const models = createModels(); const faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 }); models.setProvider(faux.provider);
  const registry = createRegistry();
  const session = await Harness.open(storage, { models, registry, identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const imported = new HistoryStore(session, join(directory, "assets"), storage); const tasks = new TaskStore(session, new ConversationModels(models)); tasks.useHistory(imported);
  const executions = new Executions(); const tools = createAppTools(tasks, executions);
  registry.install(tools.main); registry.install(tools.host);
  return { session, storage, imported, tasks, faux, executions, tools, registry };
}

test("legacy native host resolution uses a unique matching checkpoint without changing newer history", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-legacy-host-")); let app = await open(directory);
  const sourceHost = randomUUID(), replicaHost = randomUUID();
  const legacy = defineDocFamily<{ host_id?: string }, null>({ kind: "agent.history.threads", scope: "session", family: true,
    version: 1, initial: () => ({}), checkpointWhen: () => true });
  async function forgetHost(id: string): Promise<void> {
    const key = createHash("sha256").update(JSON.stringify(["codex", id])).digest("hex");
    await app.session.commit(async tx => { delete (await tx.doc(legacy, key, null)).host_id; }, BACKGROUND_CONTEXT);
  }
  try {
    const environment = new CoordinatorEnvironment(app.session);
    for (const id of [sourceHost, replicaHost]) await environment.register({ host_id: id, name: id, rex_server: null,
      agent_program: "/example/agent", home_directory: "/example", coordinator: null,
      launch: { state_dir: null, runtime: null, config: null, instructions: null, model: null } });
    const source = batch([item("item1", "Retained source")], { host_id: sourceHost, complete: false,
      gaps: [{ code: "unavailable", item_id: "attachment", message: "Missing source attachment" }] });
    const saved = await app.imported.import(source, null);
    assert.equal((await app.imported.checkpoint(source.thread.id, sourceHost))?.snapshot, undefined);
    await forgetHost(source.thread.id);
    const stale = { ...source, items: [], thread: { ...source.thread, title: "Older native copy", updated_at: 1, version: "older" } };
    await app.imported.import(stale);
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal(await app.imported.nativeHost(source.thread.id), sourceHost, "route the old canonical version using its retained source receipt");
    assert.deepEqual(await app.imported.get(source.thread.id), saved.conversation);
    await app.imported.import({ ...stale, host_id: replicaHost });
    assert.equal(await app.imported.nativeHost(source.thread.id), undefined, "copies on two hosts do not establish a unique origin");

    for (const change of [{ version: "other-version" }, { updated_at: 3 }, { version_reliable: false }]) {
      const thread = { ...source.thread, id: randomUUID() };
      await app.imported.import({ ...source, thread }, null);
      await app.imported.import({ ...source, host_id: "historical-host", thread: { ...thread, ...change } }, null);
      await forgetHost(thread.id);
      assert.equal(await app.imported.nativeHost(thread.id), undefined, "attribution requires a reliable, exact version and timestamp");
    }
    await app.imported.import({ ...source, host_id: replicaHost, thread: { ...source.thread, updated_at: 3, version: "newer" } });
    assert.equal(await app.imported.nativeHost(source.thread.id), replicaHost, "an explicit current source takes precedence");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("lineage reconciliation changes only a current reliable record and leaves unchanged observations read-only", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-lineage-")); const app = await open(directory);
  try {
    const source = batch([item("item1", "Retain the original discussion")]);
    const saved = await app.imported.import(source);
    const conversation = await app.imported.conversation(saved.conversation.conversation_id); assert.ok(conversation);
    const before = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
    const commit = app.session.commit.bind(app.session); let commits = 0;
    app.session.commit = (change, context) => { commits += 1; return commit(change, context); };
    const observed = { ...source.thread, parent_thread_id: "native-parent", forked_from_id: "native-fork" };
    await app.imported.reconcileLineage({ ...observed, id: "unknown-source" });
    await app.imported.reconcileLineage({ ...observed, version_reliable: false });
    await app.imported.reconcileLineage({ ...observed, version: "different-version" });
    await app.imported.reconcileLineage({ ...observed, updated_at: source.thread.updated_at - 1 });
    await app.imported.reconcileLineage(source.thread);
    assert.equal(commits, 0, "Unchanged and ineligible observations must not rebuild receipts or start a native commit");
    await app.imported.reconcileLineage({ ...observed, title: "A listing preview", cwd: "/another/listing", archived: false });
    assert.equal(commits, 1);
    assert.deepEqual(await app.imported.get(source.thread.id), { ...saved.conversation, thread: { ...source.thread,
      parent_thread_id: observed.parent_thread_id, forked_from_id: observed.forked_from_id } });
    await app.imported.reconcileLineage(observed); assert.equal(commits, 1);
    assert.deepEqual(await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT), before);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a delayed lineage repair preserves concurrent adoption and cannot overwrite newer native observations", async (t) => {
  for (const change of ["adoption", "version", "timestamp"]) await t.test(change, async () => {
    const directory = await mkdtemp(join(tmpdir(), "agent-history-lineage-race-")); const app = await open(directory);
    let entered = () => {}, release = () => {};
    const began = new Promise<void>((resolve) => { entered = resolve; }), gate = new Promise<void>((resolve) => { release = resolve; });
    let repair: Promise<void> | undefined;
    try {
      const source = batch([item("item1", "Retain the original discussion")]);
      const imported = await app.imported.import(source), commit = app.session.commit.bind(app.session); let held = false;
      app.session.commit = async (body, context) => {
        if (!held) { held = true; entered(); await gate; }
        return commit(body, context);
      };
      repair = app.imported.reconcileLineage({ ...source.thread, parent_thread_id: "listing-parent", forked_from_id: "listing-fork" });
      await began;
      if (change === "adoption") await app.tasks.adopt(imported.conversation.conversation_id, { id: randomUUID(),
        outcome: "Continue the existing discussion", evidence: "Current adoption context", model: fixtureModel });
      else await app.imported.import({ ...source, thread: { ...source.thread, version: change === "version" ? "newer-v2" : source.thread.version,
        updated_at: source.thread.updated_at + 1, parent_thread_id: "newer-parent", forked_from_id: "newer-fork" } });
      const current = await app.imported.get(source.thread.id); assert.ok(current);
      const conversation = await app.imported.conversation(imported.conversation.conversation_id); assert.ok(conversation);
      const before = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
      release(); await repair;
      assert.deepEqual(await app.imported.get(source.thread.id), change === "adoption" ? { ...current, thread: { ...current.thread,
        parent_thread_id: "listing-parent", forked_from_id: "listing-fork" } } : current);
      assert.deepEqual(await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT), before);
      if (change === "adoption") assert.equal(await app.imported.evidence(imported.conversation.conversation_id), "Current adoption context");
      assert.equal(app.faux.state.callCount, 0);
    } finally { release(); await repair; await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
  });
});

test("legacy oversized previews stay intact as evidence and become bounded titles on reads and adoption", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-")); const app = await open(directory);
  try {
    const preview = "Synthetic 🦀 topic\n\t".repeat(20_000);
    const source = batch([item("item1", preview)]); source.thread.title = preview;
    const saved = await app.imported.import(source);
    const expected = Array.from(preview.replace(/\s+/gu, " ").trim()).slice(0, 128).join("");
    assert.equal(saved.conversation.thread.title, expected);
    assert.equal((await app.imported.get(source.thread.id))?.thread.title, expected);
    const conversation = await app.imported.conversation(saved.conversation.conversation_id); assert.ok(conversation);
    const page = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
    const metadata = page.items.find(ImportedThreadEntry.is); assert.ok(metadata);
    assert.equal(metadata.data.thread.title, preview, "Retained source metadata must not be rewritten");
    assert.equal(importedText(metadata), expected);
    const original = page.items.find(ImportedItemEntry.is); assert.ok(original);
    assert.equal(await app.imported.indexText(original), preview, "The original message remains fully searchable");
    const task = await app.tasks.adopt(saved.conversation.conversation_id, { id: randomUUID(),
      outcome: "Continue the existing conversation", evidence: "Historical topic", model: fixtureModel });
    assert.equal(task.title, expected);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("inert imports deduplicate overlapping hosts, survive page interruption and retain versions without creating tasks or executions", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-")); let app = await open(directory);
  try {
    const first = await app.imported.import(batch([item("item1", "The violet capacitor was approved.")], { complete: false, next_cursor: "page-two" }));
    assert.equal((await app.imported.checkpoint("native-one", "host-one"))?.next_cursor, "page-two");
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const [left, right] = await Promise.all([
      app.imported.import(batch([item("item1", "The violet capacitor was approved."), item("item2", "Supplier agreed.", "assistant")])),
      app.imported.import(batch([item("item2", "Supplier agreed.", "assistant"), item("item3", "Native tool evidence", "tool")], { host_id: "host-two" })),
    ]);
    assert.equal(left.conversation.conversation_id, first.conversation.conversation_id);
    assert.equal(right.conversation.conversation_id, first.conversation.conversation_id);
    assert.equal(left.added_items + right.added_items, 2);
    const unchanged = await app.imported.import(batch([], { host_id: "host-three", complete: false }));
    assert.equal(unchanged.conversation.complete, true); assert.equal(unchanged.entry_ids.length, 0);
    assert.equal((await app.imported.checkpoint("native-one", "host-one"))?.complete, true);
    const conversation = await app.imported.conversation(first.conversation.conversation_id); assert.ok(conversation);
    const entries = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
    assert.equal(entries.items.filter((entry) => ImportedItemEntry.is(entry)).length, 3);
    assert.ok(entries.items.every((entry) => entry.model === undefined));
    assert.deepEqual((await conversation.context(BACKGROUND_CONTEXT)).messages, []);
    assert.equal((await app.session.commit((tx) => tx.scanTasks({}, 100), BACKGROUND_CONTEXT)).items.length, 0);
    assert.deepEqual(await app.tasks.list(), []); assert.equal(app.faux.state.callCount, 0);
    const updated = batch([item("item2", "Supplier revised its agreement.", "assistant", "v2")]);
    updated.thread = { ...updated.thread, version: "thread-v2", updated_at: 3 };
    await app.imported.import(updated);
    const fork = batch([item("item1", "Separate fork")]); fork.thread = { ...fork.thread, id: "native-fork", forked_from_id: "native-one", parent_thread_id: "native-one" };
    const separate = await app.imported.import(fork); assert.notEqual(separate.conversation.conversation_id, first.conversation.conversation_id);
    assert.equal(separate.conversation.thread.forked_from_id, "native-one");
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal((await app.imported.import(updated)).added_items, 0);
    assert.equal((await app.imported.get("native-one"))?.conversation_id, first.conversation.conversation_id);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("failed native commit cannot publish a conversation mapping or item receipt", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-atomic-")); let app = await open(directory);
  try {
    const commit = app.storage.commit.bind(app.storage); let fail = true;
    app.storage.commit = async (batches, receive, context) => { if (fail && batches.some((writes) => writes.some((write) => write.type === "entry"))) { fail = false; throw new Error("Injected commit failure"); } return commit(batches, receive, context); };
    await assert.rejects(app.imported.import(batch([item("item1", "Retain one original")])), /Injected commit failure/);
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal(await app.imported.get("native-one"), undefined);
    const result = await app.imported.import(batch([item("item1", "Retain one original")]));
    assert.equal(result.added_items, 1); assert.equal((await app.imported.import(batch([item("item1", "Retain one original")]))).added_items, 0);
    assert.equal((await app.tasks.list()).length, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("an unreliable same-version observation retains items without claiming a failed reread is complete", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-unreliable-")); const app = await open(directory);
  try {
    const initial = batch([item("item1", "Retain this known item")]); initial.thread.version_reliable = false;
    const first = await app.imported.import(initial); assert.equal(first.conversation.complete, true);
    const failed = await app.imported.import({ ...initial, items: [], complete: false, gaps: [{ code: "unavailable", item_id: null, message: "Native source read failed" }] });
    assert.equal(failed.conversation.conversation_id, first.conversation.conversation_id); assert.equal(failed.conversation.complete, false);
    assert.equal((await app.imported.checkpoint(initial.thread.id, initial.host_id))?.complete, false);
    assert.deepEqual((await app.imported.checkpoint(initial.thread.id, initial.host_id))?.gaps, failed.conversation.gaps);
    const recovered = await app.imported.import(initial); assert.equal(recovered.added_items, 0); assert.equal(recovered.conversation.complete, true);
    assert.deepEqual((await app.imported.checkpoint(initial.thread.id, initial.host_id))?.gaps, []);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a changed same-second source version checkpoints its unfinished page across reopen", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-same-second-")); let app = await open(directory);
  try {
    const initial = batch([item("item1", "First revision")]); await app.imported.import(initial);
    const changed = { ...initial, thread: { ...initial.thread, version: "thread-v2" }, items: [item("item2", "New first page")],
      complete: false, next_cursor: "second-page", gaps: [{ code: "missing", item_id: "item3", message: "A retained asset is unavailable" }] } satisfies HistoryImportBatch;
    const imported = await app.imported.import(changed); assert.equal(imported.conversation.complete, false);
    assert.equal(imported.conversation.thread.version, "thread-v2");
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const checkpoint = await app.imported.checkpoint(initial.thread.id, initial.host_id);
    assert.equal(checkpoint?.version, "thread-v2"); assert.equal(checkpoint?.next_cursor, "second-page");
    assert.deepEqual(checkpoint?.gaps, changed.gaps); assert.equal((await app.imported.import(changed)).added_items, 0);
    assert.equal((await app.imported.import({ ...changed, next_cursor: null, complete: true, gaps: [] })).conversation.complete, true);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("retained cold originals remain readable offline and full user text is available to indexing", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-assets-")); const app = await open(directory);
  try {
    const root = join(directory, "assets"); await mkdir(root);
    const text = "Earlier context. ".repeat(3000) + "The late detail is a zirconium connector.";
    const bytes = Buffer.from(JSON.stringify({ type: "userMessage", content: [{ type: "text", text }] }));
    const digest = createHash("sha256").update(bytes).digest("hex"); const path = join(root, digest); await writeFile(path, bytes, { mode: 0o600 });
    const original = item("item1", "Earlier context."); original.data = null;
    original.assets = [{ path, item_id: original.id, version: original.version, kind: "cold_evidence", media_type: "application/json", sha256: digest, size: bytes.length }];
    const result = await app.imported.import(batch([original]));
    const records = []; for await (const record of app.tasks.records(result.conversation.conversation_id)) records.push(record);
    assert.ok(records.some((record) => record.text.includes("late detail is a zirconium connector")));
    const entry = result.entry_ids.at(-1); assert.ok(entry); let offset: number | null = 0; let retained = "";
    while (offset !== null) {
      const page: { data: string; next_offset: number | null } | undefined = (await app.tasks.originals(result.conversation.conversation_id, [entry], offset))[0]; assert.ok(page);
      retained += page.data; offset = page.next_offset;
    }
    assert.deepEqual(JSON.parse(retained), JSON.parse(bytes.toString("utf8")));
    await assert.rejects(app.tasks.originals("another-conversation", [entry]), /does not belong/);
    await assert.rejects(app.tasks.originals(result.conversation.conversation_id, [entry], bytes.length + 1), /byte boundary/);
    assert.deepEqual(await readFile(path), bytes);
    const foreign = item("item2", "External locator"); foreign.assets = [{ ...original.assets[0]!, path: join(directory, "source-only") }];
    await writeFile(foreign.assets[0]!.path, bytes);
    await assert.rejects(app.imported.import(batch([foreign])), /outside coordinator storage/);
    assert.equal((await app.imported.import(batch([original]))).added_items, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("two native file references retain their own link to the same recorded image after retry", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-renditions-"));
  let app = await open(directory);
  try {
    const original = item("image-pair", "Compare both images.");
    const paths = ["/fixture/before.png", "/fixture/after.png"];
    original.data = { type: "userMessage", content: paths.map(path => ({ type: "localImage", path })) };
    const initial = await app.imported.import(batch([original]));
    const conversation = await app.imported.conversation(initial.conversation.conversation_id);
    assert.ok(conversation);
    const entry = (await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.find(ImportedItemEntry.is);
    assert.ok(entry);

    const bytes = Buffer.from("synthetic recorded rendition");
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    const root = join(directory, "assets"), path = join(root, sha256);
    await mkdir(root);
    await writeFile(path, bytes);
    const image: HistoryAssetRef = { path, item_id: original.id, version: original.version, kind: "inline_media",
      media_type: "image/png", sha256, size: bytes.length };
    const renditions = paths.map(source_path => ({ ...image, source_path }));
    for (const assets of [[renditions[0]!], renditions, renditions]) {
      assert.equal((await app.imported.import(batch([{ ...original, assets }]))).added_items, 0);
    }
    await app.session.close(BACKGROUND_CONTEXT);
    app = await open(directory);
    const retained = await app.imported.entry(initial.conversation.conversation_id, entry.id.toString());
    assert.ok(ImportedItemEntry.is(retained));
    assert.deepEqual(retained.data.item.assets, renditions);
    assert.deepEqual(await app.imported.original(retained), original.data);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("media-only evidence versions alias one immutable message and survive reopen without repeating text", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-evidence-alias-")); let app = await open(directory);
  try {
    const original = item("item1", "Keep this instruction while its image is unavailable.");
    original.data = { type: "userMessage", content: [{ type: "text", text: original.text }, { type: "image", path: "/source/illustration.png" }] };
    const initial = await app.imported.import(batch([original], { complete: false,
      gaps: [{ code: "missing", item_id: original.id, message: "A referenced media asset is unavailable" }] }));
    const conversation = await app.imported.conversation(initial.conversation.conversation_id); assert.ok(conversation);
    const before = (await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.find(ImportedItemEntry.is); assert.ok(before);
    const assets = join(directory, "assets"); await mkdir(assets);
    const bytes = Buffer.from("synthetic media"), sha256 = createHash("sha256").update(bytes).digest("hex"), path = join(assets, sha256); await writeFile(path, bytes);
    const available = { ...original, version: "v2", assets: [{ path, sha256, size: bytes.length, kind: "local_media", media_type: "image/png",
      item_id: original.id, version: "v2" } satisfies HistoryAssetRef] };
    const recovered = await app.imported.import(batch([available]));
    assert.equal(recovered.added_items, 0, "A changed media evidence version must not append the same message again");
    assert.equal(recovered.existing_items, 1); assert.notEqual(recovered.watermark, initial.watermark);
    assert.deepEqual((await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.filter(ImportedItemEntry.is), [before]);
    const projected = await app.imported.entry(initial.conversation.conversation_id, before.id.toString()); assert.ok(ImportedItemEntry.is(projected));
    assert.deepEqual(projected.data.item.assets, available.assets, "Retained refs must preserve the actual new evidence version");
    const repeated = await app.imported.import(batch([available])); assert.deepEqual(repeated.entry_ids, []); assert.equal(repeated.watermark, recovered.watermark);
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const reopened = await app.imported.import(batch([available])); assert.deepEqual(reopened.entry_ids, []); assert.equal(reopened.watermark, recovered.watermark);
    const saved = await app.imported.conversation(initial.conversation.conversation_id); assert.ok(saved);
    assert.deepEqual((await history(saved, null, app.session)).flatMap((frame) => frame.messages).filter((message) => message.role === "user").map((message) => message.text), [original.text]);
    const records = []; for await (const record of app.tasks.records(saved.id.toString())) records.push(record);
    assert.equal(records.filter((record) => record.text === original.text).length, 1); assert.equal(app.faux.state.callCount, 0);
    const edited = { ...available, version: "v3", data: { type: "userMessage", text: original.text + " A distinct raw suffix." } };
    assert.equal((await app.imported.import(batch([edited]))).added_items, 1, "Matching excerpts cannot hide a full-payload edit");
    assert.equal((await app.imported.import(batch([{ ...available, version: "v4", timestamp_ms: 2 }]))).added_items, 1,
      "Changed native context remains a distinct item version");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("duplicate source receipts within one batch still create exactly one canonical message", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-duplicate-receipt-")); const app = await open(directory);
  try {
    const original = item("item1", "Retain an overlapping native page once");
    const saved = await app.imported.import(batch([original, original]));
    assert.equal(saved.added_items, 1); assert.equal(saved.existing_items, 1);
    const conversation = await app.imported.conversation(saved.conversation.conversation_id); assert.ok(conversation);
    assert.equal((await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.filter(ImportedItemEntry.is).length, 1);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("missing and ambiguous full originals remain distinct even when saved excerpts match", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-history-unknown-original-")); const app = await open(directory);
  try {
    const original = item("item1", "The same bounded excerpt"); const full = { type: "userMessage", text: original.text + " Original full suffix." };
    original.data = null;
    const first = await app.imported.import(batch([original], { complete: false }));
    const known = { ...original, version: "v2", data: full };
    assert.equal((await app.imported.import(batch([known]))).added_items, 1, "An unavailable full original cannot prove a media-only change");
    assert.equal((await app.imported.import(batch([{ ...known, version: "v3" }]))).added_items, 1,
      "An unreadable candidate still makes the otherwise matching identity ambiguous");
    const assets = join(directory, "assets"); await mkdir(assets);
    const bytes = Buffer.from(JSON.stringify(full)), sha256 = createHash("sha256").update(bytes).digest("hex"), path = join(assets, sha256); await writeFile(path, bytes);
    await app.imported.import(batch([{ ...original, assets: [{ path, sha256, size: bytes.length, kind: "cold_evidence", media_type: "application/json",
      item_id: original.id, version: original.version }] }]));
    assert.equal((await app.imported.import(batch([{ ...known, version: "v4" }]))).added_items, 1,
      "Multiple matching full originals cannot select an arbitrary canonical message");
    const conversation = await app.imported.conversation(first.conversation.conversation_id); assert.ok(conversation);
    assert.equal((await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.filter(ImportedItemEntry.is).length, 4);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("verified assets merge across same-version host retries while complete repeats preserve the search watermark", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-asset-recovery-")); let app = await open(directory);
  try {
    const assets = join(directory, "assets"); await mkdir(assets);
    const refs: HistoryAssetRef[] = [];
    for (const name of ["first", "second"]) {
      const bytes = Buffer.from(name), digest = createHash("sha256").update(bytes).digest("hex"), path = join(assets, digest);
      await writeFile(path, bytes);
      refs.push({ path, item_id: "item1", version: "v1", kind: "local_media", media_type: "image/png", sha256: digest, size: bytes.length });
    }
    const first = refs[0], second = refs[1]; assert.ok(first && second);
    const original = item("item1", "Keep the insulation instruction while media recovers."); original.assets = [first];
    const incomplete = batch([original], { complete: false, gaps: [{ code: "unavailable", item_id: original.id, message: "Some advertised media is unavailable" }] });
    const initial = await app.imported.import(incomplete);
    const conversation = await app.imported.conversation(initial.conversation.conversation_id); assert.ok(conversation);
    const entries = await conversation.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT);
    const retained = entries.items.find(ImportedItemEntry.is); assert.ok(retained);
    const unchanged = await app.imported.import(incomplete);
    assert.deepEqual(unchanged.entry_ids, []); assert.equal(unchanged.watermark, initial.watermark);
    const recovered = await app.imported.import({ ...incomplete, host_id: "host-two", items: [{ ...original, assets: [second] }] });
    assert.equal(recovered.added_items, 0); assert.notEqual(recovered.watermark, initial.watermark);
    const complete = { ...incomplete, host_id: "host-three", items: [{ ...original, assets: refs }], complete: true, gaps: [] };
    const finished = await app.imported.import(complete);
    assert.equal(finished.added_items, 0); assert.equal(finished.entry_ids.length, 1);
    const observation = await conversation.entries({ order: "descending" }, 1, undefined, BACKGROUND_CONTEXT);
    assert.ok(observation.items[0] && HistoryObservation.is(observation.items[0]));
    assert.equal(observation.items[0].data.snapshot?.host_id, "host-three");
    assert.notEqual(finished.watermark, recovered.watermark, "A newly observing host retains causal provenance without repeating the message");
    const repeated = await app.imported.import(complete);
    assert.deepEqual(repeated.entry_ids, []); assert.equal(repeated.watermark, finished.watermark);
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const result = (await app.tasks.originals(initial.conversation.conversation_id, [retained.id.toString()]))[0]; assert.ok(result);
    assert.deepEqual(result.assets, refs);
    const reopened = await app.imported.conversation(initial.conversation.conversation_id); assert.ok(reopened);
    assert.deepEqual((await reopened.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT)).items.filter(ImportedItemEntry.is), [retained]);
    assert.deepEqual((await history(reopened, null, app.session)).flatMap((frame) => frame.messages).filter((message) => message.role === "user").map((message) => message.text), [original.text]);
    const records = []; for await (const record of app.tasks.records(initial.conversation.conversation_id)) records.push(record);
    assert.equal(records.filter((record) => record.text === original.text).length, 1); assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("generated images retain their original evidence without indexing binary previews", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-import-image-")); let app = await open(directory);
  try {
    const assets = join(directory, "assets"); await mkdir(assets);
    const bytes = Buffer.from("png"); const digest = createHash("sha256").update(bytes).digest("hex");
    const path = join(assets, digest); await writeFile(path, bytes);
    const image: HistoryItem = { ...item("image1", "cG5n", "tool"), kind: "imageGeneration",
      data: { type: "imageGeneration", id: "image1", status: "completed", revisedPrompt: "A violet connector", result: "cG5n" },
      assets: [{ path, item_id: "image1", version: "v1", kind: "inline_media", media_type: "image/png", sha256: digest, size: bytes.length }] };
    const saved = await app.imported.import(batch([item("request1", "Draw a violet connector."), image]));
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal((await app.imported.import(batch([image]))).added_items, 0);
    const records = []; for await (const record of app.tasks.records(saved.conversation.conversation_id)) records.push(record);
    assert.ok(records.some((record) => record.text === "Draw a violet connector."));
    assert.ok(records.every((record) => record.text !== "cG5n"), "Image bytes are evidence, not search text");
    const conversation = await app.imported.conversation(saved.conversation.conversation_id); assert.ok(conversation);
    const page = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
    const original = page.items.find((entry) => ImportedItemEntry.is(entry) && entry.data.item.id === image.id); assert.ok(original);
    assert.deepEqual(await app.imported.original(original), image.data);
    assert.deepEqual(await readFile(path), bytes);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("Pi chat entries stay out of Codex search", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-live-history-index-")); const app = await open(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const visible = "Useful context. ".repeat(3000) + "The late fact is a cobalt connector.";
    await root.commit((tx) => tx.appendEntry(root.id, { kind: "fixture.live-index", model: [
      { role: "system", content: "Instructions must never be search evidence", timestamp: 1 },
      { role: "user", content: visible, timestamp: 2 },
      fauxAssistantMessage([fauxThinking("Provider thinking must not be search evidence"), { type: "text", text: "A visible reply" }]),
    ] }), BACKGROUND_CONTEXT);
    const records = []; for await (const record of app.tasks.records(root.id.toString())) records.push(record);
    assert.deepEqual(records, []);
    assert.equal(app.faux.state.callCount, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("reconciliation drops existing Pi search rows and retains only original Codex entries", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-human-history-index-")); const app = await open(directory);
  const index = new SearchIndex(":memory:");
  try {
    const sources = new SourceJournal(app.session, app.tasks, app.executions);
    const sourceTools = createSourceTools(sources, app.executions); app.registry.install(sourceTools.main);
    await sources.admit({ source: { provider: "mail", account: "synthetic" }, checkpoint: { value: "one" }, coverage: { status: "complete" },
      events: [{ id: "routine", version: "one", source: { provider: "mail", account: "synthetic", thread_id: "routine" },
        title: "Internal feed signal", text: "noisequantum internal-only source payload. ".repeat(500) }] }, null);
    const keys = (await sources.events({ pending: true })).map((event) => event.key);
    app.faux.setResponses([
      fauxAssistantMessage(fauxToolCall("dismiss_source_events", { keys, reason: "No action is needed" }), { stopReason: "toolUse" }),
      fauxAssistantMessage("Internal triage finished without a user notice."),
    ]);
    let internal = "";
    await sources.triage({ type: "triage_sources", instructions: "Keep internal processing quiet", model: fixtureModel, cwd: host.cwd, hosts: [] },
      (conversation) => {
        internal = conversation.id.toString();
        return app.executions.bind(internal, { role: "triage", cwd: host.cwd, hosts: [], call: async () => { throw new Error("No host effect expected"); } });
      }, [sourceTools.main]);
    assert.notEqual(internal, "");
    const internalRecords = []; for await (const record of app.tasks.records(internal)) internalRecords.push(record);
    assert.equal(internalRecords.length, 0, "Automatic source work is not a human conversation or continuation target");
    const unknown = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const task = await app.tasks.create({ title: "Human task", outcome: "Retain human work", model: fixtureModel });
    const child = await retainedChild(app, task.id, { id: "review", title: "Human review", outcome: "Review the human task", input: "Review", inputId: "review", model: fixtureModel });
    for (const [conversation, text] of [[root, "lapisroot visible human request"],
      [await app.tasks.conversation(task.conversation_id), "topaztask visible task request"],
      [await app.tasks.conversation(child.conversation_id), "sapphirereview visible agent evidence"],
      [unknown, "noiseunknown internal processing"]] satisfies Array<[import("@earendil-works/pi-durable").Conversation, string]>) {
      await conversation.commit((tx) => tx.appendEntry(conversation.id, { kind: "fixture.visible", model: [{ role: "user", content: text, timestamp: 1 }] }), BACKGROUND_CONTEXT);
    }
    const full = "Retained historical context. ".repeat(1000) + "zirconiumhistory late detail";
    const original = item("item1", full.slice(0, 16_000)); original.data = { type: "userMessage", text: full };
    const imported = await app.imported.import(batch([original])); const embedded: string[] = [];
    const embed: Embed = async (texts, purpose) => {
      if (purpose === "document") embedded.push(...texts);
      return { space: { id: "synthetic", model_revision: "one", model_digest: "synthetic", dimensions: 3,
        pooling: "last", normalization: "l2", instruction_version: 1 }, vectors: texts.map(() => [1, 0, 0]) };
    };
    // A previous release indexed Pi chats and Pi continuations of adopted Codex threads.
    async function* legacyRows() { yield { entry_id: "old", ordinal: 1, text: "lapisroot obsolete", source_refs: [] }; }
    await index.upsert(root.id.toString(), "old", legacyRows(), embed);
    const mixed = await app.tasks.conversation(imported.conversation.conversation_id);
    await mixed.commit(tx => tx.appendEntry(mixed.id, { kind: "fixture.mixed", model: [{ role: "user", content: "amethystpi continuation", timestamp: 2 }] }), BACKGROUND_CONTEXT);
    await index.reconcile(app.imported.inventory(), (id) => app.tasks.records(id), embed);
    assert.equal(index.checkpoint(root.id.toString()), undefined);
    for (const token of ["noisequantum", "noiseunknown", "lapisroot", "topaztask", "sapphirereview", "amethystpi"]) {
      assert.deepEqual((await index.search(token, undefined, [], 8, "keyword")).candidates, []);
    }
    const kept = await index.search("zirconiumhistory", undefined, [], 8, "keyword");
    assert.deepEqual(kept.candidates.map(item => item.conversation_id), [mixed.id.toString()]);
    assert.equal((await app.tasks.get(task.id)).id, task.id);
  } finally { await index.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("cold Codex-only search scrubs old mixed rows without an embedding host and preserves offline native vectors", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-search-cutover-")), app = await open(directory);
  const path = join(directory, "search.sqlite");
  const index = new SearchIndex(path);
  let retrieval: Retrieval | undefined;
  try {
    const batchOne = batch([item("item1", "zirconiumcached")], { complete: false, next_cursor: "offline-host-cursor" });
    const source = await app.imported.import(batchOne);
    const chat = await app.tasks.conversation(source.conversation.conversation_id);
    const adopted = await app.tasks.adopt(chat.id.toString(), { id: randomUUID(), outcome: "Continue the task", evidence: "Original user request", model: fixtureModel });
    const pi = await chat.commit(tx => tx.appendEntry(chat.id, { kind: "fixture.model", model: [{ role: "user", content: "legacyamethyst", timestamp: 2 }] }), BACKGROUND_CONTEXT);
    const ordinary = await app.tasks.create({ title: "Old task", outcome: "Ignore its conversation" });
    const embed: Embed = async texts => ({ space: { id: "local", model_revision: "one", model_digest: "synthetic", dimensions: 3,
      pooling: "last", normalization: "l2", instruction_version: 1 }, vectors: texts.map(() => [1, 0, 0]) });
    async function* mixedRows() {
      for await (const record of app.tasks.records(chat.id.toString())) if (record.entry_id !== pi.id.toString()) yield record;
      yield { entry_id: pi.id.toString(), ordinal: pi.id, text: "legacyamethyst", source_refs: [] };
    }
    async function* ordinaryRows() { yield { entry_id: "prior", ordinal: 1, text: "legacyordinary", source_refs: [] }; }
    await index.upsert(chat.id.toString(), pi.id.toString(), mixedRows(), embed);
    await index.upsert(ordinary.conversation_id, "prior", ordinaryRows(), embed);
    await index.close();
    const database = new DatabaseSync(path);
    const ids = () => database.prepare("SELECT id FROM chunks WHERE text LIKE '%zirconiumcached%' ORDER BY id").all();
    const previous = ids(); assert.ok(previous.length);
    database.prepare("UPDATE metadata SET value=? WHERE key='source_projection'").run("observed-source-revisions-v2");
    const first = new Retrieval(app.session, app.imported, app.tasks, path, app.storage); retrieval = first;
    const offline = async () => { throw new Error("embedding host is offline"); };
    const cold = await first.search("legacyamethyst", [], 10, offline, false, "keyword");
    assert.deepEqual(cold.candidates, []);
    for (let i = 0; i < 200; i++) {
      const result = await first.search("zirconiumcached", [], 10, offline, false, "keyword");
      if (result.candidates.length) break;
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    const kept = await first.search("zirconiumcached", [], 10, offline, false, "keyword");
    assert.deepEqual(kept.candidates.map(candidate => candidate.conversation_id), [adopted.conversation_id]);
    assert.deepEqual((await first.search("legacyamethyst OR legacyordinary", [], 10, offline, false, "keyword")).candidates, []);
    assert.deepEqual(database.prepare("SELECT id FROM conversations WHERE id=?").all(ordinary.conversation_id), []);
    assert.deepEqual(ids(), previous); database.close();
    const documents = await app.storage.findDocument({ kind: "agent.history.conversations", scope: { kind: "session" }, key: ordinary.conversation_id }, "current", BACKGROUND_CONTEXT);
    assert.equal(documents, undefined);
  } finally { await retrieval?.close(); await index.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("Codex cutover purges Pi staging and retains the verified native cache even when the owner never published", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-search-staging-")), app = await open(directory);
  const path = join(directory, "search.sqlite");
  let index = new SearchIndex(path), retrieval: Retrieval | undefined, database: DatabaseSync | undefined;
  try {
    const source = await app.imported.import(batch([item("item1", "native staged quartz")]));
    const owner = source.conversation.conversation_id, chat = await app.tasks.conversation(owner);
    const native: SearchRecord[] = [];
    for await (const record of app.tasks.records(owner)) native.push(record);
    assert.ok(native.length && native.length < 16);
    const pi = await chat.commit(async tx => {
      const records = [];
      for (let i = native.length; i < 80; i++) {
        const text = "pistaged " + i;
        const entry = await tx.appendEntry(chat.id, { kind: "fixture.pi", model: [{ role: "user", content: text, timestamp: i }] });
        records.push({ entry_id: entry.id.toString(), text, ordinal: entry.id, source_refs: [] });
      }
      return records;
    }, BACKGROUND_CONTEXT);
    async function* interrupted() { yield* native; yield* pi; throw new Error("source interrupted"); }
    const embed: Embed = async texts => ({ space: { id: "local", model_revision: "one", model_digest: "synthetic", dimensions: 3,
      pooling: "last", normalization: "l2", instruction_version: 1 }, vectors: texts.map(() => [1, 0, 0]) });
    await assert.rejects(index.upsert(owner, "unfinished", interrupted(), embed), /source interrupted/);
    await index.close();
    database = new DatabaseSync(path);
    const staged = database.prepare("SELECT entry_id, embedding FROM staging WHERE conversation_id=? AND text NOT LIKE 'pistaged %' ORDER BY entry_id");
    const piCount = database.prepare("SELECT count(*) AS count FROM staging WHERE conversation_id=? AND text LIKE 'pistaged %'");
    const originals = staged.all(owner);
    assert.equal(originals.length, native.length);
    assert.equal(piCount.get(owner)?.count, pi.length);
    assert.equal(database.prepare("SELECT count(*) AS count FROM chunks WHERE conversation_id=?").get(owner)?.count, 0);
    database.prepare("UPDATE metadata SET value=? WHERE key='source_projection'").run("codex-source-revisions-v4");

    const first = new Retrieval(app.session, app.imported, app.tasks, path, app.storage); retrieval = first;
    const offline = async () => { throw new Error("embedding host is offline"); };
    for (let i = 0; i < 200; i++) {
      const result = await first.search("pistaged", [], 8, offline, false, "keyword");
      assert.deepEqual(result.candidates, []);
      if (!result.gaps.some(gap => gap.includes("Verifying the Codex-only search index"))) break;
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    assert.equal(database.prepare("SELECT count(*) AS count FROM metadata WHERE key='codex_scope_pending'").get()?.count, 0);
    assert.equal(piCount.get(owner)?.count, 0, "The completed migration must remove unpublished Pi text and vectors");
    assert.deepEqual(staged.all(owner), originals);
    await retrieval.close();
    index = new SearchIndex(path);
    await index.upsert(owner, "current", app.tasks.records(owner), offline);
    assert.equal((await index.search("quartz", undefined, [], 8, "keyword")).candidates[0]?.conversation_id, owner);
    assert.deepEqual((await index.search("pistaged", undefined, [], 8, "keyword")).candidates, []);
  } finally {
    database?.close(); await retrieval?.close(); await index.close(); await app.session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

const privateTestTurns = defineDocFamily<{ turn: { status: "reserved" } | { status: "running"; turn_id: string } | { status: "completed"; turn_id: string; summary: string } | null }, null>({
    kind: "agent.codex.turn", scope: "session", family: true, version: 1, initial: () => ({ turn: null }), checkpointWhen: () => true });
const privateTestSpace = { id: "local", model_revision: "fixture", model_digest: "fixture", dimensions: 8,
  pooling: "last", normalization: "l2", instruction_version: 1 } satisfies EmbeddingSpace;
const privateTestEmbed: Embed = async texts => ({ space: privateTestSpace, vectors: texts.map(() => [1, 0, 0, 0, 0, 0, 0, 0]) });
const privateTestHost: HostCall = async command => {
  if (command.type !== "embed") throw new Error("Unexpected command");
  return { type: "embeddings", batch: await privateTestEmbed(command.texts, command.purpose) };
};

test("retired private turns stay on their original chat after a new chat takes over the same task", async () => {
  const directory = await mkdtemp(join(tmpdir(), "retired-native-history-")), app = await open(directory);
  const retrieval = new Retrieval(app.session, app.imported, app.tasks, join(directory, "search.sqlite"), app.storage);
  try {
    const task = await app.tasks.create({ title: "Check a source", outcome: "Resolve the finding" });
    const input = "source-review:retired", host_id = "host-one";
    const receipts = defineDocFamily<{ turn: { status: "completed"; turn_id: string; summary: string } | null;
      retired_target?: { host_id: string; thread_id: string } }, null>({ kind: "agent.codex.turn", scope: "session", family: true,
      version: 1, initial: () => ({ turn: null }), checkpointWhen: () => true });
    await app.session.commit(async tx => {
      await app.tasks.enqueueReviewIn(tx, { task_id: task.id, input_id: input, content: "Routine review",
        sender_conversation_id: task.conversation_id, work_class: "cron" });
      const receipt = await tx.doc(receipts, JSON.stringify([task.id, input]), null);
      receipt.turn = { status: "completed", turn_id: "turn-one", summary: "Reviewed" };
      receipt.retired_target = { host_id, thread_id: "retired" };
      (await tx.doc(Owners, JSON.stringify([host_id, "retired"]), null)).task_id = task.id;
    }, BACKGROUND_CONTEXT);
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail(), sourceContext: async () => "", call: async () => assert.fail() });
    await app.tasks.codex!.bind(task.id, host_id, "replacement");
    for (const [id, word] of [["retired", "privatecitrine"], ["replacement", "personalquartz"]] as const) {
      await app.imported.import(batch([item("item1", word)], { thread: { ...batch([]).thread, id, title: word } }));
    }
    await retrieval.sync(privateTestHost, true);
    assert.equal((await retrieval.snapshot("privatecitrine", [], 8)).candidates.length, 0, "the retired chat must stay private");
    assert.equal((await retrieval.snapshot("personalquartz", [], 8)).candidates.length, 1, "the replacement chat must stay searchable");
  } finally { await retrieval.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("private retirement preserves a chat containing a human steering message", async () => {
  const directory = await mkdtemp(join(tmpdir(), "steered-native-retirement-")), app = await open(directory);
  try {
    const task = await app.tasks.create({ title: "Check source", outcome: "Review the update" });
    const native = batch([item("item1", "Routine check"), item("item2", "Please do this too")]);
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail(), sourceContext: async () => "",
      async call(_host, request) {
        if (request.type === "start_turn") return { type: "codex", response: { type: "accepted", turn_id: "turn-one" } };
        if (request.type === "turn_state") return { type: "codex", response: { type: "completed", text: "Checked" } };
        return assert.fail("unexpected dispatch");
      } });
    await app.tasks.codex!.bind(task.id, native.host_id, native.thread.id);
    await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: task.id, input_id: "source-review:private",
      content: "Routine check", sender_conversation_id: task.conversation_id, work_class: "cron" }), BACKGROUND_CONTEXT);
    await app.tasks.codex!.run(task.id);
    await app.imported.import(native);
    const manifest = [{ task_id: task.id, host_id: native.host_id, thread_id: native.thread.id, turn_ids: ["turn-one"] }];
    await assert.rejects(retirePrivateChats(app.tasks, app.storage, app.imported, manifest, async () => ({ threads: [], next_cursor: null })), /additional user input/);
    assert.deepEqual((await app.tasks.get(task.id)).sources, [{ provider: "codex", account: native.host_id, thread_id: native.thread.id }]);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("retiring a verified Pi peer hides its existing search and staging rows and preserves other inputs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "retired-peer-")), app = await open(directory), path = join(directory, "search.sqlite");
  const retrieval = new Retrieval(app.session, app.imported, app.tasks, path, app.storage);
  try {
    const receiver = await app.tasks.create({ title: "Check a finding", outcome: "Finish the source review" });
    const sender = await app.tasks.create({ title: "Daily check", outcome: "Check sources",
      workflow: { job: exampleJob(), owner_task_id: receiver.id, work_key: "occurrence:daily" } });
    const actor = await app.tasks.conversation(sender.conversation_id), input = randomUUID();
    const peerText = "backgroundamber", native = batch([]);
    const ext = defineExtension({ name: "legacy-peer", tools: [defineTool({ name: "message_task", description: "Send work to a task",
      parameters: Type.Object({ task_id: Type.String(), input: Type.String() }),
      async execute(args) {
        await app.tasks.enqueueNative(args.task_id, { id: input, content: args.input, sender: {
          type: "task", task_id: sender.id, conversation_id: sender.conversation_id, title: sender.title } });
        return { output: [{ type: "text", text: JSON.stringify({ task_id: args.task_id, conversation_id: receiver.conversation_id, input_id: input }) }] };
      } })] });
    app.registry.install(ext);
    await actor.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [ext] }, BACKGROUND_CONTEXT);
    const call = fauxToolCall("message_task", { task_id: receiver.id, input: peerText });
    app.faux.setResponses([fauxAssistantMessage([call], { stopReason: "toolUse" }), fauxAssistantMessage("Done")]);
    await (await actor.submit({ type: "input", content: "Run the scheduled check" }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT);
    await actor.waitForIdle(BACKGROUND_CONTEXT);
    let client = "", prompt = "";
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail(), sourceContext: async () => "",
      async call(_host, request) {
        if (request.type === "start_turn") { client = request.input_id; prompt = request.prompt;
          return { type: "codex", response: { type: "accepted", turn_id: "turn-one" } }; }
        if (request.type === "turn_state") return { type: "codex", response: { type: "completed", text: "Checked" } };
        return assert.fail("unexpected dispatch");
      } });
    await app.tasks.codex!.bind(receiver.id, native.host_id, native.thread.id);
    await app.tasks.runBackground(receiver.id);
    const user = { ...item("item1", prompt), data: { type: "userMessage", id: "item1", clientId: client, content: [{ type: "text", text: prompt }] } };
    const saved = await app.imported.import({ ...native, items: [user] });
    await retrieval.sync(privateTestHost, true);
    assert.equal((await retrieval.snapshot(peerText, [], 8)).candidates.length, 1);
    const db = new DatabaseSync(path, { allowExtension: true });
    try {
      db.loadExtension(process.env.AGENT_SQLITE_VEC!);
      db.prepare(`INSERT INTO staging(conversation_id,run,entry_id,ordinal,part,hash,text,source_set,embedding)
        SELECT c.conversation_id,'interrupted',c.entry_id,c.ordinal,c.part,c.hash,c.text,c.source_set,v.embedding
        FROM chunks c JOIN chunk_vectors v ON v.rowid=c.id WHERE c.conversation_id=?`).run(saved.conversation.conversation_id);
      const entries = (await actor.entries({}, 24, undefined, BACKGROUND_CONTEXT)).items;
      const assistant = entries.find(e => e.kind === "pi.assistant" && e.model?.some(m => m.role === "assistant" && m.content.some(b => b.type === "toolCall" && b.id === call.id)));
      const result = entries.find(e => e.kind === "pi.tool-result"); assert.ok(assistant && result);
      const peer = { turn_id: "turn-one", client_id: client, sender_task: sender.id, sender_entry: assistant.id, result_entry: result.id, call_id: call.id };
      const chat = { task_id: receiver.id, host_id: native.host_id, thread_id: native.thread.id, turn_ids: ["turn-one"] };
      const retire = (peer_turns: typeof peer[]) => retirePrivateChats(app.tasks, app.storage, app.imported, [{ ...chat, peer_turns }], async () => ({ threads: [], next_cursor: null }));
      await assert.rejects(retire([]), /personal or unverified/);
      await assert.rejects(retire([{ ...peer, call_id: "other-call" }]), /matching successful/);
      await assert.rejects(retire([{ ...peer, client_id: "unbound" }]), /native client marker/);
      assert.ok(Number(db.prepare("SELECT count(*) n FROM staging WHERE conversation_id=?").get(saved.conversation.conversation_id)?.n) > 0);
      await retire([peer]); await retrieval.scrubPrivateHistory();
      assert.equal(db.prepare("SELECT count(*) n FROM staging WHERE conversation_id=?").get(saved.conversation.conversation_id)?.n, 0);
      assert.equal(db.prepare("SELECT count(*) n FROM chunks WHERE conversation_id=?").get(saved.conversation.conversation_id)?.n, 0);
      await app.imported.import({ ...native, thread: { ...native.thread, version: "v2", updated_at: 4 },
        items: [user, { ...item("item2", "personalquartz"), turn_id: "human-turn" }] });
      await retrieval.sync(privateTestHost, true);
      assert.equal((await retrieval.snapshot("personalquartz", [], 8)).candidates.length, 1);
      assert.equal((await retrieval.snapshot(peerText, [], 8)).candidates.length, 0);
    } finally { db.close(); }
  } finally { await retrieval.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("private native reviews leave published search and remain private after reimport, while personal turns and titles survive", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-private-history-"));
  let app = await open(directory);
  const path = join(directory, "search.sqlite"), legacy = new SearchIndex(path);
  let retrieval: Retrieval | undefined;
  const reviews = defineDocFamily<{ receipt: { hash: string; surface_reason?: string } | null }, null>({
    kind: "agent.task.review-input", scope: "session", family: true, version: 1, initial: () => ({ receipt: null }), checkpointWhen: () => true });
  const privatePrompt = "coppertriage automatic review";
  const source = (id: string, title: string, personal: boolean, revision: string) => {
    const thread = { ...batch([]).thread, id, title, version: revision };
    const content = [item("item1", privatePrompt), item("item2", "coppertriage private tool output", "tool")];
    if (personal) content.push({ ...item("item3", "personalquartz keep this change"), turn_id: "human-turn" });
    return batch(content, { thread });
  };
  try {
    await app.session.root(BACKGROUND_CONTEXT);
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail("existing binding"), sourceContext: async () => "",
      call: async () => assert.fail("reading search must never start a turn") });
    const cases = [source("private", privatePrompt, false, "v1"), source("mixed", "Personal notebook", true, "v1"),
      source("human", privatePrompt, false, "v1"), source("inbox", "Inbox", false, "v1"),
      source("surfaced", "Visible project", false, "v1")];
    const owners: string[] = [];
    for (const batch of cases) {
      const task = await app.tasks.create({ ...(batch.thread.id === "inbox" ? { id: scheduledTaskId("beep-boop:codex-inbox") } : {}),
        title: "Fixture", outcome: "Review", execution: "coordinator" });
      await app.tasks.codex!.bind(task.id, batch.host_id, batch.thread.id);
      if (batch.thread.id !== "human") await app.session.commit(async tx => {
        await app.tasks.enqueueReviewIn(tx, { task_id: task.id, input_id: "source-review:fixture", content: privatePrompt,
          sender_conversation_id: "1", work_class: "cron", keys: ["evidence-version"] });
        const key = JSON.stringify([task.id, "source-review:fixture"]);
        if (batch.thread.id === "surfaced") {
          const receipt = (await tx.doc(reviews, key, null)).receipt; assert.ok(receipt);
          receipt.surface_reason = "The user needs to continue this work";
        }
        (await tx.doc(privateTestTurns, key, null)).turn =
          { status: "completed", turn_id: "turn-one", summary: "Reviewed" };
      }, BACKGROUND_CONTEXT);
      const { conversation } = await app.imported.import(batch);
      owners.push(conversation.conversation_id);
      await legacy.upsert(conversation.conversation_id, "previous-release", app.tasks.records(conversation.conversation_id), privateTestEmbed);
    }
    const before = await legacy.search("coppertriage", undefined, [], 8, "keyword");
    assert.equal(before.candidates.length, cases.length);
    await legacy.close();
    const extension = process.env.AGENT_SQLITE_VEC; assert.ok(extension);
    const old = new DatabaseSync(path, { allowExtension: true });
    old.loadExtension(extension); old.enableLoadExtension(false);
    const hidden = old.prepare("SELECT id FROM chunks WHERE conversation_id=? OR (conversation_id=? AND text LIKE '%coppertriage%')").all(owners[0]!, owners[1]!).map(row => row.id);
    assert.ok(hidden.length >= 4);
    old.exec(`CREATE VIRTUAL TABLE chunk_candidates USING vec0(embedding bit[8]);
      INSERT INTO chunk_candidates(rowid,embedding) SELECT rowid,vec_quantize_binary(embedding) FROM chunk_vectors;
      INSERT INTO metadata VALUES('binary_candidates_v1','ready')`);
    old.prepare(`INSERT INTO staging(conversation_id,run,entry_id,ordinal,part,hash,text,source_set,embedding)
      SELECT c.conversation_id,'interrupted',c.entry_id,c.ordinal,c.part,c.hash,c.text,c.source_set,v.embedding
      FROM chunks c JOIN chunk_vectors v ON v.rowid=c.id WHERE c.conversation_id=?`).run(owners[0]!);
    assert.ok(Number(old.prepare("SELECT count(*) n FROM staging").get()?.n) > 0);
    old.close();
    for (const reopening of [false, true]) {
      if (reopening) {
        await retrieval?.close(); await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
        // The private-only chat has also disappeared from the native catalog. Its retained ledger still applies.
        for (const entry of cases.slice(1)) await app.imported.import({ ...entry, thread: { ...entry.thread, version: "v2", updated_at: 3 } });
      }
      retrieval = new Retrieval(app.session, app.imported, app.tasks, path, app.storage);
      const keyword = await retrieval.snapshot("coppertriage", [], 8);
      assert.deepEqual(new Set(keyword.candidates.map(c => c.conversation_id)), new Set(owners.slice(2)), "personal, surfaced and inbox chats remain searchable");
      const semantic = await retrieval.search("fixture query", [], 8, privateTestHost);
      assert.ok(semantic.candidates.every(c => c.conversation_id !== owners[0] &&
        (c.conversation_id !== owners[1] || c.matches.every(m => !m.text.includes("coppertriage")))));
      assert.equal((await retrieval.snapshot("notebook", [], 8)).candidates[0]?.conversation_id, owners[1]);
      assert.equal((await retrieval.snapshot("personalquartz", [], 8)).candidates[0]?.conversation_id, owners[1]);
      const projection = new DatabaseSync(path, { allowExtension: true }); projection.loadExtension(extension);
      for (const id of hidden) {
        assert.ok(typeof id === "number");
        for (const table of ["chunk_vectors", "chunk_candidates"]) assert.equal(projection.prepare("SELECT rowid FROM " + table + " WHERE rowid=?").get(id), undefined);
      }
      assert.equal(projection.prepare("SELECT count(*) n FROM staging WHERE conversation_id=?").get(owners[0]!)?.n, 0);
      projection.close();
      const documents: string[] = [];
      await retrieval.sync(async command => { if (command.type === "embed" && command.purpose === "document") documents.push(...command.texts); return privateTestHost(command); }, true);
      const db = new DatabaseSync(path);
      try {
        assert.equal(db.prepare("SELECT count(*) n FROM chunks WHERE conversation_id=?").get(owners[0]!)?.n, 0);
        assert.equal(db.prepare("SELECT count(*) n FROM staging WHERE conversation_id=?").get(owners[0]!)?.n, 0);
        assert.equal(db.prepare("SELECT count(*) n FROM chunks WHERE conversation_id=? AND text LIKE '%coppertriage%'").get(owners[1]!)?.n, 0);
      } finally { db.close(); }
      assert.ok(!documents.some(text => text.includes("private tool output")), "a refresh cannot re-embed reusable private text");
      const original = await app.imported.conversation(owners[0]!);
      assert.ok((await original!.entries({}, 20, undefined, BACKGROUND_CONTEXT)).items.some(e => ImportedItemEntry.is(e) && e.data.item.text === privatePrompt));
    }
  } finally {
    await retrieval?.close(); await legacy.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true });
  }
});

for (const [lane, evidence] of [["document", "receipt"], ["query", "receipt"], ["document", "marker"], ["warm", "marker"], ["cold", "marker"]]) {
test("private history updates from " + evidence + " during " + lane + " retrieval", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-private-receipt-"));
  let app = await open(directory);
  const opened = () => new Retrieval(app.session, app.imported, app.tasks, join(directory, "search.sqlite"), app.storage);
  let search = opened();
  let enter = () => {}, unblock = () => {};
  const entered = new Promise<void>(resolve => { enter = resolve; });
  const released = new Promise<void>(resolve => { unblock = resolve; });
  try {
    await app.session.root(BACKGROUND_CONTEXT);
    const task = await app.tasks.create({ title: "Private review", outcome: "Review", execution: "coordinator" });
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail(), sourceContext: async () => "", call: async () => assert.fail() });
    const source = batch([item("item2", "orchidprivacy result", "assistant")]);
    await app.tasks.codex!.bind(task.id, source.host_id, source.thread.id);
    const key = JSON.stringify([task.id, "source-review:fixture"]);
    await app.session.commit(async tx => {
      await app.tasks.enqueueReviewIn(tx, { task_id: task.id, input_id: "source-review:fixture", content: "Handle the packet",
        sender_conversation_id: "1", work_class: "cron", keys: ["source-version"] });
      (await tx.doc(privateTestTurns, key, null)).turn = { status: "reserved" };
    }, BACKGROUND_CONTEXT);
    await app.imported.import(source);
    const held: typeof privateTestHost = async command => { enter(); await released; return privateTestHost(command); };
    if (lane !== "document") await search.sync(privateTestHost);
    if (lane === "warm" || lane === "cold") {
      assert.equal((await search.snapshot("orchidprivacy", [], 8)).candidates.length, 1);
      if (lane === "cold") await search.close();
    }
    const pending = lane === "query" ? search.search("orchidprivacy", [], 8, held) :
      lane === "document" ? search.sync(held, true) : undefined;
    if (pending) await entered;
    if (evidence === "receipt") {
      await app.session.commit(async tx => { (await tx.doc(privateTestTurns, key, null)).turn = { status: "running", turn_id: "turn-one" }; }, BACKGROUND_CONTEXT);
    } else {
      const original = item("item1", "The source-review input");
      original.data = { type: "userMessage", clientId: createHash("sha256").update(key).digest("hex"), text: original.text };
      await app.imported.import({ ...source, thread: { ...source.thread, version: "v2", updated_at: 3 }, items: [original] });
    }
    if (lane === "cold") {
      await app.session.close(BACKGROUND_CONTEXT); app = await open(directory); search = opened();
    }
    assert.deepEqual((await search.snapshot("orchidprivacy", [], 8)).candidates, [], "new source proof removes stale text before document inference returns");
    unblock();
    const completed = await pending;
    if (completed) assert.deepEqual(completed.candidates, [], "user delivery rechecks changed evidence");
    assert.deepEqual((await search.snapshot("orchidprivacy", [], 8)).candidates, [], "a late writer cannot republish private text");
  } finally {
    unblock(); await search.close(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true });
  }
});
}
