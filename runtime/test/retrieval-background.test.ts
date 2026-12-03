import assert from "node:assert/strict";
import { access, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxAssistantMessage } from "@earendil-works/pi-ai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { CodexInbox } from "../src/codex-inbox.js";
import type { EmbeddingSpace } from "../src/generated/EmbeddingSpace.js";
import { HistoryStore, ImportedItemEntry } from "../src/history.js";
import { ConversationModels } from "../src/models.js";
import { Retrieval } from "../src/retrieval.js";
import { runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { TaskStore, type HostCall } from "../src/tasks.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

const space: EmbeddingSpace = { id: "background-retrieval", model_revision: "fixture", model_digest: "fixture",
  dimensions: 3, pooling: "last", normalization: "l2", instruction_version: 1 };

async function addCodexItem(history: HistoryStore, id: string, text: string, threadId = "fixture-thread") {
  const saved = await history.import({host_id: "fixture-host", thread: {id: threadId, title: "Connector",
    cwd: "/workspace", created_at: 1, updated_at: 2, version: "v1", version_reliable: false, archived: false,
    forked_from_id: null, parent_thread_id: null}, items: [{id, turn_id: id, kind: "userMessage", role: "user",
    text, version: "v1", order: 1, timestamp_ms: 1, data: { type: "userMessage", text }, assets: []}],
    next_cursor: null, gaps: [], complete: true});
  const conversation = await history.conversation(saved.conversation.conversation_id);
  assert.ok(conversation);
  const entries = await conversation.entries({ order: "descending" }, 20, undefined, BACKGROUND_CONTEXT);
  const item = entries.items.find(entry => ImportedItemEntry.is(entry) && entry.data.item.id === id);
  assert.ok(item); return item;
}

for (const activity of ["private Pi scheduled work", "a native Inbox turn"]) {
  test(`public keyword search keeps its ranking and embeds once during ${activity}`, { timeout: 10_000 }, async t => {
    const directory = await mkdtemp(join(tmpdir(), "agent-keyword-activity-")), app = await openScheduled(directory);
    const histories = new HistoryStore(app.session);
    const retrieval = new Retrieval(app.session, histories, app.tasks, join(directory, "search.sqlite"), app.storage);
    const posted: string[] = [];
    app.tasks.useCodex({
      available: () => true, target: async () => ({ host_id: "fixture-host", cwd: "/workspace", thread_id: null }),
      sourceContext: async () => assert.fail("Inbox notices do not load source context"),
      async call(_host, request) {
        switch (request.type) {
          case "create_inbox": return { type: "codex", response: { type: "thread", thread_id: "inbox" } };
          case "post_notice":
            posted.push(request.text);
            return { type: "codex", response: { type: "accepted", turn_id: request.input_id } };
          case "turn_state": return { type: "codex", response: { type: "completed", text: "Acknowledged" } };
          default: assert.fail("Unexpected native request " + request.type);
        }
      },
    });
    let entered = () => {}, release = () => {}, holding = false, queryEmbeddings = 0;
    const started = new Promise<void>(resolve => { entered = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    t.signal.addEventListener("abort", release, { once: true });
    const embedding: HostCall = async command => {
      if (command.type !== "embed") throw new Error("Unexpected host effect");
      if (holding && command.purpose === "query") { queryEmbeddings++; entered(); await held; }
      return { type: "embeddings", batch: { space, vectors: command.texts.map(text =>
        command.purpose === "query" || text.includes("wiring") ? [0, 1, 0] : [1, 0, 0]) } };
    };
    const search = () => retrieval.search("pinout", [], 8, embedding, false, "keyword");
    let query: ReturnType<typeof search> | undefined;
    try {
      const root = await app.session.root(BACKGROUND_CONTEXT), inbox = new CodexInbox(app.tasks);
      const post = async (text: string) => {
        await app.session.commit(tx => tx.appendEntry(UserNoticeEntry, root.id,
          { data: { task_id: null, source_conversation_id: "review", source_entry_id: text, text } }), BACKGROUND_CONTEXT);
        await inbox.deliver(t.signal);
      };
      if (activity === "a native Inbox turn") {
        await inbox.prepare(app.storage);
        await post("First notice");
      }
      const literal = await addCodexItem(histories, "a", "Published pinout specification", "literal");
      const related = await addCodexItem(histories, "b", "Related wiring diagram", "related");
      await retrieval.sync(embedding);
      const before = await search();
      assert.equal(before.candidates[0]?.conversation_id, literal.conversationId.toString());
      assert.ok(before.candidates.some(candidate => candidate.conversation_id === related.conversationId.toString()));
      holding = true;
      query = search();
      await Promise.race([started, query.then(() => assert.fail("Expected the public keyword query to embed"))]);
      if (activity === "private Pi scheduled work") {
        app.faux.setResponses([fauxAssistantMessage("Checked privately.")]);
        await runScheduled(scheduledOccurrence, t.signal, app);
        assert.equal((await app.tasks.get(scheduledTaskId(scheduledOccurrence.id))).summary, "Checked privately.");
        assert.deepEqual(posted, []);
      } else {
        await post("Second notice");
        assert.deepEqual(posted, ["First notice", "Second notice"]);
      }
      release();
      assert.deepEqual((await query).candidates, before.candidates);
      assert.equal(queryEmbeddings, 1, "Unrelated activity must not repeat the public query embedding");
    } finally {
      release(); await Promise.allSettled([query]); await retrieval.close(); await app.close();
      await rm(directory, { recursive: true, force: true });
    }
  });
}

test("closing retrieval fences queued and future work without opening SQLite", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-retrieval-close-"));
  const models = createModels();
  const storage = await SqliteStorage.open(await openNodeSqliteDatabase(join(directory, "session.sqlite")));
  const session = await Harness.open(storage,
    { models, registry: createRegistry(), identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const histories = new HistoryStore(session), tasks = new TaskStore(session, new ConversationModels(models));
  tasks.useHistory(histories);
  const path = join(directory, "search.sqlite"), retrieval = new Retrieval(session, histories, tasks, path, storage);
  const call: HostCall = async () => { assert.fail("Closed retrieval must not start a host effect"); };
  try {
    const indexing = retrieval.sync(call);
    const closing = retrieval.close();
    const outcome = await Promise.allSettled([indexing, closing]);
    assert.equal(outcome[0]?.status, "rejected", "Queued catchup must retire before opening the index");
    assert.equal(outcome[1]?.status, "fulfilled");
    assert.equal(retrieval.close(), closing, "Closing retains one terminal owner");
    await assert.rejects(retrieval.sync(call), /retrieval is closed/);
    for (const result of [await retrieval.snapshot("connector", [], 8), await retrieval.search("connector", [], 8, call)]) {
      assert.deepEqual(result.candidates, []);
      assert.ok(result.gaps.some((gap) => gap.includes("retrieval is closed")));
    }
    await assert.rejects(access(path), { code: "ENOENT" });
  } finally {
    await retrieval.close(); await session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

test("retired indexing cannot publish a late embedding and remains resumable", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-retrieval-cancel-"));
  const models = createModels();
  const storage = await SqliteStorage.open(await openNodeSqliteDatabase(join(directory, "session.sqlite")));
  const session = await Harness.open(storage,
    { models, registry: createRegistry(), identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const histories = new HistoryStore(session), tasks = new TaskStore(session, new ConversationModels(models));
  tasks.useHistory(histories);
  const retrieval = new Retrieval(session, histories, tasks, join(directory, "search.sqlite"), storage);
  const controller = new AbortController();
  const sync: (call: HostCall, all: boolean, signal: AbortSignal) => Promise<void> = retrieval.sync.bind(retrieval);
  const embedding: HostCall = async (command) => {
    if (command.type !== "embed") throw new Error("Unexpected host effect");
    return { type: "embeddings", batch: { space, vectors: command.texts.map(() => [1, 0, 0]) } };
  };
  try {
    await addCodexItem(histories, "1", "Original connector specification");
    await retrieval.sync(embedding);
    const pending = await addCodexItem(histories, "2", "Revised connector torque");
    await assert.rejects(sync(async (command) => {
      controller.abort(new Error("Index invocation retired"));
      return embedding(command);
    }, false, controller.signal), /Index invocation retired/);
    const retained = await retrieval.search("connector", [], 8, embedding);
    assert.ok(retained.candidates[0]?.matches.every((match) => match.entry_id !== pending.id.toString()),
      "A late host reply cannot publish a retired invocation's watermark");
    await retrieval.sync(embedding);
    const resumed = await retrieval.search("connector", [], 8, embedding);
    assert.ok(resumed.candidates.some((candidate) => candidate.matches.some((match) => match.entry_id === pending.id.toString())));
    assert.deepEqual(resumed.gaps, []);
  } finally {
    await retrieval.close(); await session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

test("semantic reads retain the published generation while background indexing owns new native text", { timeout: 10_000 }, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "agent-retrieval-background-"));
  const models = createModels();
  const storage = await SqliteStorage.open(await openNodeSqliteDatabase(join(directory, "session.sqlite")));
  const session = await Harness.open(storage,
    { models, registry: createRegistry(), identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const histories = new HistoryStore(session), tasks = new TaskStore(session, new ConversationModels(models));
  tasks.useHistory(histories);
  const retrieval = new Retrieval(session, histories, tasks, join(directory, "search.sqlite"), storage);
  let release = () => {}, entered = () => {}, holding = false, released = false;
  const held = new Promise<void>((resolve) => { release = () => { released = true; resolve(); }; });
  const started = new Promise<void>((resolve) => { entered = resolve; });
  t.signal.addEventListener("abort", release, { once: true });
  const documentOwners: string[] = [];
  const embedding = (owner: "foreground" | "background"): HostCall => async (command) => {
    assert.equal(command.type, "embed", "Retrieval must use its actual embedding host boundary only");
    if (command.type !== "embed") throw new Error("Unexpected host effect");
    if (holding && command.purpose === "document") {
      documentOwners.push(owner); entered(); await held;
    }
    return { type: "embeddings", batch: { space, vectors: command.texts.map(() => [1, 0, 0]) } };
  };
  let indexing: Promise<void> | undefined, query: Promise<Awaited<ReturnType<Retrieval["search"]>>> | undefined;
  try {
    const original = await addCodexItem(histories, "1", "Automobile published connector specification");
    await retrieval.sync(embedding("background"));
    const pending = await addCodexItem(histories, "2", "Automobile revised connector torque");
    holding = true;
    // A lookup arriving just before the background lane must never steal its
    // dirty document work or wait for that work before reading the old view.
    query = retrieval.search("car wheel repair", [], 8, embedding("foreground"));
    indexing = retrieval.sync(embedding("background"));
    await started;
    assert.deepEqual(documentOwners, ["background"], "Foreground search must never take ownership of document indexing");
    const published = await query;
    assert.equal(released, false, "The published read must finish while the real document host effect remains held");
    assert.equal(published.candidates[0]?.conversation_id, original.conversationId.toString());
    assert.ok(published.candidates[0]?.matches.some((match) => match.entry_id === original.id.toString()));
    assert.ok(published.candidates.every((candidate) => candidate.matches.every((match) => match.entry_id !== pending.id.toString())));
    assert.ok(published.gaps.length > 0, "Pending native text must remain explicit partial coverage");
    release(); await indexing;
    const updated = await retrieval.search("car wheel repair", [], 8, embedding("foreground"));
    assert.ok(updated.candidates.some((candidate) => candidate.matches.some((match) => match.entry_id === pending.id.toString()
      && match.text === "Automobile revised connector torque")), "The background owner must publish the new native entry");
    assert.deepEqual(updated.gaps, []);
    assert.deepEqual(documentOwners, ["background"], "The foreground read must not repeat background embedding work");
  } finally {
    release(); await Promise.allSettled([indexing, query]);
    await retrieval.close(); await session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});
