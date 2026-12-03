import assert from "node:assert/strict";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { HistoryStore } from "../src/history.js";
import { openStateStorage, seedLegacy } from "./fixtures/state-storage.js";

test("saved matches rank the indexed and current work from one task catalog read", async t => {
  const { session, tasks } = await openStateStorage(":memory:");
  try {
    const source = { provider: "mail", account: "fixture", thread_id: "shipping" };
    const current = await tasks.create({ title: "Shipment", outcome: "Print the label", sources: [source] });
    const indexed = await tasks.create({ title: "Archive", outcome: "Retain the correspondence" });
    const reads = t.mock.method(tasks, "list");
    const result = await tasks.find("label", [source], 5, async () => ({
      candidates: [{ conversation_id: indexed.conversation_id, score: 1, matches: [
        { entry_id: "native-label", text: "The original label", source_refs: [] },
      ] }], gaps: [],
    }));
    assert.deepEqual(result.matches.map(match => match.task_id), [current.id, indexed.id]);
    assert.deepEqual(result.matches[1]?.entry_ids, ["native-label"]);
    assert.equal(reads.mock.callCount(), 1);
  } finally { await session.close(BACKGROUND_CONTEXT); }
});

test("an expired optional search stops before reading the task catalog", async () => {
  const { session, tasks, trace } = await openStateStorage(":memory:");
  try {
    await tasks.create({ title: "Invoice", outcome: "Record the payment" });
    const stop = new AbortController();
    trace.enabled = true;
    const lookup = tasks.find("invoice", [], 5, async (_query, _sources, _limit, _mode, signal) => {
      assert.equal(signal, stop.signal);
      stop.abort(new Error("lookup expired"));
      return { candidates: [], gaps: ["Time limit reached"] };
    }, "keyword", stop.signal);
    await assert.rejects(lookup, /lookup expired/);
    assert.equal(trace.samples.size, 0);
  } finally { await session.close(BACKGROUND_CONTEXT); }
});

test("a missing native search binding returns current metadata without opening old conversations", async t => {
  const { session, tasks } = await openStateStorage(":memory:");
  try {
    const current = await tasks.create({ title: "Violet fabric", outcome: "Check the invoice" });
    const old = await tasks.create({ title: "Earlier work", outcome: "Keep the receipt" });
    const conversation = await tasks.conversation(old.conversation_id);
    await conversation.submit({ type: "write", entry: { kind: "fixture.receipt", model: [
      { role: "user", content: "The receipt listed violet fabric.", timestamp: 1 },
    ] } }, BACKGROUND_CONTEXT);
    assert.deepEqual(new Set((await tasks.find("violet")).matches.map(match => match.task_id)), new Set([current.id, old.id]));
    tasks.useHistory(new HistoryStore(session));
    const opened = t.mock.method(tasks, "conversation");
    const partial = await tasks.find("violet");
    assert.deepEqual(partial.gaps, ["Semantic history search is unavailable"]);
    assert.deepEqual(partial.matches.map(match => match.task_id), [current.id]);
    assert.equal(opened.mock.callCount(), 0);
    assert.deepEqual(new Set((await tasks.search("violet")).map(task => task.id)), new Set([current.id, old.id]));
  } finally { await session.close(BACKGROUND_CONTEXT); }
});


test("a deadline interrupts a warm task catalog while ranking is queued", async () => {
  const app = await openStateStorage(":memory:");
  try {
    await seedLegacy(app, 160, 1, 1);
    await app.tasks.list();
    const stop = new AbortController(), expired = new Error("lookup expired during catalog read");
    await assert.rejects(app.tasks.find("legacy", [], 5, async () => {
      setImmediate(() => stop.abort(expired));
      return { candidates: [], gaps: [] };
    }, "keyword", stop.signal), error => error === expired);
  } finally { await app.session.close(BACKGROUND_CONTEXT); }
});

test("literal task lookup keeps all-word metadata and exact-source matches", async () => {
  const { session, tasks } = await openStateStorage(":memory:");
  try {
    const spec = { provider: "mail", account: "fixture", thread_id: "specification" };
    const exact = await tasks.create({ title: "Original", outcome: "Confirm the specification", sources: [spec] });
    const both = await tasks.create({ title: "Cobalt", outcome: "Move the gantry" });
    await tasks.create({ title: "Gantry", outcome: "Contact the shop" });
    await tasks.create({ title: "Cobalt", outcome: "Inspect the subgantry" });
    const result = await tasks.find("cobalt gantry", [spec], 5, async () => ({ candidates: [], gaps: [] }), "literal");
    assert.deepEqual(result.matches.map(match => match.task_id), [exact.id, both.id]);
  } finally { await session.close(BACKGROUND_CONTEXT); }
});
