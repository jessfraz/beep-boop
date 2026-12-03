import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { fixtureModel } from "./model.js";
import { quotaRecoveryText } from "../src/quota.js";
import { peerContext } from "../src/task-messages.js";
import { InboxDoc } from "@earendil-works/pi-durable";
import type { CodexTransport } from "../src/codex-work.js";
import type { HostCall } from "../src/tasks.js";
import { binding, openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

const host = { host_id: binding.host_id, name: "old host", rex_server: null, coordinator: null, cwd: "/fixture", agent_program: "/fixture/agent" };
type App = Awaited<ReturnType<typeof openScheduled>>;
function gate() {
  let resolve = () => {};
  const promise = new Promise<void>(done => { resolve = done; });
  return { resolve, promise };
}
const absent: HostCall = async command => {
  assert.deepEqual(command, { type: "on_node", host_id: binding.host_id, command: { type: "inspect_legacy_worker", binding } });
  return { type: "legacy_worker_absent", absent: true };
};
function native(starts: string[], prompts: string[] = []): CodexTransport {
  return { available: () => true, target: async () => ({ host_id: binding.host_id, cwd: "/fixture", thread_id: null }),
    sourceContext: async () => "Reviewed fixture", async call(_host, request) {
      switch (request.type) {
        case "create_thread": return { type: "codex", response: { type: "thread", thread_id: "fixture-thread" } };
        case "start_turn": starts.push(request.input_id); prompts.push(request.prompt); return { type: "codex", response: { type: "accepted", turn_id: "fixture-turn" } };
        case "turn_state": return { type: "codex", response: { type: "completed", text: '{"summary":"Verified","state":{"state":"resolved","evidence":"Fixture"}}' } };
        default: throw new Error("Unexpected native call: " + request.type);
      }
    } };
}
async function task(app: App, bound: boolean) {
  const record = await app.tasks.create({ title: "Old source task", outcome: "Verify recorded work",
    sources: [{ provider: "fixture", account: "fixture", thread_id: "evidence" }] });
  if (bound) await app.tasks.update(record.id, current => {
    current.worker = { state: "bound", allocation_id: "old-allocation", host, binding };
  });
  return record;
}
async function queued(app: App, conversationId: string, requestId: string, place = false, content = "Run just this admitted occurrence") {
  const conversation = await app.tasks.conversation(conversationId);
  return app.session.commit(async tx => {
    const saved = await tx.createSubmission({ conversationId: conversation.id, requestId, type: "input", status: "queued" });
    if (place) {
      const entry = await tx.appendEntry(conversation.id, { kind: "fixture.old_user_input" });
      tx.placeSubmission(saved.id, entry.id);
    } else {
      (await tx.doc(InboxDoc, conversation.id)).items.push({ id: saved.id, mode: "followUp", content });
    }
    return saved.id;
  }, BACKGROUND_CONTEXT);
}

for (const bound of [true, false]) test(`a fresh job continues the exact unplaced Pi admission once across restart, bound=${bound}`, async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-worker-")); let app = await openScheduled(directory);
  const starts: string[] = []; let probes = 0;
  try {
    const before = await task(app, bound), id = before.id, request = scheduledOccurrence.id;
    await app.tasks.enqueueScheduled(id, "Run just this admitted occurrence", scheduledOccurrence);
    const receipt = await queued(app, before.conversation_id, request);
    app.tasks.useCodex(native(starts), async command => { probes++; return absent(command); });
    app.faux.setResponses([fauxAssistantMessage("Verified original work")]);
    await app.tasks.runBackground(id);
    assert.equal(probes, bound ? 1 : 0);
    assert.equal((await app.tasks.get(id)).worker.state, "unassigned");
    assert.equal((await app.tasks.get(id)).pending.length, 0);
    assert.equal(starts.length, 0);
    const conversation = await app.tasks.conversation(before.conversation_id);
    const retired = await app.session.commit(tx => tx.submissionByRequest(conversation.id, request), BACKGROUND_CONTEXT);
    assert.equal(retired?.id, receipt); assert.equal(retired?.status, "done");
    assert.equal((await app.session.snapshot(InboxDoc, conversation.id, BACKGROUND_CONTEXT))?.items.length, 0);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(native(starts), absent);
    await app.tasks.runBackground(id); assert.equal(starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("absent Rex proof releases an idle source anchor but preserves present, placed and unrelated inputs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-owner-")); const app = await openScheduled(directory);
  const starts: string[] = [];
  try {
    app.tasks.useCodex(native(starts), absent);
    const idle = await task(app, true);
    await assert.rejects(app.tasks.reconcileLegacyWorker(idle.id, async () => ({ type: "legacy_worker_absent", absent: false })), /present/);
    assert.equal((await app.tasks.get(idle.id)).worker.state, "bound");
    assert.equal((await app.tasks.reconcileLegacyWorker(idle.id, absent)).worker.state, "unassigned");
    const owned = await task(app, true);
    await app.tasks.enqueueScheduled(owned.id, "An already placed occurrence", scheduledOccurrence);
    await queued(app, owned.conversation_id, scheduledOccurrence.id, true);
    await assert.rejects(app.tasks.runBackground(owned.id), /placed or terminal/);
    assert.equal((await app.tasks.get(owned.id)).worker.state, "bound");
    assert.equal((await app.tasks.get(owned.id)).pending.length, 1);
    const other = await task(app, true);
    await queued(app, other.conversation_id, "other-request");
    await assert.rejects(app.tasks.reconcileLegacyWorker(other.id, absent), /queue does not match/);
    const human = await task(app, true);
    await app.tasks.enqueue(human.id, "Existing interactive input", "human-request");
    await assert.rejects(app.tasks.reconcileLegacyWorker(human.id, absent), /source and job/);
    const spoof = await task(app, true);
    await app.tasks.enqueue(spoof.id, "An older interactive note", "source-review:ordinary-input");
    await assert.rejects(app.tasks.reconcileLegacyWorker(spoof.id, absent), /source and job/);
    const mismatch = await task(app, false);
    await app.tasks.enqueueScheduled(mismatch.id, "The original pending text", scheduledOccurrence);
    await queued(app, mismatch.conversation_id, scheduledOccurrence.id, false, "Different Pi inbox text");
    await assert.rejects(app.tasks.runBackground(mismatch.id), /does not match/);
    assert.equal(starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("native startup and a fresh schedule preserve ordinary old inputs and another live Pi run", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-unassigned-")); const app = await openScheduled(directory);
  const starts: string[] = [], hold = gate(), started = gate();
  try {
    app.tasks.useCodex(native(starts), absent);
    const legacy = await app.tasks.create({ title: "Historic owner", outcome: "Retain prior context", execution: "coordinator" });
    await app.tasks.enqueue(legacy.id, "Ordinary old chat input", "ordinary-request");
    await app.tasks.resumeBackground();
    await app.tasks.enqueueScheduled(legacy.id, "Fresh schedule", scheduledOccurrence);
    await assert.rejects(app.tasks.runBackground(legacy.id), /source and job/);
    assert.equal((await app.tasks.get(legacy.id)).pending.length, 2);
    const live = await task(app, false), conversation = await app.tasks.conversation(live.conversation_id);
    await app.tasks.inference.configure(conversation, fixtureModel, {});
    app.faux.setResponses([async () => { started.resolve(); await hold.promise; return fauxAssistantMessage("Prior run finished"); }]);
    const previous = await conversation.submit({ type: "input", content: "Original Pi work", requestId: "old-pi" }, BACKGROUND_CONTEXT);
    await started.promise;
    await app.tasks.enqueueScheduled(live.id, "Distinct new schedule", scheduledOccurrence);
    await assert.rejects(app.tasks.runBackground(live.id), /unsettled execution/);
    assert.equal((await app.tasks.get(live.id)).pending.length, 1);
    assert.equal(starts.length, 0);
    hold.resolve(); await previous.wait(BACKGROUND_CONTEXT);
  } finally { hold.resolve(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("a verified review receipt and retained peer follow-up use the same native owner with quoted peer provenance", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-peer-")); const app = await openScheduled(directory);
  const starts: string[] = [], prompts: string[] = [];
  try {
    app.tasks.useCodex(native(starts, prompts), absent);
    const owner = await task(app, true), peer = await task(app, false), text = "The peer's observation";
    const sender = { type: "task", conversation_id: peer.conversation_id, task_id: peer.id, title: peer.title } satisfies import("../src/generated/TaskMessageSender.js").TaskMessageSender;
    await app.tasks.enqueue(owner.id, text, "peer-follow-up", undefined, "follow_up", undefined, undefined, sender);
    const coordinator = await app.session.root(BACKGROUND_CONTEXT);
    await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: owner.id, content: "Check the admitted change", surface_reason: "Direct user-facing PR review",
      input_id: "source-review:fixture", sender_conversation_id: coordinator.id.toString(), work_class: "review", keys: [] }), BACKGROUND_CONTEXT);
    await app.tasks.runBackground(owner.id);
    assert.equal(starts.length, 2); assert.ok(prompts[0]?.includes(peerContext(text, sender)));
    assert.equal((await app.tasks.get(owner.id)).pending.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("a legacy quota continuation requires the exact old failure and preserves its original receipt", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-quota-")); const app = await openScheduled(directory), starts: string[] = [];
  try {
    app.tasks.useCodex(native(starts), absent);
    for (const genuine of [false, true]) {
      const task = await app.tasks.create({ title: "Saved quota recovery", outcome: "Verify unfinished work",
        sources: [{ provider: "scheduled_jobs", account: "local", thread_id: scheduledOccurrence.job.id }] });
      const conversation = await app.tasks.conversation(task.conversation_id), request = "original-occurrence";
      const old = await app.session.commit(async tx => {
        const entry = await tx.appendEntry(conversation.id, { kind: "fixture.old_user_input" });
        return tx.createSubmission({ conversationId: conversation.id, requestId: request, type: "input", status: "unanswered",
          entry: entry.id, reason: "model_error", detail: genuine ? "subscription_sharing_usage_limit_exceeded" : "Unknown effect" });
      }, BACKGROUND_CONTEXT);
      await app.tasks.enqueue(task.id, quotaRecoveryText(request), "quota-recovery:" + old.id, undefined, "follow_up");
      if (genuine) app.faux.setResponses([fauxAssistantMessage("Checked the original effect")]);
      if (genuine) await app.tasks.runBackground(task.id); else await assert.rejects(app.tasks.runBackground(task.id), /source and job/);
      assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, request), BACKGROUND_CONTEXT), old);
    }
    assert.equal(starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
