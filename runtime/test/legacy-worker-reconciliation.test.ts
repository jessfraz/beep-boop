import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { fixtureModel } from "./model.js";
import { quotaRecoveryText } from "../src/quota.js";
import { SourceReviews } from "../src/source-review.js";
import { peerContext } from "../src/task-messages.js";
import { GenerationTask, InboxDoc, LiveDoc } from "@earendil-works/pi-durable";
import type { CodexTransport } from "../src/codex-work.js";
import type { TaskAgentRecord } from "../src/generated/TaskAgentRecord.js";
import type { HostCall } from "../src/tasks.js";
import { FakeClock, pump } from "./fixtures/background-runtime.js";
import { binding, openScheduled, piJobs, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

const host = { host_id: binding.host_id, name: "old host", rex_server: null, coordinator: null, cwd: "/fixture", agent_program: "/fixture/agent" };
const childBinding = { ...binding, block_id: "block:55555555-5555-4555-8555-555555555555" };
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

test("legacy reconciliation leaves room for other hosts and drops cancelled probes before dispatch", async () => {
  const directory = await mkdtemp(join(tmpdir(), "probe-burst-")), app = await openScheduled(directory);
  const held = gate(), calls: string[] = [];
  try {
    const original = await task(app, true), record = await app.tasks.get(original.id);
    app.tasks.useCodex(native([]), async command => {
      assert.ok(command.type === "on_node" && command.command.type === "inspect_legacy_worker");
      calls.push(command.command.binding.block_id);
      if (command.host_id === host.host_id) await held.promise;
      return { type: "legacy_worker_absent", absent: false };
    });
    const probe = (target: string, block_id: string, signal = new AbortController().signal) =>
      app.tasks.prepareCodexQueue({ ...record, worker: { state: "bound", allocation_id: block_id,
        host: { ...host, host_id: target }, binding: { ...binding, host_id: target, block_id } } }, signal);
    const pending = Array.from({ length: 160 }, (_, i) =>
      assert.rejects(probe(host.host_id, String(i)), /absence could not be verified/));
    const cancelled = new AbortController();
    const withdrawn = assert.rejects(probe(host.host_id, "withdrawn", cancelled.signal), /abort/i);
    await assert.rejects(probe("other", "independent"), /absence could not be verified/);
    const active = calls.length;
    cancelled.abort();
    held.resolve();
    await Promise.all([...pending, withdrawn]);
    assert.ok(active > 1 && active <= 17, "recovery must reserve capacity for ordinary host calls");
    assert.equal(calls.length, 161);
    assert.equal(new Set(calls).size, 161);
    assert.ok(!calls.includes("withdrawn"));
  } finally { held.resolve(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});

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
async function sourceFollowupWithLegacyChild(app: App) {
  const owner = await task(app, true), inputId = "source-review:legacy-child";
  const conversation = await app.session.commit(tx => tx.createConversation({ ownership: { kind: "ownerless" } }), BACKGROUND_CONTEXT);
  const child: TaskAgentRecord = { id: "old-child", conversation_id: conversation.id.toString(), title: "Finished legacy investigation",
    outcome: "Review original evidence", summary: "Original record retained", model: null,
    state: { state: "failed", reason: "The original session disappeared" },
    worker: { state: "bound", allocation_id: "child-allocation", host, binding: childBinding }, pending: [], updated_at: Date.now() };
  await app.tasks.update(owner.id, current => { current.agents.push(child); });
  const coordinator = await app.session.root(BACKGROUND_CONTEXT);
  await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: owner.id, content: "Check the next admitted change",
    input_id: inputId, sender_conversation_id: coordinator.id.toString(), work_class: "review", keys: [] }), BACKGROUND_CONTEXT);
  return { owner, child, inputId };
}
test("an admitted private source follow-up runs once after both absent legacy workers are released", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-idle-child-")); let app = await openScheduled(directory);
  const starts: string[] = [], probes: string[] = [];
  try {
    const { owner, child, inputId } = await sourceFollowupWithLegacyChild(app);
    app.tasks.useCodex(native(starts), async command => {
      assert.ok(command.type === "on_node" && command.command.type === "inspect_legacy_worker");
      assert.equal(command.host_id, binding.host_id);
      const inspected = command.command.binding;
      assert.deepEqual(inspected, inspected.block_id === binding.block_id ? binding : childBinding);
      probes.push(inspected.block_id);
      return { type: "legacy_worker_absent", absent: true };
    });
    app.faux.setResponses([fauxAssistantMessage("Verified the next admitted change")]);
    await app.tasks.runBackground(owner.id);
    const after = await app.tasks.get(owner.id);
    assert.deepEqual(probes, [binding.block_id, childBinding.block_id]);
    assert.equal(after.worker.state, "unassigned");
    assert.deepEqual(after.agents[0]?.worker, { state: "unassigned" });
    assert.deepEqual(after.agents[0]?.state, child.state);
    assert.equal(after.agents[0]?.summary, child.summary);
    assert.equal(after.pending.length, 0);
    assert.equal(after.summary, "Verified the next admitted change");
    const conversation = await app.tasks.conversation(owner.conversation_id);
    const receipt = await app.session.commit(tx => tx.submissionByRequest(conversation.id, inputId), BACKGROUND_CONTEXT);
    assert.equal(receipt?.status, "done");
    await app.close(); app = await openScheduled(directory);
    app.tasks.useCodex(native(starts));
    await app.tasks.runBackground(owner.id);
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, inputId), BACKGROUND_CONTEXT), receipt);
    assert.deepEqual(starts, []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("legacy reconciliation leaves both bindings intact when the child is present, uncertain, busy or changed", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-protected-child-")); const app = await openScheduled(directory);
  const starts: string[] = [];
  const scenarios: [string, RegExp][] = [
    ["present", /Rex session is present/], ["uncertain", /absence could not be verified/],
    ["open", /still has unfinished work/], ["pending", /still has unfinished work/],
    ["queued", /has unsettled execution or ownership/], ["changed", /execution owner changed/],
  ];
  try {
    for (const [scenario, reason] of scenarios) {
      const { owner, child, inputId } = await sourceFollowupWithLegacyChild(app);
      let storedChild = child.worker;
      if (scenario === "queued") await queued(app, child.conversation_id, "unsettled-child-input");
      if (scenario === "open" || scenario === "pending") await app.tasks.update(owner.id, current => {
        const original = current.agents[0];
        assert.ok(original);
        if (scenario === "open") original.state = { state: "open" };
        else original.pending.push({ id: "unsettled-child-input", content: "Work still pending" });
      });
      app.tasks.useCodex(native(starts), async command => {
        assert.ok(command.type === "on_node" && command.command.type === "inspect_legacy_worker");
        if (command.command.binding.block_id === binding.block_id) return absent(command);
        if (scenario === "uncertain") return { type: "failed", message: "Fixture host is unavailable" };
        if (scenario === "changed") {
          storedChild = { state: "bound", allocation_id: "replacement", host, binding: { ...childBinding, block_id: "replacement" } };
          await app.tasks.update(owner.id, current => {
            const original = current.agents[0];
            assert.ok(original);
            original.worker = storedChild;
          });
        }
        return { type: "legacy_worker_absent", absent: scenario !== "present" };
      });
      await assert.rejects(app.tasks.runBackground(owner.id), reason, scenario);
      const after = await app.tasks.get(owner.id);
      assert.equal(after.worker.state, "bound", scenario);
      assert.deepEqual(after.agents[0]?.worker, storedChild, scenario);
      assert.deepEqual(after.pending.map(input => input.id), [inputId], scenario);
      const conversation = await app.tasks.conversation(owner.conversation_id);
      assert.equal(await app.session.commit(tx => tx.submissionByRequest(conversation.id, inputId), BACKGROUND_CONTEXT), undefined, scenario);
    }
    assert.deepEqual(starts, []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("a fresh private source follow-up does not retry an unrelated legacy restart-limit failure", async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-stale-run-failure-")); let app = await openScheduled(directory);
  const starts: string[] = [];
  try {
    const owner = await app.tasks.create({ title: "Owned workflow", outcome: "Check newly admitted evidence", execution: "coordinator",
      workflow: { job: scheduledOccurrence.job, owner_task_id: (await task(app, false)).id, work_key: "fixture-source" } });
    const unrelated = await task(app, false);
    const conversation = await app.tasks.conversation(owner.conversation_id), other = await app.tasks.conversation(unrelated.conversation_id);
    const request = "old-request", inputId = "source-review:after-restart-limit";
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: owner.id, content: "Review only the new evidence",
      input_id: inputId, sender_conversation_id: root.id.toString(), work_class: "review", keys: ["new-evidence"] }), BACKGROUND_CONTEXT);
    // Restore the durable shape written by the legacy runtime: a terminal Pi
    // input with no application receipt, outside the current outbox.
    const { old, foreign, failure } = await app.session.commit(async tx => {
      const live = await tx.doc(LiveDoc, conversation.id);
      const entry = await tx.appendEntry(conversation.id, { kind: "agent.input", data: { text: "Historical request" } });
      const foreignEntry = await tx.appendEntry(other.id, { kind: "agent.input", data: { text: "Other owner's request" } });
      const old = await tx.createSubmission({ type: "input", conversationId: conversation.id, requestId: request,
        status: "unanswered", reason: "restart_limit", entry: entry.id });
      const foreign = await tx.createSubmission({ type: "input", conversationId: other.id, requestId: request,
        status: "unanswered", reason: "restart_limit", entry: foreignEntry.id });
      const generation = await tx.createTask(GenerationTask, {}, { ownership: { kind: "conversation" }, conversationId: conversation.id });
      const failure = { taskId: generation, inputs: [old.id], reason: "restart_limit", first: entry.id } satisfies NonNullable<typeof live.runFailure>;
      live.runFailure = { ...failure, inputs: [foreign.id] };
      return { old, foreign, failure };
    }, BACKGROUND_CONTEXT);
    const backend = piJobs(app);
    app.tasks.useCodex(native(starts));
    await assert.rejects(app.tasks.runBackground(owner.id), /unsettled execution/);
    assert.deepEqual(backend.starts, []);
    assert.equal((await app.session.snapshot(LiveDoc, conversation.id, BACKGROUND_CONTEXT))?.runFailure?.inputs[0], foreign.id);
    await app.session.commit(async tx => { (await tx.doc(LiveDoc, conversation.id)).runFailure = failure; }, BACKGROUND_CONTEXT);
    await app.close(); app = await openScheduled(directory);
    const resumed = piJobs(app);
    resumed.answer = () => "Verified the new evidence";
    app.tasks.useCodex(native(starts));
    await app.tasks.runBackground(owner.id);
    assert.ok(resumed.starts.length > 0);
    assert.ok(resumed.starts.every(item => item.input_id === inputId));
    const modelCalls = resumed.starts.length;
    await app.tasks.runBackground(owner.id);
    assert.equal(resumed.starts.length, modelCalls);
    assert.deepEqual(starts, []);
    assert.deepEqual((await app.tasks.get(owner.id)).pending, []);
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, request), BACKGROUND_CONTEXT), old);
    const receipt = await app.session.commit(tx => tx.submissionByRequest(conversation.id, inputId), BACKGROUND_CONTEXT);
    assert.equal(receipt?.status, "done");
    assert.equal(receipt?.type, "input");
    const reopened = await app.tasks.conversation(owner.conversation_id);
    const inputs = (await reopened.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT)).items.filter(entry => entry.kind === "agent.input");
    assert.deepEqual(inputs.map(entry => entry.id), [old.entry, receipt?.entry]);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
test("a due source follow-up settles once after a legacy Pi model error", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "reconcile-legacy-model-error-"));
  const clock = new FakeClock(Date.now());
  const app = await openScheduled(directory, "original", clock);
  try {
    const owner = await task(app, false);
    const conversation = await app.tasks.conversation(owner.conversation_id);
    await app.tasks.inference.configure(conversation, fixtureModel, {});
    app.faux.setResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "Example model stream ended" })]);
    // Submit directly, as the legacy runtime did before Beep Boop recorded Pi ownership.
    const previous = await (await conversation.submit({ type: "input", requestId: "legacy-input", content: "Review old evidence",
      entry: { kind: "agent.input" } }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT);
    assert.equal(previous.status, "unanswered");
    assert.equal(previous.reason, "model_error");
    assert.deepEqual((await app.session.snapshot(LiveDoc, conversation.id, BACKGROUND_CONTEXT))?.runFailure?.inputs, [previous.id]);
    await app.tasks.update(owner.id, current => {
      current.state = { state: "waiting", actor: "Example source", next_check: new Date(Date.now() - 1).toISOString() };
    });

    const codexStarts: string[] = [];
    app.tasks.useCodex(native(codexStarts));
    const backend = piJobs(app);
    const result = { state: "resolved", evidence: "Read current example evidence" };
    backend.answer = () => JSON.stringify({ summary: "Reviewed the due follow-up", state: result });
    const reviews = new SourceReviews(app.session, app.registry, app.sources, app.tasks, app.executions, {
      extensions: [], enabled: () => true, workflows: async () => [],
      settings: async () => { throw new Error("No source classification expected"); },
      legacy: async () => { throw new Error("No legacy worker expected"); },
      bind: () => { throw new Error("No source classification expected"); },
    });
    await reviews.start();
    const effects = () => app.session.commit(tx => tx.scanTasks({ kind: "agent.source.effects" }, 10), BACKGROUND_CONTEXT);
    await pump(async () => (await effects()).items.some(effect => effect.state.status === "terminal" || effect.state.status === "sleeping"));
    const [effect] = (await effects()).items;
    assert.ok(effect);
    assert.equal(effect.state.status, "terminal", "The fresh follow-up must complete instead of backing off on an unrelated failure");
    assert.equal(effect.state.outcome.status, "completed");
    const [review] = backend.starts;
    assert.ok(review);
    assert.match(review.input_id, /^source-review:due:/u);
    const completed = await app.tasks.get(owner.id);
    assert.deepEqual(completed.state, result);
    assert.deepEqual(completed.pending, []);
    assert.equal((await app.session.commit(tx => tx.submissionByRequest(conversation.id, review.input_id), BACKGROUND_CONTEXT))?.status, "done");
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, "legacy-input"), BACKGROUND_CONTEXT), previous);

    await reviews.start();
    clock.advance(300_000);
    await app.tasks.runBackground(owner.id);
    assert.deepEqual(backend.starts.map(turn => turn.input_id), [review.input_id]);
    assert.deepEqual(codexStarts, []);
    assert.deepEqual((await effects()).items.map(item => item.id), [effect.id]);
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
