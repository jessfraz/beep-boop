import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { defineDocFamily, defineTask, type TaskId } from "@earendil-works/pi-durable";
import { CodexInbox } from "../src/codex-inbox.js";
import { AuthError } from "../src/auth.js";
import { marker, Turns } from "../src/codex-work.js";
import { scheduledTaskId } from "../src/scheduled.js";
import type { ScheduledJob } from "../src/generated/ScheduledJob.js";
import type { TaskRecord } from "../src/generated/TaskRecord.js";
import { WorkflowProgress } from "../src/workflow-progress.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { exampleJob, FakeClock, pump } from "./fixtures/background-runtime.js";
import { piJobs, openScheduled } from "./fixtures/scheduled-runtime.js";

async function open(directory: string, clock: FakeClock) {
  const app = await openScheduled(directory, "original", clock);
  const progress = new WorkflowProgress(app.session, app.registry, app.tasks, clock.now);
  progress.useReceipts((tx, id, conversation, request) => app.sources.reconcilesIn(tx, id, conversation, request),
    (id, conversation, request, signal) => app.sources.prepareReconciliations(id, conversation, request, signal));
  return { ...app, progress, native: piJobs(app) };
}
async function sourceReview(app: Awaited<ReturnType<typeof open>>, id: string, key: string, content: string) {
  const sender = await app.session.root(BACKGROUND_CONTEXT);
  await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: id, content, input_id: "source-review:" + key,
    sender_conversation_id: sender.id.toString(), work_class: "review", keys: [] }), BACKGROUND_CONTEXT);
}
async function work(app: Awaited<ReturnType<typeof open>>, job: ScheduledJob, key: string, ownerId?: string) {
  const owner = ownerId ?? (await app.tasks.create({ title: job.title, outcome: job.prompt })).id;
  const task = await app.tasks.create({ title: job.title, outcome: job.prompt, model: job.model, execution: "coordinator",
    workflow: { job, owner_task_id: owner, work_key: key } });
  await sourceReview(app, task.id, key, "Review this owned input under the captured workflow authority.");
  return task;
}
async function notices(app: Pick<Awaited<ReturnType<typeof open>>, "session">) {
  const root = await app.session.root(BACKGROUND_CONTEXT);
  return (await root.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is);
}
async function progressEvidence(app: Awaited<ReturnType<typeof open>>, conversationId: string) {
  const conversation = await app.tasks.conversation(conversationId);
  return (await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT)).items
    .filter(entry => entry.kind === "agent.workflow.progress.alert");
}
const RetainedRun = defineDocFamily<{ run: { active: boolean; recovery: { identity: string; task: TaskId<null> } | null } | null }, null>({
  kind: "agent.workflow.progress.run", scope: "session", family: true, version: 1, initial: () => ({ run: null }), checkpointWhen: () => true,
});
const JobState = defineDocFamily<{ overdue: number; unavailable: number; incident?: { episode: number; active: boolean; notice: TaskId<null> | null } }, null>({
  kind: "agent.workflow.progress.job", scope: "session", family: true, version: 1,
  initial: () => ({ overdue: 0, unavailable: 0 }), checkpointWhen: () => true,
});
async function fail(app: Awaited<ReturnType<typeof open>>, id: string) {
  app.native.answer = () => new Error("The fixture provider is temporarily unavailable");
  await app.tasks.runBackground(id).catch(() => {});
}

test("a queued scheduler diagnostic stays local while the Inbox delivers a workflow decision", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-queued-diagnostic-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT), id = scheduledTaskId("beep-boop:codex-inbox");
    const task = await app.tasks.create({ id, title: "Beep Boop inbox", outcome: "Deliver curated notices", execution: "coordinator" });
    const action = "The shipment is delayed. Choose a delivery date by Friday.", received: string[] = [];
    const legacy = await root.commit(async tx => {
      const source = await tx.appendEntry(root.id, { kind: "agent.workflow.progress.alert", data: {
        task_id: task.id, job_id: "tracking", episode: 1, checked_at: clock.now(), blocker: "No progress" } });
      return tx.appendEntry(UserNoticeEntry, root.id, { data: { task_id: task.id, source_conversation_id: root.id.toString(),
        source_entry_id: source.id.toString(), text: "Tracking is delayed.", notice_origin: { job_id: "tracking", title: "Tracking" } } });
    }, BACKGROUND_CONTEXT);
    await app.tasks.update(id, saved => { saved.pending.push({ id: "notice:" + legacy.id, content: "Tracking is delayed.", notice_entry: legacy.id.toString() }); });
    const inbox = new CodexInbox(app.tasks); await inbox.prepare(app.storage);
    const [accepted, missing] = await root.commit(async tx => {
      const accepted = await tx.appendEntry(UserNoticeEntry, root.id, { data: legacy.data });
      const missing = await tx.appendEntry(UserNoticeEntry, root.id, { data: legacy.data });
      for (const entry of [accepted, missing]) {
        (await tx.doc(Turns, JSON.stringify([id, "notice:" + entry.id]), null)).turn = { status: "reserved" };
      }
      await tx.appendEntry(UserNoticeEntry, root.id, { data: legacy.data });
      const source = await tx.appendEntry(root.id, { kind: "fixture.verified_shipment", data: {} });
      await tx.appendEntry(UserNoticeEntry, root.id, { data: { task_id: task.id, source_conversation_id: root.id.toString(),
        source_entry_id: source.id.toString(), text: action, notice_origin: { job_id: "tracking", title: "Tracking" } } });
      return [accepted, missing];
    }, BACKGROUND_CONTEXT);
    const acceptedKey = JSON.stringify([id, "notice:" + accepted.id]), missingKey = JSON.stringify([id, "notice:" + missing.id]);
    const probes: string[] = [], observed: string[] = [];
    app.tasks.useCodex({ available: () => true, target: async () => assert.fail("The reservation already has a bound chat"),
      sourceContext: async () => assert.fail("A notice needs no task context"), call: async (_host, request) => {
        assert.ok("thread_id" in request && request.thread_id === "inbox");
        if (request.type === "find_turn") {
          probes.push(request.input_id);
          if (probes.length === 1) throw new Error("Native lookup unavailable");
          return { type: "codex", response: { type: "found", turn_id: request.input_id === marker(acceptedKey) ? "original-turn" : null } };
        }
        if (request.type === "post_notice") { received.push(request.text); return { type: "codex", response: { type: "accepted", turn_id: request.input_id } }; }
        if (request.type === "turn_state") {
          observed.push(request.turn_id); return { type: "codex", response: { type: "completed", text: "Acknowledged" } };
        }
        assert.fail("Unexpected native request");
      } });
    await app.tasks.codex!.bind(id, "fixture", "inbox");
    await assert.rejects(inbox.deliver(new AbortController().signal), /Native lookup unavailable/);
    assert.equal((await app.session.snapshot(Turns, acceptedKey, BACKGROUND_CONTEXT))?.turn?.status, "reserved");
    assert.ok((await app.tasks.get(id)).pending.some(input => input.id === "notice:" + accepted.id));
    await inbox.deliver(new AbortController().signal);
    assert.deepEqual(probes, [marker(acceptedKey), marker(acceptedKey), marker(missingKey)]);
    assert.equal((await app.session.snapshot(Turns, acceptedKey, BACKGROUND_CONTEXT))?.turn?.status, "completed");
    assert.equal((await app.session.snapshot(Turns, missingKey, BACKGROUND_CONTEXT))?.turn?.status, "interrupted");
    assert.equal(observed[0], "original-turn");
    assert.deepEqual(received, [action]);
    assert.deepEqual((await app.tasks.get(id)).pending, []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a retained scheduler publication settles without publishing its job incident", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-retained-progress-notice-")), clock = new FakeClock();
  let app = await openScheduled(directory, "original", clock);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const input = { job_id: "example", episode: 1, task_id: "owned", title: "Tracking",
      alert: { request_id: "workflow-job-progress:fixture", conversation_id: root.id.toString(), evidence_id: "1", text: "A delay" } };
    const old = defineTask<typeof input, { phase: "publish"; attempt: number }, null>({
      name: "agent.workflow_progress_notice", version: 1, initial: () => ({ phase: "publish", attempt: 0 }),
      phases: { publish: async () => assert.fail("The reopened monitor owns this publication") },
      abort: async () => assert.fail("An upgrade must settle the original publication"),
    });
    const publication = await root.commit(async tx => {
      const job = await tx.doc(JobState, "example", null); job.overdue = 1;
      job.incident = { episode: 1, active: true, notice: null };
      return tx.createTask(old, input,
        { ownership: { kind: "conversation" }, conversationId: root.id, background: true });
    }, BACKGROUND_CONTEXT);
    await app.close(); app = await open(directory, clock);
    app.session.resume();
    await pump(async () => (await app.session.getTask(publication, BACKGROUND_CONTEXT))?.state.status === "terminal");
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an admitted workflow without a native input reports a dispatch blocker", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-dispatch-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const owner = await app.tasks.create({ title: job.title, outcome: job.prompt });
    const task = await app.tasks.create({ title: job.title, outcome: job.prompt, model: job.model, execution: "coordinator",
      workflow: { job, owner_task_id: owner.id, work_key: "admitted-before-dispatch" } });
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).status === "overdue");
    await pump(async () => !(await app.session.inspect(BACKGROUND_CONTEXT)).tasks.some(task => task.record.kind === "agent.workflow_progress_notice"));
    const status = await app.progress.status(job.id);
    assert.match(status.blocker ?? "", /admitted input has not completed dispatch/);
    assert.deepEqual((await progressEvidence(app, task.conversation_id)).map(entry => entry.data),
      [{ task_id: task.id, job_id: job.id, episode: 0, checked_at: clock.value, blocker: status.blocker }]);
    assert.deepEqual(await notices(app), []);
    assert.deepEqual((await app.tasks.get(task.id)).pending, []);
    assert.equal(app.native.starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an expired plan reports the sign-in blocker and resumes only its admitted input once", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-progress-login-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const task = await work(app, job, "needs-login");
    const input = (await app.tasks.get(task.id)).pending[0];
    assert.ok(input);
    app.native.beforePrepare = async () => { throw new AuthError("needs_sign_in", "private provider detail"); };
    await assert.rejects(app.tasks.runBackground(task.id), AuthError);
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).status === "overdue" && !app.tasks.isRunning(task.id));
    const blocker = (await app.progress.status(job.id)).blocker ?? "";
    assert.match(blocker, /beep-boop login/);
    assert.doesNotMatch(blocker, /private provider detail/);
    assert.equal(app.native.starts.length, 0);
    const other = await work(app, job, "unrelated");
    app.native.beforePrepare = async () => { throw new Error("host offline"); };
    await assert.rejects(app.tasks.runBackground(other.id), /host offline/);
    app.native.beforePrepare = async () => {};
    app.native.answer = () => JSON.stringify({ summary: "Verified.", state: { state: "resolved", evidence: "Readback matched" } });
    app.tasks.pi?.resumeAfterLogin();
    app.tasks.pi?.resumeAfterLogin();
    await pump(async () => (await app.tasks.get(task.id)).state.state === "resolved" && !app.tasks.isRunning(task.id));
    assert.deepEqual(app.native.starts.map(turn => turn.input_id), [input.id]);
    assert.equal((await app.tasks.get(other.id)).pending.length, 1);
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a workflow deadline leaves an old human input queued after startup recovery", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-deadline-human-input-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const owner = await app.tasks.create({ title: job.title, outcome: job.prompt });
    const task = await app.tasks.create({ title: job.title, outcome: job.prompt, model: job.model, execution: "coordinator",
      workflow: { job, owner_task_id: owner.id, work_key: "retained-human-input" } });
    const queued = await app.tasks.enqueue(task.id, "Old chat input with no workflow or source receipt", "old-human-message");
    await app.tasks.resumeBackground();
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => {
      const recovery = (await app.session.snapshot(RetainedRun, task.id, BACKGROUND_CONTEXT))?.run?.recovery;
      return recovery?.identity === "pending:old-human-message" &&
        (await app.session.getTask(recovery.task, BACKGROUND_CONTEXT))?.state.status === "terminal";
    });
    await pump(() => !app.tasks.isRunning(task.id));
    assert.equal(app.native.starts.length, 0);
    assert.deepEqual((await app.tasks.get(task.id)).pending, queued.pending);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("unavailable workflow status keeps the blocker in local diagnostic evidence", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-human-unavailable-")), clock = new FakeClock(), app = await open(directory, clock);
  const originalFind = app.tasks.findIn.bind(app.tasks);
  try {
    const job = { ...exampleJob(), title: "package tracking", priority: "critical" } satisfies ScheduledJob, task = await work(app, job, "unavailable");
    const detail = `native fixture failure for ${task.id} at ${new Date(clock.value).toISOString()}`;
    app.tasks.findIn = async (tx, id) => { if (id === task.id) throw new Error(detail); return originalFind(tx, id); };
    await app.progress.start(); clock.advance(120_001); await pump(async () => (await app.progress.status(job.id)).status === "unavailable" && (await progressEvidence(app, "1")).length === 1);
    const status = await app.progress.status(job.id); assert.ok(status.blocker?.includes(detail));
    assert.deepEqual((await progressEvidence(app, "1")).map(entry => entry.data),
      [{ task_id: task.id, job_id: job.id, episode: 0, checked_at: clock.value, blocker: status.blocker }]);
    assert.deepEqual(await notices(app), []);
    assert.equal(app.native.starts.length, 0);
  } finally { app.tasks.findIn = originalFind; await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("five stalled tasks retain independent diagnostic evidence until each recovers", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-incident-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const owner = await app.tasks.create({ title: job.title, outcome: job.prompt });
    const stalled: TaskRecord[] = [];
    for (let index = 0; index < 5; index++) { const task = await work(app, job, "stalled-" + index, owner.id); stalled.push(task); await fail(app, task.id); }
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.session.snapshot(JobState, job.id, BACKGROUND_CONTEXT))?.overdue === 5 && (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual(await notices(app), []);
    assert.equal((await app.progress.status(job.id)).pending_work, 5);
    for (const task of stalled) {
      const conversation = await app.tasks.conversation(task.conversation_id), entries = await conversation.entries({ order: "ascending" }, 100, undefined, BACKGROUND_CONTEXT);
      assert.equal(entries.items.filter(entry => entry.kind === "agent.workflow.progress.alert").length, 1);
    }
    const healthy = await work(app, job, "newer-healthy", owner.id);
    app.native.answer = () => JSON.stringify({ summary: "Current provider check completed.",
      state: { state: "waiting", actor: "provider", next_check: new Date(clock.value + 86_400_000).toISOString() } });
    await app.tasks.runBackground(healthy.id);
    assert.equal((await app.progress.status(job.id)).status, "overdue", "A newer healthy task cannot hide older stalled work");
    const first = stalled[0]; assert.ok(first);
    await app.tasks.update(first.id, task => { task.state = { state: "waiting", actor: "provider", next_check: new Date(clock.value + 86_400_000).toISOString() }; });
    assert.equal((await app.session.snapshot(JobState, job.id, BACKGROUND_CONTEXT))?.overdue, 4);
    clock.advance(120_001); await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual(await notices(app), []);
    for (const task of stalled.slice(1)) await app.tasks.update(task.id, current => { current.state = {
      state: "waiting", actor: "provider", next_check: new Date(clock.value + 86_400_000).toISOString(),
    }; });
    const cleared = await app.session.snapshot(JobState, job.id, BACKGROUND_CONTEXT);
    assert.equal(cleared?.overdue, 0);
    const next = await work(app, job, "next-incident", owner.id); await fail(app, next.id);
    clock.advance(120_001); await pump(async () => (await progressEvidence(app, next.conversation_id)).length === 1);
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("waiting for a user without a timer stays quiet across reopen and wakes for the user's reply", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-user-wait-")), clock = new FakeClock();
  let app = await open(directory, clock), release = () => {};
  const recovery = new Promise<void>(resolve => { release = resolve; });
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob, task = await work(app, job, "user-wait");
    app.native.answer = () => JSON.stringify({ summary: "The question is delivered; waiting for the user's choice.",
        state: { state: "waiting", actor: "user", next_check: null } });
    await app.tasks.runBackground(task.id); app.tasks.guardResources({ attach: async () => recovery });
    const delivered = (await notices(app)).map(entry => entry.id); assert.equal(delivered.length, 0);
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual((await notices(app)).map(entry => entry.id), delivered, "An already delivered question must not cause a missing-timer warning");
    assert.equal((await app.progress.status(job.id)).status, "normal"); assert.equal((await app.progress.status(job.id)).pending_work, 1);
    const retained = (await app.session.snapshot(RetainedRun, task.id, BACKGROUND_CONTEXT))?.run; assert.ok(retained?.active); assert.equal(retained.recovery, null);
    assert.deepEqual(await app.tasks.dueChecks(clock.value), []); assert.equal(app.native.starts.length, 1);
    release(); await app.close(); app = await open(directory, clock); await app.progress.start(); clock.advance(600_001);
    await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual((await notices(app)).map(entry => entry.id), delivered); assert.equal(app.native.starts.length, 0);
    assert.equal((await app.progress.status(job.id)).pending_work, 1);
    await sourceReview(app, task.id, "user-choice", "The user's source reply selected the first option.");
    app.native.answer = () => JSON.stringify({ summary: "The user's choice is processed.",
      state: { state: "resolved", evidence: "The exact new reply was handled under the existing workflow." } });
    await app.tasks.runBackground(task.id); clock.advance(30_001);
    await pump(async () => (await app.progress.status(job.id)).pending_work === 0);
    assert.equal((await app.tasks.get(task.id)).state.state, "resolved"); assert.deepEqual((await notices(app)).map(entry => entry.id), delivered);
  } finally { release(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});

for (const boundary of ["past-due timer", "new pending input"]) test(`an untimed waiting guard does not hide ${boundary}`, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-wait-boundary-")), clock = new FakeClock(), app = await open(directory, clock);
  let release = () => {};
  const held = new Promise<void>(resolve => { release = resolve; });
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob, task = await work(app, job, boundary);
    app.native.answer = () => JSON.stringify({ summary: "The current waiting party is recorded.",
      state: { state: "waiting", actor: "provider", next_check: boundary === "past-due timer" ? new Date(clock.value + 60_000).toISOString() : null } });
    await app.tasks.runBackground(task.id).catch(() => {});
    if (boundary === "new pending input") {
      await sourceReview(app, task.id, "new-evidence", "New evidence needs processing.");
      await app.tasks.update(task.id, current => { current.state = { state: "waiting", actor: "provider", next_check: null }; });
    }
    app.tasks.guardResources({ attach: async () => held });
    app.native.online = false;
    await app.progress.start(); clock.advance(boundary === "past-due timer" ? 180_001 : 120_001);
    await pump(async () => (await app.progress.status(job.id)).status === "overdue");
    assert.equal((await app.progress.status(job.id)).status, "overdue");
    assert.equal((await app.progress.status(job.id)).pending_work, 1);
  } finally { release(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an older overdue workflow survives restart and a newer success without duplicate Main alerts", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-progress-")), clock = new FakeClock();
  let app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const older = await work(app, job, "older"); await fail(app, older.id);
    await app.progress.start();
    clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).status === "overdue");
    const before = await progressEvidence(app, older.conversation_id); assert.equal(before.length, 1);
    const conversation = await app.tasks.conversation(older.conversation_id);
    const original = await app.session.commit(tx => tx.submissionByRequest(conversation.id, "source-review:older"), BACKGROUND_CONTEXT);
    assert.equal(original?.status, "unanswered");
    const newer = await work(app, job, "newer");
    app.native.answer = () => JSON.stringify({ summary: "Current readback verified.", state: { state: "resolved", evidence: "Verified current host readback." } });
    await app.tasks.runBackground(newer.id);
    clock.advance(30_001);
    await pump(async () => (await app.progress.status(job.id)).pending_work === 1);
    assert.equal((await app.progress.status(job.id)).status, "overdue", "The newest successful run cannot hide older stalled work");
    const timer = (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.find(item => item.record.kind === "agent.workflow_progress");
    assert.ok(timer); await app.session.abortTask(timer.record.id, BACKGROUND_CONTEXT);
    await pump(async () => (await app.session.getTask(timer.record.id, BACKGROUND_CONTEXT))?.state.status === "terminal");
    await app.close(); app = await open(directory, clock); await app.progress.start();
    assert.equal((await app.session.getTask(timer.record.id, BACKGROUND_CONTEXT))?.state.status, "terminal", "Timer recovery must preserve the original terminal receipt");
    clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual((await progressEvidence(app, older.conversation_id)).map(e => e.id), before.map(e => e.id));
    assert.deepEqual(await notices(app), []);
    assert.equal(app.native.starts.length, 0, "Monitoring and publication recovery require no model loop");
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a failed legacy progress recovery cannot block newer source inputs or be readmitted", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-retained-recovery-input-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const task = await work(app, job, "original");
    app.native.answer = () => "The original turn left the task open.";
    await app.tasks.runBackground(task.id);
    const conversation = await app.tasks.conversation(task.conversation_id);
    const submission = (id: string) => app.session.commit(tx => tx.submissionByRequest(conversation.id, id), BACKGROUND_CONTEXT);
    const original = await submission("source-review:original");
    assert.equal(original?.status, "done");
    const id = `workflow-reconcile:${task.id}:completed:${original?.id}`;
    // The older executor submitted the monitor's former prompt without a managed Pi receipt.
    const legacyText = "This owned workflow reached its recorded progress deadline without verified resolution. " +
      "Inspect its exact retained input, completed tool receipts and current provider evidence. Continue only unfinished authorized work; never repeat uncertain effects. " +
      "Preserve user decisions and future waiting checks. Use record_task with verified evidence and the actual resolved or waiting state before finishing.";
    await app.tasks.inference.configure(conversation, job.model, {});
    app.faux.setResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "Fixture provider stream ended" }),
      fauxAssistantMessage("An independent follow-up finished.")]);
    const legacy = await conversation.submit({ type: "input", requestId: id, content: legacyText,
      entry: { kind: "agent.input", data: { text: legacyText } } }, BACKGROUND_CONTEXT);
    const failed = await legacy.wait(BACKGROUND_CONTEXT);
    assert.equal(failed.status, "unanswered");
    // A later turn clears Pi's transient failure projection, not the receipt.
    const followup = await conversation.submit({ type: "input", content: "Independent follow-up" }, BACKGROUND_CONTEXT);
    assert.equal((await followup.wait(BACKGROUND_CONTEXT)).status, "done");

    const native = piJobs(app);
    await app.progress.start();
    clock.advance(120_001);
    let recoveryId: TaskId<null> | undefined;
    await pump(async () => {
      recoveryId = (await app.session.snapshot(RetainedRun, task.id, BACKGROUND_CONTEXT))?.run?.recovery?.task;
      return recoveryId !== undefined && (await app.session.getTask(recoveryId, BACKGROUND_CONTEXT))?.state.status === "terminal";
    });
    assert.deepEqual((await app.tasks.get(task.id)).pending, [], "A terminal recovery must not acquire another outbox entry");
    assert.ok(recoveryId);
    const dispatch = (await app.session.getTask(recoveryId, BACKGROUND_CONTEXT))?.input;
    assert.ok(dispatch && typeof dispatch === "object" && !Array.isArray(dispatch));
    const recovery = dispatch.recovery;
    assert.ok(recovery && typeof recovery === "object" && !Array.isArray(recovery) && typeof recovery.content === "string");
    assert.notEqual(recovery.content, legacyText);
    // Opening an already-affected store retains an envelope from before this guard.
    await app.tasks.enqueueWorkflowRecovery(task.id, recovery.content, id, async () => true);
    await sourceReview(app, task.id, "new-evidence", "Check the new source packet.");
    await assert.rejects(app.tasks.runBackground(task.id), /Fixture provider stream ended/);
    assert.deepEqual((await app.tasks.get(task.id)).pending.map(input => input.id), ["source-review:new-evidence"]);
    native.answer = () => "The new packet was checked.";
    await app.tasks.runBackground(task.id);
    assert.deepEqual(native.starts.map(input => input.input_id), ["source-review:new-evidence"]);
    assert.deepEqual(await submission(id), failed, "The original terminal receipt must remain unchanged");
    assert.equal((await submission("source-review:new-evidence"))?.status, "done");
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

for (const format of ["agent.input", "pi.user"]) for (const result of ["failed", "completed", "mismatched"]) test(`a private progress recovery with a ${result} ${format} receipt preserves its ownership after the monitor moves on`, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-recovery-after-progress-")), app = await open(directory, new FakeClock());
  try {
    const job = exampleJob(), task = await work(app, job, "original");
    app.native.answer = () => "Original source checked.";
    await app.tasks.runBackground(task.id);
    const conversation = await app.tasks.conversation(task.conversation_id);
    const submission = (id: string) => app.session.commit(tx => tx.submissionByRequest(conversation.id, id), BACKGROUND_CONTEXT);
    const original = await submission("source-review:original");
    assert.ok(original?.status === "done");
    const id = `workflow-reconcile:${task.id}:completed:${original.id}`;
    const context = "This owned workflow reached its recorded progress deadline without verified resolution. " +
      "Inspect its exact retained input, completed tool receipts and current provider evidence. Continue only unfinished authorized work; never repeat uncertain effects. " +
      "Preserve user decisions and future waiting checks. ";
    const legacyText = context + "Use record_task with verified evidence and the actual resolved or waiting state before finishing.";
    const currentText = context + "Conclude with the verified evidence and actual state in the requested structured outcome.";
    await app.tasks.inference.configure(conversation, job.model, {});
    app.faux.setResponses([result === "failed"
      ? fauxAssistantMessage("", { stopReason: "error", errorMessage: "Fixture provider stream ended" })
      : fauxAssistantMessage("The old recovery already finished.")]);
    const savedText = result === "mismatched" ? "An unrelated earlier request." : legacyText;
    // The earliest executor let Pi write its own user entry, not an agent envelope.
    const legacy = await conversation.submit({ type: "input", requestId: id, content: savedText,
      ...(format === "agent.input" ? { entry: { kind: "agent.input", data: { text: savedText } } } : {}) }, BACKGROUND_CONTEXT);
    const retained = await legacy.wait(BACKGROUND_CONTEXT);
    assert.equal(retained.status, result === "failed" ? "unanswered" : "done");
    assert.equal((await app.session.snapshot(RetainedRun, task.id, BACKGROUND_CONTEXT))?.run?.recovery, null);
    await app.tasks.enqueueWorkflowRecovery(task.id, currentText, id, async () => true);
    await sourceReview(app, task.id, "new-evidence", "Check the new source packet.");

    const native = piJobs(app);
    const latestSummary = (await app.tasks.get(task.id)).summary;
    native.answer = async () => {
      if (result === "completed") {
        assert.equal((await app.tasks.get(task.id)).summary, latestSummary, "Consuming the stale envelope must not republish its old answer");
      }
      return "The new packet was checked.";
    };
    if (result === "mismatched") {
      await assert.rejects(app.tasks.runBackground(task.id), /placed or terminal receipt/);
      assert.deepEqual((await app.tasks.get(task.id)).pending.map(input => input.id), [id, "source-review:new-evidence"]);
      assert.deepEqual(native.starts, []);
      assert.deepEqual(await submission(id), retained);
      return;
    }
    if (result === "failed") {
      await assert.rejects(app.tasks.runBackground(task.id), /Fixture provider stream ended/);
      assert.deepEqual((await app.tasks.get(task.id)).pending.map(input => input.id), ["source-review:new-evidence"]);
    }
    await app.tasks.runBackground(task.id);
    await app.tasks.runBackground(task.id);
    assert.deepEqual(native.starts.map(input => input.input_id), ["source-review:new-evidence"]);
    assert.deepEqual((await app.tasks.get(task.id)).pending, []);
    assert.deepEqual(await submission(id), retained);
    assert.equal((await app.session.commit(tx => app.tasks.pi?.receiptIn(tx, task.id, id), BACKGROUND_CONTEXT))?.submission, retained.id);
    assert.equal((await submission("source-review:new-evidence"))?.status, "done");
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("future expected waits stay quiet while independent critical workflows meet stricter deadlines", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-waits-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const waitingJob = { ...exampleJob(), id: "expected-wait", priority: "critical" } satisfies ScheduledJob;
    const waiting = await work(app, waitingJob, "expected-wait");
    app.native.answer = () => JSON.stringify({ summary: "The provider's next status check is scheduled.",
        state: { state: "waiting", actor: "provider", next_check: new Date(clock.value + 3_600_000).toISOString() } });
    await app.tasks.runBackground(waiting.id);
    const firstJob = { ...exampleJob(), id: "first-critical", priority: "critical" } satisfies ScheduledJob;
    const secondJob = { ...exampleJob(), id: "second-critical", priority: "critical" } satisfies ScheduledJob;
    const ordinaryJob = { ...exampleJob(), id: "ordinary" };
    const first = await work(app, firstJob, "first"), second = await work(app, secondJob, "second"), ordinary = await work(app, ordinaryJob, "ordinary");
    await fail(app, first.id); await fail(app, second.id); await fail(app, ordinary.id);
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.progress.status(secondJob.id)).status === "overdue");
    assert.equal((await app.progress.status(waitingJob.id)).status, "normal");
    assert.equal((await app.progress.status(firstJob.id)).status, "overdue");
    assert.equal((await app.progress.status(secondJob.id)).status, "overdue");
    assert.equal((await app.progress.status(ordinaryJob.id)).status, "normal");
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("completed native input without task resolution remains monitored and visible coverage is explicit", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-unresolved-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    assert.equal((await app.progress.status(job.id)).status, "unavailable");
    const task = await work(app, job, "unresolved");
    app.native.answer = () => "The native turn ended without a verified task outcome.";
    await app.tasks.runBackground(task.id);
    app.native.online = false;
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).status === "overdue");
    assert.equal((await app.progress.status(job.id)).pending_work, 1);
    const progress = await app.progress.status(job.id);
    assert.equal(progress.status, "overdue", progress.blocker ?? "Expected overdue progress");
    clock.advance(120_001);
    await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.deepEqual(await notices(app), []);
    assert.equal(app.native.starts.length, 1);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a delayed failure summary cannot postpone the original verified-progress deadline", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-failure-progress-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const task = await work(app, job, "failure-diagnostic"); await fail(app, task.id);
    await app.progress.start(); clock.advance(60_000);
    await app.tasks.update(task.id, current => { current.summary = "A later failure diagnostic, with no verified result or state transition."; });
    clock.advance(60_001);
    await pump(async () => (await app.progress.status(job.id)).checked_at === clock.value);
    assert.equal((await app.progress.status(job.id)).status, "overdue");
    assert.deepEqual(await notices(app), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("one private continuation verifies unfinished work in its owning Pi conversation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-progress-continuation-")), clock = new FakeClock();
  const app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const task = await work(app, job, "continuation");
    app.native.answer = turn => {
      if (app.native.starts.length === 1) return JSON.stringify({ summary: "Provider read completed. Verification is still pending.", state: { state: "open" } });
      assert.match(turn.prompt, /continue only unfinished authorized work/i);
      return JSON.stringify({ summary: "Verified the saved readback.", state: { state: "resolved", evidence: "Existing readback verified" } });
    };
    await app.tasks.runBackground(task.id);
    await app.progress.start(); clock.advance(120_001);
    await pump(async () => (await app.tasks.get(task.id)).state.state === "resolved" && !app.tasks.isRunning(task.id));
    const [original, recovery] = app.native.starts;
    assert.equal(app.native.starts.length, 2);
    assert.ok(original && recovery && original.conversation_id === recovery.conversation_id && original.input_id !== recovery.input_id);
    clock.advance(180_001);
    await pump(async () => (await app.progress.status(job.id)).pending_work === 0);
    assert.equal(app.native.starts.length, 2);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("stopping a source workflow retires its deadline while later source work remains eligible", async () => {
  const directory = await mkdtemp(join(tmpdir(), "stopped-workflow-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob;
    const task = await work(app, job, "stop-before-placement");
    assert.ok(await app.tasks.interruptBackground(task.conversation_id));
    await app.progress.start(); clock.advance(120_001);
    assert.equal((await app.progress.status(job.id)).pending_work,0);
    assert.deepEqual(await notices(app),[]);
    assert.equal(app.native.starts.length,0);
    await sourceReview(app,task.id,"new-after-stop","Check a newly admitted version.");
    assert.equal((await app.progress.status(job.id)).pending_work,1);
  } finally { await app.close(); await rm(directory,{recursive:true,force:true}); }
});

test("stopping a retained follow-up retires the original watchdog and still admits fresh evidence", async () => {
  const directory = await mkdtemp(join(tmpdir(), "stopped-followup-")), clock = new FakeClock(), app = await open(directory, clock);
  try {
    const job = { ...exampleJob(), priority: "critical" } satisfies ScheduledJob, task = await work(app, job, "original");
    app.native.answer = () => JSON.stringify({ summary: "Waiting for the provider.",
      state: { state: "waiting", actor: "provider", next_check: new Date(clock.now() + 60_000).toISOString() } });
    await app.tasks.runBackground(task.id);
    await sourceReview(app, task.id, "due:later", "Check current evidence.");
    assert.ok(await app.tasks.interruptBackground(task.conversation_id));
    assert.equal((await app.progress.status(job.id)).pending_work, 0);
    await app.progress.start(); clock.advance(600_001);
    assert.equal((await app.session.snapshot(RetainedRun, task.id, BACKGROUND_CONTEXT))?.run?.active, false);
    assert.equal(app.native.starts.length, 1);
    await sourceReview(app, task.id, "genuinely-new", "New evidence was received.");
    assert.equal((await app.progress.status(job.id)).pending_work, 1);
    await app.tasks.runBackground(task.id);
    assert.equal(app.native.starts.length, 2);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
