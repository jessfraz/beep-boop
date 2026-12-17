import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { BackgroundScheduler } from "../src/background.js";
import { openJobActor, runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { DAY, FakeClock, planned, pump } from "./fixtures/background-runtime.js";
import { piJobs, openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

test("offline cron work retains its exact occurrence; independent runs retain private Pi logs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-schedule-"));
  let app = await openScheduled(directory), native = piJobs(app);
  const signal = new AbortController().signal, occurrence = scheduledOccurrence;
  try {
    native.online = false;
    await assert.rejects(runScheduled(occurrence, signal, app), /offline|unavailable/i);
    const retained = await app.tasks.get(scheduledTaskId(occurrence.id));
    assert.deepEqual(retained.pending.map(input => input.id), [occurrence.id]);
    assert.equal(native.starts.length, 0);
    await app.close(); app = await openScheduled(directory); native = piJobs(app);
    native.answer = request => {
      assert.match(request.prompt, /FRESH_GLOBAL_POLICY/);
      assert.ok(request.prompt.includes(occurrence.job.prompt));
      assert.equal(request.model, occurrence.job.model.model_id);
      return JSON.stringify({ summary: "Provider checked", state: { state: "resolved", evidence: "Provider readback" } });
    };
    await runScheduled(occurrence, signal, app);
    await runScheduled(occurrence, signal, app);
    const another = { ...occurrence, id: "another-occurrence" };
    await runScheduled(another, signal, app);
    const owner = await openJobActor(occurrence.job, app.tasks);
    const first = await app.tasks.get(retained.id), second = await app.tasks.get(scheduledTaskId(another.id));
    assert.ok(owner); assert.equal(first.workflow?.owner_task_id, owner); assert.equal(second.workflow?.owner_task_id, owner);
    assert.notEqual(first.id, second.id);
    assert.equal(native.starts.length, 2);
    assert.notEqual(native.starts[0]?.conversation_id, native.starts[1]?.conversation_id);
    assert.deepEqual(first.pending, []); assert.equal(first.state.state, "resolved");
    assert.equal((await app.sources.events({ provider: "task_outcomes", thread_id: first.id, pending: true })).length, 1);
    const root = await app.session.root(BACKGROUND_CONTEXT);
    assert.equal((await root.entries({}, 50, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is).length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("job status reads the quiet occurrence's recorded result rather than a later task summary", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-status-")), clock = new FakeClock();
  const app = await openScheduled(directory, "original", clock), native = piJobs(app);
  const job = scheduledOccurrence.job;
  const scheduler = new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan: async (cadence, after, now) => planned(cadence, after, now),
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    runJob: (occurrence, signal, actorId) => runScheduled(occurrence, signal, app, actorId),
  });
  try {
    const summary = "The provider receipt was verified and no action was needed.";
    native.answer = () => JSON.stringify({ summary, state: { state: "resolved", evidence: "Provider readback" } });
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules[0]?.next_at !== null);
    clock.advance(DAY);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "completed");
    const run = (await scheduler.getJob(job.id)).last_run;
    assert.ok(run?.task_id);
    await app.tasks.enqueuePrivate(run.task_id, { id: "later-check", content: "Check new evidence." });
    native.answer = () => "A later follow-up recorded a different result.";
    await app.tasks.runBackground(run.task_id);
    assert.equal((await app.tasks.get(run.task_id)).summary, "A later follow-up recorded a different result.");
    assert.equal((await scheduler.getJob(job.id)).last_run?.output, summary);
    const root = await app.session.root(BACKGROUND_CONTEXT);
    assert.equal((await root.entries({}, 50, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is).length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a failed Pi occurrence keeps its terminal failure across restart without repeating work", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-failure-"));
  let app = await openScheduled(directory), native = piJobs(app);
  try {
    native.answer = () => new Error("The provider denied the read");
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app), /denied the read/);
    assert.equal(native.starts.length, 1);
    await app.close(); app = await openScheduled(directory); native = piJobs(app);
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app), /denied the read/);
    assert.equal(native.starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("Pi refuses an occurrence whose former worker already placed its exact input", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-placed-"));
  const app = await openScheduled(directory), native = piJobs(app), job = scheduledOccurrence.job;
  try {
    const old = await app.tasks.create({ title: job.title, outcome: job.prompt,
      sources: [{ provider: "scheduled_jobs", account: "local", thread_id: job.id }] });
    const conversation = await app.tasks.conversation(old.conversation_id);
    await app.tasks.inference.configure(conversation, job.model, {});
    app.faux.setResponses([() => { throw new Error("Previous worker stopped after admission"); }]);
    const input = await conversation.submit({ type: "input", content: "Original occurrence", requestId: scheduledOccurrence.id }, BACKGROUND_CONTEXT);
    assert.equal((await input.wait(BACKGROUND_CONTEXT)).status, "unanswered");
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app, old.id), /Previous worker stopped|reconcile/);
    assert.equal(native.starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
