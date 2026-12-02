import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, LiveDoc, type TaskId } from "@earendil-works/pi-durable";
import { BackgroundScheduler, type BackgroundCallbacks } from "../src/background.js";
import type { ScheduledJob } from "../src/generated/ScheduledJob.js";
import type { BackgroundTriggerKey } from "../src/generated/BackgroundTriggerKey.js";
import type { BackgroundWork } from "../src/generated/BackgroundWork.js";
import { openJobActor, runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { nativeJobs, openScheduled } from "./fixtures/scheduled-runtime.js";
import { FakeClock, pump } from "./fixtures/background-runtime.js";
import { fixtureModel } from "./model.js";

const State = defineDoc<{ lanes: { id: string; active: TaskId | null; actor_task_id: string | null;
  active_runs?: TaskId[]; last_run?: { task: TaskId }; recoveries?: { task: TaskId; recovery_of?: TaskId; actor_task_id?: string }[];
  pending: { key: BackgroundTriggerKey; work: BackgroundWork }[] }[] }>({
  kind: "agent.background", scope: "session", version: 1, initial: () => ({ lanes: [] }), checkpointWhen: () => true,
});
const job: ScheduledJob = { id: "generation-review", title: "Retained review", prompt: "Read existing evidence.",
  model: fixtureModel, timezone: "Etc/UTC", revision: "original", cwd: "/workspace/example",
  schedules: [{ id: "daily", recurrence: "DTSTART:20270101T090000Z\nRRULE:FREQ=DAILY", focus: null, prompt: null }] };

function background(app: Awaited<ReturnType<typeof openScheduled>>, runJob?: BackgroundCallbacks["runJob"]) {
  return new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan: async (_cadence, _after, now) => ({ due: null, next: now + 3_600_000 }),
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    jobActor: applied => openJobActor(applied, app.tasks),
    runJob: runJob ?? ((occurrence, signal, actor) => runScheduled(occurrence, signal, app, actor)),
  });
}
function gate() {
  let release = () => {};
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

test("job inspection leaves an actor without a native run untouched", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-no-generation-")), app = await openScheduled(directory);
  try {
    const scheduler = background(app); await scheduler.syncJobs([job]);
    const actor = await app.tasks.create({ id: scheduledTaskId("job:" + job.id), title: job.title, outcome: job.prompt,
      model: job.model, execution: "coordinator", sources: [{ provider: "scheduled_jobs", account: "local", thread_id: job.id }] });
    const conversation = await app.tasks.conversation(actor.conversation_id), before = await app.session.snapshot(LiveDoc, conversation.id, BACKGROUND_CONTEXT);
    const result = await scheduler.getJob(job.id);
    assert.equal(result.last_run, undefined); assert.equal(result.task_id, undefined);
    assert.deepEqual(await app.session.snapshot(LiveDoc, conversation.id, BACKGROUND_CONTEXT), before);
    assert.deepEqual(await app.tasks.get(actor.id), actor); assert.equal(app.faux.state.callCount, 0);
    await assert.rejects(scheduler.retryJob(job.id), /interrupted|parked/);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("explicit retry wakes one retained sleeping occurrence without cloning its replacement or replaying effects", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-preplacement-retry-")), clock = new FakeClock();
  let app = await openScheduled(directory, "original", clock), available = false;
  const held = gate(), entered = gate();
  const callback: BackgroundCallbacks["runJob"] = async (occurrence, signal, actor) => {
    if (!available) throw new Error("The fixture stopped before native input placement");
    await runScheduled(occurrence, signal, app, actor);
  };
  try {
    let scheduler = background(app, callback); await scheduler.syncJobs([job]);
    const request = { type: "run_job", request_id: "retained-sleeping", job_id: job.id, schedule_id: null } satisfies Parameters<BackgroundScheduler["runJob"]>[0];
    const receipt = await scheduler.runJob(request);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "retrying");
    const initial = (await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.last_run;
    assert.ok(initial);
    const original = await app.session.getTask(initial.task, BACKGROUND_CONTEXT); assert.ok(original);
    const task = await app.tasks.get(receipt.task_id), conversationId = task.conversation_id;
    const conversation = await app.tasks.conversation(conversationId);
    assert.equal(await app.session.commit(tx => tx.submissionByRequest(conversation.id, "manual:retained-sleeping"), BACKGROUND_CONTEXT), undefined);
    assert.equal(app.faux.state.callCount, 0);
    await app.close(); app = await openScheduled(directory, "restored", clock);
    scheduler = background(app, callback); await scheduler.syncJobs([job]);
    await scheduler.retryJob(job.id);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "retrying");
    const replacement = (await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.last_run;
    assert.ok(replacement); assert.notEqual(replacement.task, initial.task);
    const replacementTask = await app.session.getTask(replacement.task, BACKGROUND_CONTEXT); assert.ok(replacementTask);
    assert.deepEqual(replacementTask.input, original.input);
    await pump(async () => (await app.session.getTask(initial.task, BACKGROUND_CONTEXT))?.state.status === "terminal");
    await Promise.all([scheduler.retryJob(job.id), scheduler.retryJob(job.id)]);
    assert.equal((await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.last_run?.task, replacement.task);
    assert.deepEqual(await scheduler.runJob(request), receipt);
    assert.equal((await app.tasks.get(receipt.task_id)).conversation_id, conversationId);
    available = true;
    const native = nativeJobs(app);
    native.answer = async () => { entered.release(); await held.promise; return "The retained occurrence verified its original work once."; };
    clock.advance(60_000); await entered.promise;
    await scheduler.retryJob(job.id);
    assert.equal((await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.last_run?.task, replacement.task);
    held.release(); await pump(async () => (await scheduler.status()).pending === 0);
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "completed");
    await scheduler.retryJob(job.id);
    assert.equal((await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.last_run?.task, replacement.task);
    assert.equal(native.starts.length, 1);
    assert.deepEqual(await scheduler.runJob(request), receipt);
  } finally { held.release(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});
