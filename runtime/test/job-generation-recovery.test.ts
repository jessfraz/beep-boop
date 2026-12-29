import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, GenerationTask, LiveDoc, ROOT_CONVERSATION_ID, type TaskId } from "@earendil-works/pi-durable";
import { BackgroundScheduler, type BackgroundCallbacks } from "../src/background.js";
import type { ScheduledJob } from "../src/generated/ScheduledJob.js";
import type { BackgroundTriggerKey } from "../src/generated/BackgroundTriggerKey.js";
import type { BackgroundWork } from "../src/generated/BackgroundWork.js";
import { openJobActor, runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { piJobs, openScheduled } from "./fixtures/scheduled-runtime.js";
import { DAY, FakeClock, planned, pump } from "./fixtures/background-runtime.js";
import { fixtureModel } from "./model.js";

const State = defineDoc<{ lanes: { id: string; active: TaskId | null; actor_task_id: string | null;
  active_runs?: TaskId[]; last_run?: { task: TaskId }; recoveries?: { task: TaskId; recovery_of?: TaskId; actor_task_id?: string }[];
  parked_runs?: { task: TaskId }[];
  pending: { key: BackgroundTriggerKey; work: BackgroundWork }[] }[] }>({
  kind: "agent.background", scope: "session", version: 1, initial: () => ({ lanes: [] }), checkpointWhen: () => true,
});
const job: ScheduledJob = { id: "generation-review", title: "Retained review", prompt: "Read existing evidence.",
  model: fixtureModel, timezone: "Etc/UTC", revision: "original", cwd: "/workspace/example",
  schedules: [{ id: "daily", recurrence: "DTSTART:20270101T090000Z\nRRULE:FREQ=DAILY", focus: null, prompt: null }] };

function background(app: Awaited<ReturnType<typeof openScheduled>>, runJob?: BackgroundCallbacks["runJob"],
  plan: BackgroundCallbacks["plan"] = async (_cadence, _after, now) => ({ due: null, next: now + 3_600_000 })) {
  return new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan,
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    jobActor: applied => openJobActor(applied, app.tasks),
    runJob: runJob ?? ((occurrence, signal, actor, explicitRetry) => runScheduled(occurrence, signal, app, actor, explicitRetry)),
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
  const callback: BackgroundCallbacks["runJob"] = async (occurrence, signal, actor, explicitRetry) => {
    if (!available) throw new Error("The fixture stopped before native input placement");
    await runScheduled(occurrence, signal, app, actor, explicitRetry);
  };
  try {
    let scheduler = background(app, callback); await scheduler.syncJobs([job]);
    const request = { type: "run_job", request_id: "retained-sleeping", job_id: job.id, schedule_id: null, notify: true } satisfies Parameters<BackgroundScheduler["runJob"]>[0];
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
    const native = piJobs(app);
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

const providerFailures = [
  ["provider overload", "The example provider is overloaded. Please try again later."],
  ["interrupted response stream", "OpenAI Responses stream ended before a terminal response event"],
  ["provider connect timeout", "Request timed out.: Connect Timeout Error (timeout: 10000ms) (UND_ERR_CONNECT_TIMEOUT)"],
];

for (const [label, detail] of providerFailures) test(`an unanswered occurrence after ${label} stays parked across restart and a later tick until explicit recovery`, { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-unanswered-")), clock = new FakeClock();
  let app = await openScheduled(directory, "original", clock);
  const attempts: string[] = [];
  const calendar: BackgroundCallbacks["plan"] = async (cadence, after, now) => planned(cadence, after, now);
  const scheduled = () => background(app, (occurrence, signal, actor, explicitRetry) => {
    attempts.push(occurrence.id);
    return runScheduled(occurrence, signal, app, actor, explicitRetry);
  }, calendar);
  try {
    let scheduler = scheduled(), native = piJobs(app);
    native.answer = () => new Error(detail);
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules.some(schedule => schedule.next_at !== null));
    clock.advance(DAY);
    await pump(async () => ["failed", "retrying"].includes((await scheduler.getJob(job.id)).last_run?.state.status ?? ""));
    const failed = (await scheduler.getJob(job.id)).last_run;
    assert.ok(failed?.task_id);
    assert.equal(failed.state.status, "failed", "A durable unanswered input needs reconciliation, not another automatic attempt");
    assert.equal((await scheduler.status()).pending, 0);
    const request = native.starts[0];
    assert.ok(request);
    assert.deepEqual(attempts, [request.input_id]);
    const originalActor = await app.tasks.get(failed.task_id);
    const originalConversation = await app.tasks.conversation(originalActor.conversation_id);
    const original = await app.session.commit(tx => tx.submissionByRequest(originalConversation.id, request.input_id), BACKGROUND_CONTEXT);
    assert.ok(original?.type === "input" && original.status === "unanswered");
    assert.equal(original.reason, "model_error");
    assert.equal(original.detail, detail);

    await app.close(); app = await openScheduled(directory, "restored", clock);
    scheduler = scheduled(); native = piJobs(app);
    native.answer = () => "The second scheduled occurrence completed.";
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    clock.advance(DAY);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "completed");
    const latest = (await scheduler.getJob(job.id)).last_run;
    assert.notEqual(latest?.task_id, failed.task_id);
    assert.ok(native.starts[0]);
    assert.deepEqual(attempts, [request.input_id, native.starts[0].input_id]);
    assert.equal((await scheduler.status()).pending, 0);
    assert.equal((await scheduler.status()).errors[0]?.message, detail);

    const conversation = await app.tasks.conversation(originalActor.conversation_id);
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, request.input_id), BACKGROUND_CONTEXT), original);
    native.answer = recovery => {
      assert.equal(recovery.input_id, "scheduled-recovery:" + original.id);
      assert.equal(recovery.conversation_id, originalActor.conversation_id);
      return JSON.stringify({ summary: "Verified the retained occurrence without repeating work.",
        state: { state: "resolved", evidence: "Read-only verification" }, reconciles_input: request.input_id });
    };
    await scheduler.retryJob(job.id);
    await pump(async () => (await scheduler.status()).pending === 0 && (await scheduler.status()).errors.length === 0);
    assert.equal((await scheduler.getJob(job.id)).last_run?.task_id, latest?.task_id);
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, request.input_id), BACKGROUND_CONTEXT), original);
    assert.equal(native.starts.length, 2);
    assert.equal(attempts.filter(id => id === request.input_id).length, 2);
    const inbox = await app.tasks.conversation(ROOT_CONVERSATION_ID.toString());
    assert.equal((await inbox.entries({}, 50, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is).length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("retry settles a previously resolved occurrence without starting another input", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-resolved-recovery-")), clock = new FakeClock();
  const app = await openScheduled(directory, "original", clock), native = piJobs(app);
  const scheduler = background(app, undefined, async (cadence, after, now) => planned(cadence, after, now));
  try {
    native.answer = () => new Error("The example provider disconnected after placement");
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules.some(schedule => schedule.next_at !== null));
    clock.advance(DAY);
    await pump(async () => ["failed", "retrying"].includes((await scheduler.getJob(job.id)).last_run?.state.status ?? ""));
    const failed = (await scheduler.getJob(job.id)).last_run;
    assert.ok(failed?.task_id);
    const resolved = { state: "resolved", evidence: "The original effect was confirmed by readback" } satisfies Awaited<ReturnType<typeof app.tasks.get>>["state"];
    await app.tasks.update(failed.task_id, task => { task.state = resolved; });

    await scheduler.retryJob(job.id);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "completed" || native.starts.length > 1);
    assert.equal(native.starts.length, 1, "Explicit retry must recheck settlement before reopening a resolved task");
    assert.deepEqual((await app.tasks.get(failed.task_id)).state, resolved);
    assert.equal((await scheduler.status()).pending, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an explicit recovery fenced by a legacy restart-limit failure parks without replay", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-legacy-recovery-")), clock = new FakeClock();
  let app = await openScheduled(directory, "original", clock), seed = true;
  const attempted: string[] = [];
  const schedulerForApp = () => background(app, (occurrence, signal, actor, explicitRetry) => {
    attempted.push(occurrence.id);
    if (seed) throw new Error("Waiting for the legacy receipt");
    return runScheduled(occurrence, signal, app, actor, explicitRetry);
  }, async (cadence, after, now) => planned(cadence, after, now));
  try {
    let scheduler = schedulerForApp(), native = piJobs(app);
    native.answer = () => "The fresh occurrence checked its evidence.";
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules.some(schedule => schedule.next_at !== null));
    clock.advance(DAY);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "retrying");
    const actor = (await scheduler.getJob(job.id)).last_run?.task_id, requestId = attempted[0];
    assert.ok(actor && requestId);
    const owner = await app.tasks.get(actor), conversation = await app.tasks.conversation(owner.conversation_id);
    const original = await app.session.commit(async tx => {
      const entry = await tx.appendEntry(conversation.id, { kind: "agent.input", data: { text: "Original scheduled work" } });
      const prior = await tx.createSubmission({ type: "input", conversationId: conversation.id, requestId,
        status: "unanswered", reason: "restart_limit", entry: entry.id });
      const generation = await tx.createTask(GenerationTask, {}, { ownership: { kind: "conversation" }, conversationId: conversation.id });
      (await tx.doc(LiveDoc, conversation.id)).runFailure = { taskId: generation, inputs: [prior.id], reason: "restart_limit", first: entry.id };
      return prior;
    }, BACKGROUND_CONTEXT);
    const recoveryId = `scheduled-recovery:${original.id}`;
    seed = false;
    await scheduler.retryJob(job.id);
    await pump(async () => (await scheduler.status()).errors.some(error => /unsettled execution|legacy Pi/u.test(error.message)));
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "failed");
    assert.equal((await scheduler.status()).pending, 0);
    assert.deepEqual(native.starts, []);
    const parked = (await app.session.snapshot(State, BACKGROUND_CONTEXT))?.lanes.find(lane => lane.id === JSON.stringify(["job", job.id]))?.parked_runs;
    assert.equal(parked?.length, 1);
    assert.equal((await app.tasks.get(actor)).pending[0]?.id, recoveryId);
    await app.close(); app = await openScheduled(directory, "reopened", clock);

    scheduler = schedulerForApp(); native = piJobs(app);
    native.answer = () => "The next normal occurrence completed.";
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    clock.advance(DAY);
    await pump(async () => (await scheduler.getJob(job.id)).last_run?.state.status === "completed");
    assert.equal(attempted.filter(id => id === requestId).length, 2);
    assert.equal(native.starts.length, 1);
    assert.notEqual(native.starts[0]?.conversation_id, owner.conversation_id);
    assert.equal((await app.tasks.get(actor)).pending[0]?.id, recoveryId);
    assert.deepEqual(await app.session.commit(tx => tx.submissionByRequest(conversation.id, requestId), BACKGROUND_CONTEXT), original);
    assert.equal(await app.session.commit(tx => tx.submissionByRequest(conversation.id, recoveryId), BACKGROUND_CONTEXT), undefined);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
