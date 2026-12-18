import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { BackgroundScheduler } from "../src/background.js";
import { runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { DAY, exampleJob, FakeClock, planned, pump } from "./fixtures/background-runtime.js";
import { openScheduled, piJobs } from "./fixtures/scheduled-runtime.js";

function gate() {
  let release = () => {};
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

test("an occurrence cannot silently arm a parallel sweep at the next applied tick; independent deadlines survive", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-check-owner-")), clock = new FakeClock();
  const app = await openScheduled(directory, "original", clock), job = exampleJob(), signal = new AbortController().signal;
  const scheduler = new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan: async (cadence, after, now) => planned(cadence, after, now),
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    runJob: (occurrence, signal, actor) => runScheduled(occurrence, signal, app, actor),
  });
  const at = clock.now() + DAY, next = new Date(at).toISOString(), due = async () => (await app.tasks.dueChecks(at)).map(item => item.id);
  const record = (next_check: string | null, independent = false) => fauxAssistantMessage(fauxToolCall("record_task", {
    summary: "Retain unresolved evidence.", state: { state: "waiting", actor: "Example team", next_check },
    ...(independent ? { independent_check: true } : {}),
  }), { stopReason: "toolUse" });
  const run = async (id: string, when: string, independent: boolean) => {
    let comparison = "";
    app.faux.setResponses([record(when), input => {
      const result = input.messages.findLast(message => message.role === "toolResult");
      if (result?.role !== "toolResult" || !result.isError) return fauxAssistantMessage("");
      comparison = result.content.flatMap(item => item.type === "text" ? [item.text] : []).join("");
      return record(independent ? when : null, independent);
    }, fauxAssistantMessage("")]);
    await runScheduled({ id, job, schedule_id: "daily", scheduled_at: clock.now() }, signal, app);
    return comparison;
  };
  try {
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules[0]?.next_at === at);
    const compared = await run("routine", next, false);
    assert.deepEqual(await due(), [], "The recurring pass already owns the routine check");
    assert.match(compared, /independent_check/u);
    const retained = await app.tasks.get(scheduledTaskId("routine"));
    assert.deepEqual(retained.state, { state: "waiting", actor: "Example team", next_check: null });
    assert.equal(retained.summary, "Retain unresolved evidence.");
    assert.match(await run("deadline", "2027-01-02T01:00:00-08:00", true), /independent_check/u);
    assert.deepEqual(await due(), [scheduledTaskId("deadline")]);
    assert.equal(await run("earlier", new Date(at - 60_000).toISOString(), false), "");
    assert.deepEqual(await due(), [scheduledTaskId("earlier"), scheduledTaskId("deadline")]);
    await scheduler.syncJobs([]);
    assert.equal(await run("retained", next, false), "");
    assert.ok((await due()).includes(scheduledTaskId("retained")), "A disabled timer cannot take ownership");
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a job waiting for a workflow slot is queued until its input starts", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-workflow-queue-")), app = await openScheduled(directory);
  const occupied = gate(), admitted = gate(), native = piJobs(app), scheduler = new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan: async (_cadence, _after, now) => ({ due: null, next: now + 3_600_000 }),
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    runJob: (occurrence, signal, actor) => runScheduled(occurrence, signal, app, actor),
  }), job = exampleJob();
  const preparing: string[] = [];
  try {
    await scheduler.syncJobs([job]);
    native.beforePrepare = async inputId => {
      preparing.push(inputId);
      await (inputId === "manual:queued" ? admitted.promise : occupied.promise);
    };
    native.answer = () => "The example check completed.";
    for (let index = 0; index < 8; index++) {
      await scheduler.runJob({ type: "run_job", request_id: `occupying-${index}`, job_id: job.id, schedule_id: null });
    }
    await pump(() => preparing.length === 8);
    const queued = await scheduler.runJob({ type: "run_job", request_id: "queued", job_id: job.id, schedule_id: null });
    await pump(async () => (await app.tasks.get(queued.task_id)).pending.some(input => input.id === "manual:queued"));
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "queued");
    assert.equal(preparing.length, 8);

    occupied.release();
    await pump(() => preparing.includes("manual:queued"));
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "running");
    admitted.release();
    await pump(async () => (await scheduler.status()).pending === 0);
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "completed");
  } finally { occupied.release(); admitted.release(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});

for (const origin of ["source", "occurrence"]) test(
  `a scheduled occurrence starts even while the same job has a backlog of ${origin} reviews`, { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-source-capacity-")), clock = new FakeClock();
  const app = await openScheduled(directory, "original", clock), native = piJobs(app), job = exampleJob();
  const sources = gate(), sourceRuns: Promise<void>[] = [], preparing: string[] = [];
  const scheduler = new BackgroundScheduler(app.session, app.registry, app.tasks, {
    plan: async (cadence, after, now) => planned(cadence, after, now),
    refreshSources: async () => {}, triageSources: async () => {}, collectResources: async () => {}, indexHistory: async () => {},
    runJob: (occurrence, signal, actor) => runScheduled(occurrence, signal, app, actor),
  });
  try {
    await scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job] });
    await pump(async () => (await scheduler.getJob(job.id)).schedules.some(schedule => schedule.next_at !== null));
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const owner = await app.tasks.create({ title: job.title, outcome: job.prompt });
    native.beforePrepare = async inputId => {
      preparing.push(inputId);
      if (inputId.startsWith("source-review:")) await sources.promise;
    };
    native.answer = () => "The example check completed.";
    for (let index = 0; index < 10; index++) {
      const task = await app.tasks.create({ title: "Source review", outcome: job.prompt, execution: "coordinator",
        workflow: { job, owner_task_id: owner.id, work_key: `${origin}:example-${index}` } });
      await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: task.id, content: "Check the new source",
        input_id: `source-review:${origin === "source" ? "" : "due:"}example-${index}`,
        sender_conversation_id: root.id.toString(), work_class: origin === "source" ? "review" : "cron" }), BACKGROUND_CONTEXT);
      sourceRuns.push(app.tasks.runBackground(task.id));
    }
    await pump(() => preparing.length >= 7);
    clock.advance(DAY);
    await pump(async () => ["queued", "completed"].includes((await scheduler.getJob(job.id)).last_run?.state.status ?? ""));
    assert.equal((await scheduler.getJob(job.id)).last_run?.state.status, "completed");
    assert.equal(native.starts.length, 1, "Only the scheduled input should reach Pi while the source requests are held");
    assert.equal(preparing.filter(input => input.startsWith("source-review:")).length, 7);
    sources.release();
    await Promise.all(sourceRuns);
    assert.equal(native.starts.filter(request => request.input_id.startsWith("source-review:")).length, 10);
  } finally {
    sources.release();
    await Promise.allSettled(sourceRuns);
    await app.close(); await rm(directory, { recursive: true, force: true });
  }
});

test("a review added during a scheduled turn cannot inherit the reserved slot", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-followup-capacity-")), app = await openScheduled(directory);
  const native = piJobs(app), job = exampleJob(), scheduled = gate(), reviews = gate(), runs: Promise<void>[] = [];
  const preparing: string[] = [];
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const owner = await app.tasks.create({ title: job.title, outcome: job.prompt });
    const actor = (work_key: string) => app.tasks.create({ title: job.title, outcome: job.prompt, execution: "coordinator",
      workflow: { job, owner_task_id: owner.id, work_key } });
    const review = (id: string, key: string) => app.session.commit(tx => app.tasks.enqueueReviewIn(tx, {
      task_id: id, input_id: "source-review:" + key, content: "Check source " + key,
      sender_conversation_id: root.id.toString(), work_class: "review" }), BACKGROUND_CONTEXT);
    native.beforePrepare = async input => {
      preparing.push(input);
      if (input === "first") await scheduled.promise;
      if (input.startsWith("source-review:")) await reviews.promise;
    };
    native.answer = () => "The example check completed.";
    const first = await actor("occurrence:first");
    await app.tasks.enqueueScheduled(first.id, job.prompt, { id: "first", job, schedule_id: "daily", scheduled_at: Date.now() });
    runs.push(app.tasks.runBackground(first.id));
    await pump(() => preparing.includes("first"));
    for (let i = 0; i < 7; i++) {
      const source = await actor("source:" + i);
      await review(source.id, String(i));
      runs.push(app.tasks.runBackground(source.id));
    }
    await pump(() => preparing.length === 8);
    await review(first.id, "extra");
    scheduled.release();
    await pump(() => app.tasks.isWorkflowQueued(first.id) || preparing.includes("source-review:extra"));
    assert.ok(app.tasks.isWorkflowQueued(first.id), "The follow-up must wait for a non-reserved slot");
    await runScheduled({ id: "next", job, schedule_id: "daily", scheduled_at: Date.now() }, new AbortController().signal, app);
    assert.deepEqual(native.starts.map(item => item.input_id), ["first", "next"]);
    reviews.release();
    await Promise.all(runs);
    assert.equal(native.starts.filter(item => item.input_id === "source-review:extra").length, 1);
    assert.deepEqual((await app.tasks.get(first.id)).pending, []);
  } finally {
    scheduled.release(); reviews.release(); await Promise.allSettled(runs);
    await app.close(); await rm(directory, { recursive: true, force: true });
  }
});
