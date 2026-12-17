import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { BackgroundScheduler } from "../src/background.js";
import { runScheduled } from "../src/scheduled.js";
import { DAY, exampleJob, FakeClock, planned, pump } from "./fixtures/background-runtime.js";
import { openScheduled, piJobs } from "./fixtures/scheduled-runtime.js";

function gate() {
  let release = () => {};
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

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

test("a scheduled occurrence starts even while the same job has a backlog of source work", { timeout: 20_000 }, async () => {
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
        workflow: { job, owner_task_id: owner.id, work_key: `source:example-${index}` } });
      await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: task.id, content: "Check the new source",
        input_id: `source-review:example-${index}`, sender_conversation_id: root.id.toString(), work_class: "review" }), BACKGROUND_CONTEXT);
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
