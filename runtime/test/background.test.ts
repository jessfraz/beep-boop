import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { TaskInspection } from "@earendil-works/pi-durable";
import { SourceJournal } from "../src/sources.js";
import type { ScheduledOccurrence } from "../src/generated/ScheduledOccurrence.js";
import type { ScheduledJobStatus } from "../src/generated/ScheduledJobStatus.js";
import { DAY, START, exampleJob, FakeClock, openBackground, planned, pump, Receipts } from "./fixtures/background-runtime.js";

function gate() {
  let release = () => {};
  const promise = new Promise<void>((resolve) => { release = resolve; });
  return { promise, release };
}
function untilReleased(promise: Promise<void>, signal: AbortSignal): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const abort = () => { reject(new Error("Background invocation stopped")); };
    if (signal.aborted) { abort(); return; }
    signal.addEventListener("abort", abort, { once: true });
    promise.then(() => { signal.removeEventListener("abort", abort); resolve(); }, reject);
  });
}

test("mail intake receives a detached job policy from the applied catalog", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-mail-routing-policy-"));
  const app = await openBackground(directory, new FakeClock());
  try {
    const configured = { ...exampleJob(), mail_routes: [{ account: "google.example", all_of: ["sample", "for sale"] }] };
    await app.scheduler.syncJobs([configured, { ...exampleJob(), id: "other-review" }]);
    const read = () => app.session.commit(tx => app.scheduler.mailRoutingJobsIn(tx), BACKGROUND_CONTEXT);
    const routed = await read();
    assert.deepEqual(routed.map(item => item.job), [configured]);
    const rule = routed[0]?.job.mail_routes?.[0];
    assert.ok(rule);
    rule.all_of.push("changed by caller");
    assert.deepEqual((await read()).map(item => item.job), [configured]);
  } finally {
    await app.session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

test("job inspection retains Pi run timing across reopen without inventing old execution history", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-job-diagnostics-")), clock = new FakeClock();
  let app = await openBackground(directory, clock);
  try {
    const job = exampleJob();
    await app.scheduler.syncJobs([job]);
    assert.equal((await app.scheduler.getJob(job.id)).last_run, undefined);
    await app.scheduler.runJob({ type: "run_job", job_id: job.id, schedule_id: null, request_id: "diagnostics" });
    await pump(async () => (await app.scheduler.status()).pending === 0);
    const before = (await app.scheduler.getJob(job.id)).last_run;
    assert.ok(before);
    assert.deepEqual(before.state, { status: "completed" });
    assert.equal(before.started_at, START); assert.equal(before.finished_at, START);
    assert.equal(before.output, null, "No answer must remain distinct from an empty successful reply");
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock);
    assert.deepEqual((await app.scheduler.getJob(job.id)).last_run, before);
    assert.equal((await app.scheduler.status()).pending, 0, "Inspection cannot start work");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});
async function killAt(directory: string, boundary: "before" | "after"): Promise<void> {
  const child = spawn(process.execPath, ["--no-warnings", fileURLToPath(new URL("./fixtures/background-kill-child.js", import.meta.url)), directory, boundary],
    { stdio: ["pipe", "pipe", "pipe"] });
  let stderr = ""; child.stderr.on("data", (data: Buffer) => { stderr += data.toString(); });
  const lines = createInterface({ input: child.stdout });
  try {
    const signal = await lines[Symbol.asyncIterator]().next();
    assert.equal(signal.done, false, stderr); assert.equal(signal.value, boundary === "before" ? "BEFORE" : "AFTER");
    const closed = new Promise<void>((resolve) => child.once("close", () => resolve()));
    child.kill("SIGKILL"); await closed;
  } finally { lines.close(); child.kill("SIGKILL"); }
}

test("sources, resource collection and jobs share Pi deadlines and coalesce missed occurrences", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(); const app = await openBackground(directory, clock);
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app.receipts())?.sources === 1 && (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + DAY);
    assert.equal((await app.receipts())?.jobs.length, 0);
    clock.advance(DAY - 1);
    await pump(async () => (await app.receipts())?.sources === 2);
    assert.equal((await app.receipts())?.jobs.length, 0);
    clock.advance(1);
    await pump(async () => (await app.receipts())?.jobs.length === 1);
    assert.equal((await app.receipts())?.jobs[0]?.scheduled_at, START + DAY);
    clock.advance(5 * DAY);
    await pump(async () => (await app.receipts())?.jobs.length === 2);
    assert.equal((await app.receipts())?.jobs[1]?.scheduled_at, START + 6 * DAY);
    const status = await app.scheduler.getJob("example-review");
    assert.equal(status.schedules[0]?.last_at, START + 6 * DAY);
    assert.equal(status.schedules[0]?.next_at, START + 7 * DAY);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("held source judgment does not stop native polling or admit concurrent judgments", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-source-judgment-")), clock = new FakeClock();
  const held = gate(); let reads = 0, judgments = 0, active = 0, maximum = 0;
  const callbacks = {
    refreshSources: async () => {
      const previous = (await sources.states()).find((state) => state.source.provider === "mail");
      reads += 1;
      await sources.admit({ source: { provider: "mail", account: "example" }, checkpoint: { value: String(reads) },
        coverage: { status: "complete" }, events: [{ id: String(reads), version: "one",
          source: { provider: "mail", account: "example", thread_id: String(reads) }, title: "Example update", text: "New source evidence" }] },
      previous?.checkpoint ?? null);
    },
    triageSources: async (signal: AbortSignal) => {
      judgments += 1; active += 1; maximum = Math.max(maximum, active);
      try { if (judgments === 1) await untilReleased(held.promise, signal); }
      finally { active -= 1; }
    },
  };
  const app = await openBackground(directory, clock, callbacks), sources = new SourceJournal(app.session, app.tasks);
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(() => reads === 1);
    await assert.doesNotReject(pump(() => judgments === 1), "Polling must schedule independent source judgment");
    for (const expected of [2, 3]) {
      clock.advance(60_000);
      await pump(async () => (await sources.events({ provider: "mail" })).length === expected);
    }
    assert.equal(judgments, 1, "A held judgment retains its serial lane while polls keep admitting evidence");
    const receipt = await app.scheduler.runJob({ type: "run_job", job_id: "example-review", schedule_id: null, request_id: "while-judging" });
    await pump(async () => (await app.receipts())?.jobs.length === 1);
    assert.equal((await app.receipts())?.jobs[0]?.id, "manual:" + receipt.request_id);
    await pump(async () => (await app.scheduler.status()).pending === 2);
    held.release(); await pump(async () => judgments === 2 && (await app.scheduler.status()).pending === 0);
    assert.equal(maximum, 1);
    assert.equal((await sources.states()).find((state) => state.source.provider === "mail")?.checkpoint?.value, "3");
  } finally { held.release(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("history indexing has its own durable lane with source polling disabled", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-history-")), clock = new FakeClock();
  const held = gate(); let calls = 0;
  let app = await openBackground(directory, clock, { indexHistory: async (signal) => {
    calls += 1;
    if (calls === 1) await untilReleased(held.promise, signal);
  } });
  try {
    const settings = { poll_interval_seconds: 60, sources: false, jobs: [exampleJob()] };
    await app.scheduler.start(settings); await pump(() => calls === 1);
    await app.scheduler.runJob({ type: "run_job", job_id: "example-review", schedule_id: null, request_id: "while-indexing" });
    await pump(async () => (await app.receipts())?.jobs.length === 1);
    for (let i = 0; i < 2; i++) {
      clock.advance(3_600_000);
      await pump(async () => {
        const timers = (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.filter(task => {
          const input = task.record.input;
          return task.record.kind === "agent.background" && typeof input === "object" && input !== null && "type" in input && input.type === "trigger";
        });
        return (await app.scheduler.status()).pending > 0 && timers.length > 0 && timers.every(task =>
          task.state.kind === "sleeping" && (task.state.until ?? 0) > clock.value);
      });
    }
    assert.equal(calls, 1, "Repeated ticks must not start competing index owners");
    held.release(); await pump(async () => calls === 2 && (await app.scheduler.status()).pending === 0);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock, { indexHistory: async () => { calls += 1; } });
    await app.scheduler.start(settings);
    clock.advance(3_600_000); await pump(async () => calls === 3 && (await app.scheduler.status()).pending === 0);
  } finally { held.release(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a failed source judgment keeps its native retry identity across reopen while polling advances", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-judgment-retry-")), clock = new FakeClock();
  let judgments = 0;
  let app = await openBackground(directory, clock, { triageSources: async () => {
    judgments += 1; throw new Error("Example judgment needs retry");
  } });
  try {
    const settings = { poll_interval_seconds: 60, sources: true, jobs: [] };
    await app.scheduler.start(settings);
    await pump(async () => (await app.scheduler.status()).errors.some((error) => error.key.type === "builtin" &&
      error.key.name === "source_triage" && error.message === "Example judgment needs retry"));
    const failed = (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.find(({ record, state }) => {
      const input = record.input;
      return state.kind === "sleeping" && record.kind === "agent.background" && input !== null && typeof input === "object" &&
        "type" in input && input.type === "work" && "work" in input && input.work !== null && typeof input.work === "object" &&
        "type" in input.work && input.work.type === "source_triage";
    });
    assert.ok(failed);
    await pump(async () => (await app.receipts())?.sources === 1);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock, { triageSources: async () => { judgments += 1; } });
    await app.scheduler.start(settings);
    assert.equal((await app.session.commit((tx) => tx.task(failed.record.id), BACKGROUND_CONTEXT))?.id, failed.record.id);
    clock.advance(60_000);
    await pump(async () => judgments >= 2 && (await app.receipts())?.sources === 2 && (await app.scheduler.status()).pending === 0);
    const retried = await app.session.commit((tx) => tx.task(failed.record.id), BACKGROUND_CONTEXT);
    assert.equal(retried?.state.status, "terminal");
    assert.equal((await app.scheduler.status()).errors.length, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("timer and manual runs retain one bookkeeping owner while each occurrence gets a fresh actor", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-actor-")), clock = new FakeClock();
  const job = exampleJob(), other = { ...exampleJob(), id: "other-review" };
  const actorId = "99999999-9999-4999-8999-999999999999";
  const runs: { job: string; actor: string }[] = []; let lookups = 0;
  const runJob = async (occurrence: ScheduledOccurrence, _signal: AbortSignal, actor: string) => { runs.push({ job: occurrence.job.id, actor }); };
  let app = await openBackground(directory, clock, { runJob, jobActor: async (candidate) => {
    lookups += 1; return candidate.id === job.id ? actorId : undefined;
  } });
  try {
    const owned = await app.tasks.create({ id: actorId, title: job.title, outcome: job.prompt, model: job.model,
      sources: [{ provider: "scheduled_jobs", account: "local", thread_id: job.id }] });
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job, other] });
    await pump(async () => (await app.scheduler.getJob(job.id)).schedules[0]?.next_at === START + DAY);
    const first = await app.scheduler.runJob({ type: "run_job", job_id: job.id, schedule_id: null, request_id: "first" });
    const separate = await app.scheduler.runJob({ type: "run_job", job_id: other.id, schedule_id: null, request_id: "other" });
    await pump(async () => runs.length === 2 && (await app.scheduler.status()).pending === 0);
    assert.notEqual(first.task_id, actorId); assert.notEqual(separate.task_id, actorId); assert.notEqual(first.task_id, separate.task_id);
    clock.advance(DAY); await pump(async () => runs.length === 4 && (await app.scheduler.status()).pending === 0);
    assert.equal(new Set(runs.filter((run) => run.job === job.id).map(run => run.actor)).size, 2);
    assert.equal(new Set(runs.filter((run) => run.job === other.id).map(run => run.actor)).size, 2);
    assert.equal(lookups, 0, "Indexed canonical ownership avoids legacy conversation selection");
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock, { runJob, jobActor: async () => { throw new Error("A bound job must not select another actor"); } });
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: null });
    const later = await app.scheduler.runJob({ type: "run_job", job_id: job.id, schedule_id: null, request_id: "later" });
    await pump(async () => runs.length === 5 && (await app.scheduler.status()).pending === 0);
    assert.notEqual(later.task_id, actorId); assert.notEqual(later.task_id, first.task_id); assert.equal((await app.tasks.get(actorId)).conversation_id, owned.conversation_id);
    assert.equal((await app.tasks.list()).length, 7);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("an occurrence's native actor memo and immutable snapshot survive a failed attempt and reopen", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-actor-retry-")), clock = new FakeClock();
  const attempts: { occurrence: ScheduledOccurrence; actor: string }[] = [];
  let app = await openBackground(directory, clock, { runJob: async (occurrence, _signal, actor) => {
    attempts.push({ occurrence, actor }); throw new Error("An admitted effect needs reconciliation");
  } });
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [exampleJob()] });
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + DAY);
    clock.advance(DAY);
    await pump(async () => (await app.scheduler.status()).errors.some((error) => error.message === "An admitted effect needs reconciliation"));
    const original = attempts[0]; assert.ok(original);
    const work = (await app.session.commit((tx) => tx.scanTasks({ kind: "agent.background" }, 100), BACKGROUND_CONTEXT)).items
      .find((task) => task.memos?.job_actor_task_id === original.actor); assert.ok(work);
    await app.scheduler.syncJobs([exampleJob("two", "Use the later reviewed instructions.")]);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock, { jobActor: async () => { throw new Error("The native memo already owns actor selection"); },
      runJob: async (occurrence, _signal, actor) => { attempts.push({ occurrence, actor }); } });
    const restored = await app.session.commit((tx) => tx.task(work.id), BACKGROUND_CONTEXT);
    assert.equal(restored?.memos?.job_actor_task_id, original.actor);
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: null });
    clock.advance(60_000); await pump(async () => attempts.length === 2 && (await app.scheduler.status()).pending === 0);
    assert.deepEqual(attempts[1], original); assert.equal((await app.tasks.list()).length, 2);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("running retries stop publishing retained work failures across reopen", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-retry-status-")), clock = new FakeClock(), held = gate();
  const unavailable = "Coordinator background execution is unavailable; its input is retained";
  const plannerError = "Example planner is unavailable", workError = "Example work needs reconciliation";
  const example = exampleJob(), job = { ...example, schedules: [...example.schedules, { ...example.schedules[0]!, id: "planner" }] };
  const other = { ...exampleJob(), id: "other-review" };
  let attempts = 0;
  const overrides = {
    plan: async (...[cadence, after, now]: Parameters<typeof planned>) => {
      if (cadence.type === "calendar" && cadence.schedule.id === "planner") throw new Error(plannerError);
      return planned(cadence, after, now);
    },
    runJob: async (occurrence: ScheduledOccurrence, signal: AbortSignal) => {
      if (occurrence.job.id === other.id) throw new Error(workError);
      attempts += 1;
      if (attempts === 1) throw new Error(unavailable);
      await untilReleased(held.promise, signal);
    },
  };
  let app = await openBackground(directory, clock, overrides);
  const errors = () => app.scheduler.status().then(status => status.errors.map(error => error.message).sort());
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [job, other] });
    await pump(async () => (await errors()).includes(plannerError));
    await app.scheduler.runJob({ type: "run_job", job_id: job.id, schedule_id: "daily", request_id: "retained-retry" });
    await app.scheduler.runJob({ type: "run_job", job_id: other.id, schedule_id: null, request_id: "other-work" });
    await pump(async () => (await errors()).length === 3);
    const before = await app.scheduler.getJob(job.id);
    assert.deepEqual(before.last_run?.state, { status: "retrying", at: START + 60_000, message: unavailable });
    const original = (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.find(task =>
      task.record.kind === "agent.background" && task.record.memos?.job_actor_task_id === before.last_run?.task_id);
    assert.ok(original);

    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock, overrides);
    assert.deepEqual(await errors(), [unavailable, plannerError, workError].sort(), "Backoff diagnostics survive reopen");
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: null });
    clock.advance(60_000);
    await pump(async () => attempts === 2 && (await app.scheduler.getJob(other.id)).last_run?.state.status === "retrying");
    for (let reopen = 0; reopen < 2; reopen += 1) {
      const current = await app.scheduler.getJob(job.id);
      assert.deepEqual(current.last_run?.state, { status: "running" });
      assert.equal(current.schedules[0]?.error, null, "The healthy retry cannot advertise its previous unavailable attempt");
      assert.equal(current.schedules[1]?.error, plannerError, "Another schedule's planner failure remains visible");
      assert.equal((await app.scheduler.listJobs()).find(item => item.job.id === job.id)?.schedules[0]?.error, null);
      assert.deepEqual(await errors(), [plannerError, workError].sort(), "Other planner and backoff failures remain actionable");
      const native: TaskInspection["record"] | undefined = await app.session.getTask(original.record.id, BACKGROUND_CONTEXT);
      assert.equal(native?.state.status, "running");
      assert.deepEqual(native?.input, original.record.input);
      if (reopen === 0) {
        await app.session.close(BACKGROUND_CONTEXT);
        app = await openBackground(directory, clock, overrides);
        assert.ok((await errors()).includes(unavailable), "The retained diagnostic is preserved while its owner is stopped");
        await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: null });
        await pump(() => attempts === 3);
      }
    }
    held.release();
    await pump(async () => (await app.scheduler.getJob(job.id)).last_run?.state.status === "completed");
    assert.equal((await app.scheduler.getJob(job.id)).schedules[0]?.error, null);
  } finally { held.release(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("job-only synchronization diffs definitions without altering built-in source deadlines", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(); const app = await openBackground(directory, clock);
  try {
    const job = exampleJob();
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [job] });
    await pump(async () => (await app.receipts())?.sources === 1 && (await app.scheduler.getJob(job.id)).schedules[0]?.next_at !== null);
    assert.deepEqual(await app.scheduler.syncJobs([job]), { added: 0, updated: 0, removed: 0, unchanged: 1 });
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: null });
    assert.equal((await app.scheduler.listJobs())[0]?.job.id, job.id, "A service without configured roots retains explicitly synchronized files");
    clock.advance(30_000);
    const updated = exampleJob("two", "Review the updated example.");
    assert.deepEqual(await app.scheduler.syncJobs([updated]), { added: 0, updated: 1, removed: 0, unchanged: 0 });
    assert.equal((await app.scheduler.getJob(job.id)).job.prompt, updated.prompt);
    clock.advance(30_000);
    await pump(async () => (await app.receipts())?.sources === 2);
    assert.deepEqual(await app.scheduler.syncJobs([]), { added: 0, updated: 0, removed: 1, unchanged: 0 });
    assert.deepEqual(await app.scheduler.listJobs(), []);
    assert.equal((await app.scheduler.status()).triggers, 4);
    await assert.rejects(app.scheduler.getJob(job.id), /Unknown scheduled job/);
    await assert.rejects(app.scheduler.syncJobs([job, job]), /Duplicate/);
    clock.advance(60_000);
    await pump(async () => (await app.receipts())?.sources === 3);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("replacing a timer preserves admitted model snapshots while independent occurrences proceed", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(), releases = [gate(), gate(), gate()];
  const runs: ScheduledOccurrence[] = [];
  let concurrent = 0, maximum = 0;
  const app = await openBackground(directory, clock, { runJob: async (occurrence, signal) => {
    const release = releases[runs.length]; runs.push(occurrence); concurrent += 1; maximum = Math.max(maximum, concurrent);
    try { if (release !== undefined) await untilReleased(release.promise, signal); }
    finally { concurrent -= 1; }
  } });
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + DAY);
    clock.advance(DAY); await pump(() => runs.length === 1);
    clock.advance(DAY);
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.last_at === START + 2 * DAY);
    const updated = exampleJob("two", "Use the new reviewed instructions."); updated.model = { ...updated.model, reasoning: "high" };
    await app.scheduler.syncJobs([updated]);
    await pump(async () => (await app.scheduler.getJob(updated.id)).schedules[0]?.next_at === START + 3 * DAY);
    releases[0]?.release(); await pump(() => runs.length === 2);
    assert.equal(runs[1]?.job.revision, "one"); assert.equal(runs[1]?.job.model.reasoning, null);
    clock.advance(2 * DAY);
    await pump(async () => (await app.scheduler.getJob(updated.id)).schedules[0]?.last_at === START + 4 * DAY);
    await pump(() => runs.length === 3);
    releases[1]?.release();
    assert.equal(runs[2]?.job.revision, "two"); assert.equal(runs[2]?.job.model.reasoning, "high");
    assert.equal(runs[2]?.scheduled_at, START + 4 * DAY); assert.equal(maximum, 2);
    releases[2]?.release();
  } finally { for (const release of releases) release.release(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("source failures and retries do not block job admission or change its request identity", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(); let reads = 0;
  const app = await openBackground(directory, clock, { refreshSources: async () => { reads += 1; throw new Error("Example source unavailable"); } });
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app.scheduler.status()).errors.some((error) => error.message === "Example source unavailable"));
    clock.advance(DAY);
    await pump(async () => (await app.receipts())?.jobs.length === 1);
    assert.ok(reads >= 2);
    assert.equal((await app.receipts())?.jobs[0]?.scheduled_at, START + DAY);
    assert.ok((await app.scheduler.status()).errors.some((error) => error.key.type === "builtin" && error.key.name === "sources"));
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a configuration generation fences an old planner before admission", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(), stale = gate(); let planning = false;
  const app = await openBackground(directory, clock, { plan: async (cadence, after, now, signal) => {
    if (cadence.type === "calendar" && after !== null && !planning) { planning = true; await untilReleased(stale.promise, signal); }
    return planned(cadence, after, now);
  } });
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + DAY);
    clock.advance(DAY); await pump(() => planning);
    await app.scheduler.syncJobs([exampleJob("two", "A newly reviewed definition.")]); stale.release();
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + 2 * DAY);
    assert.equal((await app.receipts())?.jobs.length, 0);
    clock.advance(DAY); await pump(async () => (await app.receipts())?.jobs.length === 1);
    assert.equal((await app.receipts())?.jobs[0]?.job.revision, "two");
  } finally { stale.release(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("reopening preserves sleepers and clock rollback cannot readmit an occurrence", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-"));
  const clock = new FakeClock(); let app = await openBackground(directory, clock);
  try {
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app.scheduler.getJob("example-review")).schedules[0]?.next_at === START + DAY);
    clock.advance(DAY); await pump(async () => (await app.receipts())?.jobs.length === 1 && (await app.scheduler.status()).pending === 0);
    const first = (await app.receipts())?.jobs[0]?.id;
    await app.session.close(BACKGROUND_CONTEXT); app = await openBackground(directory, clock);
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    clock.advance(-DAY / 2); clock.advance(DAY / 2);
    await pump(async () => (await app.scheduler.status()).pending === 0);
    assert.equal((await app.receipts())?.jobs.length, 1); assert.equal((await app.receipts())?.jobs[0]?.id, first);
    clock.advance(DAY); await pump(async () => (await app.receipts())?.jobs.length === 2);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

const boundaries: ("before" | "after")[] = ["before", "after"];
for (const boundary of boundaries) {
  test(`SIGKILL ${boundary} occurrence admission recovers one durable occurrence`, { timeout: 20_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), "agent-background-kill-"));
    let app: Awaited<ReturnType<typeof openBackground>> | undefined;
    try {
      await killAt(directory, boundary);
      const clock = new FakeClock(START + DAY);
      app = await openBackground(directory, clock);
      await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
      const reopened = app;
      await pump(async () => (await reopened.receipts())?.jobs.length === 1 && (await reopened.scheduler.status()).pending === 0);
      assert.equal((await app.receipts())?.jobs[0]?.scheduled_at, START + DAY);
      assert.equal((await app.scheduler.getJob("example-review")).schedules[0]?.next_at, START + 2 * DAY);
      await app.session.close(BACKGROUND_CONTEXT); app = await openBackground(directory, clock);
      await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
      assert.equal((await app.receipts())?.jobs.length, 1);
    } finally {
      await app?.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true });
    }
  });
}

test("repeated interrupted restarts expose a terminal Pi failure without rerunning the occurrence", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-parked-"));
  let app: Awaited<ReturnType<typeof openBackground>> | undefined;
  try {
    for (let restart = 0; restart < 5; restart += 1) await killAt(directory, "before");
    app = await openBackground(directory, new FakeClock(START + DAY));
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob()] });
    await pump(async () => (await app!.scheduler.getJob("example-review")).schedules[0]?.error !== null);
    const job = await app.scheduler.getJob("example-review");
    assert.match(job.schedules[0]?.error ?? "", /interrupted|restart|cut off/i);
    assert.equal((await app.receipts())?.jobs.length ?? 0, 0);
    assert.deepEqual(await app.scheduler.syncJobs([exampleJob()]), { added: 0, updated: 0, removed: 0, unchanged: 1 });
    assert.match((await app.scheduler.getJob("example-review")).schedules[0]?.error ?? "", /interrupted|restart|cut off/i);
  } finally { await app?.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("interrupted job retry creates new native work once while another job stays running", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-background-retry-")), held = gate();
  let app: Awaited<ReturnType<typeof openBackground>> | undefined;
  let started = () => {}; const running = new Promise<void>(resolve => { started = resolve; });
  const matches = (input: unknown, id: string): boolean => {
    if (input === null || typeof input !== "object" || !("type" in input) || input.type !== "work" || !("key" in input)) return false;
    const key = input.key;
    return key !== null && typeof key === "object" && "job_id" in key && key.job_id === id;
  };
  const retryable = (value: object): value is { retryJob(id: string): Promise<ScheduledJobStatus> } =>
    "retryJob" in value && typeof value.retryJob === "function";
  try {
    for (let restart = 0; restart < 5; restart += 1) await killAt(directory, "after");
    app = await openBackground(directory, new FakeClock(START + DAY), {
      runJob: async (occurrence, signal) => {
        if (occurrence.job.id === "unrelated") { started(); await untilReleased(held.promise, signal); }
        if (app === undefined) throw new Error("Missing native fixture owner");
        await app.session.commit(async tx => { (await tx.doc(Receipts)).jobs.push(occurrence); }, BACKGROUND_CONTEXT);
      },
    });
    const other = { ...exampleJob(), id: "unrelated", title: "Unrelated review" };
    await app.scheduler.start({ poll_interval_seconds: 60, sources: true, jobs: [exampleJob(), other] });
    await app.scheduler.runJob({ type: "run_job", job_id: other.id, schedule_id: null, request_id: "normal-running-job" });
    await running;
    const before = await app.scheduler.getJob("example-review"), inspection = await app.session.inspect(BACKGROUND_CONTEXT);
    const failed = (await app.session.commit(tx => tx.scanTasks({ kind: "agent.background", status: "terminal" }, 100), BACKGROUND_CONTEXT)).items
      .find(task => matches(task.input, "example-review"));
    const normal = inspection.tasks.find(task => matches(task.record.input, other.id));
    assert.ok(failed?.state.status === "terminal"); assert.equal(failed.state.outcome.status, "faulted");
    assert.ok(normal); assert.equal(normal.record.state.status, "running");
    assert.ok(retryable(app.scheduler), "Interrupted jobs need an explicit domain recovery");
    await assert.rejects(app.scheduler.retryJob("missing"), /Unknown scheduled job/);
    await assert.rejects(app.scheduler.retryJob(other.id), /interrupted|parked/);
    const resumed = await app.scheduler.retryJob("example-review");
    assert.equal(resumed.job.id, "example-review");
    const current = app;
    await pump(async () => (await current.receipts())?.jobs.some(job => job.job.id === "example-review") === true);
    const retried = (await app.session.commit(tx => tx.scanTasks({ kind: "agent.background", status: "terminal" }, 100), BACKGROUND_CONTEXT)).items
      .find(task => task.id !== failed.id && matches(task.input, "example-review"));
    assert.ok(retried?.state.status === "terminal"); assert.equal(retried.state.outcome.status, "completed");
    assert.deepEqual(retried.input, failed.input, "The captured occurrence and request identity must survive retry");
    assert.deepEqual(await app.session.getTask(failed.id, BACKGROUND_CONTEXT), failed, "Terminal native work must never be resurrected");
    assert.deepEqual(await app.session.getTask(normal.record.id, BACKGROUND_CONTEXT), normal.record,
      "Retrying another job cannot reset or replace normal running work");
    const status = await app.scheduler.getJob("example-review");
    assert.equal(status.schedules[0]?.next_at, before.schedules[0]?.next_at);
    assert.equal(status.schedules[0]?.last_at, before.schedules[0]?.last_at);
    assert.ok("task_id" in status && typeof status.task_id === "string",
      "Job diagnostics must retain their owning task independently of run timing");
    assert.notEqual(status.task_id, status.last_run?.task_id, "Canonical metadata and fresh execution have distinct owners");
    const listed = (await app.scheduler.listJobs()).find(job => job.job.id === "example-review");
    assert.ok(listed !== undefined && "task_id" in listed);
    assert.equal(listed.task_id, status.task_id);
    assert.equal((await app.receipts())?.jobs.filter(job => job.job.id === "example-review").length, 1);
    const nativeBeforeRepeat = await app.session.commit(tx => tx.scanTasks({ kind: "agent.background" }, 100), BACKGROUND_CONTEXT);
    await app.scheduler.retryJob("example-review");
    assert.deepEqual(await app.session.commit(tx => tx.scanTasks({ kind: "agent.background" }, 100), BACKGROUND_CONTEXT), nativeBeforeRepeat,
      "A repeated successful retry must reuse its durable recovery identity");
    assert.equal((await app.receipts())?.jobs.filter(job => job.job.id === "example-review").length, 1);
  } finally {
    held.release(); await app?.session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

test("one queue sweep replaces old and new per-item timers without losing evidence or independent checks", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-queue-sweep-")), clock = new FakeClock();
  let app = await openBackground(directory, clock);
  const old = exampleJob(), other = { ...old, id: "another-job" };
  const sweep = { ...exampleJob("two"), schedules: old.schedules.map(schedule => ({ ...schedule, id: "queue-sweep" })) };
  const next = new Date(START + DAY).toISOString();
  async function wait(job: typeof old, work_key: string) {
    const task = await app.tasks.create({ title: job.title, outcome: job.prompt, execution: "coordinator",
      workflow: { job, owner_task_id: job.id, work_key } });
    await app.session.commit(tx => app.tasks.updateIn(tx, task.id, saved => {
      saved.state = { state: "waiting", actor: "Merchant", next_check: next };
      saved.summary = "Waiting for paid evidence";
    }), BACKGROUND_CONTEXT);
    return task.id;
  }
  try {
    await app.scheduler.syncJobs([old, other]);
    const ids = [];
    for (let i = 0; i < 8; i++) ids.push(await wait(old, (i < 2 ? "occurrence:" : "source:") + i));
    const independent = await wait(other, "source:item");
    assert.equal((await app.tasks.dueChecks(START + DAY)).length, 9);
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: [sweep, other] });
    await pump(async () => (await app.scheduler.getJob(sweep.id)).schedules[0]?.next_at === START + DAY);
    assert.equal(await app.scheduler.browserAccess(old, undefined), "none");
    assert.equal(await app.scheduler.browserAccess(other, undefined), "normal");
    assert.equal(await app.scheduler.browserAccess(sweep, { id: "pass", job: sweep, schedule_id: "queue-sweep", scheduled_at: START + DAY }), "sweep");
    ids.push(await wait(sweep, "source:new"), await wait(old, "source:in-flight"));
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(directory, clock);
    await app.scheduler.start({ poll_interval_seconds: 60, sources: false, jobs: null });
    assert.deepEqual((await app.tasks.dueChecks(START + DAY)).map(entry => entry.id), [independent]);
    for (const id of ids) {
      const saved = await app.tasks.get(id);
      assert.equal(saved.summary, "Waiting for paid evidence");
      assert.deepEqual(saved.state, { state: "waiting", actor: "Merchant", next_check: null });
    }
    clock.advance(DAY);
    await pump(async () => (await app.receipts())?.jobs.length === 2);
    assert.deepEqual((await app.receipts())?.jobs.filter(run => run.job.id === sweep.id).map(run => run.schedule_id), ["queue-sweep"]);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a sweep replaces the canonical pre-workflow timer but not a similarly named or nonlocal task", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-sweep-owner-")), clock = new FakeClock();
  const app = await openBackground(directory, clock), old = exampleJob();
  const sweep = { ...old, schedules: old.schedules.map(schedule => ({ ...schedule, id: "queue-sweep" })) };
  try {
    const next = new Date(START + DAY).toISOString();
    async function legacy(account: string) {
      const task = await app.tasks.create({ title: old.title, outcome: old.prompt, sources: [
        { provider: "scheduled_jobs", account, thread_id: old.id }, { provider: "mail", account, thread_id: "evidence" }] });
      await app.tasks.update(task.id, saved => { saved.state = { state: "waiting", actor: "provider", next_check: next }; });
      return task.id;
    }
    const original = await legacy("local"), other = await legacy("remote");
    await app.scheduler.syncJobs([sweep]);
    assert.equal(await app.scheduler.browserAccess(undefined, undefined, old.id), "none");
    assert.deepEqual((await app.tasks.dueChecks(START + DAY)).map(entry => entry.id), [other]);
    assert.deepEqual((await app.tasks.get(original)).state, { state: "waiting", actor: "provider", next_check: null });
    assert.equal((await app.tasks.get(original)).sources.length, 2);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});
