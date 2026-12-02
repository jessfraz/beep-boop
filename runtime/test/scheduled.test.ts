import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openJobActor, runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { nativeJobs, openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

test("offline cron work retains its exact occurrence; independent runs get their own Codex chats", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-schedule-"));
  let app = await openScheduled(directory), native = nativeJobs(app);
  const signal = new AbortController().signal, occurrence = scheduledOccurrence;
  try {
    native.online = false;
    await assert.rejects(runScheduled(occurrence, signal, app), /offline|unavailable/i);
    const retained = await app.tasks.get(scheduledTaskId(occurrence.id));
    assert.deepEqual(retained.pending.map(input => input.id), [occurrence.id]);
    assert.equal(native.starts.length, 0);
    await app.close(); app = await openScheduled(directory); native = nativeJobs(app);
    native.answer = request => {
      assert.match(request.prompt, /Current standing instructions/);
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
    assert.notEqual(native.starts[0]?.thread_id, native.starts[1]?.thread_id);
    assert.deepEqual(first.pending, []); assert.equal(first.state.state, "resolved");
    assert.equal((await app.sources.events({ provider: "task_outcomes", thread_id: first.id })).length, 1);
    const root = await app.session.root(BACKGROUND_CONTEXT);
    assert.equal((await root.entries({}, 50, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is).length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a failed Codex occurrence keeps its terminal failure across restart without repeating work", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-failure-"));
  let app = await openScheduled(directory), native = nativeJobs(app);
  try {
    native.answer = () => new Error("The provider denied the read");
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app), /denied the read/);
    assert.equal(native.starts.length, 1);
    await app.close(); app = await openScheduled(directory); native = nativeJobs(app);
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app), /denied the read/);
    assert.equal(native.starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("Codex refuses an occurrence whose former worker already placed its exact input", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-native-placed-"));
  const app = await openScheduled(directory), native = nativeJobs(app), job = scheduledOccurrence.job;
  try {
    const old = await app.tasks.create({ title: job.title, outcome: job.prompt,
      sources: [{ provider: "scheduled_jobs", account: "local", thread_id: job.id }] });
    const conversation = await app.tasks.conversation(old.conversation_id);
    await app.tasks.inference.configure(conversation, job.model, {});
    app.faux.setResponses([() => { throw new Error("Previous worker stopped after admission"); }]);
    const input = await conversation.submit({ type: "input", content: "Original occurrence", requestId: scheduledOccurrence.id }, BACKGROUND_CONTEXT);
    assert.equal((await input.wait(BACKGROUND_CONTEXT)).status, "unanswered");
    await assert.rejects(runScheduled(scheduledOccurrence, new AbortController().signal, app, old.id), /previous execution owner/);
    assert.equal(native.starts.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
