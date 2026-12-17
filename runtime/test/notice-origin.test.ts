import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { lastNoticeForReview } from "../src/codex-inbox.js";
import { runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { history, UserNoticeEntry } from "../src/transcript.js";
import { openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

test("legacy notices never guess a job from titles, source links or body text", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-notice-generic-")), app = await openScheduled(directory);
  try {
    const task = await app.tasks.create({ title: "Morning brief", outcome: "An ordinary task", sources: [{ provider: "scheduled_jobs", account: "local", thread_id: "morning-brief" }] });
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await root.submit({ type: "write", entry: { kind: UserNoticeEntry.kind, data: { task_id: task.id, source_conversation_id: task.conversation_id, source_entry_id: "1", text: "Legacy generic notice" } } }, BACKGROUND_CONTEXT);
    for (const metadata of [{ job_id: "", title: "Package tracking" }, { job_id: "package-tracking", title: "  " }]) {
      await root.submit({ type: "write", entry: { kind: UserNoticeEntry.kind, data: { task_id: null, source_conversation_id: "legacy", source_entry_id: "1", text: "Unreliable legacy metadata", notice_origin: metadata } } }, BACKGROUND_CONTEXT);
    }
    const rows = (await history(root, null, app.session)).flatMap((event) => event.messages).filter((row) => row.role === "notice");
    assert.equal(rows.length, 3); for (const row of rows) assert.equal("notice_origin" in row, false);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("notices about the same workflow decision deduplicate across actors and restart", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-workflow-notice-"));
  let app = await openScheduled(directory);
  const respond = (text: string, decision_key: string) => {
    app.faux.setResponses([
      fauxAssistantMessage(fauxToolCall("notify_user", { text, decision_key }), { stopReason: "toolUse" }),
      fauxAssistantMessage(""),
    ]);
  };
  const notify = async (id: string, text: string, decisionKey: string, jobId = scheduledOccurrence.job.id) => {
    respond(text, decisionKey);
    await runScheduled({ ...scheduledOccurrence, id, job: { ...scheduledOccurrence.job, id: jobId } },
      new AbortController().signal, app);
  };
  try {
    const first = "Choose a reviewer for the example change.";
    await notify("first-occurrence", first, "example-thread:choose-reviewer:initial");
    await app.close();
    app = await openScheduled(directory);
    const job = scheduledOccurrence.job;
    const routed = await app.tasks.create({ title: "Review a new source reply", outcome: job.prompt, execution: "coordinator",
      workflow: { job, owner_task_id: scheduledTaskId("job:" + job.id), work_key: "source:example-thread" } });
    await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: routed.id, input_id: "source-review:fixture-reply",
      content: "A second source reply confirms the same decision.", sender_conversation_id: ROOT_CONVERSATION_ID.toString(), work_class: "fresh" }), BACKGROUND_CONTEXT);
    respond("A reviewer still needs to be chosen.", "example-thread:choose-reviewer:initial");
    await app.tasks.runBackground(routed.id);
    await notify("material-change", "Choose a replacement reviewer; the original reviewer is no longer available.",
      "example-thread:choose-reviewer:replacement");
    await notify("other-workflow", "Another workflow needs its own decision.", "example-thread:choose-reviewer:initial", "other-workflow");
    const notices = (await app.tasks.listNotices(null)).notices;
    assert.deepEqual(notices.map(notice => notice.text).reverse(), [
      first, "Choose a replacement reviewer; the original reviewer is no longer available.", "Another workflow needs its own decision.",
    ]);
    const actor = scheduledTaskId("first-occurrence");
    assert.equal(notices.at(-1)?.task_id, actor);
    assert.equal((await lastNoticeForReview(app.session, actor))?.text, first);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
