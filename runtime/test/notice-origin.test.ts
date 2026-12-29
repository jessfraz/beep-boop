import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { defineDocFamily, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { CodexInbox, lastNoticeForReview } from "../src/codex-inbox.js";
import { syncInboxPolicy } from "../src/inbox-policy.js";
import { runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { history, UserNoticeEntry } from "../src/transcript.js";
import { openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

async function announce(app: Awaited<ReturnType<typeof openScheduled>>, id: string, text: string, decision_key: string,
  after_notice?: string, jobId = scheduledOccurrence.job.id) {
  let observed = "";
  app.faux.setResponses([
    fauxAssistantMessage(fauxToolCall("notify_user", { text, decision_key, ...(after_notice ? { after_notice } : {}) }), { stopReason: "toolUse" }),
    input => {
      const reply = input.messages.findLast(message => message.role === "toolResult" && message.toolName === "notify_user");
      assert.ok(reply?.role === "toolResult");
      observed = reply.content.flatMap(part => part.type === "text" ? [part.text] : []).join("\n");
      return fauxAssistantMessage("");
    },
  ]);
  await runScheduled({ ...scheduledOccurrence, id, job: { ...scheduledOccurrence.job, id: jobId } }, new AbortController().signal, app);
  return observed;
}

for (const [source, first, next] of [
  ["mail", "google.demo:fedcba0987654321", "google:google.demo:fedcba0987654321"],
  ["calendar", "google_calendar:google.demo:demo_20270504T120000Z", "google_calendar:google.demo:demo_20270504T120000Z"],
  ["chat", "slack:demo:CEXAMPLE:1700000022.000001", "slack/demo/CEXAMPLE:1700000022.000001"],
  ["original service", "case:service:team:conversation-5", "case:service:team:conversation-5"],
  ["receipt", "example-receipt:aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee", "example:receipt:aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"],
  ["receipts", "example-receipts:11111111-2222-4333-8444-555555555555", "example:receipt:11111111-2222-4333-8444-555555555555"],
]) test(`a renamed ${source} action compares the prior decision across actors and restart`, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-decision-case-"));
  let app = await openScheduled(directory);
  try {
    const original = "Choose a budget for the new storage plan.";
    const changed = "The storage plan is no longer available. Choose a replacement.";
    const texts = async () => (await app.tasks.listNotices(null)).notices.map(row => row.text).reverse();
    await announce(app, "original", original, first + ":choose-budget");
    await app.close(); app = await openScheduled(directory);
    const previous = await announce(app, "repeat", "Select a storage budget.", next + ":select-storage-budget");
    assert.deepEqual(await texts(), [original]);
    assert.ok(previous.includes(original)); assert.match(previous, /after_notice/u);
    const token = /"id":"([0-9a-f]{64})"/u.exec(previous)?.[1]; assert.ok(token);
    await announce(app, "changed", changed, next + ":choose-replacement", token);
    await announce(app, "stale", "This decision relies on old information.", first + ":older-change", token);
    await announce(app, "retry", "Same changed decision.", next + ":choose-replacement");
    assert.deepEqual(await texts(), [original, changed]);
    await announce(app, "independent", "An unrelated decision.", first + ":choose-budget", undefined, "independent-workflow");
    await announce(app, "another", "Another account.", "google.another:fedcba0987654321:choose-budget");
    assert.deepEqual(await texts(), [original, changed, "An unrelated decision.", "Another account."]);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

function captureInbox(app: Awaited<ReturnType<typeof openScheduled>>, available: () => boolean) {
  const posted: string[] = [];
  app.tasks.useCodex({
    available, target: async () => ({ host_id: "primary", cwd: "/workspace", thread_id: null }),
    sourceContext: async () => assert.fail("A notice does not need context"),
    async call(_host, request) {
      if (request.type === "create_inbox") return { type: "codex", response: { type: "thread", thread_id: "inbox" } };
      if (request.type === "post_notice") {
        posted.push(request.text); return { type: "codex", response: { type: "accepted", turn_id: request.input_id } };
      }
      if (request.type === "turn_state") return { type: "codex", response: { type: "completed", text: "Received" } };
      assert.fail("Unexpected native action");
    },
  });
  return posted;
}

test("a replaced case is not delivered after an outage, without dropping a different case", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-delayed-notice-")), app = await openScheduled(directory);
  const inbox = new CodexInbox(app.tasks), signal = new AbortController().signal;
  let online = false;
  const posted = captureInbox(app, () => online);
  try {
    await inbox.prepare(app.storage);
    const key = "google.demo:fedcba0987654321:";
    await announce(app, "first", "Choose the first time.", key + "choose");
    await assert.rejects(inbox.deliver(signal), /unavailable/);
    await announce(app, "other", "Review the separate offer.", "google.demo:0123456789abcdef:review");
    const comparison = await announce(app, "compare", "Choose a replacement.", key + "replace");
    const token = /"id":"([0-9a-f]{64})"/u.exec(comparison)?.[1]; assert.ok(token);
    await announce(app, "replace", "Choose a replacement.", key + "replace", token);
    online = true; await inbox.deliver(signal); await inbox.deliver(signal);
    assert.deepEqual(posted, ["Review the separate offer.", "Choose a replacement."]);
    assert.equal((await app.tasks.listNotices(null)).notices.length, 3, "Private history is not rewritten");
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an updated exclusion covers queued notices but not explicitly requested reports", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-queued-policy-")), app = await openScheduled(directory);
  const inbox = new CodexInbox(app.tasks), signal = new AbortController().signal;
  let online = false;
  const posted = captureInbox(app, () => online);
  try {
    await inbox.prepare(app.storage);
    await announce(app, "old", "Routine status: complete.", "case:service:team:abc:status");
    await announce(app, "stopped", "Confirm this old decision.", "case:service:team:def:confirm");
    const stopped = await app.tasks.get(scheduledTaskId("stopped"));
    await app.tasks.update(stopped.id, task => {
      task.state = { state: "waiting", actor: "user", next_check: "2030-01-01T09:00:00Z" };
    });
    app.faux.setResponses([fauxAssistantMessage("Routine status: requested report.")]);
    await runScheduled({ ...scheduledOccurrence, id: "requested", manual: { notify: true } }, signal, app);
    await assert.rejects(inbox.deliver(signal), /unavailable/u);
    assert.equal(await app.tasks.interruptBackground(stopped.conversation_id), true);
    await app.session.commit(tx => syncInboxPolicy(tx, [{ ...scheduledOccurrence.job,
      inbox_exclusions: [{ all_of: [["routine status"]] }] }]), BACKGROUND_CONTEXT);
    online = true;
    await inbox.deliver(signal); await inbox.deliver(signal);
    assert.deepEqual(posted, ["Routine status: requested report."]);
    assert.equal((await app.tasks.listNotices(null)).notices.length, 3);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an upgrade compares recent admitted decisions, not unverified historical calls", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-decision-upgrade-")), app = await openScheduled(directory);
  const legacy = defineDocFamily<{ requestId: string | null }, null>({ kind: "agent.workflow.notice", scope: "session", family: true,
    version: 1, initial: () => ({ requestId: null }), checkpointWhen: () => true });
  const digest = (...parts: string[]) => createHash("sha256").update(JSON.stringify(parts)).digest("hex");
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT), job = scheduledOccurrence.job;
    const task = await app.tasks.create({ title: "Example source", outcome: "Check the original decision." });
    const source = await app.tasks.conversation(task.conversation_id);
    for (const [thread, verified] of [["1122334455667788", true], ["0123456789abcdef", false]]) {
      const text = verified ? "Earlier verified choice." : "Unverified historical text.";
      const decision_key = "google.demo:" + thread + ":choose";
      const entry = await source.commit(tx => tx.appendEntry(source.id, { kind: "pi.assistant",
        model: [fauxAssistantMessage(fauxToolCall("notify_user", { text, decision_key }), { stopReason: "toolUse" })] }), BACKGROUND_CONTEXT);
      const requestId = "task-notice:" + digest(task.id, text);
      await root.commit(async tx => {
        await root.admit(tx, { type: "write", requestId, entry: { kind: UserNoticeEntry.kind, data: {
          task_id: task.id, text, notice_origin: { job_id: job.id, title: job.title },
          source_conversation_id: task.conversation_id, source_entry_id: entry.id.toString() } } });
        if (verified) (await tx.doc(legacy, digest(job.id, decision_key), null)).requestId = requestId;
      }, BACKGROUND_CONTEXT);
    }
    await new CodexInbox(app.tasks).prepare(app.storage);
    assert.match(await announce(app, "repeat", "Another label.", "google.demo:1122334455667788:select"), /Earlier verified choice/u);
    await announce(app, "unclaimed", "New verified choice.", "google.demo:0123456789abcdef:select");
    assert.deepEqual((await app.tasks.listNotices(null)).notices.map(row => row.text),
      ["New verified choice.", "Unverified historical text.", "Earlier verified choice."]);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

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
