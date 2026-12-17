import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { publishMainNotice } from "../src/tasks.js";
import { exampleJob, FakeClock, openBackground } from "./fixtures/background-runtime.js";

test("applied Inbox exclusions stop delegated handoffs across jobs, reviews and restarts", async () => {
  const dir = await mkdtemp(join(tmpdir(), "inbox-policy-"));
  let app = await openBackground(dir, new FakeClock());
  const job = { ...exampleJob(), inbox_exclusions: [
    { all_of: [["example owner"], ["records desk", "filing"], ["draft", "forward"]] },
  ] };
  try {
    await app.scheduler.syncJobs([job]);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(dir, new FakeClock());
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const conversation = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    const entry = await conversation.commit(tx => tx.appendEntry(conversation.id, {
      kind: "pi.assistant", model: [fauxAssistantMessage("Review complete.")],
    }), BACKGROUND_CONTEXT);
    const offer = "Records-desk deadline: approve a **draft** to Example Owner?";
    const attribution = { origin: { job_id: "other", title: "Other" }, decisionKey: "same" };
    const publish = (key: string, text: string, requested = false) =>
      publishMainNotice(app.session, conversation, entry, "fixture", [], {
        text, key, events: [], requested, ...attribution,
      });
    assert.equal(await publish("first", offer), "excluded");
    assert.equal(await publishMainNotice(app.session, conversation, entry, null, [], {
      key: "review", text: "Forward the filing to EXAMPLE OWNER.", events: [], reviewAdmission: true,
    }), "excluded");
    assert.equal((await app.tasks.listNotices(null)).notices.length, 0);
    const rows = await root.entries({ order: "ascending" }, 30, undefined, BACKGROUND_CONTEXT);
    assert.ok(!rows.items.some(item => item.kind === "agent.notice_context"));
    assert.equal(await publish("independent", "Example Owner needs your design draft."), "published");
    assert.equal(await publish("requested", offer, true), "published");
    await app.scheduler.syncJobs([]);
    assert.equal(await publishMainNotice(app.session, conversation, entry, null, [],
      { key: "policy-removed", text: offer, events: [] }), "published");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(dir, { recursive: true, force: true }); }
});

test("stopping an idle workflow withdraws its timer and leaves unrelated checks intact", async () => {
  const dir = await mkdtemp(join(tmpdir(), "stop-followup-"));
  let app = await openBackground(dir, new FakeClock());
  try {
    const job = exampleJob();
    const create = async (id: string) => {
      const task = await app.tasks.create({ id, title: "Follow-up", outcome: "Check status",
        workflow: { job, owner_task_id: "owner", work_key: id }, execution: "coordinator" });
      await app.tasks.update(id, t => {
        t.state = { state: "waiting", actor: "desk", next_check: "2026-01-01T00:00:00Z" };
      });
      return task;
    };
    const first = await create("first");
    await create("second");
    assert.equal((await app.tasks.dueChecks(Date.now())).length, 2);
    assert.equal(await app.tasks.interruptBackground(first.conversation_id), true);
    await app.session.close(BACKGROUND_CONTEXT);
    app = await openBackground(dir, new FakeClock());
    assert.deepEqual((await app.tasks.dueChecks(Date.now())).map(t => t.id), ["second"]);
    assert.deepEqual((await app.tasks.get("first")).state, { state: "waiting", actor: "Stopped by the user", next_check: null });
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(dir, { recursive: true, force: true }); }
});
