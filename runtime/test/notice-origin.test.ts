import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { history, UserNoticeEntry } from "../src/transcript.js";
import { openScheduled } from "./fixtures/scheduled-runtime.js";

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
