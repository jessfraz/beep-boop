import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { UserNoticeEntry } from "../src/transcript.js";
import { FakeClock } from "./fixtures/background-runtime.js";
import { nativeJobs, openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

function gate() {
  let resolve = () => {};
  const promise = new Promise<void>(done => { resolve = done; });
  return { resolve, promise };
}

test("a scheduled occurrence runs its host tool in Pi and leaves Codex silent", async () => {
  const dir = await mkdtemp(join(tmpdir(),"scheduled-private-")), app = await openScheduled(dir);
  try {
    const visible = nativeJobs(app);
    visible.answer = () => "Unexpected visible Codex run";
    app.faux.setResponses([
      fauxAssistantMessage(fauxToolCall("exec", { program: "example-status", args: ["--current"] }), { stopReason: "toolUse" }),
      fauxAssistantMessage("Checked from the background host."),
    ]);
    await runScheduled(scheduledOccurrence,new AbortController().signal,app);
    await runScheduled(scheduledOccurrence,new AbortController().signal,app);
    assert.equal(visible.starts.length,0,"Routine scheduled work created a visible Codex chat");
    assert.equal(app.commands.filter(c => c.type === "exec").length,1);
    const task = await app.tasks.get(scheduledTaskId(scheduledOccurrence.id));
    assert.equal(task.summary,"Checked from the background host.");
    assert.match(await app.tasks.history(task.id),/owned host tool output/);
    const root = await app.session.root(BACKGROUND_CONTEXT);
    assert.ok(!(await root.entries({},20,undefined,BACKGROUND_CONTEXT)).items.some(UserNoticeEntry.is));
  } finally { await app.close(); await rm(dir,{ recursive:true,force:true }); }
});

test("only the explicitly surfaced source input uses Codex, including subsequent checks of the same task", async () => {
  const dir = await mkdtemp(join(tmpdir(),"source-private-")), app = await openScheduled(dir);
  try {
    const visible = nativeJobs(app);
    visible.answer = () => "The user-facing task is ready.";
    const task = await app.tasks.create({ title:"Verify the change", outcome:"Verify whether the source needs attention", execution:"coordinator" });
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const admit = (id: string, reason?: string) => app.session.commit(tx => app.tasks.enqueueReviewIn(tx,{
      task_id:task.id, input_id:"source-review:"+id, content:"Inspect source "+id, keys:["version:"+id],
      sender_conversation_id:root.id.toString(),work_class:"fresh",...(reason ? {surface_reason:reason} : {}),
    }),BACKGROUND_CONTEXT);
    app.faux.setResponses([fauxAssistantMessage("Source checked privately."),fauxAssistantMessage("No new decision.")]);
    await admit("first");
    await app.tasks.runBackground(task.id);
    assert.equal(visible.starts.length,0);
    await admit("decision","The source has a verified change the user needs to review.");
    await app.tasks.runBackground(task.id);
    await admit("later");
    await app.tasks.runBackground(task.id);
    assert.equal(visible.starts.length,1);
    assert.match(visible.starts[0]?.prompt ?? "",/Inspect source decision/);
    const log = await app.tasks.history(task.id);
    assert.match(log,/Source checked privately/);
    assert.match(log,/No new decision/);
    assert.equal((await app.tasks.get(task.id)).summary,"No new decision.");
  } finally { await app.close(); await rm(dir,{ recursive:true,force:true }); }
});

test("consecutive history queries spend the same source input budget and a new input gets its own", async t => {
  const dir = await mkdtemp(join(tmpdir(), "source-history-budget-")), clock = new FakeClock();
  const app = await openScheduled(dir, "original", clock);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const task = await app.tasks.create({ title: "Fixture appointments", outcome: "Resolve the open choice", execution: "coordinator" });
    const admit = (id: string) => app.session.commit(tx => app.tasks.enqueueReviewIn(tx, {
      task_id: task.id, input_id: "source-review:" + id, content: "Check the current appointment " + id,
      sender_conversation_id: root.id.toString(), keys: [id], work_class: "fresh",
    }), BACKGROUND_CONTEXT);
    const lookup = (query: string) => fauxAssistantMessage(fauxToolCall("search_tasks", { query, mode: "literal" }), { stopReason: "toolUse" });
    const reads = t.mock.method(app.tasks, "find");
    app.faux.setResponses([lookup("first"), () => { clock.advance(15 * 60_000); return lookup("another phrasing"); },
      fauxAssistantMessage("Used the source."), lookup("fresh"), fauxAssistantMessage("Checked the next input.")]);
    await admit("first");
    await app.tasks.runBackground(task.id);
    await admit("second");
    await app.tasks.runBackground(task.id);
    app.faux.setResponses([() => { clock.advance(20 * 60_000); return lookup("scheduled audit"); }, fauxAssistantMessage("Audit finished.")]);
    await runScheduled(scheduledOccurrence, new AbortController().signal, app);
    assert.deepEqual(reads.mock.calls.map(call => call.arguments[0]), ["first", "fresh", "scheduled audit"]);
    assert.match(await app.tasks.history(task.id), /History lookup timed out/);
    assert.equal((await app.tasks.get(task.id)).summary, "Checked the next input.");
  } finally { await app.close(); await rm(dir, { recursive: true, force: true }); }
});

test("stopping a private task withdraws its whole admitted queue across restart", async () => {
  const dir = await mkdtemp(join(tmpdir(),"source-stopped-"));
  let app = await openScheduled(dir);
  try {
    const task = await app.tasks.create({ title:"Review a source", outcome:"Report verified changes", execution:"coordinator" });
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const admit = (id: string) => app.session.commit(tx => app.tasks.enqueueReviewIn(tx,{
      task_id:task.id,input_id:"source-review:"+id,content:"Check update "+id,sender_conversation_id:root.id.toString(),work_class:"fresh",
    }),BACKGROUND_CONTEXT);
    await admit("one"); await admit("two");
    assert.equal(await app.tasks.interruptBackground(task.conversation_id),true);
    await app.close(); app = await openScheduled(dir);
    await app.tasks.resumeBackground();
    assert.deepEqual((await app.tasks.get(task.id)).pending,[]);
    const conversation = await app.tasks.conversation(task.conversation_id);
    for (const id of ["one","two"]) {
      const previous = await app.session.commit(tx => tx.submissionByRequest(conversation.id,"source-review:"+id),BACKGROUND_CONTEXT);
      assert.ok(previous?.status === "unanswered" && previous.reason === "aborted");
    }
    app.faux.setResponses([fauxAssistantMessage("A newly authorized check finished.")]);
    await admit("three");
    await app.tasks.runBackground(task.id);
    assert.equal((await app.tasks.get(task.id)).summary,"A newly authorized check finished.");
    assert.equal(app.faux.state.callCount,1);
  } finally { await app.close(); await rm(dir,{ recursive:true,force:true }); }
});

test("a manual check keeps its result on the task, including on replay", async () => {
  const dir = await mkdtemp(join(tmpdir(), "manual-private-")), app = await openScheduled(dir);
  try {
    const occurrence = { ...scheduledOccurrence, manual: { input: "Verify the readings without sending a report." } };
    const signal = new AbortController().signal;
    app.faux.setResponses([fauxAssistantMessage("The measurements agree.")]);
    await runScheduled(occurrence, signal, app);
    await runScheduled(occurrence, signal, app);
    assert.equal((await app.tasks.get(scheduledTaskId(occurrence.id))).summary, "The measurements agree.");
    const root = await app.session.root(BACKGROUND_CONTEXT);
    assert.deepEqual((await root.entries({}, 30, undefined, BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is).map(e => e.data.text), []);
  } finally { await app.close(); await rm(dir, { recursive: true, force: true }); }
});

test("workers find exact conversation owners without searching history or unrelated accounts", async () => {
  const dir = await mkdtemp(join(tmpdir(), "owner-lookup-")), app = await openScheduled(dir);
  try {
    const source = { provider: "service", account: "first", thread_id: "ticket" };
    const owner = await app.tasks.create({ title: "Existing check", outcome: "Monitor the ticket", sources: [source] });
    await app.tasks.update(owner.id, task => {
      task.state = { state: "waiting", actor: "vendor", next_check: null };
      task.summary = "Reply verified at the service.";
    });
    const other = await app.tasks.create({ title: "Similar check", outcome: "Another account", sources: [{ ...source, account: "second" }] });
    let result = "";
    app.faux.setResponses([
      fauxAssistantMessage(fauxToolCall("find_task_owners", { source }), { stopReason: "toolUse" }),
      input => {
        const item = input.messages.findLast(message => message.role === "toolResult");
        if (item?.role === "toolResult") result = JSON.stringify(item.content);
        return fauxAssistantMessage("Checked the owner.");
      },
    ]);
    await runScheduled(scheduledOccurrence, new AbortController().signal, app);
    assert.ok(result.includes(owner.id), result);
    assert.match(result, /Reply verified at the service/);
    assert.ok(!result.includes(other.id));
  } finally { await app.close(); await rm(dir, { recursive: true, force: true }); }
});

test("a requested report publishes its own Pi answer when another input finishes before delivery", async () => {
  const dir = await mkdtemp(join(tmpdir(), "manual-pi-answer-")), app = await openScheduled(dir);
  const entered = gate(), release = gate();
  const occurrence = { ...scheduledOccurrence, manual: { input: "Check this reading", notify: true } };
  try {
    app.faux.setResponses([async () => { entered.resolve(); await release.promise; return fauxAssistantMessage("The requested reading is 73."); },
      fauxAssistantMessage("The later private check is complete.")]);
    const result = runScheduled(occurrence,new AbortController().signal,app);
    await entered.promise;
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await app.session.commit(tx => app.tasks.enqueueReviewIn(tx,{ task_id: scheduledTaskId(occurrence.id),input_id:"source-review:secondary",
      content:"Check something else",sender_conversation_id: root.id.toString(),work_class:"fresh" }),BACKGROUND_CONTEXT);
    release.resolve(); await result;
    const notices = (await root.entries({},30,undefined,BACKGROUND_CONTEXT)).items.filter(UserNoticeEntry.is);
    assert.deepEqual(notices.map(n => n.data.text),["The requested reading is 73."]);
  } finally { release.resolve(); await app.close(); await rm(dir,{ recursive:true,force:true }); }
});

test("private delegation resumes on startup without replaying an old unmarked chat input", async () => {
  const dir = await mkdtemp(join(tmpdir(),"source-delegation-"));
  let app = await openScheduled(dir);
  try {
    const privateTask = await app.tasks.create({ title:"Verify saved evidence",outcome:"Check for a material change" });
    const human = await app.tasks.create({ title:"Old chat",outcome:"Keep its user input" });
    await app.tasks.enqueuePrivate(privateTask.id,{ id:"delegation-uuid",content:"Inspect this evidence",mode:"follow_up" });
    await app.tasks.enqueue(human.id,"An old chat input","legacy-uuid");
    await app.close(); app = await openScheduled(dir);
    const started = gate();
    app.faux.setResponses([() => { started.resolve(); return fauxAssistantMessage("Private delegation finished."); }]);
    await app.tasks.resumeBackground(); await started.promise; await app.tasks.runBackground(privateTask.id);
    assert.equal((await app.tasks.get(privateTask.id)).summary,"Private delegation finished.");
    assert.equal((await app.tasks.get(human.id)).pending[0]?.id,"legacy-uuid");
    assert.equal(app.faux.state.callCount,1);
  } finally { await app.close(); await rm(dir,{ recursive:true,force:true }); }
});
