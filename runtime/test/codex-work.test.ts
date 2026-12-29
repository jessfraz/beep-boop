import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, defineDocFamily, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { retainedChild } from "./fixtures/retained-task.js";
import { retirePrivateChats } from "../src/retired-codex.js";
import { HistoryStore } from "../src/history.js";
import { Turns } from "../src/codex-work.js";
import { CodexInbox } from "../src/codex-inbox.js";
import { LastTaskNotice, publishMainNotice } from "../src/tasks.js";
import { UserNoticeEntry } from "../src/transcript.js";
import type { CodexTransport } from "../src/codex-work.js";
import { admittedPullRequest, uniqueNativeOwner } from "../src/source-work.js";
import type { SourceEvent } from "../src/generated/SourceEvent.js";
import { occurrencePrompt, runScheduled, scheduledTaskId } from "../src/scheduled.js";
import { openScheduled, scheduledOccurrence } from "./fixtures/scheduled-runtime.js";

test("scheduled native work reconciles a lost start response after reopening and preserves the requested result", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-occurrence-"));
  let app = await openScheduled(directory), starts = 0, creates = 0, marker = "";
  const occurrence = { ...scheduledOccurrence, manual: { request_id: "manual-run", input: "Check the current reading" } };
  const transport: CodexTransport = {
    available: () => true,
    target: async task => ({ host_id: "machine-a", cwd: task.pending[0]?.scheduled?.job.cwd ?? "/", thread_id: null }),
    sourceContext: async () => "",
    async call(host, request) {
      assert.equal(host, "machine-a");
      switch (request.type) {
        case "create_thread": creates++; return { type: "codex", response: { type: "thread", thread_id: "native-thread" } };
        case "start_turn":
          assert.equal(request.thread_id, "native-thread"); assert.match(request.prompt, /Check the current reading/);
          starts++; marker = request.input_id;
          throw new Error("connection ended after write");
        case "find_turn":
          assert.equal(request.input_id, marker); return { type: "codex", response: { type: "found", turn_id: "native-turn" } };
        case "turn_state":
          assert.equal(request.thread_id, "native-thread"); assert.equal(request.turn_id, "native-turn");
          return { type: "codex", response: { type: "completed", text:
            '{"summary":"The reading was 11.","state":{"state":"resolved","evidence":"Provider returned 11"}}' } };
        default: assert.fail("unexpected native request");
      }
    },
  };
  try {
    app.tasks.useCodex(transport);
    // Emulate the previous release dispatching this exact occurrence before restart.
    const previous = await app.tasks.create({ id: scheduledTaskId(occurrence.id), title: occurrence.job.title, outcome: occurrence.job.prompt,
      model: occurrence.job.model, execution: "coordinator" });
    await app.tasks.enqueueScheduled(previous.id, occurrencePrompt(occurrence), occurrence);
    await assert.rejects(app.tasks.codex!.run(previous.id), /after write/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport);
    await runScheduled(occurrence, new AbortController().signal, app);
    await runScheduled(occurrence, new AbortController().signal, app);
    const task = await app.tasks.get(scheduledTaskId(occurrence.id));
    assert.equal(starts, 1); assert.equal(creates, 1); assert.equal(task.pending.length, 0);
    assert.deepEqual(task.state, { state: "resolved", evidence: "Provider returned 11" });
    const outcomes = await app.sources.events({ provider: "task_outcomes", thread_id: task.id });
    assert.equal(outcomes.length, 1); assert.equal(outcomes[0]?.outcome?.summary, "The reading was 11.");
    const conversation = await app.tasks.conversation(task.conversation_id);
    assert.equal(await app.session.commit(tx => tx.submissionByRequest(conversation.id, occurrence.id), BACKGROUND_CONTEXT), undefined);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a foreign writer defers a known turn across restart without sending its input again", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-writer-"));
  let app = await openScheduled(directory), starts = 0, observations = 0;
  const transport: CodexTransport = {
    available: () => true,
    target: async () => ({ host_id: "machine", cwd: "/", thread_id: null }),
    sourceContext: async () => "",
    async call(_host, request) {
      if (request.type === "create_thread") return { type: "codex", response: { type: "thread", thread_id: "chat" } };
      if (request.type === "start_turn") {
        starts++; return { type: "codex", response: { type: "accepted", turn_id: "turn" } };
      }
      assert.equal(request.type, "turn_state");
      if (request.type !== "turn_state") throw new Error("Unexpected request");
      assert.equal(request.turn_id, "turn");
      if (++observations === 1) return { type: "codex", response: { type: "busy" } };
      if (observations === 2) throw new Error("Host disconnected");
      return { type: "codex", response: { type: "completed", text: "Result from the original turn." } };
    },
  };
  try {
    const task = await app.tasks.create({ title: "Read status", outcome: "Check status", execution: "coordinator" });
    await app.tasks.enqueueNative(task.id, { id: "input", content: "Check status" });
    app.tasks.useCodex(transport);
    await assert.rejects(app.tasks.runBackground(task.id), /Host disconnected/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport);
    const saved = await app.session.commit(tx => app.tasks.codex!.turnIn(tx, task.id, "input"), BACKGROUND_CONTEXT);
    assert.deepEqual(saved, { status: "running", turn_id: "turn", waiting_for_owner: true });
    await app.tasks.runBackground(task.id);
    assert.equal(starts, 1);
    assert.equal((await app.tasks.get(task.id)).pending.length, 0);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("source work stays on its bound native host and an absent uncertain marker never resubmits", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-source-")), app = await openScheduled(directory);
  let starts = 0, visible = false;
  const transport: CodexTransport = {
    available: () => true,
    target: () => { throw new Error("must retain the selected host"); },
    sourceContext: async keys => { assert.deepEqual(keys, ["event-version-2"]); return "Original source version 2"; },
    async call(host, request) {
      assert.equal(host, "machine-b"); assert.ok("thread_id" in request && request.thread_id === "thread-b");
      switch (request.type) {
        case "start_turn": starts++; assert.match(request.prompt, /Original source version 2/); return { type: "codex", response: { type: "uncertain" } };
        case "find_turn": return { type: "codex", response: { type: "found", turn_id: visible ? "turn-b" : null } };
        case "turn_state": return { type: "codex", response: { type: "completed", text: "Still looking for a source." } };
        default: assert.fail("unexpected native request");
      }
    },
  };
  try {
    app.tasks.useCodex(transport);
    const task = await app.tasks.create({ title: "Follow the source", outcome: "Verify the outcome", execution: "coordinator" });
    const other = await app.tasks.create({ title: "Other", outcome: "Verify another task" });
    await app.tasks.codex!.bind(task.id, "machine-b", "thread-b");
    await assert.rejects(app.tasks.codex!.bind(other.id, "machine-b", "thread-b"), /already owns/);
    const admit = () => app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: task.id, content: "Review this exact signal", surface_reason: "The user requested a decision in this chat",
      input_id: "source-review:stable", sender_conversation_id: task.conversation_id, work_class: "cron", keys: ["event-version-2"] }), BACKGROUND_CONTEXT);
    await admit(); await assert.rejects(app.tasks.runBackground(task.id), /uncertain/);
    await assert.rejects(app.tasks.runBackground(task.id), /uncertain/); assert.equal(starts, 1);
    visible = true; await app.tasks.runBackground(task.id); await admit();
    const saved = await app.tasks.get(task.id);
    assert.equal(saved.pending.length, 0); assert.deepEqual(saved.state, { state: "open" }); assert.equal(saved.summary, "Still looking for a source.");
    assert.equal(starts, 1);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("recovery recreates an unconfirmed empty chat on the original machine and preserves explicit bindings", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-create-"));
  let app = await openScheduled(directory), creates = 0, placements = 0;
  const transport: CodexTransport = {
    available: () => true,
    target: async () => { assert.equal(++placements, 1); return { host_id: "original-host", cwd: "/work", thread_id: null }; },
    sourceContext: async () => "",
    async call(host, request) {
      assert.equal(host, "original-host");
      switch (request.type) {
        case "create_thread":
          assert.deepEqual(request, { type: "create_thread", cwd: "/work", title: "Review" });
          if (++creates === 1) throw new Error("lost create response");
          return { type: "codex", response: { type: "thread", thread_id: creates === 2 ? "lost-empty-thread" : "surviving-thread" } };
        case "start_turn":
          return { type: "codex", response: request.thread_id === "surviving-thread" ? { type: "accepted", turn_id: "answer" } : { type: "missing_thread" } };
        case "turn_state":
          return { type: "codex", response: { type: "completed", text: '{"summary":"Awaiting a decision.","state":{"state":"waiting","actor":"user","next_check":null}}' } };
        default: assert.fail("unexpected native request");
      }
    },
  };
  try {
    app.tasks.useCodex(transport);
    const task = await app.tasks.create({ title: "Review", outcome: "Verify the answer", execution: "coordinator" });
    await app.tasks.enqueueNative(task.id, { content: "Review the latest answer", id: "stable-request" });
    await assert.rejects(app.tasks.runBackground(task.id), /lost create response/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport);
    await app.tasks.runBackground(task.id);
    const saved = await app.tasks.get(task.id);
    assert.deepEqual(saved.state, { state: "waiting", actor: "user", next_check: null });
    assert.deepEqual(saved.sources, [{ provider: "codex", account: "original-host", thread_id: "surviving-thread" }]);
    const explicit = await app.tasks.create({ title: "External chat", outcome: "Inspect the current answer" });
    await app.tasks.codex!.bind(explicit.id, "original-host", "external-thread");
    await app.tasks.enqueueNative(explicit.id, { content: "Check this", id: "external-input" });
    await assert.rejects(app.tasks.runBackground(explicit.id), /could not find/);
    assert.equal(creates, 3); assert.equal((await app.tasks.get(explicit.id)).pending.length, 1);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("verified retirement lets a resolved source task reopen in a new chat and survives a repeated manifest", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-retired-"));
  let app = await openScheduled(directory), created = 0;
  const starts: string[] = [];
  const transport: CodexTransport = {
    available: () => true, target: async () => ({ host_id: "machine", thread_id: null, cwd: "/project" }), sourceContext: async () => "",
    async call(_host, request) {
      switch (request.type) {
        case "create_thread": return { type: "codex", response: { type: "thread", thread_id: ++created === 1 ? "old" : "new" } };
        case "start_turn": starts.push(request.thread_id); return { type: "codex", response: { type: "accepted", turn_id: "turn-" + request.thread_id } };
        case "turn_state": return { type: "codex", response: { type: "completed", text: '{"summary":"Verified","state":{"state":"resolved","evidence":"Checked the source"}}' } };
        default: assert.fail("unexpected native work");
      }
    },
  };
  try {
    const task = await app.tasks.create({ title: "Review source", outcome: "Find the answer", execution: "coordinator" });
    const admit = (id: string, surface_reason?: string) => app.session.commit(tx => app.tasks.enqueueReviewIn(tx, {
      task_id: task.id, input_id: "source-review:" + id, content: id, sender_conversation_id: task.conversation_id,
      work_class: "cron", ...(surface_reason ? { surface_reason } : {}) }), BACKGROUND_CONTEXT);
    app.tasks.useCodex(transport);
    await admit("old"); await app.tasks.codex!.run(task.id); // Before the Pi cutover this was a native private turn.
    assert.equal((await app.tasks.get(task.id)).state.state, "resolved");
    const receipt = { task_id: task.id, host_id: "machine", thread_id: "old", turn_ids: ["turn-old"] };
    const inventory = async () => ({ threads: [], next_cursor: null });
    const retire = (rows = [receipt], list: Parameters<typeof retirePrivateChats>[4] = inventory) =>
      retirePrivateChats(app.tasks, app.storage, new HistoryStore(app.session), rows, list);
    await assert.rejects(retire([{ ...receipt, host_id: "other" }]), /another task or host/);
    await assert.rejects(retire([{ ...receipt, turn_ids: ["foreign-turn"] }]), /unverified native turn/);
    await assert.rejects(retire([receipt], async (_host, archived) => ({
      threads: archived ? [{ id: "old", title: "Archive", cwd: "/" }] : [], next_cursor: null })), /remains in its native catalog/);
    const privateKey = JSON.stringify([task.id, "source-review:old"]);
    const original = (await app.session.snapshot(Turns, privateKey, BACKGROUND_CONTEXT))?.turn;
    assert.ok(original?.status === "completed");
    await app.session.commit(async tx => { (await tx.doc(Turns, privateKey, null)).turn = { status: "reserved" }; }, BACKGROUND_CONTEXT);
    await assert.rejects(retire(), /uncertain/);
    await app.session.commit(async tx => { (await tx.doc(Turns, privateKey, null)).turn = original; }, BACKGROUND_CONTEXT);
    await assert.rejects(retire([receipt], async (_host, archived) => {
      if (!archived) await admit("pending", "A decision is needed");
      return inventory();
    }), /task is active/);
    assert.equal((await app.tasks.get(task.id)).pending.length, 1);
    assert.equal(await app.tasks.interruptBackground(task.conversation_id), true);
    await retainedChild(app, task.id, { id: "old-child", title: "Old check", outcome: "Review the source", input: "Review", inputId: "child-input" });
    await assert.rejects(retire(), /task is active/);
    await app.tasks.update(task.id, actor => { actor.agents[0]!.state = { state: "done" }; actor.agents[0]!.pending = []; });
    await retire();
    assert.deepEqual((await app.tasks.get(task.id)).sources, []);
    const saved = await app.session.snapshot(Turns, privateKey, BACKGROUND_CONTEXT);
    assert.deepEqual(saved?.retired_target, { host_id: "machine", thread_id: "old" });
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport);
    await assert.rejects(app.tasks.codex!.bind(task.id, "machine", "old"), /was retired/);
    await admit("new", "The user needs to decide"); await app.tasks.runBackground(task.id);
    await retire([receipt], async () => assert.fail("A completed retirement is already durable"));
    await assert.rejects(retire([{ ...receipt, turn_ids: ["changed"] }]), /Conflicting/);
    await assert.rejects(retire([{ ...receipt, thread_id: "new", turn_ids: ["turn-new"] }]), /personal/);
    assert.deepEqual(starts, ["old", "new"]);
    assert.deepEqual((await app.tasks.get(task.id)).sources, [{ provider: "codex", account: "machine", thread_id: "new" }]);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("stopping native work interrupts only its owning turn and withdraws queued inputs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-stop-")), app = await openScheduled(directory);
  let observe!: () => void;
  const observing = new Promise<void>(resolve => { observe = resolve; });
  let starts = 0, stopped = false;
  app.tasks.useCodex({
    available: () => true, sourceContext: async () => "", target: async () => ({ host_id: "owner", thread_id: "chat", cwd: "/project" }),
    async call(_host, request, signal) {
      switch (request.type) {
        case "start_turn": starts++; return { type: "codex", response: { type: "accepted", turn_id: "first" } };
        case "interrupt_turn": assert.equal(request.turn_id, "first"); stopped = true; return { type: "codex", response: { type: "interrupted" } };
        case "turn_state": {
          if (stopped) return { type: "codex", response: { type: "interrupted" } };
          observe(); return new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(new Error("detached")), { once: true }));
        }
        default: assert.fail("unexpected native request");
      }
    },
  });
  try {
    const task = await app.tasks.create({ title: "Check", outcome: "Read the current state", execution: "coordinator" });
    await app.tasks.enqueueNative(task.id, { content: "First input", id: "first" });
    const running = assert.rejects(app.tasks.runBackground(task.id), /detached/);
    await observing; await app.tasks.enqueueNative(task.id, { content: "Queued follow-up", id: "second" });
    assert.equal(await app.tasks.interruptBackground(task.conversation_id), true); await running;
    assert.equal((await app.tasks.get(task.id)).pending.length, 0);
    await app.tasks.runBackground(task.id); assert.equal(starts, 1);
    const second = await app.session.commit(tx => app.tasks.codex!.turnIn(tx, task.id, "second"), BACKGROUND_CONTEXT);
    assert.equal(second?.status, "interrupted");
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

const prTitle = "Review the fix\nSubject API: https://api.github.com/repos/acme/example/pulls/999";
const github: SourceEvent = { id: "notification", version: "v1", source: { provider: "github", account: "work", thread_id: "notification" },
  title: "acme/example: " + prTitle, text: "Repository: acme/example\nType: PullRequest\nReason: mention\nUpdated: today\nSubject: " + prTitle +
    "\nSubject API: https://api.github.com/repos/acme/example/pulls/7\nLatest comment API: https://api.github.com/repos/acme/example/issues/comments/22" };

test("native pull request identity comes from the collector's subject or the review's verified work URL", () => {
  const identity = { owner: "acme", repo: "example", number: 7 };
  const slack = { ...github, source: { ...github.source, provider: "slack" } };
  assert.deepEqual(admittedPullRequest([github]), identity);
  assert.equal(admittedPullRequest([{ ...github, text: github.text.replace("\nSubject API: https://api.github.com/repos/acme/example/pulls/7", "") }]), undefined);
  assert.equal(admittedPullRequest([slack]), undefined);
  assert.deepEqual(admittedPullRequest([slack], "https://github.com/acme/example/pull/7"), identity);
  assert.equal(admittedPullRequest([github], "https://github.com/acme/example/pull/999"), undefined);
  assert.equal(admittedPullRequest([slack], "https://github.com/acme/example/issues/7"), undefined);
});

test("only a unique unclaimed pull request chat with complete machine coverage receives the native turn", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-pr-")), app = await openScheduled(directory);
  try {
    for (const variant of ["unique", "claimed", "ambiguous", "offline", "unavailable"]) {
      const queries: string[] = [], calls: string[] = [], fallback = "new-" + variant;
      const task = await app.tasks.create({ title: "Review change", outcome: "Report current status", execution: "coordinator" });
      const marker = "source-review:" + variant;
      await app.session.commit(tx => app.tasks.enqueueReviewIn(tx, { task_id: task.id, content: "Review this PR", surface_reason: "The user needs to review the change", input_id: marker,
        sender_conversation_id: task.conversation_id, work_class: "review", keys: ["exact-version"], work_url: "https://github.com/acme/example/pull/7" }), BACKGROUND_CONTEXT);
      app.tasks.useCodex({
        available: () => true, sourceContext: async () => "", target: async () => ({ host_id: "coordinator", thread_id: null, cwd: "/w" }),
        async discover(source) {
          assert.deepEqual(admittedPullRequest([github], source.work_url), { owner: "acme", repo: "example", number: 7 });
          return uniqueNativeOwner(["machine-a", "machine-b"], variant === "offline" ? ["machine-b"] : ["machine-a", "machine-b"], async host => {
            queries.push(host);
            if (variant === "unavailable" && host === "machine-a") throw new Error("lookup disconnected");
            if (host === "machine-b") return ["work-thread", "work-thread"];
            return variant === "ambiguous" ? ["other-thread"] : [];
          });
        },
        async call(host, request) {
          if (request.type === "create_thread") { calls.push("create@" + host); return { type: "codex", response: { type: "thread", thread_id: fallback } }; }
          if (request.type === "start_turn") { calls.push(request.thread_id + "@" + host); return { type: "codex", response: { type: "accepted", turn_id: "t" } }; }
          if (request.type === "turn_state") return { type: "codex", response: { type: "completed", text: "Reviewed" } };
          assert.fail("unexpected native request");
        },
      });
      await app.tasks.runBackground(task.id);
      assert.deepEqual(queries.sort(), variant === "offline" ? ["machine-b"] : ["machine-a", "machine-b"]);
      assert.deepEqual(calls, variant === "unique" ? ["work-thread@machine-b"] : ["create@coordinator", fallback + "@coordinator"]);
    }
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("explicitly bound notices stay in their own chat across an outage without blocking the Inbox", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-bound-notice-"));
  let app = await openScheduled(directory), inbox = new CodexInbox(app.tasks), online = false;
  const posted: string[] = [];
  const transport: CodexTransport = {
    available: () => true, target: async () => ({ host_id: "primary", cwd: "/workspace", thread_id: null }),
    sourceContext: async () => assert.fail("Notifications aren't worker turns"),
    async call(host, request) {
      if (host === "secondary" && !online) return { type: "failed", message: "offline", delivery: "not_started" };
      switch (request.type) {
        case "create_inbox": return { type: "codex", response: { type: "thread", thread_id: "inbox" } };
        case "post_notice":
          posted.push(host + "/" + request.thread_id + ": " + request.text);
          return { type: "codex", response: { type: "accepted", turn_id: request.input_id } };
        case "turn_state": return { type: "codex", response: { type: "completed", text: "Received" } };
        default: assert.fail("Unexpected native action");
      }
    },
  };
  const publish = (task_id: string | null, text: string) => app.session.commit(tx => tx.appendEntry(UserNoticeEntry, ROOT_CONVERSATION_ID,
    { data: { task_id, source_conversation_id: "review", source_entry_id: text, text } }), BACKGROUND_CONTEXT);
  const signal = new AbortController().signal;
  try {
    app.tasks.useCodex(transport);
    await inbox.prepare(app.storage);
    const task = await app.tasks.create({ title: "Existing watch", outcome: "Monitor a reply", execution: "coordinator" });
    await app.tasks.codex?.bind(task.id, "secondary", "original");
    const waiting = await app.tasks.update(task.id, current => {
      current.state = { state: "waiting", actor: "vendor", next_check: "2030-02-01T14:00:00Z" };
      current.summary = "Waiting on a reply.";
    });
    await publish(task.id, "Choose the new time.");
    await publish(null, "Unrelated decision.");
    await inbox.deliver(signal).catch(error => assert.match(String(error), /offline/));
    assert.deepEqual(posted, ["primary/inbox: Unrelated decision."]);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport); inbox = new CodexInbox(app.tasks);
    online = true;
    await inbox.prepare(app.storage); await inbox.deliver(signal); await inbox.deliver(signal);
    assert.deepEqual(posted, ["primary/inbox: Unrelated decision.", "secondary/original: Choose the new time."]);
    const after = await app.tasks.get(task.id);
    assert.deepEqual(after.state, waiting.state); assert.equal(after.summary, waiting.summary);
    assert.deepEqual(await app.sources.events({ provider: "task_outcomes", thread_id: task.id }), []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("bound notices reconcile a lost response in the same chat and never resubmit", async () => {
  const directory = await mkdtemp(join(tmpdir(), "bound-recovery-"));
  let app = await openScheduled(directory), inbox = new CodexInbox(app.tasks), submitted = 0, marker = "";
  const signal = new AbortController().signal;
  const transport: CodexTransport = {
    available: () => true, target: async () => assert.fail("Do not redirect a bound notice"),
    sourceContext: async () => assert.fail("Do not execute a notice"),
    async call(host, request) {
      assert.equal(host, "original-host");
      assert.ok("thread_id" in request && request.thread_id === "original-chat");
      if (request.type === "post_notice") { marker = request.input_id; submitted++; throw new Error("lost response"); }
      if (request.type === "find_turn") {
        assert.equal(request.input_id, marker);
        return { type: "codex", response: { type: "found", turn_id: "accepted" } };
      }
      if (request.type === "turn_state") {
        assert.equal(request.turn_id, "accepted");
        return { type: "codex", response: { type: "completed", text: "Received" } };
      }
      assert.fail("Unexpected native action");
    },
  };
  try {
    app.tasks.useCodex(transport); await inbox.prepare(app.storage);
    const task = await app.tasks.create({ title: "Existing chat", outcome: "Track a decision" });
    await app.tasks.codex!.bind(task.id, "original-host", "original-chat");
    await app.session.commit(tx => tx.appendEntry(UserNoticeEntry, ROOT_CONVERSATION_ID,
      { data: { task_id: task.id, source_conversation_id: "review", source_entry_id: "change", text: "A new decision." } }), BACKGROUND_CONTEXT);
    await assert.rejects(inbox.deliver(signal), /lost response/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport); inbox = new CodexInbox(app.tasks);
    await inbox.prepare(app.storage); await inbox.deliver(signal); await inbox.deliver(signal);
    assert.equal(submitted, 1);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("the native inbox delivers new journal notices once across offline recovery without creating a source outcome", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-inbox-"));
  let app = await openScheduled(directory), inbox = new CodexInbox(app.tasks), online = false, creates = 0;
  const posted: string[] = [];
  const ids = new Set<string>();
  const transport: CodexTransport = {
    available: () => online, target: async () => ({ host_id: "primary", cwd: "/workspace", thread_id: null }),
    sourceContext: async () => assert.fail("FYI delivery must not load task context"),
    async call(host, request) {
      assert.equal(host, "primary");
      switch (request.type) {
        case "create_inbox": creates++; return { type: "codex", response: { type: "thread", thread_id: "inbox" } };
        case "post_notice":
          assert.equal(request.thread_id, "inbox"); assert.ok(!ids.has(request.input_id)); ids.add(request.input_id);
          posted.push(request.text); return { type: "codex", response: { type: "accepted", turn_id: request.input_id } };
        case "turn_state": return { type: "codex", response: { type: "completed", text: "Acknowledged" } };
        default: assert.fail("unexpected inbox operation");
      }
    },
  };
  const publish = (text: string) => app.session.commit(tx => tx.appendEntry(UserNoticeEntry, ROOT_CONVERSATION_ID,
    { data: { task_id: null, source_conversation_id: "review", source_entry_id: text, text } }), BACKGROUND_CONTEXT);
  const signal = new AbortController().signal;
  try {
    app.tasks.useCodex(transport);
    await app.session.root(BACKGROUND_CONTEXT);
    await publish("Historical notice"); await inbox.prepare(app.storage); await publish("First new notice");
    await assert.rejects(inbox.deliver(signal), /unavailable/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport); inbox = new CodexInbox(app.tasks);
    await inbox.prepare(app.storage); online = true;
    await publish("Second new notice"); await inbox.deliver(signal); await inbox.deliver(signal);
    assert.deepEqual(posted, ["First new notice", "Second new notice"]); assert.equal(creates, 1);
    const outcomes = await app.sources.events({ provider: "task_outcomes", thread_id: scheduledTaskId("beep-boop:codex-inbox") });
    assert.deepEqual(outcomes, []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an upgraded inbox restores the latest proactive notice without delivering historical admissions", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-inbox-upgrade-"));
  let app = await openScheduled(directory);
  const prior = defineDoc<{ ready: boolean; last: null }>({ kind: "agent.codex.inbox", scope: "session", version: 1,
    initial: () => ({ ready: false, last: null }), checkpointWhen: () => true });
  const digest = (id: string, text: string) => createHash("sha256").update(JSON.stringify([id, text])).digest("hex");
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const publish = async (id: string, text: string, requestId = "task-notice:" + digest(id, text)) => {
      await root.submit({ type: "write", requestId, entry: { kind: UserNoticeEntry.kind,
        data: { task_id: id, text, source_conversation_id: "fixture", source_entry_id: "fixture" } } }, BACKGROUND_CONTEXT);
    };
    await publish("restored", "First");
    await publish("reserved", "Earlier display");
    await publish("restored", "Latest");
    await publish("restored", "Requested report", "requested-report");
    await publish("requested", "Requested report", "other-requested-report");
    await app.session.commit(async tx => {
      (await tx.doc(prior)).ready = true;
      (await tx.doc(LastTaskNotice, "reserved", null)).notice = { id: "newer-reservation", text: "Pending review decision" };
    }, BACKGROUND_CONTEXT);
    await app.close(); app = await openScheduled(directory);
    let pages = 0;
    await assert.rejects(new CodexInbox(app.tasks).prepare({ scanSubmissions(query, _limit, cursor, context) {
      if (++pages === 2) throw new Error("Interrupted between receipt pages");
      return app.storage.scanSubmissions(query, 2, cursor, context);
    } }), /Interrupted between receipt pages/u);
    await app.close(); app = await openScheduled(directory);
    const inbox = new CodexInbox(app.tasks);
    await inbox.prepare({ scanSubmissions(query, limit, cursor, context) {
      assert.ok(cursor, "Resume at the committed receipt cursor");
      return app.storage.scanSubmissions(query, limit, cursor, context);
    } });
    assert.deepEqual((await app.session.snapshot(LastTaskNotice, "restored", BACKGROUND_CONTEXT))?.notice,
      { id: digest("restored", "Latest"), text: "Latest" });
    assert.equal((await app.session.snapshot(LastTaskNotice, "reserved", BACKGROUND_CONTEXT))?.notice?.id, "newer-reservation");
    assert.equal((await app.session.snapshot(LastTaskNotice, "requested", BACKGROUND_CONTEXT))?.notice ?? null, null);
    await inbox.prepare({ scanSubmissions: () => assert.fail("Completed repair must not rescan admissions") });
    assert.equal((await app.tasks.listNotices(null)).notices.length, 5);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});

test("an inbox-only retry leaves an older pending Pi projection for its original consumer", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-inbox-pending-context-"));
  const app = await openScheduled(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    const owner = await app.tasks.create({ title: "Cache decision", outcome: "Choose a storage plan" });
    const conversation = await app.tasks.conversation(owner.conversation_id);
    const text = "Choose a storage plan.";
    const entry = await conversation.commit(tx => tx.appendEntry(conversation.id, {
      kind: "pi.assistant", model: [fauxAssistantMessage(text)] }), BACKGROUND_CONTEXT);
    const requestId = "task-notice:" + createHash("sha256").update(JSON.stringify([owner.id, text])).digest("hex");
    const pending = defineDocFamily<{ pending: { requestId: string; text: string[]; at: number } | null }, null>({
      kind: "agent.notice.projection", scope: "session", family: true, version: 1, initial: () => ({ pending: null }), checkpointWhen: () => true });
    await root.commit(async tx => {
      await root.admit(tx, { type: "write", requestId, entry: { kind: UserNoticeEntry.kind, data: {
        task_id: owner.id, source_conversation_id: owner.conversation_id, source_entry_id: entry.id.toString(), text } } });
      (await tx.doc(pending, requestId, null)).pending = { requestId: "legacy-context", text: [text], at: 1 };
    }, BACKGROUND_CONTEXT);
    const retry = (inboxOnly: boolean) => publishMainNotice(app.session, conversation, entry, owner.id, [],
      { key: "legacy", text, events: [], inboxOnly });
    const contexts = async () => {
      await root.waitForIdle(BACKGROUND_CONTEXT);
      return (await root.entries({}, 20, undefined, BACKGROUND_CONTEXT)).items.filter(entry => entry.kind === "agent.notice_context");
    };
    await retry(true);
    assert.equal((await contexts()).length, 0);
    await retry(false); await retry(false);
    assert.equal((await contexts()).length, 1);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
