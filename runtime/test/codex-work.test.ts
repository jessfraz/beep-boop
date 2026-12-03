import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { CodexInbox } from "../src/codex-inbox.js";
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
    context: async () => "Current standing instructions.",
    async call(host, request) {
      assert.equal(host, "machine-a");
      switch (request.type) {
        case "create_thread": creates++; return { type: "codex", response: { type: "thread", thread_id: "native-thread" } };
        case "start_turn":
          assert.equal(request.thread_id, "native-thread"); assert.match(request.prompt, /Check the current reading/);
          assert.match(request.prompt, /Current standing instructions/); starts++; marker = request.input_id;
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
    context: async () => "",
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
    context: async (_task, _input, keys) => { assert.deepEqual(keys, ["event-version-2"]); return "Original source version 2"; },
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
    context: async () => "",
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

test("stopping native work interrupts only its owning turn and withdraws queued inputs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-stop-")), app = await openScheduled(directory);
  let observe!: () => void;
  const observing = new Promise<void>(resolve => { observe = resolve; });
  let starts = 0, stopped = false;
  app.tasks.useCodex({
    available: () => true, context: async () => "", target: async () => ({ host_id: "owner", thread_id: "chat", cwd: "/project" }),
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
        available: () => true, context: async () => "", target: async () => ({ host_id: "coordinator", thread_id: null, cwd: "/w" }),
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

test("the native inbox delivers new journal notices once across offline recovery without creating a source outcome", async () => {
  const directory = await mkdtemp(join(tmpdir(), "codex-inbox-"));
  let app = await openScheduled(directory), inbox = new CodexInbox(app.tasks), online = false, creates = 0;
  const posted: string[] = [];
  const ids = new Set<string>();
  const transport: CodexTransport = {
    available: () => online, target: async () => ({ host_id: "primary", cwd: "/workspace", thread_id: null }),
    context: async () => assert.fail("FYI delivery must not load task context"),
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
    await publish("Historical notice"); await inbox.prepare(); await publish("First new notice");
    await assert.rejects(inbox.deliver(signal), /unavailable/);
    await app.close(); app = await openScheduled(directory); app.tasks.useCodex(transport); inbox = new CodexInbox(app.tasks);
    await inbox.prepare(); online = true;
    await publish("Second new notice"); await inbox.deliver(signal); await inbox.deliver(signal);
    assert.deepEqual(posted, ["First new notice", "Second new notice"]); assert.equal(creates, 1);
    const outcomes = await app.sources.events({ provider: "task_outcomes", thread_id: scheduledTaskId("beep-boop:codex-inbox") });
    assert.deepEqual(outcomes, []);
  } finally { await app.close(); await rm(directory, { recursive: true, force: true }); }
});
