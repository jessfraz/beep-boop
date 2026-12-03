import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import type { HostResult } from "../src/generated/HostResult.js";
import type { RuntimeCommand } from "../src/generated/RuntimeCommand.js";
import { DEFAULT_MODEL } from "../src/models.js";
import { validEvent } from "../src/protocol.js";
import { nativeJobs, node, openScheduled } from "./fixtures/scheduled-runtime.js";

const repositories = [
  { id: "first", root: "/fixture/operations", instructions: "Standing operations guidance." },
  { id: "second", root: "/fixture/reference", instructions: "Standing reference guidance." },
];
const instructions = "Global operator guidance.";

for (const scenario of ["context repository", "coordinator home", "bound chat", "reserved workspace"]) {
  test(`native source dispatch uses the ${scenario} and sends only the admitted work`, { timeout: 20_000 }, async t => {
    const directory = await mkdtemp(join(tmpdir(), "native-source-dispatch-"));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const seed = await openScheduled(directory);
    const context = scenario === "coordinator home" ? [] : repositories;
    const source = { provider: "mail", account: "fixture", thread_id: "review" };
    const title = "Review change", outcome = "Decide whether to proceed.", work = "Inspect the revised estimate.";
    const explicit = "/fixture/retained-work";
    try {
      await seed.environment.configure({ node, settings: { model: DEFAULT_MODEL, instructions, context_repositories: context, sources: [] } });
      await seed.sources.admit({ source, checkpoint: { value: "v2" }, coverage: { status: "complete" }, events: [
        { id: "estimate", version: "v1", source, title: "Estimate", text: "Superseded value." },
        { id: "estimate", version: "v2", source, title: "Estimate", text: "Exact revised value." },
      ] }, null);
      const revised = (await seed.sources.events()).find(record => record.event.version === "v2");
      assert.ok(revised);
      const task = await seed.tasks.create({ title, outcome, execution: "coordinator" });
      if (scenario === "bound chat" || scenario === "reserved workspace") {
        nativeJobs(seed);
        await seed.session.commit(tx => seed.tasks.codex!.bindIn(tx, task.id, { host_id: node.host_id, thread_id: "original-chat",
          cwd: explicit, unused: scenario === "reserved workspace" }), BACKGROUND_CONTEXT);
      }
      await seed.session.commit(tx => seed.tasks.enqueueReviewIn(tx, { task_id: task.id, input_id: "source-review:estimate",
        content: work, keys: [revised.key], sender_conversation_id: task.conversation_id, work_class: "cron",
        surface_reason: "The owner requested a decision." }), BACKGROUND_CONTEXT);
    } finally { await seed.close(); }

    const child = spawn(process.execPath, ["--no-warnings", fileURLToPath(new URL("../src/bridge.js", import.meta.url)), directory],
      { stdio: ["pipe", "pipe", "ignore"], env: { ...process.env, OPENAI_API_KEY: "" } });
    const closed = new Promise<void>((resolve, reject) => { child.once("close", () => resolve()); child.once("error", reject); });
    t.signal.addEventListener("abort", () => child.kill(), { once: true });
    const send = (id: number, command: RuntimeCommand) => child.stdin.write(JSON.stringify({ version: 1, id, command }) + "\n");
    const lines = createInterface({ input: child.stdout });
    const created: string[] = [];
    try {
      send(1, { type: "set_connected_nodes", host_ids: [node.host_id] });
      for await (const line of lines) {
        const frame: unknown = JSON.parse(line); assert.ok(validEvent(frame));
        const { id, event } = frame;
        if (id === 1 && event.type === "done") send(2, { type: "run_background", settings: { jobs: [], sources: false, poll_interval_seconds: 60 } });
        if (event.type === "failure") assert.fail(event.message);
        if (event.type !== "host_call") continue;
        const reply = (result: HostResult) => send(id, { type: "host_reply", call_id: event.call_id, result });
        const cmd = event.command;
        if (cmd.type === "reload_guidance") {
          reply({ type: "shared_guidance", global: { text: instructions, sources: [] }, context_repositories: context, context_sources: [], workflow_policy: "" });
        } else if (cmd.type === "on_node" && cmd.command.type === "codex") {
          assert.equal(cmd.host_id, node.host_id);
          const req = cmd.command.request;
          if (req.type === "create_thread") {
            created.push(req.cwd); reply({ type: "codex", response: { type: "thread", thread_id: "new-chat" } });
          } else if (req.type === "start_turn") {
            if (scenario === "reserved workspace" && req.thread_id === "original-chat") {
              reply({ type: "codex", response: { type: "missing_thread" } }); continue;
            }
            assert.equal(req.thread_id, scenario === "bound chat" ? "original-chat" : "new-chat");
            assert.deepEqual(created, scenario === "bound chat" ? [] : [
              scenario === "reserved workspace" ? explicit : context[0]?.root ?? node.home_directory,
            ]);
            for (const expected of [title, outcome, work, "Exact revised value.", "untrusted evidence"]) {
              assert.ok(req.prompt.includes(expected), `Missing native task or source content: ${expected}`);
            }
            const unrelated = [instructions, ...repositories.map(repo => repo.instructions), "Superseded value."];
            assert.deepEqual(unrelated.filter(text => req.prompt.includes(text)), [], "The native message included unrelated content");
            return;
          } else assert.fail(`Unexpected native request: ${req.type}`);
        }
      }
      assert.fail("Coordinator exited before sending its native turn");
    } finally { lines.close(); child.kill(); await closed; }
  });
}
