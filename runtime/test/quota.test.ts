import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { FakeClock, pump, START } from "./fixtures/background-runtime.js";
import { openScheduled } from "./fixtures/scheduled-runtime.js";
import { fixtureModel } from "./model.js";

const exhausted = () => fauxAssistantMessage("", {
  stopReason: "error", errorMessage: "subscription_sharing_usage_limit_exceeded",
});

test("one account check releases concurrent conversations when quota returns", { timeout: 15_000 }, async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: START });
  const directory = await mkdtemp(join(tmpdir(), "agent-quota-shared-")), clock = new FakeClock();
  const app = await openScheduled(directory, "original", clock);
  let release = () => {};
  try {
    const first = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    const second = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    await app.tasks.inference.configure(first, fixtureModel, {});
    await app.tasks.inference.configure(second, fixtureModel, {});
    const probe = new Promise<void>(resolve => { release = resolve; });
    app.faux.setResponses([exhausted(), async () => { await probe; return fauxAssistantMessage("Capacity returned."); }, fauxAssistantMessage("The other turn finished.")]);
    const firstInput = await first.submit({ type: "input", content: "First request.", requestId: "quota-first" }, BACKGROUND_CONTEXT);
    await pump(async () => app.faux.state.callCount === 1 && (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.some(task => task.state.kind === "sleeping"));
    const secondInput = await second.submit({ type: "input", content: "Second request.", requestId: "quota-second" }, BACKGROUND_CONTEXT);
    await pump(async () => (await app.session.inspect(BACKGROUND_CONTEXT)).tasks.filter(task => task.state.kind === "sleeping").length === 2);
    assert.equal(app.faux.state.callCount, 1);
    clock.advance(3_600_000); t.mock.timers.tick(3_600_000);
    await pump(() => app.faux.state.callCount === 2);
    for (let index = 0; index < 10; index += 1) await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(app.faux.state.callCount, 2, "Only one retained request may check an exhausted account");
    release();
    await pump(async () => (await firstInput.status(BACKGROUND_CONTEXT)).status === "done");
    clock.advance(3_600_000); t.mock.timers.tick(3_600_000);
    await pump(async () => (await secondInput.status(BACKGROUND_CONTEXT)).status === "done");
    assert.equal(app.faux.state.callCount, 3);
  } finally { release(); await app.close(); await rm(directory, { recursive: true, force: true }); }
});
