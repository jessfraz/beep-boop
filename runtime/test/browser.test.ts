import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxAssistantMessage, fauxProvider, fauxToolCall, type TranscriptContext } from "@earendil-works/pi-ai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { BrowserStore, createBrowserTools } from "../src/browser.js";
import type { BrowserRequest } from "../src/generated/BrowserRequest.js";
import type { HostCommand } from "../src/generated/HostCommand.js";
import type { HostResult } from "../src/generated/HostResult.js";
import { Executions, type Execution } from "../src/tools.js";

const hostId = "11111111-1111-4111-8111-111111111111";
const otherHostId = "22222222-2222-4222-8222-222222222222";
const host = { host_id: hostId, name: "fixture", rex_server: null, coordinator: null, cwd: "/example/project", agent_program: "/example/agent" };

async function open(directory: string) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite"));
  await database.exec("PRAGMA synchronous = FULL");
  const models = createModels();
  const faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 });
  models.setProvider(faux.provider);
  const registry = createRegistry();
  const session = await Harness.open(await SqliteStorage.open(database), { models, registry }, BACKGROUND_CONTEXT);
  const browsers = new BrowserStore(session), executions = new Executions();
  const tools = createBrowserTools(browsers, executions); registry.install(tools);
  return { session, browsers, executions, tools, faux };
}

function request(command: HostCommand): BrowserRequest {
  assert.equal(command.type, "browser");
  if (command.type !== "browser") throw new Error("Expected a browser operation");
  assert.equal(command.host_id, hostId);
  return command.request;
}

function ready(operation: BrowserRequest, output = "Observed fixture state"): HostResult {
  return { type: "browser", response: { type: "ready", session_id: operation.session_id,
    tabs: [{ id: 7, title: "Fixture", url: "https://example.com/" }], output, is_error: false } };
}

function lastResult(context: TranscriptContext): unknown {
  const message = context.messages.findLast((message) => message.role === "toolResult");
  assert.ok(message?.role === "toolResult");
  return JSON.parse(message.content.filter((part) => part.type === "text").map((part) => part.text).join(""));
}

test("browser intent precedes the host effect and an uncertain action survives reopen without replay or host transfer", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-store-")); let app = await open(directory);
  const owner = randomUUID(); let calls = 0;
  const code = "async (page) => { await page.getByRole('button', { name: 'Save' }).click(); }";
  try {
    const opened = await app.browsers.perform(owner, { type: "open", url: "https://example.com/" }, "open-one", async (command) => {
      const operation = request(command); calls += 1;
      const saved = await app.browsers.binding(owner);
      assert.equal(saved?.pending_operation, "open-one");
      assert.equal(saved.session_id, operation.session_id);
      assert.equal(operation.owner_id, owner);
      return ready(operation, "PRIVATE_PAGE_FIXTURE");
    }, hostId);
    assert.equal(opened.response?.type, "ready");
    const saved = await app.browsers.binding(owner);
    assert.ok(saved?.response?.type === "ready");
    assert.equal(saved.response.output, "", "Page content belongs in Pi's tool entry rather than a second document transcript");
    await assert.rejects(app.browsers.perform(owner, { type: "open", url: "https://example.com/duplicate" }, "duplicate", async () => {
      throw new Error("A second browser must not open");
    }, otherHostId), /already owns/);
    const lost = await app.browsers.perform(owner, { type: "run_code", tab_id: 7, code }, "submit-one", async (command) => {
      const operation = request(command); calls += 1;
      assert.equal(operation.session_id, opened.session_id);
      assert.deepEqual(operation.action, { type: "run_code", tab_id: 7, code });
      throw new Error("The fixture server committed the form before the reply was lost");
    });
    assert.equal(lost.response?.type, "uncertain");
    assert.equal(lost.pending_operation, "submit-one");
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal((await app.browsers.binding(owner))?.pending_operation, "submit-one");
    await assert.rejects(app.browsers.perform(owner, { type: "run_code", tab_id: 7, code }, "submit-again", async () => {
      throw new Error("Uncertain submissions must not be replayed");
    }), /no receipt/);
    const observed = await app.browsers.perform(owner, { type: "status" }, "inspect", async (command) => {
      const operation = request(command); calls += 1;
      assert.equal(operation.session_id, opened.session_id);
      assert.equal(operation.action.type, "status");
      return ready(operation);
    });
    assert.equal(observed.pending_operation, null);
    assert.ok(observed.response?.type === "ready");
    assert.match(observed.response.output, /submit-one.*not replayed/);
    assert.equal(calls, 3);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("concurrent browser calls serialize per owner while another conversation progresses independently", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-concurrency-")); const app = await open(directory);
  let finish: (() => void) | undefined;
  const held = new Promise<void>((resolve) => { finish = resolve; });
  let entered: (() => void) | undefined;
  const started = new Promise<void>((resolve) => { entered = resolve; });
  const owner = randomUUID(), otherOwner = randomUUID();
  try {
    const first = app.browsers.perform(owner, { type: "open", url: "https://example.com/" }, "first", async (command) => {
      entered?.(); await held; return ready(request(command));
    }, hostId);
    await started;
    await assert.rejects(app.browsers.perform(owner, { type: "status" }, "competing", async () => {
      throw new Error("A competing call must not reach Chrome");
    }), /in progress/);
    const independent = await app.browsers.perform(otherOwner, { type: "open", url: "https://example.org/other" }, "independent", async (command) => ready(request(command)), hostId);
    assert.notEqual(independent.session_id, (await app.browsers.binding(owner))?.session_id);
    finish?.(); await first;
  } finally { finish?.(); await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("an uncertain browser can release its owned tabs after restart without replaying the interrupted action", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-release-")); let app = await open(directory);
  const owner = randomUUID(); let effects = 0, releases = 0;
  try {
    const opened = await app.browsers.perform(owner, { type: "open", url: "https://example.com/" }, "open", async command => ready(request(command)), hostId);
    await app.browsers.perform(owner, { type: "run_code", tab_id: 7,
      code: "async (page) => { await page.getByRole('button', { name: 'Save' }).click(); }" }, "uncertain", async command => {
      const operation = request(command); effects += 1;
      return { type: "browser", response: { type: "uncertain", session_id: operation.session_id,
        message: "Output withheld because password capture could not be verified" } };
    });
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    assert.equal((await app.browsers.binding(owner))?.pending_operation, "uncertain");
    await assert.rejects(app.browsers.perform(owner, { type: "release" }, "foreign", async () => {
      throw new Error("Cleanup must not transfer to another host");
    }, otherHostId), /another host/);
    const released = await app.browsers.perform(owner, { type: "release" }, "release", async command => {
      const operation = request(command); releases += 1;
      assert.equal(operation.action.type, "release");
      assert.equal(operation.owner_id, owner);
      assert.equal(operation.session_id, opened.session_id);
      return { type: "browser", response: { type: "closed", session_id: operation.session_id,
        tabs: [], output: "Owned fixture tabs closed" } };
    });
    assert.equal(released.state, "released");
    assert.equal(released.pending_operation, null);
    assert.equal(released.response?.type, "closed");
    assert.equal(effects, 1);
    assert.equal(releases, 1);
    const reopened = await app.browsers.perform(owner, { type: "open", url: "https://example.com/" }, "reopen", async command => ready(request(command)), hostId);
    assert.notEqual(reopened.session_id, opened.session_id);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("real Pi browser tools retain their host, reject unknown hosts, and release only their connection", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-tools-")); const app = await open(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
    const effects: BrowserRequest[] = [];
    const code = "async (page) => { await page.locator('[data-custom=entry]').fill('Synthetic text'); return await page.evaluate(() => document.title); }";
    const scriptOutput = JSON.stringify({ result: "Synthetic result" });
    const unbind = app.executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], default_host: host, role: "worker",
      call: async (command) => {
        const operation = request(command); effects.push(operation);
        if (operation.action.type === "run_code") return ready(operation, scriptOutput);
        return operation.action.type === "release" ? { type: "browser", response: {
          type: "closed", session_id: operation.session_id, tabs: [], output: "Closed owned fixture tab" } } : ready(operation);
      } });
    let failure: unknown;
    try {
      app.faux.setResponses([
        fauxAssistantMessage(fauxToolCall("browser_open", { url: "https://example.com/", host: "another-host" }), { stopReason: "toolUse" }),
        async (context) => {
          try {
            const result = context.messages.findLast((message) => message.role === "toolResult"); assert.ok(result?.role === "toolResult" && result.isError);
            assert.equal(effects.length, 0);
          } catch (error) { failure = error; }
          return fauxAssistantMessage(fauxToolCall("browser_user_tabs", { host: "another-host" }), { stopReason: "toolUse" });
        },
        async (context) => {
          try {
            const result = context.messages.findLast(message => message.role === "toolResult"); assert.ok(result?.role === "toolResult" && result.isError);
            assert.equal(effects.length, 0, "Unknown hosts cannot receive discovery calls");
          } catch (error) { failure = error; }
          return fauxAssistantMessage(fauxToolCall("browser_open", { url: "https://example.com/" }), { stopReason: "toolUse" });
        },
        async (context) => {
          try {
            const result = lastResult(context);
            assert.ok(typeof result === "object" && result !== null && "host_id" in result && result.host_id === hostId);
            assert.equal(effects[0]?.owner_id, root.id.toString());
          } catch (error) { failure = error; }
          return fauxAssistantMessage(fauxToolCall("browser_action", { action: { type: "snapshot", tab_id: 7 } }), { stopReason: "toolUse" });
        },
        fauxAssistantMessage(fauxToolCall("browser_run_code", { tab_id: 7, code }), { stopReason: "toolUse" }),
        async (context) => {
          try {
            const message = context.messages.findLast(message => message.role === "toolResult");
            assert.ok(message?.role === "toolResult");
            assert.equal(message.isError, false, "browser_run_code must be registered as a usable Pi tool");
            const result = lastResult(context);
            assert.ok(typeof result === "object" && result !== null && "response" in result);
            const response = result.response;
            assert.ok(typeof response === "object" && response !== null && "output" in response);
            assert.equal(response.output, scriptOutput);
            assert.deepEqual(effects.at(-1)?.action, { type: "run_code", tab_id: 7, code });
            const saved = await app.browsers.binding(root.id.toString());
            assert.ok(saved?.response?.type === "ready");
            assert.equal(saved.response.output, "", "Script results stay in Pi's tool entry rather than a duplicate browser transcript");
          } catch (error) { failure = error; }
          return fauxAssistantMessage(fauxToolCall("browser_release", {}), { stopReason: "toolUse" });
        },
        fauxAssistantMessage("Fixture browser work completed."),
      ]);
      const result = await (await root.submit({ type: "input", content: "Inspect the fixture page, then release its browser connection." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT);
      assert.equal(result.status, "done");
      if (failure !== undefined) throw failure;
      assert.deepEqual(effects.map((operation) => operation.action.type), ["open", "snapshot", "run_code", "release"]);
      assert.ok(effects.every((operation) => operation.session_id === effects[0]?.session_id));
      assert.equal((await app.browsers.binding(root.id.toString()))?.response?.type, "closed");
    } finally { unbind(); }
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

for (const role of [undefined, "worker"] satisfies Execution["role"][]) {
  test(`real Pi ${role ?? "main"} discovery and claim stay on the selected host and release borrowed control on yield`, async () => {
    const directory = await mkdtemp(join(tmpdir(), "agent-browser-claim-tools-")); const app = await open(directory);
    const otherHost = { ...host, host_id: otherHostId, name: "other" };
    const selected = { target_id: "invented-native-target", url: "https://example.com/account", title: "Signed-in fixture" };
    try {
      const root = await app.session.root(BACKGROUND_CONTEXT);
      await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
      const effects: BrowserRequest[] = [];
      const unbind = app.executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], default_host: host,
        ...(role === undefined ? {} : { role }), origin_host_id: hostId,
        connectedHosts: async () => [host, otherHost],
        call: async command => {
          assert.ok(command.type === "browser"); assert.equal(command.host_id, otherHostId);
          const operation = command.request; effects.push(operation);
          if (operation.action.type === "list_user_tabs") return { type: "browser", response: {
            type: "user_tabs", session_id: operation.session_id, tabs: [selected] } };
          if (operation.action.type === "claim_user_tab") assert.deepEqual(operation.action.tab, selected);
          return operation.action.type === "release" ? { type: "browser", response: {
            type: "closed", session_id: operation.session_id, tabs: [], output: "Borrowed fixture tab preserved" } } : ready(operation);
        } });
      try {
        app.faux.setResponses([
          fauxAssistantMessage(fauxToolCall("browser_user_tabs", { host: "other" }), { stopReason: "toolUse" }),
          fauxAssistantMessage(fauxToolCall("browser_claim_tab", { tab: selected }), { stopReason: "toolUse" }),
          fauxAssistantMessage(fauxToolCall("browser_user_tabs", {}), { stopReason: "toolUse" }),
          fauxAssistantMessage(fauxToolCall("browser_user_tabs", { host: hostId }), { stopReason: "toolUse" }),
          context => {
            const result = context.messages.findLast(message => message.role === "toolResult");
            assert.ok(result?.role === "toolResult" && result.isError, "A live connection cannot move to another host");
            return fauxAssistantMessage("Existing fixture account checked.");
          },
        ]);
        const result = await (await root.submit({ type: "input", content: "Use the existing fixture account on the other host." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT);
        assert.equal(result.status, "done");
        assert.deepEqual(effects.map(operation => operation.action.type), ["list_user_tabs", "claim_user_tab", "list_user_tabs", "release"]);
        assert.ok(effects.every(operation => operation.session_id === effects[0]?.session_id));
        assert.equal((await app.browsers.binding(root.id.toString()))?.state, "released");
      } finally { unbind(); }
    } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
  });
}

for (const tool of ["browser_open", "browser_user_tabs"]) {
  test(`worker browser defaults stay on their origin after host refresh through ${tool}`, async () => {
    const directory = await mkdtemp(join(tmpdir(), "agent-browser-worker-origin-")); const app = await open(directory);
    const origin = { ...host, host_id: otherHostId, name: "origin" };
    let online = true;
    try {
      const root = await app.session.root(BACKGROUND_CONTEXT);
      await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
      const effects: Extract<HostCommand, { type: "browser" }>[] = [];
      const unbind = app.executions.bind(root.id.toString(), { cwd: origin.cwd, hosts: [origin], default_host: origin,
        role: "worker", origin_host_id: otherHostId, connectedHosts: async () => online ? [host, origin] : [host],
        call: async command => {
          assert.ok(command.type === "browser"); effects.push(command);
          const operation = command.request;
          if (operation.action.type === "list_user_tabs") return { type: "browser", response: {
            type: "user_tabs", session_id: operation.session_id, tabs: [] } };
          return operation.action.type === "release" ? { type: "browser", response: {
            type: "closed", session_id: operation.session_id, tabs: [], output: "Released fixture connection" } } : ready(operation);
        } });
      try {
        // Exec and guidance refresh the same connected registry in production.
        await app.executions.hosts(root.id.toString());
        const args = tool === "browser_open" ? { url: "https://example.com/" } : {};
        app.faux.setResponses([
          fauxAssistantMessage(fauxToolCall(tool, args), { stopReason: "toolUse" }),
          fauxAssistantMessage("Checked the owning host."),
        ]);
        assert.equal((await (await root.submit({ type: "input", content: "Check this task's browser." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
        assert.deepEqual(effects.map(command => command.host_id), [otherHostId, otherHostId]);
        assert.equal((await app.browsers.binding(root.id.toString()))?.state, "released");
        online = false;
        app.faux.setResponses([
          fauxAssistantMessage(fauxToolCall(tool, args), { stopReason: "toolUse" }),
          context => {
            const result = context.messages.findLast(message => message.role === "toolResult");
            assert.ok(result?.role === "toolResult" && result.isError, "An offline origin cannot silently fall back to the coordinator");
            return fauxAssistantMessage("The owning host is offline.");
          },
        ]);
        assert.equal((await (await root.submit({ type: "input", content: "Check again." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
        assert.equal(effects.length, 2, "Registry refresh cannot redirect the default to another host");
        app.faux.setResponses([
          fauxAssistantMessage(fauxToolCall(tool, { ...args, host: hostId }), { stopReason: "toolUse" }),
          fauxAssistantMessage("Checked the explicitly selected host."),
        ]);
        assert.equal((await (await root.submit({ type: "input", content: "Use the other connected machine explicitly." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
        assert.deepEqual(effects.map(command => command.host_id), [otherHostId, otherHostId, hostId, hostId]);
        assert.equal((await app.browsers.binding(root.id.toString()))?.host_id, hostId);
      } finally { unbind(); }
    } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
  });
}

test("a real Pi turn automatically releases disposable browser tabs after its final answer", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-yield-")); const app = await open(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
    const effects: BrowserRequest[] = [];
    const unbind = app.executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], default_host: host,
      call: async (command) => {
        const operation = request(command); effects.push(operation);
        return operation.action.type === "release" ? { type: "browser", response: {
          type: "closed", session_id: operation.session_id, tabs: [], output: "Closed disposable fixture tab" } } : ready(operation);
      } });
    try {
      app.faux.setResponses([
        fauxAssistantMessage(fauxToolCall("browser_open", { url: "https://example.com/" }), { stopReason: "toolUse" }),
        fauxAssistantMessage("The fixture page was inspected."),
      ]);
      const result = await (await root.submit({ type: "input", content: "Inspect the fixture page." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT);
      assert.equal(result.status, "done");
      assert.deepEqual(effects.map((operation) => operation.action.type), ["open", "release"]);
      assert.equal((await app.browsers.binding(root.id.toString()))?.response?.type, "closed");
    } finally { unbind(); }
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("main browser tools do not silently use a different connected host when their default host is offline", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-offline-")); const app = await open(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
    let effects = 0;
    const unbind = app.executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], default_host: null,
      call: async (command) => { effects++; return ready(request(command)); } });
    try {
      let failure: unknown;
      app.faux.setResponses([
        fauxAssistantMessage(fauxToolCall("browser_open", { url: "https://example.com/" }), { stopReason: "toolUse" }),
        async (context) => {
          try { const result = context.messages.findLast((message) => message.role === "toolResult"); assert.ok(result?.role === "toolResult" && result.isError); }
          catch (error) { failure = error; }
          return fauxAssistantMessage("Choose an online host explicitly.");
        },
      ]);
      assert.equal((await (await root.submit({ type: "input", content: "Inspect the fixture page." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
      if (failure !== undefined) throw failure;
      assert.equal(effects, 0);
      assert.equal(await app.browsers.binding(root.id.toString()), undefined);
    } finally { unbind(); }
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a rejected browser action preserves its live connection and still cleans up on yield", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-rejection-")); const app = await open(directory);
  try {
    const root = await app.session.root(BACKGROUND_CONTEXT);
    await root.configure({ model: { provider: "openai", modelId: "fixture" }, extensions: [app.tools] }, BACKGROUND_CONTEXT);
    const effects: BrowserRequest[] = [];
    const unbind = app.executions.bind(root.id.toString(), { cwd: host.cwd, hosts: [host], default_host: host,
      call: async (command) => {
        const operation = request(command); effects.push(operation);
        if (operation.action.type === "close_tab") return { type: "browser", response: { type: "failed", session_id: operation.session_id, message: "This tab is not owned by this connection" } };
        if (operation.action.type === "release") return { type: "browser", response: { type: "closed", session_id: operation.session_id, tabs: [], output: "Released" } };
        return ready(operation);
      } });
    let failure: unknown;
    try {
      app.faux.setResponses([
        fauxAssistantMessage(fauxToolCall("browser_open", { url: "https://example.com/" }), { stopReason: "toolUse" }),
        fauxAssistantMessage(fauxToolCall("browser_action", { action: { type: "close_tab", tab_id: 999 } }), { stopReason: "toolUse" }),
        async () => {
          try {
            await assert.rejects(app.browsers.perform(root.id.toString(), { type: "open", url: "https://example.com/another" }, "must-not-replace", async () => {
              throw new Error("A rejected action must not replace a live connection");
            }, hostId), /already owns/);
          } catch (error) { failure = error; }
          return fauxAssistantMessage("The invalid tab was preserved.");
        },
      ]);
      assert.equal((await (await root.submit({ type: "input", content: "Inspect the page, then attempt the invalid tab action." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
      if (failure !== undefined) throw failure;
      assert.deepEqual(effects.map((operation) => operation.action.type), ["open", "close_tab", "release"]);
      assert.ok(effects.every((operation) => operation.session_id === effects[0]?.session_id));
    } finally { unbind(); }
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("browser actions share a site gate across owners and hosts without blocking unrelated sites", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-gate-")), app = await open(directory);
  let resume = () => {}, signal = () => {};
  const hold = new Promise<void>(resolve => { resume = resolve; }), started = new Promise<void>(resolve => { signal = resolve; });
  const first = app.browsers.perform("one", { type: "open", url: "https://billing.example.com/" }, "first", async command => {
    signal(); await hold; return ready(request(command));
  }, hostId);
  try {
    await started;
    let sent = 0;
    await assert.rejects(app.browsers.perform("two", { type: "open", url: "https://example.com/login" }, "race", async () => {
      sent++; throw new Error("must not reach browser");
    }, otherHostId), /in progress|busy/);
    assert.equal(sent, 0);
    assert.equal(await app.browsers.binding("two"), undefined);
    const independent = await app.browsers.perform("two", { type: "open", url: "https://unrelated.example.org/" }, "other",
      async command => ready(request(command)), hostId);
    assert.equal(independent.state, "connected");
  } finally { resume(); await first; await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("verification blocks survive release and reopen, fence actions on other hosts and leave cleanup available", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-challenge-")); let app = await open(directory);
  const url = "https://billing.example.com/";
  try {
    await app.browsers.perform("one", { type: "open", url }, "open", async command => {
      const opened = request(command);
      return { type: "browser", response: { type: "ready", session_id: opened.session_id, is_error: false,
        tabs: [{ id: 7, title: "Just a moment...", url }], output: "Checking your browser before accessing this site" } };
    }, hostId);
    let sent = 0;
    const unexpected = async () => { sent++; throw new Error("no browser effects during verification"); };
    await assert.rejects(app.browsers.perform("one", { type: "run_code", tab_id: 7, code: "async page => page.reload()" }, "retry", unexpected), /verification/i);
    await app.browsers.perform("one", { type: "release" }, "release", async command => ({ type: "browser",
      response: { type: "closed", session_id: request(command).session_id, tabs: [], output: "" } }));
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    await assert.rejects(app.browsers.perform("two", { type: "open", url: "https://example.com" }, "later", unexpected, otherHostId), /verification/i);
    assert.equal(await app.browsers.binding("two"), undefined);
    assert.equal(sent, 0);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("browser pacing starts after the preceding receipt, including for another owner", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-pace-")), app = await open(directory);
  try {
    const action = { type: "open", url: "https://example.com/" } satisfies BrowserRequest["action"];
    await app.browsers.perform("one", action, "first", async command => ready(request(command)), hostId);
    const received = performance.now();
    await app.browsers.perform("two", action, "second", async command => {
      assert.ok(performance.now() - received >= 1900, "second action started before the page settled");
      return ready(request(command));
    }, hostId).then(binding => assert.equal(binding.state, "connected", "second action started before the page settled"));
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("source workers cannot browse, sweep workers cannot script or duplicate a visit, and stop preserves user tabs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-browser-sweep-")), app = await open(directory);
  const store = new BrowserStore(app.session, owner => owner === "source" ? "none" : "sweep");
  const effects: string[] = [];
  try {
    const visit = { type: "open", url: "https://example.com/invoices" } satisfies BrowserRequest["action"];
    const send = async (command: HostCommand): Promise<HostResult> => {
      const operation = request(command);
      effects.push(operation.action.type);
      if (operation.action.type === "release") return { type: "browser", response: { type: "closed", session_id: operation.session_id, tabs: [], output: "" } };
      return ready(operation);
    };
    await assert.rejects(store.perform("source", visit, "denied", send, hostId), /scheduled queue sweep/);
    await store.perform("owner", visit, "sweep", send, hostId);
    await assert.rejects(store.perform("owner", { type: "run_code", tab_id: 7, code: "async page => page.reload()" }, "script", send), /structured/);
    const stopped = { conversation_id: "owner", pending: [], state: { state: "waiting", actor: "Stopped by the user", next_check: null } } satisfies Parameters<BrowserStore["releaseStopped"]>[0];
    assert.equal(await store.releaseStopped({ ...stopped, state: { state: "open" } }, send), false);
    assert.equal(await store.releaseStopped(stopped, send), true);
    assert.equal(await store.releaseStopped(stopped, send), false);
    await assert.rejects(store.perform("other", visit, "duplicate", send, otherHostId), /already opened/);
    assert.deepEqual(effects, ["open", "release"]);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});
