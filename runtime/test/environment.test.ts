import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxProvider } from "@earendil-works/pi-ai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { CoordinatorEnvironment } from "../src/environment.js";
import { ConversationModels } from "../src/models.js";
import { TaskStore } from "../src/tasks.js";
import { createAppTools, Executions, HostRequests } from "../src/tools.js";
import type { AgentNode } from "../src/generated/AgentNode.js";
import type { CoordinatorSettings } from "../src/generated/CoordinatorSettings.js";
import type { MachineSnapshot } from "../src/generated/MachineSnapshot.js";
import { fixtureModel } from "./model.js";

const coordinator: AgentNode = { host_id: "11111111-1111-4111-8111-111111111111", name: "desktop",
  rex_server: null, agent_program: "/nix/store/original/bin/agent", home_directory: "/home/desktop",
  coordinator: "tailscale://100.64.0.10", launch: { state_dir: null, runtime: null,
    config: "/home/desktop/agent.toml", instructions: null, model: null } };
const laptop: AgentNode = { ...coordinator, host_id: "22222222-2222-4222-8222-222222222222", name: "laptop",
  home_directory: "/home/laptop", agent_program: "/nix/store/laptop/bin/agent" };
const settings: CoordinatorSettings = { model: fixtureModel, instructions: "Keep answers brief.",
  context_repositories: [{ id: "operations", root: "/home/desktop/operations", instructions: "Follow the owning playbook." }], sources: [] };
async function open(directory: string) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite"));
  const models = createModels();
  const faux = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 });
  models.setProvider(faux.provider);
  const registry = createRegistry();
  const session = await Harness.open(await SqliteStorage.open(database), { models, registry,
    identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const inference = new ConversationModels(models); const tasks = new TaskStore(session, inference);
  const environment = new CoordinatorEnvironment(session); tasks.useEnvironment(environment);
  const executions = new Executions(); const tools = createAppTools(tasks, executions);
  registry.install(tools.host); registry.install(tools.main);
  return { session, environment, tasks, executions, tools, inference, faux, registry };
}

test("canonical settings and node history survive Pi reopen while online membership does not", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-environment-")); let app = await open(directory);
  try {
    await app.environment.configure({ settings, node: coordinator });
    await app.environment.register(laptop); await app.environment.register(laptop);
    app.environment.setConnected([coordinator.host_id, laptop.host_id]);
    const old = await app.tasks.create({ title: "Existing task", outcome: "Preserve its selected model", model: await app.environment.model(null) });
    const hosts = await app.environment.hosts("/home/laptop/project", laptop.host_id, []);
    assert.deepEqual(hosts.map((host) => [host.name, host.cwd]), [["desktop", "/home/desktop"], ["laptop", "/home/laptop/project"]]);
    const selected = { ...fixtureModel, reasoning: "off" } satisfies typeof fixtureModel;
    await app.environment.configure({ settings: { ...settings, model: selected }, node: coordinator });
    assert.deepEqual(await app.environment.model(null), selected);
    assert.deepEqual(await app.environment.model(fixtureModel), fixtureModel);
    assert.deepEqual((await app.tasks.get(old.id)).model, fixtureModel);
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const reopened = await app.environment.environment();
    assert.equal(reopened.nodes.length, 2); assert.deepEqual(reopened.online_host_ids, []);
    assert.deepEqual(reopened.settings.model, selected);
    assert.deepEqual(await app.environment.hosts("/home/laptop/project", laptop.host_id, hosts), [], "Cached nodes never become executable merely because metadata exists");
    app.environment.setConnected([laptop.host_id]);
    const connected = await app.environment.hosts("/home/laptop/project", laptop.host_id, []);
    const defaultHost = await app.environment.defaultHost(connected);
    assert.equal(defaultHost, null);
    assert.throws(() => app.environment.route({ type: "exec", program: "pwd", args: [], cwd: "/home/laptop/project", timeout_seconds: 1 }, defaultHost), /coordinator execution host is offline/);
    assert.equal(connected[0]?.host_id, laptop.host_id, "The caller can still explicitly target its connected node");
    await assert.rejects(app.environment.register({ ...laptop, host_id: "66666666-6666-4666-8666-666666666666", name: "DESKTOP" }), /one native Rex host/);
    assert.equal((await app.environment.environment()).nodes.length, 2);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("machine refresh probes only online hosts concurrently and preserves sampled values and unknown coverage across SQLite reopen", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-machines-")); let app = await open(directory);
  const sample: MachineSnapshot = { observed_at_ms: 1000, os: "linux", architecture: "x86_64", logical_cpus: 8,
    memory_total_bytes: 32 * 1024 ** 3, memory_available_bytes: 16 * 1024 ** 3, load_average: [1, 0.5, 0.25], tailscale_ip: "100.64.0.10" };
  const server: AgentNode = { ...coordinator, host_id: "33333333-3333-4333-8333-333333333333", name: "server", machine: sample };
  const legacy: AgentNode = { ...coordinator, host_id: "44444444-4444-4444-8444-444444444444", name: "legacy" };
  try {
    await app.environment.configure({ settings, node: { ...coordinator, machine: sample } });
    await app.environment.register({ ...laptop, machine: sample }); await app.environment.register(server); await app.environment.register(legacy);
    app.environment.setConnected([coordinator.host_id, laptop.host_id, legacy.host_id]);
    const calls: string[] = [];
    let entered = () => {}, release = () => {};
    const began = new Promise<void>((resolve) => { entered = resolve; }), held = new Promise<void>((resolve) => { release = resolve; });
    const refresh = app.environment.environment(async (command) => {
      assert.ok(command.type === "on_node" && command.command.type === "machine_snapshot");
      calls.push(command.host_id); if (calls.length === 2) entered(); await held;
      return command.host_id === coordinator.host_id ? { type: "machine_snapshot", snapshot: sample } : { type: "failed", message: "Synthetic disconnected probe" };
    });
    await began;
    assert.deepEqual(new Set(calls), new Set([coordinator.host_id, laptop.host_id]));
    const before = await app.environment.environment();
    assert.deepEqual(before.nodes.find((node) => node.host_id === coordinator.host_id)?.machine, sample, "Ordinary reads do not await or run probes");
    release(); const result = await refresh;
    assert.deepEqual(result.nodes.find((node) => node.host_id === coordinator.host_id)?.machine, sample);
    assert.deepEqual(result.nodes.find((node) => node.host_id === server.host_id)?.machine, sample);
    assert.deepEqual(result.unavailable_host_ids, [laptop.host_id, legacy.host_id]);
    assert.deepEqual(result.nodes.find((node) => node.host_id === laptop.host_id)?.machine, sample);
    assert.equal(result.nodes.find((node) => node.host_id === legacy.host_id)?.machine, undefined);
    await app.environment.register(coordinator); // Older clients may register without telemetry.
    await app.session.close(BACKGROUND_CONTEXT); app = await open(directory);
    const saved = await app.environment.environment();
    assert.deepEqual(saved.online_host_ids, []);
    assert.deepEqual(saved.nodes.find((node) => node.host_id === coordinator.host_id)?.machine, sample);
    assert.deepEqual(saved.nodes.find((node) => node.host_id === server.host_id)?.machine, sample);
    assert.equal((await app.tasks.list()).length, 0); assert.equal(app.faux.state.callCount, 0);
    app.environment.setConnected([coordinator.host_id]);
    const downgraded = await app.environment.environment(async () => { assert.fail("An older worker must not receive an unsupported native host command"); });
    assert.deepEqual(downgraded.unavailable_host_ids, [coordinator.host_id]);
    assert.deepEqual(downgraded.nodes.find((node) => node.host_id === coordinator.host_id)?.machine, sample);
    await app.environment.register({ ...coordinator, machine: sample });
    let releaseOld = () => {}, oldStarted = () => {};
    const oldGate = new Promise<void>((resolve) => { releaseOld = resolve; }), oldBegan = new Promise<void>((resolve) => { oldStarted = resolve; });
    const old = app.environment.environment(async () => { oldStarted(); await oldGate; return { type: "machine_snapshot", snapshot: { ...sample, observed_at_ms: 2000 } }; });
    await oldBegan;
    await app.environment.environment(async () => ({ type: "machine_snapshot", snapshot: { ...sample, observed_at_ms: 3000 } }));
    releaseOld(); await old;
    assert.equal((await app.environment.environment()).nodes.find((node) => node.host_id === coordinator.host_id)?.machine?.observed_at_ms, 3000, "A late older probe cannot overwrite a newer observation");
    await app.environment.register({ ...coordinator, agent_program: "/nix/store/updated/bin/agent", machine: sample });
    const registered = (await app.environment.environment()).nodes.find((node) => node.host_id === coordinator.host_id);
    assert.equal(registered?.machine?.observed_at_ms, 3000, "A delayed registration cannot overwrite a newer machine observation");
    assert.equal(registered?.agent_program, "/nix/store/updated/bin/agent", "Registration still refreshes deployment metadata");
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("routed host operations retain long requested deadlines and release their expired replies", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  let callId = "";
  const requests = new HostRequests((_request, id) => { callId = id; });
  for (const timeout_seconds of [900,65535]) {
    const operation = requests.call(1, { type: "on_node", host_id: laptop.host_id,
      command: { type: "exec", program: "work", args: [], cwd: "/workspace/example", timeout_seconds } });
    context.mock.timers.tick(timeout_seconds*1000+9999);
    assert.equal(requests.reply(1, callId, { type: "written" }), true, "The complete requested duration and transport grace remain available");
    assert.deepEqual(await operation, { type: "written" });
  }
  const expired=requests.call(2,{type:"on_node",host_id:laptop.host_id,command:{type:"exec",program:"work",args:[],cwd:"/workspace/example",timeout_seconds:1}});
  const rejected=assert.rejects(expired,/did not confirm/);
  context.mock.timers.tick(11000);
  await rejected;
  assert.equal(requests.reply(2,callId,{type:"written"}),false,"A late reply cannot complete an expired operation");
});
