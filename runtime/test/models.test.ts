import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer, type ServerResponse } from "node:http";
import { createServer as createTlsServer } from "node:tls";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels, fauxAssistantMessage, fauxProvider, type MutableModels } from "@earendil-works/pi-ai";
import { builtinModels } from "@earendil-works/pi-ai/providers/all";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { AgentDoc, createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { AuthError, ChatGptAuth } from "../src/auth.js";
import { ConversationModels, DEFAULT_MODEL, ModelError, PROVIDERS } from "../src/models.js";
import { TaskStore } from "../src/tasks.js";
import type { ModelSelection } from "../src/generated/ModelSelection.js";
import { fixtureModel } from "./model.js";
async function open(directory: string, models: MutableModels, auth?: ChatGptAuth) {
  const database = await openNodeSqliteDatabase(join(directory, "session.sqlite"));
  await database.exec("PRAGMA synchronous = FULL");
  const inference = new ConversationModels(models, auth);
  const registry = createRegistry();
  const session = await Harness.open(await SqliteStorage.open(database), { models, registry,
    identity: { attribution: null }, settings: { stream: { transport: "sse", maxRetries: 0 } } }, BACKGROUND_CONTEXT);
  const tasks = new TaskStore(session, inference);
  return { session, tasks, inference, registry };
}
function fauxModels() {
  const models = createModels();
  const first = fauxProvider({ provider: "openai", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 });
  const second = fauxProvider({ provider: "anthropic", models: [{ id: "fixture" }], tokensPerSecond: 1_000_000 });
  models.setProvider(first.provider); models.setProvider(second.provider);
  return { models, first, second };
}

test("typed providers cover the actual upstream registry and explicit unsupported settings fail before inference", () => {
  const native = builtinModels(); const inference = new ConversationModels(native);
  assert.deepEqual([...PROVIDERS].sort(), native.getProviders().map((provider) => provider.id).sort());
  assert.throws(() => inference.validate({ ...DEFAULT_MODEL, reasoning: "minimal" }), ModelError);
  assert.throws(() => inference.validate({ ...DEFAULT_MODEL, model_id: "missing-model" }), ModelError);
  assert.throws(() => inference.validate({ provider: "anthropic", model_id: "claude-opus-4-6", reasoning: null, fast: true }), ModelError);
  inference.validate({ ...DEFAULT_MODEL, reasoning: "high", fast: true });
});

test("another provider uses native authentication without reading or creating ChatGPT state", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-models-")); const native = fauxModels();
  const app = await open(directory, native.models, new ChatGptAuth(directory));
  try {
    const selected: ModelSelection = { ...fixtureModel, provider: "anthropic" };
    await app.inference.preflight(selected);
    const conversation = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    await app.inference.configure(conversation, selected, {});
    native.second.setResponses([fauxAssistantMessage("Native provider works.")]);
    assert.equal((await (await conversation.submit({ type: "input", content: "Check this provider." }, BACKGROUND_CONTEXT)).wait(BACKGROUND_CONTEXT)).status, "done");
    assert.equal(native.second.state.callCount, 1); assert.equal(native.first.state.callCount, 0);
    assert.equal((await readdir(directory)).includes("auth.json"), false);
  } finally { await app.session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});

test("a fresh OpenAI API-key setup works but damaged private state cannot fall back to that key", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-models-"));
  let environmentReads = 0;
  const models = builtinModels({ authContext: { env: async (name) => {
    environmentReads += 1; return name === "OPENAI_API_KEY" ? "sk-synthetic" : undefined;
  }, fileExists: async () => false } });
  const inference = new ConversationModels(models, new ChatGptAuth(directory));
  try {
    await inference.preflight(DEFAULT_MODEL); assert.ok(environmentReads > 0);
    await writeFile(join(directory, "auth.json"), '{"version":99}', { mode: 0o600 }); environmentReads = 0;
    await assert.rejects(inference.preflight(DEFAULT_MODEL), (error: unknown) => error instanceof AuthError && error.code === "storage");
    assert.equal(environmentReads, 0);
    assert.equal(await readFile(join(directory, "auth.json"), "utf8"), '{"version":99}');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("concurrent first use of a dynamic provider shares its native catalog refresh", async () => {
  const native = fauxProvider({ provider: "radius", models: [{ id: "fixture" }] });
  const models = createModels(); let refreshed = false; let fetches = 0;
  let release: () => void = () => {}; let started: () => void = () => {};
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const fetching = new Promise<void>((resolve) => { started = resolve; });
  models.setProvider({ ...native.provider, getModels: () => refreshed ? native.provider.getModels() : [],
    refreshModels: async (context) => {
      if (context.allowNetwork) {
        fetches += 1; started(); await gate;
        await context.publish({ update: () => { refreshed = true; } });
      }
    } });
  const inference = new ConversationModels(models); const selected: ModelSelection = { ...fixtureModel, provider: "radius" };
  const concurrent = Promise.all([inference.preflight(selected), inference.preflight(selected)]);
  void concurrent.catch(() => {});
  try { await fetching; release(); await concurrent; }
  finally { release(); }
  assert.equal(refreshed, true); assert.equal(fetches, 1); assert.equal(native.state.callCount, 0);
});

function object(value: unknown): value is Record<string, unknown> { return value !== null && typeof value === "object" && !Array.isArray(value); }
type WireRequest = { model: string; tier: string | null; effort: string | null };
function wireRequest(value: unknown): WireRequest {
  assert.ok(object(value)); assert.equal(typeof value.model, "string");
  if (typeof value.model !== "string") throw new Error("Missing native model");
  assert.ok(value.service_tier === undefined || typeof value.service_tier === "string");
  const reasoning = value.reasoning; assert.ok(reasoning === undefined || object(reasoning));
  let effort = object(reasoning) ? reasoning.effort : null;
  // Models with mid-conversation effort put the effective setting in input.
  if (Array.isArray(value.input)) for (const item of value.input) {
    if (object(item) && item.type === "configuration_update" && object(item.reasoning)) effort = item.reasoning.effort;
  }
  assert.ok(effort === null || typeof effort === "string");
  return { model: value.model, tier: typeof value.service_tier === "string" ? value.service_tier : null, effort };
}
function complete(response: ServerResponse): void {
  const item = { type: "message", id: "message_fixture", role: "assistant", status: "completed",
    content: [{ type: "output_text", text: "Verified.", annotations: [] }] };
  const events = [
    { type: "response.created", response: { id: "response_fixture", object: "response", created_at: 1, status: "in_progress", model: "gpt-6.1-sol", output: [] } },
    { type: "response.output_item.added", output_index: 0, item: { ...item, status: "in_progress", content: [] } },
    { type: "response.content_part.added", item_id: item.id, output_index: 0, content_index: 0, part: { type: "output_text", text: "", annotations: [] } },
    { type: "response.output_text.delta", item_id: item.id, output_index: 0, content_index: 0, delta: "Verified." },
    { type: "response.output_text.done", item_id: item.id, output_index: 0, content_index: 0, text: "Verified." },
    { type: "response.output_item.done", output_index: 0, item },
    { type: "response.completed", response: { id: "response_fixture", object: "response", created_at: 1, status: "completed", model: "gpt-6.1-sol", output: [item],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2, input_tokens_details: { cached_tokens: 0 }, output_tokens_details: { reasoning_tokens: 0 } } } },
  ];
  response.writeHead(200, { "content-type": "text/event-stream" });
  response.end(events.map((event) => "data: " + JSON.stringify(event) + "\n\n").join(""));
}

test("OpenAI summaries offer only HTTP/1.1 on the model connection", { timeout: 10_000 }, async () => {
  const offers: string[][] = [];
  // Stop at ClientHello: no test certificate, real credentials or live provider.
  const server = createTlsServer({ ALPNCallback: ({ protocols }) => {
    offers.push([...protocols]);
    return undefined;
  } });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const directory = await mkdtemp(join(tmpdir(), "agent-model-transport-"));
  const models = builtinModels();
  const app = await open(directory, models);
  try {
    const address = server.address(); assert.ok(address !== null && typeof address !== "string");
    const original = models.getModel("openai", DEFAULT_MODEL.model_id); assert.ok(original);
    const model = { ...original, baseUrl: `https://127.0.0.1:${address.port}/v1` };
    const result = await models.completeSimple(model, { messages: [
      { role: "user", content: "Summarize.", timestamp: 1 },
    ] }, { apiKey: "sk-synthetic", maxRetries: 0, transport: "sse" });
    assert.equal(result.stopReason, "error");
    assert.deepEqual(offers, [["http/1.1"]]);
  } finally {
    server.close();
    await app.session.close(BACKGROUND_CONTEXT);
    await rm(directory, { recursive: true, force: true });
  }
});

test("a model switch during authentication does not rewrite or fail an already chosen request", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-model-change-")), requests: WireRequest[] = [];
  let release = () => {}, entered = () => {}, failure: unknown;
  const held = new Promise<void>((resolve) => { release = resolve; }), started = new Promise<void>((resolve) => { entered = resolve; });
  const server = createServer((request, response) => {
    void (async () => {
      let body = ""; for await (const chunk of request) body += chunk.toString();
      requests.push(wireRequest(JSON.parse(body))); complete(response);
    })().catch((error: unknown) => { failure = error; response.writeHead(500).end(); });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address(); assert.ok(address !== null && typeof address !== "string");
  const native = openaiProvider(), original = native.getModels().find((model) => model.id === DEFAULT_MODEL.model_id); assert.ok(original);
  const model = { ...original, baseUrl: `http://127.0.0.1:${address.port}/v1` };
  const next = { ...model, id: "fixture-next" };
  const models = createModels(); let resolutions = 0;
  models.setProvider({ ...native, getModels: () => [model, next], auth: { apiKey: { name: "Synthetic key", resolve: async () => {
    resolutions += 1; if (resolutions === 1) { entered(); await held; }
    return { auth: { apiKey: "sk-synthetic" } };
  } } } });
  const app = await open(directory, models);
  try {
    const conversation = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
    await app.inference.configure(conversation, DEFAULT_MODEL, {});
    const input = await conversation.submit({ type: "input", content: "Finish the existing request" }, BACKGROUND_CONTEXT); await started;
    await app.inference.configure(conversation, { ...DEFAULT_MODEL, model_id: next.id, fast: true }, {});
    release(); assert.equal((await input.wait(BACKGROUND_CONTEXT)).status, "done");
    if (failure !== undefined) throw failure;
    assert.equal(requests.length, 1); assert.equal(requests[0]?.model, original.id); assert.equal(requests[0]?.tier, null);
    assert.deepEqual((await app.session.snapshot(AgentDoc, conversation.id, BACKGROUND_CONTEXT))?.model, { provider: "openai", modelId: next.id });
  } finally {
    release(); await app.session.close(BACKGROUND_CONTEXT); server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve())); await rm(directory, { recursive: true, force: true });
  }
});
