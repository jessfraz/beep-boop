import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { openNodeSqliteDatabase } from "@earendil-works/chord/sqlite/node";
import { createModels } from "@earendil-works/pi-ai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { AttachmentStore, validateInput } from "../src/attachments.js";
import { MAX_ATTACHMENT_BYTES, ATTACHMENT_CHUNK_BYTES, MAX_ATTACHMENT_NAME_BYTES } from "../src/generated/attachment-limits.js";
import type { AttachmentRef } from "../src/generated/AttachmentRef.js";
import type { WorkerHost } from "../src/generated/WorkerHost.js";
async function upload(store: AttachmentStore, bytes: Buffer, name = "evidence.txt", media_type = "text/plain"): Promise<AttachmentRef> {
  const id = randomUUID();
  for (let offset = 0; offset <= bytes.length; offset += ATTACHMENT_CHUNK_BYTES) {
    const end = Math.min(offset + ATTACHMENT_CHUNK_BYTES, bytes.length);
    const response = await store.request({ type: "upload", id, name, media_type, size_bytes: bytes.length, offset,
      data_base64: bytes.subarray(offset, end).toString("base64"), complete: end === bytes.length });
    assert.equal(response.type, "uploaded");
    if (response.type === "uploaded" && response.attachment !== null) return response.attachment;
  }
  throw new Error("Missing upload receipt");
}

test("attachments survive partial retries and restart, enforce immutable receipts, and retain only admitted originals", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-attachment-")); let store = new AttachmentStore(directory);
  try {
    const bytes = Buffer.alloc(ATTACHMENT_CHUNK_BYTES + 7, 42), id = randomUUID();
    const request = { type: "upload", id, name: "report.txt", media_type: "text/plain", size_bytes: bytes.length, offset: 0,
      data_base64: bytes.subarray(0, 7).toString("base64"), complete: false } satisfies Parameters<AttachmentStore["request"]>[0];
    await store.request(request); store = new AttachmentStore(directory);
    await store.request({ ...request, data_base64: bytes.subarray(0, ATTACHMENT_CHUNK_BYTES).toString("base64") });
    const last = { ...request, offset: ATTACHMENT_CHUNK_BYTES, data_base64: bytes.subarray(ATTACHMENT_CHUNK_BYTES).toString("base64"), complete: true };
    const completed = await store.request(last); assert.equal(completed.type, "uploaded");
    if (completed.type !== "uploaded" || completed.attachment === null) throw new Error("Missing receipt");
    assert.deepEqual(await store.request(last), completed);
    await assert.rejects(store.request({ ...request, data_base64: Buffer.from("changed").toString("base64") }), /changed its bytes/);
    await assert.rejects(store.retain([{ ...completed.attachment, sha256: "0".repeat(64) }]), /receipt/);
    assert.deepEqual(await store.retain([completed.attachment]), [completed.attachment]);
    await assert.rejects(store.request({ type: "discard", id }), /retained/);
    const read = await store.request({ type: "download", id, offset: ATTACHMENT_CHUNK_BYTES, limit: 16 });
    assert.deepEqual(read, { type: "download", data_base64: bytes.subarray(ATTACHMENT_CHUNK_BYTES).toString("base64"), next_offset: null });
    assert.equal((await stat(join(directory, "attachments", id, "content"))).mode & 0o777, 0o600);
    assert.equal((await stat(join(directory, "attachments"))).mode & 0o777, 0o700);
    const orphan = await upload(store, Buffer.from("unused"));
    const metadataPath = join(directory, "attachments", orphan.id, "metadata.json");
    // Exercise expiry of an abandoned staged upload through the real next-upload collector.
    await writeFile(metadataPath, JSON.stringify({ attachment: orphan, retained: false, complete: true, created: 0 }));
    const uncommitted = randomUUID(); await mkdir(join(directory, "attachments", uncommitted));
    await writeFile(join(directory, "attachments", uncommitted, "content"), "Never returned a receipt");
    const fresh = await upload(store, Buffer.alloc(0));
    assert.equal((await readdir(join(directory, "attachments"))).includes(orphan.id), false);
    assert.equal((await readdir(join(directory, "attachments"))).includes(uncommitted), false);
    assert.deepEqual(await new AttachmentStore(directory).references([id]), [completed.attachment]);
    await store.request({ type: "discard", id: fresh.id });
    await assert.rejects(store.references([fresh.id]), /ENOENT/);
    assert.throws(() => validateInput(""), /text or an attachment/); validateInput("", [completed.attachment]);
    await assert.rejects(store.request({ ...request, id: randomUUID(), name: "../escape" }), /metadata/);
    const boundedName = await upload(store, Buffer.alloc(0), "n".repeat(MAX_ATTACHMENT_NAME_BYTES));
    await store.request({ type: "discard", id: boundedName.id });
    await assert.rejects(upload(store, Buffer.alloc(0), "n".repeat(MAX_ATTACHMENT_NAME_BYTES + 1)), /metadata/);
    await assert.rejects(store.request({ ...request, id: randomUUID(), data_base64: "YQ" }), /encoding/);
    await assert.rejects(store.request({ ...request, id: randomUUID(), size_bytes: MAX_ATTACHMENT_BYTES + 1 }), /metadata/);
    const unavailable = await upload(store, Buffer.from("host offline"));
    await assert.rejects(store.input("", [unavailable], async () => ({ type: "failed", message: "Host unavailable" })), /Host unavailable/);
    await store.request({ type: "discard", id: unavailable.id });
    const invalidImage = await upload(store, Buffer.from("not an image"), "broken.png", "image/png");
    await assert.rejects(store.input("", [invalidImage], async (command) => {
      assert.ok(command.type === "attachment_write"); return { type: "attachment_written", next_offset: command.attachment.size_bytes, path: "/invented/private/broken.png" };
    }), /image could not be prepared/);
    await store.request({ type: "discard", id: invalidImage.id });
    const readOnly = await upload(store, Buffer.from("Inspection does not admit input"));
    await store.input("", [readOnly], async (command) => {
      assert.ok(command.type === "attachment_write"); return { type: "attachment_written", next_offset: command.attachment.size_bytes, path: "/invented/private/read-only.txt" };
    });
    assert.equal(await store.admit([readOnly], () => undefined), undefined);
    await store.request({ type: "discard", id: readOnly.id });
    const vector = await upload(store, Buffer.from('<svg xmlns="http://www.w3.org/2000/svg"><rect width="1" height="1"/></svg>'), "screen.svg", "image/svg+xml");
    const original = await store.input("Inspect vector", [vector], async (command) => {
      assert.ok(command.type === "attachment_write"); return { type: "attachment_written", next_offset: command.attachment.size_bytes, path: "/invented/private/screen.svg" };
    });
    assert.ok(Array.isArray(original.content)); assert.equal(original.content.some((part) => part.type === "image"), false);
    assert.ok(original.content.some((part) => part.type === "text" && part.text.includes("/invented/private/screen.svg")));
    await store.request({ type: "discard", id: vector.id });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("upload quota reserves unfinished declared sizes before bytes arrive", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-attachment-quota-")); const store = new AttachmentStore(directory);
  try {
    for (let i = 0; i < 31; i += 1) await store.request({ type: "upload", id: randomUUID(), name: "pending.bin", media_type: "application/octet-stream",
      size_bytes: MAX_ATTACHMENT_BYTES, offset: 0, data_base64: "", complete: false });
    await assert.rejects(store.request({ type: "upload", id: randomUUID(), name: "overflow.bin", media_type: "application/octet-stream",
      size_bytes: MAX_ATTACHMENT_BYTES, offset: 0, data_base64: "", complete: false }), /storage is full/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

const host: WorkerHost = { host_id: "11111111-1111-4111-8111-111111111111", name: "worker", rex_server: null, coordinator: null,
  cwd: "/invented/remote/project", agent_program: "/invented/bin/agent" };

test("retention failure cannot leave a Pi input referring to an unretained attachment", async () => {
  const directory = await mkdtemp(join(tmpdir(), "agent-attachment-retention-failure-")), models = createModels();
  const session = await Harness.open(await SqliteStorage.open(await openNodeSqliteDatabase(join(directory, "session.sqlite"))),
    { models, registry: createRegistry(), identity: { attribution: null } }, BACKGROUND_CONTEXT);
  const store = new AttachmentStore(directory);
  try {
    const file = await upload(store, Buffer.from("An original that must not disappear after admission")), root = await session.root(BACKGROUND_CONTEXT);
    const temporary = join(directory, "attachments", file.id, "metadata.json.tmp"); await mkdir(temporary);
    await assert.rejects(store.admit([file], () => root.submit({ type: "write", requestId: "must-not-admit",
      entry: { kind: "fixture.attachment-admission", data: { attachment_id: file.id } } }, BACKGROUND_CONTEXT)));
    await session.commit(async () => {}, BACKGROUND_CONTEXT);
    assert.equal((await root.entries({}, 20, undefined, BACKGROUND_CONTEXT)).items.some(entry => entry.kind === "fixture.attachment-admission"), false,
      "Pi must never durably reference a file whose retention failed");
    await rm(temporary, { recursive: true });
    assert.deepEqual(await store.request({ type: "discard", id: file.id }), { type: "discarded" });
  } finally { await session.close(BACKGROUND_CONTEXT); await rm(directory, { recursive: true, force: true }); }
});
