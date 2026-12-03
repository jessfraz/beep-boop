import { createHash, randomUUID } from "node:crypto";
import { awaitWithContext, BACKGROUND_CONTEXT, withAbortSignal } from "@earendil-works/chord/context";
import { chmodSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { Worker } from "node:worker_threads";
import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import { setImmediate } from "node:timers/promises";
import type { EmbeddingBatch } from "./generated/EmbeddingBatch.js";
import type { EmbeddingPurpose } from "./generated/EmbeddingPurpose.js";
import type { EmbeddingSpace } from "./generated/EmbeddingSpace.js";
import type { SearchMode } from "./generated/SearchMode.js";
import { mutatePublished, type SearchMutation, type StagedChunk } from "./search-mutations.js";
import { candidateRanks, useCandidates } from "./search-candidates.js";
import { prepareSourceSets, sourceReferences, sourceSet, sourceSetsPending, type SourceSet } from "./search-sources.js";

export type SearchRecord = { entry_id: string; ordinal: number; text: string; source_refs: readonly string[]; gaps?: string[] };
export type SearchWatermark = { conversation_id: string; watermark: string };
export type SearchMatch = { entry_id: string; text: string; source_refs: string[] };
export type SearchCandidate = { conversation_id: string; title?: string; score: number; matches: SearchMatch[] };
export type SearchResult = { candidates: SearchCandidate[]; gaps: string[] };
export type Embed = (texts: string[], purpose: EmbeddingPurpose) => Promise<EmbeddingBatch>;
type Row = Record<string, SQLOutputValue>;
type Chunk = Omit<SearchRecord, "source_refs"> & { part: number; hash: string; source_set: string };
type RankedChunk = { id: number; value: number };
export class SearchScopeChanged extends Error {}
class MissingSearchSource extends Error {
  constructor(readonly original: Error) { super(original.message, { cause: original }); }
}

async function* firstPublicationRecords(id: string, records: (id: string) => AsyncIterable<SearchRecord>): AsyncIterable<SearchRecord> {
  try { yield* records(id); }
  catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") throw new MissingSearchSource(error);
    throw error;
  }
}

const CHUNKER = "message-utf8-2048-overlap-256-v4";
const SOURCE_PROJECTION = "codex-source-revisions-v5";
const BATCH = 16;

function string(row: Row, key: string): string {
  const value = row[key]; if (typeof value !== "string") throw new Error(`Invalid search ${key}`); return value;
}
function number(row: Row, key: string): number {
  const value = row[key]; if (typeof value !== "number" || !Number.isFinite(value)) throw new Error(`Invalid search ${key}`); return value;
}
function space(value: unknown): EmbeddingSpace {
  if (value === null || typeof value !== "object" || Array.isArray(value) ||
      !("id" in value) || typeof value.id !== "string" ||
      !("model_revision" in value) || typeof value.model_revision !== "string" ||
      !("model_digest" in value) || typeof value.model_digest !== "string" ||
      !("dimensions" in value) || typeof value.dimensions !== "number" ||
      !("pooling" in value) || typeof value.pooling !== "string" ||
      !("normalization" in value) || typeof value.normalization !== "string" ||
      !("instruction_version" in value) || typeof value.instruction_version !== "number") throw new Error("Invalid saved embedding space; rebuild the search index");
  return { id: value.id, model_revision: value.model_revision, model_digest: value.model_digest,
    dimensions: value.dimensions, pooling: value.pooling, normalization: value.normalization, instruction_version: value.instruction_version };
}
function* chunks(record: SearchRecord, source_set: string): Generator<Chunk> {
  if (record.entry_id.length === 0 || !Number.isSafeInteger(record.ordinal) || record.ordinal < 0) throw new Error("Invalid search record identity");
  const bytes = Buffer.from(record.text); let part = 0;
  for (let start = 0; start < bytes.length;) {
    let end = Math.min(start + 2048, bytes.length);
    while (end < bytes.length && (bytes[end]! & 0xc0) === 0x80) end -= 1;
    const text = bytes.subarray(start, end).toString("utf8");
    if (text.trim().length > 0) yield { entry_id: record.entry_id, ordinal: record.ordinal, text, source_set,
      part: part++, hash: createHash("sha256").update(CHUNKER + "\0" + text).digest("hex") };
    if (end === bytes.length) break;
    start = end - 256;
    while ((bytes[start]! & 0xc0) === 0x80) start += 1;
  }
}
function validate(batch: EmbeddingBatch, count: number): void {
  if (!Number.isSafeInteger(batch.space.dimensions) || batch.space.dimensions < 1 || batch.space.dimensions > 4096 ||
      batch.space.id.length === 0 || batch.vectors.length !== count) throw new Error("Invalid embedding space or batch count");
  for (const vector of batch.vectors) {
    const norm = Math.sqrt(vector.reduce((sum, value) => sum + value * value, 0));
    if (vector.length !== batch.space.dimensions || vector.some((value) => !Number.isFinite(value)) || Math.abs(norm - 1) >= 0.01) {
      throw new Error("Invalid embedding dimensions, values or normalization");
    }
  }
}

export type PublishedSearch = { query: string; vector: Uint8Array | null; space: EmbeddingSpace | null;
  source_refs: string[]; limit: number; mode: SearchMode; gaps: string[]; cancellation?: Int32Array };
export type SearchWork<Input> = { id: number; input: Input };
export type SearchReply<Result> = { id: number; type: "result"; result: Result } | { id: number; type: "failed"; message: string };
export type SearchReadRequest = SearchWork<PublishedSearch>;
export type SearchReadReply = SearchReply<SearchResult>;

/** The owner rejects pending work before retiring its worker. */
class IndexWorker<Input, Result> {
  private readonly worker: Worker;
  private readonly cancellation = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT));
  private readonly pending = new Map<number, { resolve(value: Result): void; reject(error: Error): void }>();
  private next = 0;
  private failure: Error | undefined;
  private closing: Promise<void> | undefined;
  constructor(script: string, location: { path: string; extension: string }, private readonly label: string) {
    // Eval and test-process flags do not apply to these compiled worker files.
    this.worker = new Worker(new URL(script, import.meta.url), { workerData: { ...location, cancellation: this.cancellation.buffer }, name: label, execArgv: [] });
    this.worker.on("message", (reply: SearchReply<Result>) => {
      const pending = this.pending.get(reply.id);
      if (pending === undefined) return;
      this.pending.delete(reply.id);
      if (this.pending.size === 0) this.worker.unref();
      if (reply.type === "result") pending.resolve(reply.result); else pending.reject(new Error(reply.message));
    });
    this.worker.on("error", (error: Error) => this.fail(error));
    this.worker.on("messageerror", (error: Error) => this.fail(error));
    this.worker.on("exit", (code) => { if (this.closing === undefined) this.fail(new Error(`${label} stopped (exit ${code})`)); });
    this.worker.unref();
  }
  private fail(error: Error): void {
    this.failure ??= error;
    for (const pending of this.pending.values()) pending.reject(error);
    this.pending.clear(); this.worker.unref();
  }
  request(input: Input): Promise<Result> {
    if (this.closing !== undefined) return Promise.reject(new Error("Search index is closed"));
    if (this.failure !== undefined) return Promise.reject(this.failure);
    const id = this.next++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject }); this.worker.ref();
      try { this.worker.postMessage({ id, input } satisfies SearchWork<Input>); }
      catch (error) { this.fail(error instanceof Error ? error : new Error(`${this.label} request could not be sent`)); }
    });
  }
  close(): Promise<void> {
    if (this.closing !== undefined) return this.closing;
    // A blocked SQLite call cannot receive a message; cancellation must be
    // visible before its transaction is allowed to commit.
    Atomics.store(this.cancellation, 0, 1);
    this.fail(new Error("Search index is closed"));
    return this.closing = this.worker.terminate().then(() => {});
  }
}

/** Disposable SQLite projections. Pi commits and their source entries remain authoritative. */
export class SearchIndex {
  private readonly db: DatabaseSync;
  private space: EmbeddingSpace | undefined;
  private mutations = Promise.resolve();
  private lastWrite = Promise.resolve();
  private readonly source: { path: string; extension: string } | undefined;
  private readonly readers = new Map<SearchMode, IndexWorker<PublishedSearch, SearchResult>>();
  private publisher: IndexWorker<SearchMutation, void> | undefined;
  private settingSpace: Promise<void> | undefined;
  private closed = false;
  private closing: Promise<void> | undefined;
  constructor(path: string, extension = process.env.AGENT_SQLITE_VEC, private readonly scopeVersion = () => 0) {
    if (extension === undefined || extension.length === 0) throw new Error("sqlite-vec is unavailable; use the Nix installation");
    this.source = path === ":memory:" || path === "" ? undefined : { path: resolve(path), extension };
    if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    this.db = new DatabaseSync(path, { allowExtension: true });
    if (path !== ":memory:") chmodSync(path, 0o600);
    this.db.loadExtension(extension); this.db.enableLoadExtension(false);
    // Set before WAL/schema creation. Existing files retain their layout.
    // Vector chunks are large blobs; larger pages avoid excessive small reads.
    this.db.exec(`PRAGMA page_size=65536; PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;
      CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS conversations(id TEXT PRIMARY KEY, watermark TEXT NOT NULL DEFAULT '', dirty INTEGER NOT NULL DEFAULT 1, revision INTEGER NOT NULL DEFAULT 0);
      CREATE TABLE IF NOT EXISTS chunks(id INTEGER PRIMARY KEY, conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        entry_id TEXT NOT NULL, ordinal INTEGER NOT NULL, part INTEGER NOT NULL, hash TEXT NOT NULL, text TEXT NOT NULL, source_set TEXT NOT NULL,
        UNIQUE(conversation_id,entry_id,part));
      CREATE INDEX IF NOT EXISTS chunks_text_hash ON chunks(hash);
      DROP INDEX IF EXISTS chunks_hash;
      CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(text,content='chunks',content_rowid='id');
      CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN INSERT INTO chunks_fts(rowid,text) VALUES(new.id,new.text); END;
      CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN INSERT INTO chunks_fts(chunks_fts,rowid,text) VALUES('delete',old.id,old.text); END;`);
    if (!this.db.prepare("PRAGMA table_info(conversations)").all().some((row) => string(row, "name") === "gaps")) {
      this.db.exec("ALTER TABLE conversations ADD COLUMN gaps TEXT NOT NULL DEFAULT '[]'");
    }
    // The previous staging table was ephemeral and had no conversation owner.
    if (!this.db.prepare("PRAGMA table_info(staging)").all().some((row) => string(row, "name") === "conversation_id")) this.db.exec("DROP TABLE IF EXISTS staging");
    this.db.exec(`CREATE TABLE IF NOT EXISTS staging(conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
      run TEXT NOT NULL, entry_id TEXT NOT NULL, ordinal INTEGER NOT NULL, part INTEGER NOT NULL,
      hash TEXT NOT NULL, text TEXT NOT NULL, source_set TEXT NOT NULL, embedding BLOB NOT NULL, PRIMARY KEY(conversation_id,entry_id,part));
      CREATE INDEX IF NOT EXISTS staging_hash ON staging(conversation_id,hash);`);
    prepareSourceSets(this.db);
    const saved = this.db.prepare("SELECT value FROM metadata WHERE key='space'").get();
    if (saved !== undefined) {
      this.space = space(JSON.parse(string(saved, "value")));
    }
    const chunker = this.db.prepare("SELECT value FROM metadata WHERE key='chunker'").get();
    if (chunker === undefined || string(chunker, "value") !== CHUNKER) {
      this.db.exec("UPDATE conversations SET dirty=1, revision=revision+1");
      this.db.prepare("INSERT OR REPLACE INTO metadata VALUES('chunker',?)").run(CHUNKER);
    }
    const projection = this.db.prepare("SELECT value FROM metadata WHERE key='source_projection'").get();
    const version = projection === undefined ? "" : string(projection, "value");
    if (version !== SOURCE_PROJECTION) {
      this.db.exec("BEGIN IMMEDIATE");
      try {
        if (this.db.prepare("SELECT 1 FROM conversations LIMIT 1").get()) {
          this.db.exec("DELETE FROM metadata WHERE key='codex_scope_after'");
          this.db.prepare("INSERT OR REPLACE INTO metadata VALUES('codex_scope_pending','1')").run();
          if (!["observed-source-revisions-v2", "codex-source-revisions-v3", "codex-source-revisions-v4"].includes(version)) {
            this.db.exec("UPDATE conversations SET dirty=1, revision=revision+1");
          }
        }
        this.db.prepare("INSERT OR REPLACE INTO metadata VALUES('source_projection',?)").run(SOURCE_PROJECTION);
        this.db.exec("COMMIT");
      } catch (error) { this.db.exec("ROLLBACK"); throw error; }
    }
    // After bootstrap this connection only reads. Every file-backed write has
    // one asynchronous owner, including small writes that could wait on its lock.
    if (this.source !== undefined) {
      this.db.exec("PRAGMA query_only=ON");
      // Existing projections prepare their derived candidates off the caller's
      // event loop. Readers keep the exact path until preparation commits.
      if (this.space !== undefined || sourceSetsPending(this.db)) this.publisher = new IndexWorker("./search-publisher.js", this.source, "History publication");
    }
  }
  close(): Promise<void> {
    if (this.closing !== undefined) return this.closing;
    this.closed = true;
    const stopping = Promise.all([...this.readers.values(), ...(this.publisher === undefined ? [] : [this.publisher])]
      .map(worker => worker.close())).then(() => {});
    // Reject owned work before closing the local snapshot connection.
    this.db.close(); return this.closing = stopping;
  }
  private mutate(action: () => Promise<void>): Promise<void> {
    const operation = this.mutations.then(action); this.mutations = operation.catch(() => {}); return operation;
  }
  private async publish(mutation: SearchMutation): Promise<void> {
    if (this.closed) throw new Error("Search index is closed");
    if (this.source === undefined) mutatePublished(this.db, mutation);
    else {
      // Record iteration and embeddings stay with their current owner; only
      // bounded staged rows and publication identifiers cross to the writer.
      this.publisher ??= new IndexWorker("./search-publisher.js", this.source, "History publication");
      const written = this.publisher.request(mutation);
      this.lastWrite = written.catch(() => {});
      await written;
    }
  }
  settledWrites(): Promise<void> { return this.lastWrite; }
  markDirty(conversation_id: string): Promise<void> {
    return this.publish({ type: "dirty", conversation_id });
  }
  checkpoint(conversation_id: string): { watermark: string; dirty: boolean } | undefined {
    const row = this.db.prepare("SELECT watermark,dirty FROM conversations WHERE id=?").get(conversation_id);
    return row === undefined ? undefined : { watermark: string(row, "watermark"), dirty: number(row, "dirty") !== 0 };
  }
  private async setSpace(space: EmbeddingSpace): Promise<void> {
    if (this.space === undefined) {
      const setting = this.settingSpace ??= this.publish({ type: "space", space }).then(() => { this.space = space; });
      try { await setting; }
      finally { if (this.settingSpace === setting) this.settingSpace = undefined; }
    }
    if (this.space === undefined || JSON.stringify(this.space) !== JSON.stringify(space)) throw new Error("Embedding space changed; rebuild the search index");
  }
  upsert(conversation_id: string, watermark: string, records: AsyncIterable<SearchRecord>, embed: Embed): Promise<void> {
    return this.mutate(async () => {
      const version = this.scopeVersion();
      const checkScope = () => { if (version !== this.scopeVersion()) throw new SearchScopeChanged("Native history eligibility changed during indexing"); };
      await this.markDirty(conversation_id);
      const revision = number(this.db.prepare("SELECT revision FROM conversations WHERE id=?").get(conversation_id)!, "revision");
      const run = randomUUID(); let pending: Chunk[] = []; const gaps = new Set<string>();
      const immutable = new WeakMap<readonly string[], SourceSet>(), announced = new Set<string>();
      let sources: SourceSet[] = [];
      const stage = async () => {
        if (pending.length === 0) return;
        const batch = pending; pending = [];
        const cached = new Map<string, Uint8Array>();
        if (this.space !== undefined) {
          // Published owners share vector bytes, while each new chunk keeps its own provenance.
          for (const row of this.db.prepare(`SELECT c.hash,v.embedding FROM
            (SELECT hash,min(id) AS id FROM chunks WHERE hash IN (${batch.map(() => "?").join(",")}) GROUP BY hash) c
            JOIN chunk_vectors v ON v.rowid=c.id`).all(...batch.map((chunk) => chunk.hash))) {
            if (!(row.embedding instanceof Uint8Array)) throw new Error("Invalid cached embedding");
            cached.set(string(row, "hash"), row.embedding);
          }
          for (const row of this.db.prepare(`SELECT hash,embedding FROM staging
            WHERE conversation_id=? AND hash IN (${batch.map(() => "?").join(",")}) GROUP BY hash`).all(conversation_id, ...batch.map((chunk) => chunk.hash))) {
            if (!(row.embedding instanceof Uint8Array)) throw new Error("Invalid staged embedding");
            cached.set(string(row, "hash"), row.embedding);
          }
        }
        const missing = [...new Map(batch.filter((chunk) => !cached.has(chunk.hash)).map((chunk) => [chunk.hash, chunk])).values()];
        if (missing.length > 0) {
          const embedded = await embed(missing.map((chunk) => chunk.text), "document"); validate(embedded, missing.length); await this.setSpace(embedded.space);
          missing.forEach((chunk, index) => cached.set(chunk.hash, new Uint8Array(new Float32Array(embedded.vectors[index]!).buffer)));
        }
        const staged: StagedChunk[] = batch.map((chunk) => {
          const embedding = cached.get(chunk.hash);
          if (embedding === undefined) throw new Error("Search batch has no embedding");
          return { entry_id: chunk.entry_id, ordinal: chunk.ordinal, part: chunk.part, hash: chunk.hash, text: chunk.text, source_set: chunk.source_set, embedding };
        });
        checkScope();
        await this.publish({ type: "stage", conversation_id, run, chunks: staged, sources });
        sources = [];
        // Cache hits need no model I/O. Keep queued chat requests moving
        // between durable batches instead of monopolizing the event loop.
        await setImmediate();
      };
      // Completed batches survive failure. Only rows observed in this attempt
      // become visible; cached rows removed from the source keep their old tag.
      for await (const record of records) {
        for (const gap of record.gaps ?? []) gaps.add(gap);
        // Generic producers may mutate and reuse their arrays between yields.
        // Only explicitly frozen arrays can retain an identity-based result.
        let set = immutable.get(record.source_refs);
        if (set === undefined) {
          set = sourceSet(record.source_refs);
          if (Object.isFrozen(record.source_refs)) immutable.set(record.source_refs, set);
        }
        if (!announced.has(set.id)) { sources.push(set); announced.add(set.id); }
        for (const chunk of chunks(record, set.id)) { pending.push(chunk); if (pending.length === BATCH) await stage(); }
      }
      await stage();
      checkScope();
      await this.publish({ type: "publish", conversation_id, run, watermark, revision, gaps: [...gaps], vectors: this.space !== undefined });
    });
  }
  delete(conversation_id: string): Promise<void> {
    return this.removeOwners([conversation_id]);
  }
  private removeOwners(ids: string[]): Promise<void> {
    return this.mutate(() => this.publish({ type: "delete", ids, vectors: this.space !== undefined }));
  }
  needsScopeCheck(): boolean {
    return this.db.prepare("SELECT 1 FROM metadata WHERE key='codex_scope_pending'").get() !== undefined;
  }
  async restrictEntries(id: string, originals: (entries: string[]) => Promise<string[]>): Promise<void> {
    const entries = this.db.prepare(`SELECT entry_id FROM chunks WHERE conversation_id=? AND entry_id>?
      UNION SELECT entry_id FROM staging WHERE conversation_id=? AND entry_id>?
      ORDER BY entry_id LIMIT 64`);
    let after = "";
    for (;;) {
      const page = entries.all(id, after, id, after).map(row => string(row, "entry_id"));
      if (!page.length) break;
      const valid = new Set(await originals(page));
      const removed = page.filter(entry => !valid.has(entry));
      if (removed.length) await this.publish({ type: "trim", conversation_id: id, entries: removed, vectors: this.space !== undefined });
      after = page[page.length - 1]!;
    }
  }
  async restrictToCodex(inventory: AsyncIterable<SearchWatermark>, originals: (id: string, entries: string[]) => Promise<string[]>): Promise<void> {
    if (!this.needsScopeCheck()) return;
    const retained = new Set<string>();
    for await (const item of inventory) retained.add(item.conversation_id);
    const cursor = this.db.prepare("SELECT value FROM metadata WHERE key='codex_scope_after'").get()?.value;
    let ownerAfter = typeof cursor === "string" ? cursor : "";
    for (;;) {
      const owners = this.db.prepare("SELECT id FROM conversations WHERE id>? ORDER BY id LIMIT 64").all(ownerAfter);
      if (!owners.length) break;
      const stale: string[] = [];
      for (const row of owners) {
        const id = string(row, "id");
        if (!retained.has(id)) { stale.push(id); continue; }
        // Owner identity alone cannot prove that every indexed entry came
        // from Codex. Interrupted imports can have staged text and vectors for
        // entries that never appeared in the published generation.
        await this.restrictEntries(id, page => originals(id, page));
      }
      if (stale.length) await this.removeOwners(stale);
      ownerAfter = string(owners[owners.length - 1]!, "id");
      await this.mutate(() => this.publish({ type: "scope", after: ownerAfter }));
    }
    await this.mutate(() => this.publish({ type: "scope", after: null }));
  }
  async reconcile(inventory: AsyncIterable<SearchWatermark>, records: (id: string) => AsyncIterable<SearchRecord>, embed: Embed): Promise<void> {
    // The complete, retained import ledger includes offline hosts. Finish its
    // inventory before retiring any owner, independently of embedding uptime.
    const unchecked = this.needsScopeCheck();
    const retained = new Map<string, string>();
    for await (const item of inventory) retained.set(item.conversation_id, item.watermark);
    const stale: string[] = [], published = new Set<string>(), clean = new Map<string, string>();
    for (const row of this.db.prepare("SELECT id,watermark,dirty FROM conversations").iterate()) {
      const id = string(row, "id"), watermark = string(row, "watermark");
      if (!retained.has(id)) stale.push(id);
      else {
        if (watermark !== "") published.add(id);
        if (number(row, "dirty") === 0) clean.set(id, watermark);
      }
    }
    for (let offset = 0; offset < stale.length; offset += 64) await this.removeOwners(stale.slice(offset, offset + 64));
    // Interrupted staging leaves the first watermark empty. A completed
    // metadata-only chat has a published watermark even when it has no chunks.
    const fresh: string[] = [], refresh: string[] = [];
    for (const id of retained.keys()) (published.has(id) ? refresh : fresh).push(id);
    const ordered = fresh.concat(refresh);
    const checkpoints = this.db.prepare("SELECT c.id,c.watermark FROM json_each(?) ids JOIN conversations c ON c.id=ids.value WHERE c.dirty=0");
    let verifiedThrough = stale.length === 0 ? ordered.length : 0, readAhead = 64;
    const missingSources: Error[] = [];
    for (let offset = 0; offset < ordered.length;) {
      // An awaited write can invalidate any later checkpoint. Read clean runs
      // together and check one owner first when consecutive owners need work.
      if (!unchecked && offset === verifiedThrough) {
        const batch = ordered.slice(offset, offset + readAhead); clean.clear();
        for (const row of checkpoints.all(JSON.stringify(batch))) clean.set(string(row, "id"), string(row, "watermark"));
        verifiedThrough = offset + batch.length; readAhead = 64;
      }
      const id = ordered[offset++]!, watermark = retained.get(id)!;
      if (!unchecked && clean.get(id) === watermark) continue;
      try {
        await this.upsert(id, watermark, published.has(id) ? records(id) : firstPublicationRecords(id, records), embed);
      } catch (error) {
        if (!(error instanceof MissingSearchSource)) throw error;
        // Keep its dirty reservation for a later retry. Other owners can still
        // publish without this cold original or exposing its incomplete staging.
        missingSources.push(error.original);
      }
      verifiedThrough = offset; readAhead = 1;
    }
    if (missingSources.length === 1) throw missingSources[0];
    if (missingSources.length > 1) throw new AggregateError(missingSources, `Missing source evidence for ${missingSources.length} Codex chats: ${missingSources[0]!.message}`);
    if (unchecked) await this.mutate(() => this.publish({ type: "scope", after: null }));
  }
  async rebuild(inventory: AsyncIterable<SearchWatermark>, records: (id: string) => AsyncIterable<SearchRecord>, embed: Embed): Promise<void> {
    await this.mutate(async () => { await this.publish({ type: "reset" }); this.space = undefined; });
    await this.reconcile(inventory, records, embed);
  }
  async search(query: string, embed: Embed | undefined, source_refs: string[] = [], limit = 8, mode: SearchMode = "semantic", signal?: AbortSignal): Promise<SearchResult> {
    signal?.throwIfAborted();
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 50) throw new Error("Search limit must be 1 to 50");
    if (this.closed) throw new Error("Search index is closed");
    if (this.needsScopeCheck()) return { candidates: [], gaps: ["Verifying the Codex-only search index"] };
    let vector: Uint8Array | null = null, selected: EmbeddingSpace | null = null;
    const gaps: string[] = [];
    if (mode !== "literal" && query.trim().length > 0 && embed !== undefined) {
      try {
        // Query embedding retains its caller's host ownership and cancellation.
        const batch = await embed([query], "query"); signal?.throwIfAborted(); validate(batch, 1);
        if (this.closed) throw new Error("Search index is closed");
        await this.setSpace(batch.space); selected = batch.space;
        vector = new Uint8Array(new Float32Array(batch.vectors[0]!).buffer);
      } catch (error) {
        signal?.throwIfAborted();
        if (this.closed) throw new Error("Search index is closed");
        gaps.push(error instanceof Error ? error.message : "Semantic retrieval is unavailable");
      }
    }
    if (this.closed) throw new Error("Search index is closed");
    signal?.throwIfAborted();
    const input: PublishedSearch = { query, vector, space: selected, source_refs, limit, mode, gaps };
    if (this.source === undefined) return readPublished(this.db, input);
    // Automatic keyword context cannot queue behind whole-corpus vector scans.
    // Both lanes retain the same ranking, snapshot and publication rules.
    const lane: SearchMode = vector === null ? "keyword" : "semantic";
    let reader = this.readers.get(lane);
    if (reader === undefined) {
      reader = new IndexWorker("./search-worker.js", this.source, "Published history reader");
      this.readers.set(lane, reader);
    }
    if (!signal) return reader.request(input);
    // The reader can be in SQLite when another lookup expires. Skip canceled
    // requests at dequeue and between SQL statements without disturbing peers.
    const cancellation = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT));
    const cancel = () => Atomics.store(cancellation, 0, 1);
    signal.addEventListener("abort", cancel, { once: true });
    try {
      return await awaitWithContext(reader.request({ ...input, cancellation }), withAbortSignal(signal, BACKGROUND_CONTEXT));
    } finally { signal.removeEventListener("abort", cancel); }
  }
}

export function searchTerms(text: string): string[] { return text.match(/[\p{L}\p{N}_]+/gu) ?? []; }

/** Shared by private in-memory indexes and the file-backed read-only worker. */
export function readPublished(db: DatabaseSync, input: PublishedSearch): SearchResult {
  const { query, source_refs, limit, mode, cancellation } = input;
  const check = () => {
    if (cancellation && Atomics.load(cancellation, 0)) throw new Error("History lookup was canceled");
  };
  check();
  db.exec("BEGIN");
  try {
    if (db.prepare("SELECT 1 FROM metadata WHERE key='codex_scope_pending'").get()) return { candidates: [], gaps: ["Verifying the Codex-only search index"] };
    let dense: RankedChunk[] = []; let lexical: RankedChunk[] = [];
    const gaps: string[] = []; const take = Math.min(200, limit * 10);
    const exactIds = new Set<number>();
    const dirty = db.prepare("SELECT count(*) AS count FROM conversations WHERE dirty<>0").get();
    if (dirty !== undefined && number(dirty, "count") > 0) gaps.push(`${number(dirty, "count")} conversations await indexing`);
    const provenancePending = sourceSetsPending(db);
    if (provenancePending) gaps.push("History source provenance migration is in progress");
    gaps.push(...input.gaps);
    try {
      if (input.vector !== null) {
        const saved = db.prepare("SELECT value FROM metadata WHERE key='space'").get();
        if (saved === undefined || JSON.stringify(space(JSON.parse(string(saved, "value")))) !== JSON.stringify(space(input.space))) {
          throw new Error("Embedding space changed; rebuild the search index");
        }
        const candidates = useCandidates(db, input.vector) ? candidateRanks(db, input.vector, take) : undefined;
        dense = (candidates ?? db.prepare("SELECT rowid AS id,distance AS value FROM chunk_vectors WHERE embedding MATCH ? AND k=? ORDER BY distance")
          .all(input.vector, take)).map((row) => ({ id: number(row, "id"), value: number(row, "value") }));
      }
    } catch (error) { gaps.push(error instanceof Error ? error.message : "Semantic retrieval is unavailable"); }
    // One snapshot owns ranks, coverage, and rowids through hydration, including
    // while the writable owner publishes a replacement on another thread.
    check();
    const exact = [...new Set([...source_refs, query.trim()])].filter((ref) => ref.length > 0 && ref.length <= 2048).slice(0, 64);
    if (exact.length > 0) {
      const parameters = exact.map(() => "?").join(",");
      const current = `SELECT c.chunk_id AS id FROM source_set_refs r JOIN chunk_source_sets c ON c.set_id=r.set_id WHERE r.ref IN (${parameters})`;
      const legacy = provenancePending && db.prepare("SELECT 1 FROM sqlite_schema WHERE name='source_refs'").get() !== undefined;
      const matches = db.prepare(legacy
        ? `SELECT DISTINCT id FROM (${current} UNION ALL SELECT r.chunk_id AS id FROM source_refs r
          WHERE r.ref IN (${parameters}) AND NOT EXISTS (SELECT 1 FROM chunk_source_sets c WHERE c.chunk_id=r.chunk_id)) LIMIT ?`
        : `SELECT DISTINCT id FROM (${current}) LIMIT ?`).all(...exact, ...(legacy ? exact : []), take).map((row) => number(row, "id"));
      for (const id of matches) exactIds.add(id);
    }
    check();
    const terms = searchTerms(query);
    const tokens = mode === "literal" ? terms : terms.slice(0, 32);
    if (tokens.length > 0) lexical = db.prepare("SELECT rowid AS id,rank AS value FROM chunks_fts WHERE chunks_fts MATCH ? ORDER BY rank LIMIT ?")
      .all(tokens.map((token) => `"${token.replaceAll('"', '""')}"`).join(mode === "literal" ? " AND " : " OR "), take).map((row) => ({ id: number(row, "id"), value: number(row, "value") }));
    check();
    const scores = new Map<number, number>();
    const rank = (ids: number[], tier: 1 | 2 | 3) => ids.forEach((id, index) => scores.set(id, tier + 1 / (60 + index + 1)));
    // Incidental word overlap must not displace a semantic match. The other
    // channel breaks equal distances/ranks and fills remaining slots.
    const primary = mode === "semantic" ? dense : lexical;
    const secondary = mode === "semantic" ? lexical : dense;
    const secondaryRanks = new Map(secondary.map((chunk, index) => [chunk.id, index]));
    primary.sort((left, right) => left.value - right.value ||
      (secondaryRanks.get(left.id) ?? take) - (secondaryRanks.get(right.id) ?? take) || left.id - right.id);
    rank(secondary.map((chunk) => chunk.id), 1);
    rank(primary.map((chunk) => chunk.id), 2);
    // Exact source identity outranks either search mode.
    rank([...exactIds].sort((left, right) => (scores.get(right) ?? 0) - (scores.get(left) ?? 0) || left - right), 3);
    if (scores.size === 0) return { candidates: [], gaps };
    const rows = db.prepare(`SELECT id,conversation_id,entry_id FROM chunks WHERE id IN (${[...scores].map(() => "?").join(",")})`).all(...scores.keys());
    const candidates = new Map<string, { conversation_id: string; score: number; matches: { id: number; entry_id: string }[] }>();
    for (const row of rows.sort((left, right) => (scores.get(number(right, "id")) ?? 0) - (scores.get(number(left, "id")) ?? 0))) {
      const id = string(row, "conversation_id"); let candidate = candidates.get(id);
      if (candidate === undefined) { candidate = { conversation_id: id, score: scores.get(number(row, "id")) ?? 0, matches: [] }; candidates.set(id, candidate); }
      const entry_id = string(row, "entry_id");
      if (candidate.matches.length < 3 && !candidate.matches.some((match) => match.entry_id === entry_id)) {
        candidate.matches.push({ id: number(row, "id"), entry_id });
      }
    }
    const ranked = [...candidates.values()].sort((left, right) => right.score - left.score).slice(0, limit);
    const references = new Map<string, string[]>();
    const ids = ranked.flatMap(candidate => candidate.matches.map(match => match.id));
    const hydrated = new Map(db.prepare(`SELECT id,text,source_set FROM chunks WHERE id IN (${ids.map(() => "?").join(",")})`).all(...ids)
      .map(row => [number(row, "id"), row]));
    const sets = [...new Set([...hydrated.values()].map(row => string(row, "source_set")).filter(set => !set.startsWith("[")))];
    if (sets.length > 0) for (const row of db.prepare(`SELECT id,refs FROM source_sets WHERE id IN (${sets.map(() => "?").join(",")})`).all(...sets)) {
      references.set(string(row, "id"), sourceReferences(string(row, "refs")));
    }
    const selected: SearchCandidate[] = ranked.map(candidate => ({ ...candidate, matches: candidate.matches.map(match => {
      const row = hydrated.get(match.id); if (row === undefined) throw new Error("Missing published search chunk");
      const set = string(row, "source_set");
      let refs = references.get(set);
      if (refs === undefined) {
        if (!set.startsWith("[")) throw new Error("Missing published search provenance");
        refs = sourceReferences(set); references.set(set, refs);
      }
      return { entry_id: match.entry_id, text: string(row, "text"), source_refs: refs };
    }) }));
    if (selected.length > 0) for (const row of db.prepare(`SELECT gaps FROM conversations WHERE id IN (${selected.map(() => "?").join(",")})`).all(...selected.map((candidate) => candidate.conversation_id))) {
      const coverage: unknown = JSON.parse(string(row, "gaps"));
      if (!Array.isArray(coverage) || !coverage.every((gap): gap is string => typeof gap === "string")) throw new Error("Invalid indexed source coverage");
      gaps.push(...coverage);
    }
    return { candidates: selected, gaps: [...new Set(gaps)] };
  } finally { db.exec("ROLLBACK"); }
}
