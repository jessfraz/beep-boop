import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { constants, DatabaseSync, type StatementSync } from "node:sqlite";
import { test } from "node:test";
import { backfillCandidates, candidateRanks } from "../src/search-candidates.js";
import { mutatePublished } from "../src/search-mutations.js";
import { SearchIndex, type Embed, type SearchRecord } from "../src/search.js";
import { sourceSet } from "../src/search-sources.js";

class ObservedDatabase extends DatabaseSync {
  readonly statements: StatementSync[] = [];
  override prepare(sql: string): StatementSync {
    const statement = super.prepare(sql); this.statements.push(statement); return statement;
  }
}

test("candidate batches resume their durable cursor, roll back cancellation and preserve publication ownership", { timeout: 60_000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), "agent-candidate-checkpoint-")), path = join(directory, "search.sqlite");
  const index = new SearchIndex(path), vector = Array<number>(256).fill(1 / 16);
  const embed: Embed = async texts => ({ space: { id: "candidate-checkpoint", model_revision: "synthetic", model_digest: "synthetic",
    dimensions: 256, pooling: "last", normalization: "l2", instruction_version: 1 }, vectors: texts.map(() => vector) });
  async function* records(): AsyncIterable<SearchRecord> {
    for (let ordinal = 0; ordinal < 32768; ordinal++) yield { entry_id: `entry-${ordinal}`, ordinal, text: `Synthetic record ${ordinal}`, source_refs: [] };
  }
  let db: ObservedDatabase | undefined;
  try {
    await index.upsert("retained", "one", records(), embed); await index.close();
    db = new ObservedDatabase(path, { allowExtension: true });
    const database = db, extension = process.env.AGENT_SQLITE_VEC; assert.ok(extension); database.loadExtension(extension);
    database.exec("DROP TABLE IF EXISTS chunk_candidates; DELETE FROM metadata WHERE key='binary_candidates_v1'");
    const cursor = () => database.prepare("SELECT value FROM metadata WHERE key='binary_candidates_v1'").get()?.value;
    const count = () => database.prepare("SELECT count(*) AS n FROM chunk_candidates").get()?.n;
    assert.equal(backfillCandidates(database, () => false), true);
    assert.equal(cursor(), "256"); assert.equal(count(), 256);
    let canceled = false;
    database.setAuthorizer((action, table) => {
      if (action === constants.SQLITE_UPDATE && table === "metadata") canceled = true;
      return constants.SQLITE_OK;
    });
    assert.throws(() => backfillCandidates(database, () => canceled), /closed/);
    database.setAuthorizer(() => constants.SQLITE_OK);
    assert.equal(cursor(), "256"); assert.equal(count(), 256, "Canceled vector inserts must roll back with their cursor");
    while (backfillCandidates(database, () => false)) { /* Real retained vectors only. */ }
    assert.equal(cursor(), "ready"); assert.equal(count(), 32768);
    assert.deepEqual({ ...database.prepare("SELECT watermark,dirty FROM conversations WHERE id='retained'").get() }, { watermark: "one", dirty: 0 });
    const query = vector.map(value => -value);
    const queryBytes = new Uint8Array(new Float32Array(query).buffer);
    mutatePublished(database, { type: "dirty", conversation_id: "replacement" });
    const sources = sourceSet(["synthetic:replacement"]);
    mutatePublished(database, { type: "stage", conversation_id: "replacement", run: "two", sources: [sources], chunks: [0, 1].map(ordinal => ({
      entry_id: `replacement-${ordinal}`, ordinal, part: 0, hash: `replacement-${ordinal}`, text: `Replacement ${ordinal}`, source_set: sources.id,
      embedding: new Uint8Array(new Float32Array(query.map((value, position) => ordinal === 1 && position === 0 ? -value : value)).buffer),
    })) });
    mutatePublished(database, { type: "publish", conversation_id: "replacement", run: "two", watermark: "two", revision: 0, gaps: [], vectors: true });
    assert.equal(count(), 32770);
    const expected = database.prepare("SELECT rowid AS id,distance AS value FROM chunk_vectors WHERE embedding MATCH ? AND k=2 ORDER BY distance").all(queryBytes);
    const ranked = candidateRanks(database, queryBytes, 2);
    assert.deepEqual(ranked, expected, "The real binary candidate query must rerank retained floats exactly for both separated semantic matches");
    assert.deepEqual(ranked.map(row => {
      const id = row.id; assert.ok(typeof id === "number");
      return { ...database.prepare("SELECT c.entry_id,c.text,s.refs AS source_refs FROM chunks c JOIN source_sets s ON s.id=c.source_set WHERE c.id=?").get(id) };
    }), [
      { entry_id: "replacement-0", text: "Replacement 0", source_refs: '["synthetic:replacement"]' },
      { entry_id: "replacement-1", text: "Replacement 1", source_refs: '["synthetic:replacement"]' },
    ]);
    mutatePublished(database, { type: "delete", ids: ["replacement"], vectors: true });
    assert.ok(candidateRanks(database, queryBytes, 2).every(row => !ranked.some(previous => previous.id === row.id)));
    assert.equal(count(), 32768);
    const statements = new Map(database.statements.map(statement => [statement.sourceSQL, statement]));
    const plans = [...statements.values()].filter(statement => /^(SELECT|INSERT|UPDATE|DELETE)/u.test(statement.sourceSQL)).map(statement => ({
      sql: statement.sourceSQL, plan: database.prepare("EXPLAIN QUERY PLAN " + statement.expandedSQL).all(),
    }));
    t.diagnostic(JSON.stringify({ candidatePublicationPlans: plans }));
  } finally { db?.close(); await index.close(); await rm(directory, { recursive: true, force: true }); }
});

test("float reranking reads in storage order while preserving tied binary ranks and unmapped candidates", () => {
  using database = new DatabaseSync(":memory:", { allowExtension: true });
  const extension = process.env.AGENT_SQLITE_VEC; assert.ok(extension); database.loadExtension(extension); database.enableLoadExtension(false);
  database.exec("CREATE VIRTUAL TABLE chunk_vectors USING vec0(embedding float[8] distance_metric=cosine); CREATE VIRTUAL TABLE chunk_candidates USING vec0(embedding bit[8])");
  const insertion = [5, 2, 7, 4, 1, 8, 3, 6];
  const vector = (values: number[]) => new Uint8Array(new Float32Array(values).buffer);
  const query = vector([1, 0, 0, 0, 0, 0, 0, 0]);
  for (const id of insertion) {
    // Equal float distances, distinct binary distances and deliberately scattered rowids.
    const embedding = vector(Array.from({ length: 8 }, (_, index) => index < id ? 1 : -1));
    database.prepare("INSERT INTO chunk_vectors(rowid,embedding) VALUES(?,?)").run(BigInt(id), embedding);
    database.prepare("INSERT INTO chunk_candidates(rowid,embedding) VALUES(?,vec_quantize_binary(?))").run(BigInt(id), embedding);
  }
  const original = database.prepare("SELECT rowid FROM chunk_candidates WHERE embedding MATCH vec_quantize_binary(?) AND k=4096 ORDER BY distance").all(query).map(row => row.rowid);
  assert.notDeepEqual(original, insertion);
  const reads: number[] = [];
  database.function("observe_vector", (id, embedding) => {
    assert.ok(typeof id === "number" && embedding instanceof Uint8Array);
    reads.push(id); return embedding;
  });
  database.exec("CREATE TEMP VIEW chunk_vectors AS SELECT rowid,observe_vector(rowid,embedding) AS embedding FROM main.chunk_vectors");
  const top = candidateRanks(database, query, 3);
  assert.deepEqual(top.map(row => row.id), original.slice(0, 3));
  assert.equal(new Set(top.map(row => row.value)).size, 1);
  assert.deepEqual(reads, insertion, "Physical slots should be read in order even when several ranks tie across the cutoff");

  // Keep the actual vec0 storage intact and expose only partial location hints.
  database.exec("CREATE TEMP TABLE chunk_vectors_rowids(rowid INTEGER PRIMARY KEY,chunk_id INTEGER,chunk_offset INTEGER); INSERT INTO temp.chunk_vectors_rowids SELECT rowid,chunk_id,chunk_offset FROM main.chunk_vectors_rowids WHERE rowid>4");
  const retained = candidateRanks(database, query, 50);
  assert.deepEqual(retained.map(row => row.id), original);
  assert.deepEqual(retained.slice(0, 3), top);

  database.exec("DROP TABLE temp.chunk_vectors_rowids; CREATE TEMP TABLE chunk_vectors_rowids(rowid INTEGER PRIMARY KEY)");
  reads.length = 0;
  assert.deepEqual(candidateRanks(database, query, 50), retained);
  assert.deepEqual(reads, original, "An unfamiliar layout uses the original point lookups");

  database.exec("DROP TABLE temp.chunk_vectors_rowids");
  database.function("vec_version", () => "unqualified-version");
  reads.length = 0;
  assert.deepEqual(candidateRanks(database, query, 3), top);
  assert.deepEqual(reads, original);
});
