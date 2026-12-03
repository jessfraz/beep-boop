import type { Harness, Storage } from "@earendil-works/pi-durable";
import type { HostCall, TaskStore } from "./tasks.js";
import { isHistoryEntry, type HistoryStore } from "./history.js";
import { SearchIndex, SearchScopeChanged, type Embed, type SearchResult } from "./search.js";
import { PrivateHistory } from "./private-history.js";
import { Owners, Targets, Turns } from "./codex-work.js";
import type { SearchMode } from "./generated/SearchMode.js";

/** Commit notifications enqueue work; indexing never reenters the Pi commit. */
export class Retrieval {
  private index: SearchIndex | undefined;
  private ready = false;
  private readonly dirty = new Map<string, string>();
  private readonly unsubscribe: () => void;
  private syncing = Promise.resolve();
  private pendingSyncs = 0;
  private scopeCheck: Promise<void> | undefined;
  private scopeError: string | undefined;
  private closing: Promise<void> | undefined;
  private readonly privateHistory: PrivateHistory;
  constructor(session: Harness, private readonly histories: HistoryStore, private readonly tasks: TaskStore, private readonly path: string, storage: Pick<Storage, "scanDocuments">) {
    this.privateHistory = new PrivateHistory(storage, tasks, histories);
    tasks.useHistory(histories, async id => (await this.privateHistory.projection(id)).visible);
    const observation = session.observeCommits({ advance: (publication) => {
      if (publication.changes.some(change => change.type === "document" && [Turns.definition.kind, Targets.definition.kind, Owners.definition.kind].includes(change.record.kind))) this.privateHistory.invalidate();
      for (const change of publication.changes) if (change.type === "entry" && (isHistoryEntry(change.value) || change.value.kind === "agent.source_links")) {
        this.privateHistory.imported(change.value);
        this.dirty.set(change.value.conversationId.toString(), change.value.id.toString());
      }
    }, end: () => {} });
    this.unsubscribe = () => observation.detach();
  }
  close(): Promise<void> {
    if (this.closing !== undefined) return this.closing;
    this.unsubscribe(); this.dirty.clear();
    // Retire the workers before draining callbacks. Queued callbacks observe
    // closure before opening an index; active effects keep their real owner.
    const queued = this.syncing;
    return this.closing = (async () => { await this.index?.close(); await this.scopeCheck?.catch(() => {}); await queued; })();
  }
  private assertOpen(): void {
    if (this.closing !== undefined) throw new Error("History retrieval is closed");
  }
  private open(): SearchIndex { this.assertOpen(); return this.index ??= new SearchIndex(this.path, undefined, () => this.privateHistory.version); }
  private embed(call: HostCall, signal?: AbortSignal): Embed {
    return async (texts, purpose) => {
      this.assertOpen(); signal?.throwIfAborted();
      const result = await call({ type: "embed", texts, purpose });
      this.assertOpen(); signal?.throwIfAborted();
      if (result.type === "failed") throw new Error(result.message);
      if (result.type !== "embeddings") throw new Error("Embedding host returned another response type");
      return result.batch;
    };
  }
  private queue(action: () => Promise<void>): Promise<void> {
    if (this.closing !== undefined) return Promise.reject(new Error("History retrieval is closed"));
    this.pendingSyncs += 1;
    const operation = this.syncing.then(() => { this.assertOpen(); return action(); })
      .finally(() => { this.pendingSyncs -= 1; });
    this.syncing = operation.catch(() => {}); return operation;
  }
  private async *scan<T>(items: AsyncIterable<T>, signal?: AbortSignal): AsyncGenerator<T> {
    this.assertOpen(); signal?.throwIfAborted();
    for await (const item of items) {
      this.assertOpen(); signal?.throwIfAborted(); yield item;
    }
  }
  private async *inventory(signal?: AbortSignal) {
    for await (const record of this.scan(this.histories.inventory(), signal)) {
      yield { conversation_id: record.conversation_id, watermark: record.watermark + await this.privateHistory.suffix(record.thread_id) };
    }
  }
  private async *records(id: string, signal?: AbortSignal) {
    const { visible } = await this.privateHistory.projection(id);
    yield* this.scan(this.tasks.records(id, visible), signal);
  }
  private async changed(call: HostCall, signal?: AbortSignal): Promise<void> {
    const index = this.open(), embed = this.embed(call, signal);
    for (const [id, queued] of [...this.dirty]) {
      this.assertOpen(); signal?.throwIfAborted();
      const imported = await this.histories.byConversation(id);
      if (!imported) { if (this.dirty.get(id) === queued) this.dirty.delete(id); continue; }
      const watermark = queued + await this.privateHistory.suffix(imported.thread.id), checkpoint = index.checkpoint(id);
      if (checkpoint?.watermark === watermark && !checkpoint.dirty) {
        if (this.dirty.get(id) === queued) this.dirty.delete(id);
        continue;
      }
      await index.upsert(id, watermark, this.records(id, signal), embed);
      if (this.dirty.get(id) === queued) this.dirty.delete(id);
    }
  }
  private scope(): Promise<void> | undefined {
    const index = this.open();
    if (!index.needsScopeCheck()) return;
    return this.scopeCheck ??= index.restrictToCodex(this.scan(this.histories.inventory()), (id, entries) => this.histories.importedEntries(id, entries))
      .then(() => { this.scopeError = undefined; }, error => { this.scopeError = error instanceof Error ? error.message : "Codex history validation failed"; throw error; })
      .finally(() => { this.scopeCheck = undefined; });
  }
  /** Full catchup keeps the explicit import request's host-call ownership. */
  sync(call: HostCall, all = false, signal?: AbortSignal): Promise<void> {
    return this.queue(async () => {
      for (;;) {
        try {
          signal?.throwIfAborted();
          await this.privateHistory.check(this.open());
          await this.scope();
          if (!this.ready || all) {
            await this.open().reconcile(this.inventory(signal),
              (id) => this.records(id, signal), this.embed(call, signal));
            this.ready = true;
          }
          await this.changed(call, signal);
          return;
        } catch (error) {
          if (!(error instanceof SearchScopeChanged)) throw error;
          this.ready = false;
        }
      }
    });
  }
  private async publicCandidates(result: SearchResult) {
    return Promise.all(result.candidates.map(async candidate => {
      const { title } = await this.privateHistory.projection(candidate.conversation_id);
      return title ? { ...candidate, title } : candidate;
    }));
  }
  scrubPrivateHistory(): Promise<void> { return this.privateHistory.check(this.open()); }

  private async published(read: (index: SearchIndex) => Promise<SearchResult>): Promise<SearchResult> {
    for (;;) {
      const index = this.open(), version = this.privateHistory.version;
      await this.privateHistory.check(index);
      void this.scope()?.catch(() => {});
      const result = await read(index), candidates = await this.publicCandidates(result);
      if (version === this.privateHistory.version) return { candidates, gaps: result.gaps };
    }
  }
  /** Automatic context must not hold user admission behind corpus catchup. */
  async snapshot(query: string, sources: string[], limit: number): Promise<SearchResult> {
    const coverage = "Automatic context includes published keyword matches and current task metadata only. Use search_tasks for semantic lookup before starting separate work when this context is insufficient.";
    try {
      const result = await this.published(index => index.search(query, undefined, sources, limit, "keyword"));
      return { candidates: result.candidates, gaps: [coverage, ...result.gaps, ...(this.scopeError ? [this.scopeError] : [])] };
    } catch (error) {
      return { candidates: [], gaps: [coverage, error instanceof Error ? error.message : "History search is unavailable"] };
    }
  }
  async search(query: string, sources: string[], limit: number, call: HostCall, importing = false, mode: SearchMode = "semantic"): Promise<SearchResult> {
    const gaps: string[] = [];
    // The durable background lane owns indexing and its host effects. A lookup
    // must not inherit arbitrary document inference or a catch-up queue.
    if (importing) gaps.push("Codex history import and indexing are in progress");
    else if (this.pendingSyncs > 0) gaps.push("History indexing is in progress; results use the published index");
    else if (this.dirty.size > 0) gaps.push("History changes await indexing; results use the published index");
    else if (!this.ready) gaps.push("History index freshness is unverified; results use the published index");
    try {
      const result = await this.published(index => index.search(query, this.embed(call), sources, limit, mode));
      return { candidates: result.candidates, gaps: [...gaps, ...result.gaps, ...(this.scopeError ? [this.scopeError] : [])] };
    } catch (error) { return { candidates: [], gaps: [...gaps, error instanceof Error ? error.message : "History search is unavailable"] }; }
  }
}
