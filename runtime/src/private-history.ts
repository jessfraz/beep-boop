import { createHash } from "node:crypto";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { CommitPublication, Cursor, EntryRecord, Storage } from "@earendil-works/pi-durable";
import { Owners, Targets, Turns, marker, nativeInboxTaskId as inbox, turnKeyParts } from "./codex-work.js";
import { type HistoryStore, ImportedItemEntry, ImportedThreadEntry } from "./history.js";
import type { SearchIndex } from "./search.js";
import type { TaskStore } from "./tasks.js";

type Receipt = { marker: string; turn: string | null };
type Visibility = { entry: (entry: EntryRecord) => boolean; title: (title: string) => boolean };
type Rule = { receipts: Receipt[]; version: string; visibility?: Promise<Visibility> };

/** Native turn IDs and submission markers are scoped to the chat that received the
 * work. The import ledger folds copies from other machines into that same chat. */
export class PrivateHistory {
  version = 0;
  private loaded = new Map<string, Rule>();
  private rules: Promise<Map<string, Rule>> | undefined;
  private checked: Promise<void> | undefined;
  constructor(private readonly storage: Pick<Storage, "scanDocuments">, private readonly tasks: TaskStore, private readonly histories: HistoryStore) {}

  imported(entry: EntryRecord): void {
    if (!ImportedItemEntry.is(entry)) return;
    const { thread_id, item } = entry.data, rule = this.loaded.get(thread_id);
    if (!rule) return;
    delete rule.visibility;
    if (item.role !== "user") return;
    const data = item.data;
    const client = data !== null && typeof data === "object" && !Array.isArray(data) ? data.clientId : null;
    // An imported native marker can settle a reservation before the daemon
    // returns its turn ID. It fences publication just like a new turn receipt.
    if (rule.receipts.some(receipt => receipt.turn === item.turn_id || receipt.marker === client ||
      (receipt.turn === null && data === null))) this.invalidate();
  }
  observeReceipts(publication: CommitPublication): void {
    const changed = publication.changes.some(change => {
      if (change.type !== "document") return false;
      const { kind, key, createdAt } = change.record;
      if (kind === Turns.definition.kind) {
        // Native turn keys are JSON-encoded [taskId, inputId]. The Inbox has no private turns.
        if (key?.startsWith(`["${inbox}",`)) return false;
        // Checking whether Codex owns a fresh Pi input creates an empty document.
        // Clearing a previously populated receipt still changes eligibility.
        return change.kind !== "change" || createdAt !== publication.seq || change.value.turn !== null;
      }
      return kind === Owners.definition.kind || (kind === Targets.definition.kind && key !== inbox);
    });
    if (changed) this.invalidate();
  }
  private invalidate(): void { this.version++; this.rules = undefined; this.checked = undefined; }

  private async load(): Promise<Map<string, Rule>> {
    const session = this.tasks.session, receipts = new Map<string, Receipt[]>();
    let cursor: Cursor | undefined;
    do {
      const page = await this.storage.scanDocuments({ scope: { kind: "session" }, kind: Turns.definition.kind, at: "current" }, 128, cursor, BACKGROUND_CONTEXT);
      for (const document of page.items) {
        if (!document.key) throw new Error("A native turn receipt is missing its key");
        const [id, inputId] = turnKeyParts(document.key);
        if (id === inbox) continue;
        const receipt = await session.snapshot(Turns, document.key, BACKGROUND_CONTEXT), turn = receipt?.turn;
        if (!turn || (turn.status !== "reserved" && turn.turn_id === null)) continue;
        const target = receipt.retired_target ?? (await session.snapshot(Targets, id, BACKGROUND_CONTEXT))?.target;
        if (!target?.thread_id) continue;
        const owner = await session.snapshot(Owners, JSON.stringify([target.host_id, target.thread_id]), BACKGROUND_CONTEXT);
        if (owner?.task_id !== id || !(receipt.retired_target && owner.retired) &&
            !await this.tasks.privateNativeInput(await this.tasks.get(id), inputId)) continue;
        const list = receipts.get(target.thread_id) ?? [];
        list.push({ marker: marker(document.key), turn: turn.status === "reserved" ? null : turn.turn_id });
        receipts.set(target.thread_id, list);
      }
      cursor = page.next;
    } while (cursor);
    return new Map([...receipts].map(([id, values]) => [id, { receipts: values,
      version: createHash("sha256").update(JSON.stringify(values.sort((a, b) => a.marker.localeCompare(b.marker)))).digest("hex") }]));
  }

  private current(): Promise<Map<string, Rule>> {
    if (!this.rules) {
      const version = this.version;
      this.rules = this.load().then(rules => {
        if (version !== this.version) return this.current();
        for (const [thread, rule] of rules) {
          const previous = this.loaded.get(thread);
          if (previous?.version === rule.version && previous.visibility) rule.visibility = previous.visibility;
        }
        this.loaded = rules; return rules;
      }).catch(error => { if (version === this.version) this.rules = undefined; throw error; });
    }
    return this.rules;
  }

  private view(id: string, rule: Rule): Promise<Visibility> {
    return rule.visibility ??= this.visibility(id, rule.receipts).catch(error => { delete rule.visibility; throw error; });
  }

  private async visibility(id: string, receipts: Receipt[]): Promise<Visibility> {
    const conversation = await this.histories.conversation(id);
    if (!conversation) throw new Error("Missing imported native conversation");
    const privateTurns = new Set(receipts.flatMap(receipt => receipt.turn === null ? [] : [receipt.turn]));
    const markers = new Set(receipts.map(receipt => receipt.marker)), titles = new Set<string>();
    const users = new Map<string, { turn: string; id: string; order: number; matched: boolean; title: string }>();
    const unresolved = receipts.some(receipt => receipt.turn === null);
    let cursor: Cursor | undefined;
    do {
      const page = await conversation.entries({ order: "ascending" }, 128, cursor, BACKGROUND_CONTEXT);
      for (const entry of page.items) {
        if (!ImportedItemEntry.is(entry) || entry.data.item.role !== "user") continue;
        const item = entry.data.item;
        // A confirmed native turn already identifies its first input even in
        // older history without clientId. Only an uncertain receipt needs to
        // recover the marker from a separately stored original.
        const data = item.data ?? (unresolved ? await this.histories.original(entry) : null);
        const matched = data !== null && typeof data === "object" && !Array.isArray(data) &&
          typeof data.clientId === "string" && markers.has(data.clientId);
        if (matched) privateTurns.add(item.turn_id);
        users.set(JSON.stringify([item.turn_id, item.id]), { turn: item.turn_id, id: item.id, order: item.order, matched,
          title: Array.from(item.text.replace(/\s+/gu, " ").trim()).slice(0, 128).join("").trimEnd() });
      }
      cursor = page.next;
    } while (cursor);
    const steered = new Map<string, number>();
    const admittedUsers = new Map<string, { id: string; order: number; matched: boolean }>();
    for (const user of users.values()) {
      const first = admittedUsers.get(user.turn);
      if (!first || (user.matched && !first.matched) || (first.matched === user.matched && user.order < first.order)) {
        admittedUsers.set(user.turn, user);
      }
    }
    let personal = false;
    for (const user of users.values()) {
      if (!privateTurns.has(user.turn)) personal = true;
      else if (user.matched || admittedUsers.get(user.turn)?.id === user.id) titles.add(user.title);
      else {
        personal = true;
        steered.set(user.turn, Math.min(steered.get(user.turn) ?? Infinity, user.order));
      }
    }
    const title = (name: string) => personal && !titles.has(name);
    return { title, entry: entry => {
      if (ImportedThreadEntry.is(entry)) return title(entry.data.thread.title);
      if (!ImportedItemEntry.is(entry)) return false;
      const item = entry.data.item;
      return !privateTurns.has(item.turn_id) || item.order >= (steered.get(item.turn_id) ?? Infinity);
    } };
  }

  async projection(id: string): Promise<{ visible?: Visibility["entry"]; title?: string }> {
    const rules = await this.current();
    if (!rules.size) return {};
    const imported = await this.histories.byConversation(id), rule = imported && rules.get(imported.thread.id);
    if (!rule || !imported) return {};
    const view = await this.view(id, rule);
    return { visible: view.entry, ...(view.title(imported.thread.title) ? {} : { title: "Codex conversation" }) };
  }

  async suffix(thread: string): Promise<string> {
    const rule = (await this.current()).get(thread);
    return rule ? "/" + rule.version : "";
  }

  /** Scrub old published and interrupted generations before a public read,
   * even if the embedding host is offline. Unchanged personal vectors stay live. */
  async check(index: SearchIndex): Promise<void> {
    const version = this.version;
    await (this.checked ??= (async () => {
      // A stage already posted to the SQLite writer can finish after the receipt.
      // Wait only for posted writes. A model request may still own an embedding.
      await index.settledWrites();
      for (const [thread, rule] of await this.current()) {
        const source = await this.histories.searchCheckpoint(thread);
        if (!source) continue;
        const id = source.conversation_id, checkpoint = index.checkpoint(id);
        if (!checkpoint || (!checkpoint.dirty && checkpoint.watermark === source.watermark + "/" + rule.version)) continue;
        const view = await this.view(id, rule);
        await index.restrictEntries(id, entries => this.histories.importedEntries(id, entries, view.entry));
      }
    })().catch(error => { if (version === this.version) this.checked = undefined; throw error; }));
    if (version !== this.version) await this.check(index);
  }
}
