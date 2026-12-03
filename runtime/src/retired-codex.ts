import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { Conversation, Cursor, EntryId, Storage } from "@earendil-works/pi-durable";
import { Owners, Targets, Turns, marker, turnKeyParts } from "./codex-work.js";
import type { CodexThreadPage } from "./generated/CodexThreadPage.js";
import type { RetiredPrivateChat } from "./generated/RetiredPrivateChat.js";
import type { TaskRecord } from "./generated/TaskRecord.js";
import { type HistoryStore, ImportedItemEntry } from "./history.js";
import { scheduledTaskId } from "./scheduled.js";
import { TaskError, type TaskStore } from "./tasks.js";

type Candidate = {
  chat: RetiredPrivateChat; digest: string; task: TaskRecord; conversation: Conversation; tail: EntryId | undefined;
  turns: Map<string, string>; importedWatermark: string | undefined;
};
type List = (host: string, archived: boolean, cursor: string | null) => Promise<CodexThreadPage>;

/** The operator supplies the complete pre-deletion native turn set. A current
 * catalog miss alone cannot distinguish deleted background work from a lost user chat. */
export async function retirePrivateChats(tasks: TaskStore, storage: Pick<Storage, "scanDocuments" | "findDocument">, histories: HistoryStore,
  chats: readonly RetiredPrivateChat[], list: List): Promise<void> {
  const session = tasks.session, candidates = new Map<string, Candidate>(), hosts = new Map<string, Set<string>>();
  for (const chat of chats) {
    const { task_id, host_id, thread_id, turn_ids } = chat;
    if (!host_id.trim() || !thread_id.trim() || !turn_ids.length || turn_ids.some(id => !id.trim()) ||
        new Set(turn_ids).size !== turn_ids.length || task_id === scheduledTaskId("beep-boop:codex-inbox")) throw new TaskError("Invalid private chat retirement evidence");
    const digest = marker(JSON.stringify([...turn_ids].sort()));
    const owner = await session.snapshot(Owners, JSON.stringify([host_id, thread_id]), BACKGROUND_CONTEXT);
    if (owner?.task_id !== task_id) throw new TaskError("The verified chat belongs to another task or host");
    if (owner.retired === digest) continue;
    if (owner.retired || candidates.has(task_id)) throw new TaskError("Conflicting private chat retirement evidence");
    const task = await tasks.get(task_id), conversation = await tasks.conversation(task.conversation_id);
    const tail = await session.commit(tx => tx.latestEntryId(conversation.id), BACKGROUND_CONTEXT);
    candidates.set(task_id, { chat, digest, task, conversation, tail, turns: new Map(), importedWatermark: undefined });
    const ids = hosts.get(host_id) ?? new Set(); ids.add(thread_id); hosts.set(host_id, ids);
  }
  if (!candidates.size) return;
  for (const [host, ids] of hosts) for (const archived of [false, true]) {
    let cursor: string | null = null;
    const seen = new Set<string>();
    do {
      const page = await list(host, archived, cursor);
      if (page.threads.some(thread => ids.has(thread.id))) throw new TaskError("A proposed private chat remains in its native catalog");
      cursor = page.next_cursor;
      if (cursor !== null) {
        if (!cursor || seen.has(cursor)) throw new TaskError("Incomplete native chat inventory");
        seen.add(cursor);
      }
    } while (cursor !== null);
  }
  // Scan the receipt family once for the batch, including reservations that never obtained a native ID.
  let cursor: Cursor | undefined;
  do {
    const page = await storage.scanDocuments({ scope: { kind: "session" }, kind: Turns.definition.kind, at: "current" }, 128, cursor, BACKGROUND_CONTEXT);
    for (const doc of page.items) {
      if (!doc.key) throw new TaskError("A native turn receipt is missing its key");
      const [taskId, input] = turnKeyParts(doc.key), candidate = candidates.get(taskId);
      if (!candidate) continue;
      const saved = await session.snapshot(Turns, doc.key, BACKGROUND_CONTEXT), turn = saved?.turn;
      if (!turn || saved.retired_target || turn.status === "interrupted" && turn.turn_id === null) continue;
      if (turn.status === "reserved" || turn.status === "running" || !turn.turn_id || candidate.turns.has(turn.turn_id) ||
          !candidate.chat.turn_ids.includes(turn.turn_id) || input.startsWith("manual:") || !await tasks.privateNativeInput(candidate.task, input)) {
        throw new TaskError("The task has an uncertain, personal or unverified native turn");
      }
      candidate.turns.set(turn.turn_id, doc.key);
    }
    cursor = page.next;
  } while (cursor);
  for (const candidate of candidates.values()) {
    if (candidate.turns.size !== candidate.chat.turn_ids.length) throw new TaskError("The verified turn set differs from coordinator receipts");
    candidate.importedWatermark = await checkImportedUsers(histories, candidate);
  }
  for (const { chat, digest, conversation, tail, turns, importedWatermark } of candidates.values()) await session.commit(async tx => {
    const { task_id, host_id, thread_id } = chat, owner = await tx.doc(Owners, JSON.stringify([host_id, thread_id]), null);
    if (owner.task_id !== task_id) throw new TaskError("The verified chat owner changed");
    if (owner.retired === digest) return;
    const binding = await tx.doc(Targets, task_id, null), task = await tasks.findIn(tx, task_id);
    if (owner.retired || binding.target?.host_id !== host_id || binding.target.thread_id !== thread_id ||
        !task || task.scheduled_run || task.worker.state !== "unassigned" || task.agents.length ||
        task.sources.some(ref => ref.provider === "codex" && ref.thread_id === thread_id && ref.account !== host_id) ||
        !await tasks.canSettleScheduledIn(tx, task_id, conversation.id) ||
        await tx.latestEntryId(conversation.id) !== tail || !await histories.canRetirePrivateIn(tx, storage, thread_id, importedWatermark)) {
      throw new TaskError("The task is active or its audited native binding or history changed");
    }
    for (const [id, key] of turns) {
      const saved = await tx.doc(Turns, key, null), turn = saved.turn;
      if (!turn || turn.status === "reserved" || turn.status === "running" || turn.turn_id !== id || saved.retired_target) throw new TaskError("The verified native turn changed");
      saved.retired_target = { host_id, thread_id };
    }
    owner.retired = digest; binding.target = null;
    await tasks.relinkSourcesIn(tx, task_id, [], [{ provider: "codex", account: host_id, thread_id }]);
  }, BACKGROUND_CONTEXT);
}

async function checkImportedUsers(histories: HistoryStore, candidate: Candidate): Promise<string | undefined> {
  const imported = await histories.searchCheckpoint(candidate.chat.thread_id);
  if (!imported) return;
  const conversation = await histories.conversation(imported.conversation_id);
  if (!conversation) throw new TaskError("Imported chat evidence is unavailable");
  const users = new Map<string, string>();
  let cursor: Cursor | undefined;
  do {
    const page = await conversation.entries({}, 128, cursor, BACKGROUND_CONTEXT);
    for (const entry of page.items) {
      if (!ImportedItemEntry.is(entry) || entry.data.item.role !== "user") continue;
      const item = entry.data.item, key = candidate.turns.get(item.turn_id), previous = users.get(item.turn_id);
      const data = item.data ?? await histories.original(entry);
      const client = data && typeof data === "object" && !Array.isArray(data) ? data.clientId : undefined;
      if (!key || previous !== undefined && previous !== item.id || typeof client === "string" && client !== marker(key)) throw new TaskError("Imported chat contains additional user input");
      users.set(item.turn_id, item.id);
    }
    cursor = page.next;
  } while (cursor);
  return imported.watermark;
}
