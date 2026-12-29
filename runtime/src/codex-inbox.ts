import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, InboxDoc, ROOT_CONVERSATION_ID, type Cursor as ScanCursor, type EntryId, type Harness, type Storage } from "@earendil-works/pi-durable";
import { nativeInboxTaskId as owner, Turns, type NoticeRoute } from "./codex-work.js";
import type { TaskInput } from "./generated/TaskInput.js";
import { LastTaskNotice, noticeTextIdentity, seedNoticeCasesIn, taskNoticeDigest, TaskError, type TaskStore } from "./tasks.js";
import { UserNoticeEntry } from "./transcript.js";

const Cursor = defineDoc<{ ready: boolean; last: EntryId | null; receiptCursor?: ScanCursor | null; casesReady?: true; routes?: NoticeRoute[] }>({ kind: "agent.codex.inbox", scope: "session",
  version: 1, initial: () => ({ ready: false, last: null }), checkpointWhen: () => true });
function noticeInputId(entry: EntryId): string { return "notice:" + entry; }

/** Follow the exact display admission. The reviewer's comparison token may be
 * a reservation made before its display entry or native turn existed. */
export async function lastNoticeForReview(session: Harness, taskId: string) {
  const notice = (await session.snapshot(LastTaskNotice, taskId, BACKGROUND_CONTEXT))?.notice;
  if (!notice) return null;
  const entry = await session.commit(async tx => {
    const receipt = await tx.submissionByRequest(ROOT_CONVERSATION_ID, "task-notice:" + taskNoticeDigest(taskId, notice.text));
    if (receipt?.type === "write" && receipt.status === "done") return tx.entry(UserNoticeEntry, receipt.entry);
    return undefined;
  }, BACKGROUND_CONTEXT);
  let inbox_delivery: "no_receipt" | "uncertain" | "admitted" | "completed" = "no_receipt";
  if (entry?.conversationId === ROOT_CONVERSATION_ID && entry.data.task_id === taskId && typeof entry.data.text === "string" &&
      noticeTextIdentity(entry.data.text) === noticeTextIdentity(notice.text)) {
    const turn = (await session.snapshot(Turns, JSON.stringify([owner, noticeInputId(entry.id)]), BACKGROUND_CONTEXT))?.turn;
    if (turn?.status === "reserved") inbox_delivery = "uncertain";
    else if (turn?.turn_id) inbox_delivery = turn.status === "completed" ? "completed" : "admitted";
  }
  return { ...notice, inbox_delivery };
}

export class CodexInbox {
  constructor(private readonly tasks: TaskStore) {}

  /** Start at the cutover boundary so old journal entries stay quiet. */
  async prepare(storage: Pick<Storage, "scanSubmissions">): Promise<void> {
    await this.tasks.session.root(BACKGROUND_CONTEXT);
    let complete = await this.tasks.session.commit(async tx => {
      const cursor = await tx.doc(Cursor);
      if (!cursor.casesReady) {
        await seedNoticeCasesIn(tx);
        cursor.casesReady = true;
      }
      if (cursor.ready) return cursor.receiptCursor === null;
      const latest = await tx.scanEntries({ conversationId: ROOT_CONVERSATION_ID, order: "descending" }, 1);
      cursor.last = latest.items[0]?.id ?? null;
      cursor.ready = true;
      cursor.receiptCursor = null;
      return true;
    }, BACKGROUND_CONTEXT);
    // Older inbox-only publications lack the comparison receipt. Visit native
    // admissions newest first so each missing task gets its latest proactive
    // notice. An existing reservation may belong to an undelivered review.
    while (!complete) {
      complete = await this.tasks.session.commit(async tx => {
        const cursor = await tx.doc(Cursor);
        if (cursor.receiptCursor === null) return true;
        const page = await storage.scanSubmissions({ conversationId: ROOT_CONVERSATION_ID, order: "descending" },
          128, cursor.receiptCursor, BACKGROUND_CONTEXT);
        for (const receipt of page.items) {
          if (receipt.type !== "write" || !receipt.requestId?.startsWith("task-notice:")) continue;
          const pending = receipt.status === "queued"
            ? (await tx.doc(InboxDoc, ROOT_CONVERSATION_ID)).items.find(item => item.id === receipt.id) : undefined;
          const entry = receipt.status === "done" ? await tx.entry(receipt.entry) : pending?.mode === "write" ? pending.entry : undefined;
          const data = entry?.data;
          if (entry?.kind !== UserNoticeEntry.kind || !data || typeof data !== "object" || Array.isArray(data) ||
              typeof data.task_id !== "string" || typeof data.text !== "string") continue;
          const id = taskNoticeDigest(data.task_id, data.text);
          if (receipt.requestId !== "task-notice:" + id) continue;
          const last = await tx.doc(LastTaskNotice, data.task_id, null);
          last.notice ??= { id, text: data.text };
        }
        cursor.receiptCursor = page.next ?? null;
        return cursor.receiptCursor === null;
      }, BACKGROUND_CONTEXT);
    }
  }

  async deliver(signal: AbortSignal): Promise<void> {
    const codex = this.tasks.codex;
    if (!codex) throw new TaskError("The Codex inbox transport is unavailable");
    // Drain one bounded page before admitting another. Host outages leave the
    // remaining journal in place without filling a task's pending array.
    for (;;) {
      signal.throwIfAborted();
      const page = await this.tasks.session.commit(async tx => {
        const cursor = await tx.doc(Cursor);
        if (!cursor.ready) throw new TaskError("The Codex inbox cursor has not been initialized");
        const task = await this.tasks.findIn(tx, owner);
        if (task?.pending.length) return { pending: true, more: true };
        const entries = await tx.scanEntries({ conversationId: ROOT_CONVERSATION_ID, order: "ascending",
          ...(cursor.last === null ? {} : { minEntryId: cursor.last }) }, 65);
        const notices: TaskInput[] = [];
        for (const entry of entries.items) {
          if (entry.id === cursor.last) continue;
          if (!UserNoticeEntry.is(entry) || !entry.data.text?.trim()) continue;
          const route = await codex.noticeRouteIn(tx, entry.id, entry.data.task_id);
          if (route) {
            cursor.routes ??= [];
            cursor.routes.push(route);
          } else notices.push({ id: noticeInputId(entry.id), content: entry.data.text, notice_entry: entry.id.toString() });
        }
        const last = entries.items.at(-1)?.id;
        if (last !== undefined && last !== cursor.last) cursor.last = last;
        if (!notices.length) return { pending: false, more: entries.next !== undefined };
        const created = await this.tasks.createIn(tx, { id: owner, title: "Beep Boop inbox",
          outcome: "Deliver curated notices to the native Codex inbox.", execution: "coordinator" });
        await this.tasks.updateIn(tx, owner, current => { current.pending.push(...notices); });
        return { pending: true, more: entries.next !== undefined, native: created.native };
      }, BACKGROUND_CONTEXT);
      if (page.native !== undefined) this.tasks.rememberConversation(page.native);
      if (page.pending) await codex.run(owner, signal);
      if (!page.more) break;
    }
    // Only IDs and the verified destination are pinned with the cursor.
    // An offline owner must not stall a different chat or the user's Inbox.
    const routes = (await this.tasks.session.snapshot(Cursor, BACKGROUND_CONTEXT))?.routes ?? [];
    const blocked = new Set<string>();
    let failure: unknown;
    for (const route of routes) {
      signal.throwIfAborted();
      const chat = JSON.stringify([route.host_id, route.thread_id]);
      if (blocked.has(chat)) continue;
      try {
        if (!await codex.deliverBound(route, signal)) { blocked.add(chat); continue; }
        await this.tasks.session.commit(async tx => {
          const cursor = await tx.doc(Cursor);
          if (cursor.routes) cursor.routes = cursor.routes.filter(item => item.entry !== route.entry);
        }, BACKGROUND_CONTEXT);
      } catch (error) { blocked.add(chat); failure ??= error; }
    }
    if (failure) throw failure;
  }
}
