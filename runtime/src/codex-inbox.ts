import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, ROOT_CONVERSATION_ID, type EntryId } from "@earendil-works/pi-durable";
import type { TaskInput } from "./generated/TaskInput.js";
import { scheduledTaskId } from "./scheduled.js";
import { TaskError, type TaskStore } from "./tasks.js";
import { UserNoticeEntry } from "./transcript.js";

const Cursor = defineDoc<{ ready: boolean; last: EntryId | null }>({ kind: "agent.codex.inbox", scope: "session",
  version: 1, initial: () => ({ ready: false, last: null }), checkpointWhen: () => true });
const owner = scheduledTaskId("beep-boop:codex-inbox");

export class CodexInbox {
  constructor(private readonly tasks: TaskStore) {}

  /** Start at the cutover boundary so old journal entries stay quiet. */
  async prepare(): Promise<void> {
    await this.tasks.session.root(BACKGROUND_CONTEXT);
    await this.tasks.session.commit(async tx => {
      const cursor = await tx.doc(Cursor);
      if (cursor.ready) return;
      const latest = await tx.scanEntries({ conversationId: ROOT_CONVERSATION_ID, order: "descending" }, 1);
      cursor.last = latest.items[0]?.id ?? null;
      cursor.ready = true;
    }, BACKGROUND_CONTEXT);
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
          if (UserNoticeEntry.is(entry) && entry.data.text?.trim()) notices.push({ id: "notice:" + entry.id,
            content: entry.data.text, notice_entry: entry.id.toString() });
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
      if (!page.more) return;
    }
  }
}
