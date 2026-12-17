import { defineDoc, type Tx } from "@earendil-works/pi-durable";
import type { InboxExclusion } from "./generated/InboxExclusion.js";
import type { ScheduledJob } from "./generated/ScheduledJob.js";

// Keep the active catalog's Inbox policy independent of the job snapshot
// captured by an earlier task, and of whether the reviewer has a job at all.
const Policy = defineDoc<{ rules: InboxExclusion[] }>({
  kind: "agent.inbox.policy", scope: "session", version: 1,
  initial: () => ({ rules: [] }), checkpointWhen: () => true,
});

function phrase(text: string): string {
  return text.normalize("NFKC").toLowerCase().replace(/[^\p{L}\p{N}]+/gu, " ").trim();
}

export async function syncInboxPolicy(tx: Tx, jobs: readonly ScheduledJob[]): Promise<void> {
  (await tx.doc(Policy)).rules = jobs.flatMap(job => job.inbox_exclusions ?? []);
}

export async function excludedFromInbox(tx: Tx, text: string): Promise<boolean> {
  const { rules } = await tx.doc(Policy);
  if (!rules.length) return false;
  const content = " " + phrase(text.replace(/\]\(https?:\/\/[^)]+\)/giu, "]")) + " ";
  return rules.some(rule => rule.all_of.length > 0 && rule.all_of.every(group =>
    group.some(item => {
      const term = phrase(item);
      return term.length > 0 && content.includes(" " + term + " ");
    })));
}
