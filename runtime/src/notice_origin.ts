import { createHash } from "node:crypto";
import { defineDoc } from "@earendil-works/pi-durable";
import type { NoticeOrigin } from "./generated/NoticeOrigin.js";

/** Actor-local lineage seeds later continuations and child admission. Notices
 * read the immutable input snapshot, never this mutable admission default. */
export const NoticeLineage = defineDoc<{ origin: NoticeOrigin | null }>({ kind: "agent.notice_lineage", scope: "conversation",
  history: "latest", fork: "initial", version: 1, initial: () => ({ origin: null }), checkpointWhen: () => true });

/** Missing or unusable legacy metadata stays generic. The writer, not text or
 * model-supplied task/source links, supplies the scheduler's identity/title. */
export function readNoticeOrigin(value: unknown): NoticeOrigin | undefined {
  if (value === null || typeof value !== "object" || !("job_id" in value) || !("title" in value) ||
      typeof value.job_id !== "string" || value.job_id.length === 0 || Buffer.byteLength(value.job_id) > 128 ||
      /[\s\p{Cc}]/u.test(value.job_id) || typeof value.title !== "string" || value.title.trim().length === 0) return;
  return { job_id: value.job_id, title: value.title };
}

/** A structured decision key has an original and an action. Varying the
 * action calls for comparison, not automatic suppression. Unknown formats
 * stay opaque; never infer a case from a notice's prose or a task title. */
export function noticeCaseId(job: string, key: string): string | undefined {
  const original = /^(?:google:)?(google\.[\w.-]+:[a-f0-9]{16}):.+$/u.exec(key)?.[1]
    ?? /^(case:[\w.-]+:[^\s:]+:[^\s:]+):.+$/u.exec(key)?.[1]
    ?? /^(google_calendar:[^\s:/]+:[\w.-]+):.+$/u.exec(key)?.[1]
    ?? /^(slack[:/][\w.-]+[:/][A-Z0-9]+:\d{10}\.\d{6}):.+$/u.exec(key)?.[1]?.replaceAll("/", ":")
    ?? /^([a-z][\w-]*[:-]receipts?:[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}):.+$/u.exec(key)?.[1]?.replace(/[:-]receipts?:/u, ":receipt:");
  if (original !== undefined) return createHash("sha256").update(JSON.stringify([job, original])).digest("hex");
}
