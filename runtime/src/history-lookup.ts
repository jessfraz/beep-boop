import { awaitWithContext, withAbortSignal, type Context } from "@earendil-works/chord/context";
import { LiveDoc, type ToolExecutionApi, type Tx } from "@earendil-works/pi-durable";
import type { TaskStore } from "./tasks.js";

const MAX_LOOKUP_MS = 15 * 60_000;
const timedOut = "History lookup timed out. Continue from the current source and verified facts. If a decision is still needed, ask it now.";

type Matches = Awaited<ReturnType<TaskStore["find"]>>;

async function lookupStart(tx: Tx, api: ToolExecutionApi): Promise<number | undefined> {
  const tool = await tx.task(api.taskId);
  if (!tool?.owner) return tool?.startedAt;
  const run = (await tx.doc(LiveDoc, api.conversationId)).run;
  // PiWork places one coordinator input at a time. Only its own live tool
  // spends that source's budget. Other work keeps the per-call deadline.
  if (!run || run.taskId !== tool.owner || run.inputs.length !== 1) return tool.startedAt;
  const submission = await tx.submission(run.inputs[0]!);
  if (submission?.type !== "input" || submission.status !== "placed" ||
      !submission.requestId?.startsWith("source-review:")) return tool.startedAt;
  const entry = await tx.entry(submission.entry), message = entry?.model?.[0];
  if (entry?.kind !== "agent.input" || message?.role !== "user") return tool.startedAt;
  // Pi stamps the original message on placement, after any wait in the queue.
  return Math.min(message.timestamp, tool.startedAt ?? message.timestamp);
}

/** A replayed Pi call spends the time remaining on its original lookup. */
export async function withHistoryLookup(api: ToolExecutionApi, parent: Context,
  lookup: (context: Context) => Promise<Matches>): Promise<Matches> {
  const deadline = new AbortController();
  const context = withAbortSignal(deadline.signal, parent);
  const expire = () => deadline.abort(new Error(timedOut));
  let expiresAt = api.now() + MAX_LOOKUP_MS;
  let timer = setTimeout(expire, MAX_LOOKUP_MS);
  try {
    const started = await awaitWithContext(api.commit(tx => lookupStart(tx, api), context), context);
    if (started !== undefined) {
      expiresAt = Math.min(expiresAt, started + MAX_LOOKUP_MS);
      const remaining = expiresAt - api.now();
      clearTimeout(timer);
      if (remaining <= 0) expire();
      else timer = setTimeout(expire, remaining);
    }
    context.abortSignal?.throwIfAborted();
    const result = await awaitWithContext(lookup(context), context);
    // A warm SQLite read can finish in microtasks before the deadline timer runs.
    if (api.now() >= expiresAt) expire();
    context.abortSignal?.throwIfAborted();
    return result;
  } catch (error) {
    parent.abortSignal?.throwIfAborted();
    if (deadline.signal.aborted) return { matches: [], gaps: [timedOut] };
    throw error;
  } finally {
    clearTimeout(timer);
  }
}
