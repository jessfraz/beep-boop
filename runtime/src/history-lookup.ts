import { awaitWithContext, withAbortSignal, type Context } from "@earendil-works/chord/context";
import type { ToolExecutionApi } from "@earendil-works/pi-durable";
import type { TaskStore } from "./tasks.js";

const MAX_LOOKUP_MS = 15 * 60_000;
const timedOut = "History lookup timed out. Continue from the current source and verified facts. If a decision is still needed, ask it now.";

type Matches = Awaited<ReturnType<TaskStore["find"]>>;

/** A replayed Pi call spends the time remaining on its original lookup. */
export async function withHistoryLookup(api: ToolExecutionApi, parent: Context,
  lookup: (context: Context) => Promise<Matches>): Promise<Matches> {
  const deadline = new AbortController();
  const context = withAbortSignal(deadline.signal, parent);
  const expire = () => deadline.abort(new Error(timedOut));
  let expiresAt = api.now() + MAX_LOOKUP_MS;
  let timer = setTimeout(expire, MAX_LOOKUP_MS);
  try {
    const started = await awaitWithContext(api.commit(async tx => (await tx.task(api.taskId))?.startedAt, context), context);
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
