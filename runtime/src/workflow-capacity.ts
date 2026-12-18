import type { TaskInput } from "./generated/TaskInput.js";
import type { TaskWorkflow } from "./generated/TaskWorkflow.js";

type Waiter = { id: string; workflow: string; resource: string; occurrence: boolean; resolve(release: () => void): void;
  reject(reason: unknown): void; signal: AbortSignal | undefined; abort(): void };
type Slots = { total: number; other: number };

/** The task outbox owns durable work. This bounded, process-local admission
 * only limits live actors and serializes effects for the same work identity. */
export class WorkflowCapacity {
  private readonly counts = new Map<string, Slots>();
  private readonly resources = new Set<string>();
  private readonly waiters: Waiter[] = [];
  private readonly running = new Map<string, Promise<void>>();
  constructor(private readonly maximum = 8) {
    if (!Number.isSafeInteger(maximum) || maximum < 2) throw new RangeError("Workflow concurrency must allow independent work");
  }
  isQueued(id: string): boolean { return this.waiters.some(waiter => waiter.id === id); }
  async run(id: string, work: TaskWorkflow, operation: () => Promise<void>, signal?: AbortSignal, input?: TaskInput): Promise<void> {
    const existing = this.running.get(id);
    if (existing !== undefined) return existing;
    const pending = (async () => {
      // The actor keeps its occurrence key long after the run finishes.
      // Its later source reviews and deadline checks are ordinary work.
      const occurrence = input?.scheduled !== undefined && input.scheduled.id === input.id &&
        input.scheduled.job.id === work.job.id && work.work_key === "occurrence:" + input.id;
      const release = await this.acquire(id, work, occurrence, signal);
      try { signal?.throwIfAborted(); await operation(); }
      finally { release(); }
    })();
    this.running.set(id, pending);
    try { await pending; }
    finally { if (this.running.get(id) === pending) this.running.delete(id); }
  }
  private async acquire(id: string, work: TaskWorkflow, occurrence: boolean, signal?: AbortSignal): Promise<() => void> {
    signal?.throwIfAborted();
    return new Promise((resolve, reject) => {
      const waiter: Waiter = { id, workflow: work.job.id, resource: JSON.stringify([work.job.id, work.work_key]),
        occurrence, resolve, reject, signal,
        abort: () => {
          const position = this.waiters.indexOf(waiter);
          if (position < 0) return;
          this.waiters.splice(position, 1); signal?.removeEventListener("abort", waiter.abort);
          reject(signal?.reason ?? new Error("Workflow admission interrupted")); this.pump();
        } };
      this.waiters.push(waiter); signal?.addEventListener("abort", waiter.abort, { once: true }); this.pump();
    });
  }
  private pump(): void {
    for (let index = 0; index < this.waiters.length;) {
      const waiter = this.waiters[index];
      if (waiter === undefined) break;
      const slots = this.counts.get(waiter.workflow) ?? { total: 0, other: 0 };
      // Source work can arrive faster than it drains. Keep one slot available
      // for an occurrence without raising the per-job limit or preempting effects.
      const full = slots.total >= this.maximum || (!waiter.occurrence && slots.other >= this.maximum - 1);
      if (full || this.resources.has(waiter.resource)) { index++; continue; }
      this.waiters.splice(index, 1); waiter.signal?.removeEventListener("abort", waiter.abort);
      slots.total++;
      if (!waiter.occurrence) slots.other++;
      this.counts.set(waiter.workflow, slots); this.resources.add(waiter.resource);
      let released = false;
      waiter.resolve(() => {
        if (released) return;
        released = true; this.resources.delete(waiter.resource);
        slots.total--;
        if (!waiter.occurrence) slots.other--;
        if (slots.total === 0) this.counts.delete(waiter.workflow);
        this.pump();
      });
    }
  }
}
