/** Capacity is ephemeral admission control around native task invocations, never
 * another durable scheduler. A blocked provider cannot head-block other queued
 * providers; native Pi checkpoints recover every waiting invocation on restart. */
export class ProviderCapacity {
  private active = 0;
  private readonly providers = new Map<string, number>();
  private readonly waiting: { provider: string; signal: AbortSignal; grant(release: () => void): void; reject(error: unknown): void; abort(): void }[] = [];
  constructor(private readonly maximum: number, private readonly perProvider: number) {}
  async acquire(provider: string, signal: AbortSignal): Promise<() => void> {
    signal.throwIfAborted();
    return new Promise((resolve, reject) => {
      const request = { provider, signal, grant: resolve, reject, abort: () => {
        const index = this.waiting.indexOf(request);
        if (index >= 0) this.waiting.splice(index, 1);
        reject(signal.reason); this.drain();
      } };
      signal.addEventListener("abort", request.abort, { once: true });
      this.waiting.push(request); this.drain();
    });
  }
  private drain(): void {
    while (this.active < this.maximum) {
      const index = this.waiting.findIndex(request => (this.providers.get(request.provider) ?? 0) < this.perProvider);
      if (index < 0) return;
      const request = this.waiting.splice(index, 1)[0];
      if (request === undefined) return;
      request.signal.removeEventListener("abort", request.abort);
      if (request.signal.aborted) { request.reject(request.signal.reason); continue; }
      this.active += 1; this.providers.set(request.provider, (this.providers.get(request.provider) ?? 0) + 1);
      let released = false;
      request.grant(() => {
        if (released) return; released = true;
        this.active -= 1; const count = (this.providers.get(request.provider) ?? 1) - 1;
        if (count === 0) this.providers.delete(request.provider); else this.providers.set(request.provider, count);
        this.drain();
      });
    }
  }
}
