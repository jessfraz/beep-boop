import { defineTask, type Registry } from "@earendil-works/pi-durable";

/** Complete device-push jobs persisted by previous coordinator versions. */
export function retirePushDispatcher(registry: Registry): void {
  const task = defineTask<null, { phase: "deliver" }, null>({
    name: "agent.notifications", version: 1,
    initial: () => ({ phase: "deliver" }),
    phases: { deliver: async (_task, runtime, context) => {
      await runtime.commit(() => ({ status: "terminal", outcome: { status: "completed", result: null } }), context);
    } },
    abort: async (_task, runtime, context) => {
      await runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), context);
    },
  });
  registry.install({ name: "notifications", tasks: [task] });
}
