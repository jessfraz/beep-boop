import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { Harness } from "@earendil-works/pi-durable";
import type { ModelSelection } from "../../src/generated/ModelSelection.js";
import type { TaskAgentRecord } from "../../src/generated/TaskAgentRecord.js";
import type { TaskStore } from "../../src/tasks.js";

/** Seed the durable shape left by releases with Pi child workers. */
export async function retainedChild(app: { session: Harness; tasks: TaskStore }, taskId: string,
  input: { id: string; title: string; outcome: string; input: string; inputId: string; model?: ModelSelection }): Promise<TaskAgentRecord> {
  const conversation = await app.session.createConversation({ ownership: { kind: "ownerless" } }, BACKGROUND_CONTEXT);
  const record: TaskAgentRecord = { id: input.id, title: input.title, outcome: input.outcome, model: input.model ?? null,
    conversation_id: conversation.id.toString(), updated_at: Date.now(), summary: "", state: { state: "open" },
    worker: { state: "unassigned" }, pending: [{ id: input.inputId, content: input.input }] };
  await app.tasks.update(taskId, task => { task.agents.push(record); });
  return record;
}
