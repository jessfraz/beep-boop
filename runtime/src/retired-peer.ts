import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { EntryId } from "@earendil-works/pi-durable";
import { marker } from "./codex-work.js";
import type { RetiredPeerTurn } from "./generated/RetiredPeerTurn.js";
import type { TaskRecord } from "./generated/TaskRecord.js";
import { TaskError, type TaskStore } from "./tasks.js";

export type PeerInput = { sender: Pick<TaskRecord, "id" | "conversation_id">; text: string };
function entryId(value: number): value is EntryId { return Number.isSafeInteger(value) && value > 0; }

/** A legacy message_task UUID alone carries no sender or delivery authority. The
 * Pi tool's own result links both actors, the call, and the specific received input. */
export async function privatePeerInput(tasks: TaskStore, receiver: TaskRecord, key: string, input: string, proof: RetiredPeerTurn): Promise<PeerInput> {
  const sender = await tasks.get(proof.sender_task);
  const owner = await tasks.findOwner(sender.conversation_id);
  if (owner?.task.id !== sender.id || owner.agent || !sender.workflow || sender.scheduled_run || sender.id === receiver.id ||
      marker(key) !== proof.client_id || !proof.call_id.trim() || !entryId(proof.sender_entry) || !entryId(proof.result_entry) ||
      proof.sender_entry >= proof.result_entry) throw new TaskError("Invalid private workflow sender or native client marker");
  const assistantId = proof.sender_entry, resultId = proof.result_entry;
  const text = await tasks.session.commit(async tx => {
    const callEntry = await tx.entry(assistantId), resultEntry = await tx.entry(resultId);
    if (callEntry?.kind !== "pi.assistant" || resultEntry?.kind !== "pi.tool-result" || !resultEntry.byTaskId ||
        callEntry.conversationId.toString() !== sender.conversation_id || resultEntry.conversationId !== callEntry.conversationId) return;
    const tool = await tx.task(resultEntry.byTaskId), toolInput = tool?.input;
    if (tool?.conversationId !== callEntry.conversationId || tool.kind !== "pi.tool" || tool.state.status !== "terminal" ||
        !toolInput || typeof toolInput !== "object" || Array.isArray(toolInput) || toolInput.assistant !== assistantId || toolInput.callId !== proof.call_id) return;
    const calls = callEntry.model?.flatMap(m => m.role === "assistant" ? m.content.filter(p => p.type === "toolCall" && p.id === proof.call_id) : []);
    const call = calls?.[0];
    const results = resultEntry.model?.filter(m => m.role === "toolResult" && m.toolCallId === proof.call_id);
    const result = results?.[0];
    if (calls?.length !== 1 || call?.type !== "toolCall" || call.name !== "message_task" || call.arguments.task_id !== receiver.id ||
        typeof call.arguments.input !== "string" || !call.arguments.input.trim() || results?.length !== 1 || result?.role !== "toolResult" ||
        result.isError || result.toolName !== "message_task" || result.content.length !== 1 || result.content[0]?.type !== "text") return;
    let reply: unknown;
    try { reply = JSON.parse(result.content[0].text); } catch { return; }
    if (reply && typeof reply === "object" && "task_id" in reply && reply.task_id === receiver.id &&
        "conversation_id" in reply && String(reply.conversation_id) === receiver.conversation_id &&
        "input_id" in reply && reply.input_id === input) return call.arguments.input;
  }, BACKGROUND_CONTEXT);
  if (text === undefined) throw new TaskError("The private workflow has no matching successful message_task dispatch");
  return { sender, text };
}
