import { defineDoc } from "@earendil-works/pi-durable";
import type { AgentNode } from "./generated/AgentNode.js";
import type { CoordinatorSettings } from "./generated/CoordinatorSettings.js";

export type Registry = { settings: CoordinatorSettings | null; coordinator_host_id: string | null;
  nodes: { node: AgentNode; seen_at: number; telemetry?: boolean }[] };
export const EnvironmentState = defineDoc<Registry>({ kind: "agent.environment", scope: "session", version: 1,
  initial: () => ({ settings: null, coordinator_host_id: null, nodes: [] }), checkpointWhen: () => true });
