import { defineEntry } from "@earendil-works/pi-durable";
import type { AllocationDecision } from "./generated/AllocationDecision.js";

/** Private lifecycle evidence; no model projection and no second logging store. */
export const AllocationDecisionEntry = defineEntry<AllocationDecision>("agent.allocation");
