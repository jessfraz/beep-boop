import { isIP } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { defineDoc, defineDocFamily, type Harness, type Tx } from "@earendil-works/pi-durable";
import type { BrowserAction } from "./generated/BrowserAction.js";
import type { BrowserBinding } from "./generated/BrowserBinding.js";
import type { BrowserResponse } from "./generated/BrowserResponse.js";
import { TaskError } from "./tasks.js";

export type BrowserAccess = "normal" | "none" | "sweep";
const settleMs = 2500, verificationMs = 60 * 60_000, sweepVisitMs = 15 * 60_000;
const Stops = defineDoc<{ entries: { site: string; reason: "verification" | "visit"; until: number }[] }>({
  kind: "agent.browser.backoff", scope: "session", version: 1,
  initial: () => ({ entries: [] }), checkpointWhen: () => true,
});
// The occurrence owns the visit even if it releases Chrome or changes hosts.
const SweepVisits = defineDocFamily<{ sites: string[] }, null>({
  kind: "agent.browser.sweep-visits", scope: "session", family: true, version: 1,
  initial: () => ({ sites: [] }), checkpointWhen: () => true,
});
// A failed response or a user-tab listing must not discard the last known
// sites of controlled tabs. Never store page contents or URL paths here.
const Sites = defineDocFamily<{ tabs: { id: number; site: string }[] }, null>({
  kind: "agent.browser.sites", scope: "session", family: true, version: 1,
  initial: () => ({ tabs: [] }), checkpointWhen: () => true,
});

function site(url: string): string {
  const host = URL.parse(url)?.hostname.toLowerCase().replace(/\.$/, "") ?? "";
  if (!host || isIP(host) || host.startsWith("[")) return host;
  // Related billing and sign-in hosts must not form independent lanes.
  if (/(^|\.)(chatgpt|openai)\.com$/.test(host)) return "openai.com";
  const labels = host.split(".");
  const count = /\.(?:co|com|org|net|gov|ac)\.[a-z]{2}$/.test(host) ? 3 : 2;
  return labels.slice(-count).join(".");
}
function verification(text: string): boolean {
  return /^(?:just a moment[. …]*|attention required!\s*\|\s*cloudflare|security verification|checking your browser[. …]*)$/i.test(text.trim()) ||
    /\b(?:verify (?:that )?you(?: are|'re) human|performing security verification|checking your browser before accessing|waiting for .{1,80} to respond to the verification|cf-chl-[a-z]+|too many requests|error 1015)\b/i.test(text);
}
type Permit = { sites: string[]; entry: string; release(): void };

/** One coordinator owns every worker's browser calls, including remote Chrome.
 * Reject overlaps instead of building a queue of stale actions to replay. */
export class BrowserTraffic {
  private readonly busy = new Set<string>();
  private readonly next = new Map<string, number>();
  constructor(private readonly session: Harness) {}

  async enter(action: BrowserAction, binding: BrowserBinding | undefined, access: BrowserAccess): Promise<Permit> {
    const passive = action.type === "status" || action.type === "release" || action.type === "close_tab" || action.type === "retain_tab";
    if (!passive && access === "none") throw new TaskError("Only the scheduled queue sweep may use Chrome. Continue with the current source and CLI evidence.");
    if (access === "sweep" && action.type === "run_code") throw new TaskError("Use one structured browser action per step during a queue sweep.");
    const target = action.type === "claim_user_tab" ? site(action.tab.url) : "url" in action ? site(action.url) : "";
    let source = "";
    if (!passive && "tab_id" in action && binding) {
      const saved = await this.session.snapshot(Sites, binding.session_id, BACKGROUND_CONTEXT);
      const tab = binding.response?.type === "ready" && binding.response.tabs.find(item => item.id === action.tab_id);
      source = saved?.tabs.find(item => item.id === action.tab_id)?.site ?? (tab ? site(tab.url) : "");
      if (!source && !target && action.type !== "snapshot") throw new TaskError("Inspect browser_status before acting on a tab without a known site.");
    }
    const entry = target !== source ? target : "";
    const sites = [...new Set([source, target].filter(Boolean))];
    if (sites.some(key => this.busy.has(key))) throw new TaskError("A browser operation is already in progress for this site. Do not retry in parallel.");
    for (const key of sites) this.busy.add(key);
    const release = () => { for (const key of sites) this.busy.delete(key); };
    try {
      const wait = Math.max(0, ...sites.map(key => (this.next.get(key) ?? 0) - Date.now()));
      if (wait) await delay(wait);
      return { sites, entry: access === "sweep" ? entry : "", release };
    } catch (error) { release(); throw error; }
  }

  async admit(tx: Tx, owner: string, permit: Permit): Promise<void> {
    if (!permit.sites.length) return;
    const stops = await tx.doc(Stops), now = Date.now();
    for (const stop of stops.entries) {
      if (stop.until <= now) continue;
      if (stop.reason === "verification" && permit.sites.includes(stop.site)) {
        throw new TaskError("Site verification or rate limit detected. Stop here; do not retry on another tab or host.");
      }
      if (stop.reason === "visit" && permit.entry === stop.site) throw new TaskError("This site was already opened for a queue sweep. Reuse the existing tab or defer to the next sweep.");
    }
    if (permit.entry) {
      const visits = await tx.doc(SweepVisits, owner, null);
      if (visits.sites.includes(permit.entry)) throw new TaskError("This sweep already visited the site. Reuse the tab or defer to the next sweep.");
      visits.sites.push(permit.entry);
      stops.entries = stops.entries.filter(item => item.until > now);
      stops.entries.push({ site: permit.entry, reason: "visit", until: now + sweepVisitMs });
    }
  }

  async observe(tx: Tx, action: BrowserAction, response: BrowserResponse, permit: Permit): Promise<void> {
    const now = Date.now(), blocked = new Set<string>();
    const seen = await tx.doc(Sites, response.session_id, null);
    if (response.type === "closed" || response.type === "disconnected") seen.tabs = [];
    if (response.type === "ready") {
      const previous = new Set(seen.tabs.map(tab => tab.id));
      seen.tabs = response.tabs.map(tab => ({ id: tab.id, site: site(tab.url) }));
      for (const tab of response.tabs) {
        const key = site(tab.url);
        if (!key) continue;
        const current = "tab_id" in action ? action.tab_id === tab.id : !previous.has(tab.id);
        if (current) this.next.set(key, now + settleMs);
        if (verification(tab.title) || current && verification(response.output)) {
          blocked.add(key);
          if (current) for (const requested of permit.sites) blocked.add(requested);
        }
      }
    } else if ("message" in response && verification(response.message)) {
      for (const key of permit.sites) blocked.add(key);
    }
    for (const key of permit.sites) this.next.set(key, now + settleMs);
    for (const [key, until] of this.next) if (until <= now) this.next.delete(key);
    if (blocked.size) {
      const stops = await tx.doc(Stops);
      stops.entries = stops.entries.filter(item => item.until > now && !blocked.has(item.site));
      for (const key of blocked) stops.entries.push({ site: key, reason: "verification", until: now + verificationMs });
    }
  }
}
