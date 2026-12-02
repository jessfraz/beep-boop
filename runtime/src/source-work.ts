import type { SourceEvent } from "./generated/SourceEvent.js";

/** Only provider resource identities, never a shared homepage, merge thread work. */
export function sourceWorkResource(value: string): string | undefined {
  let url: URL; try { url = new URL(value); } catch { return; }
  if (url.protocol !== "https:" || url.username || url.password) return;
  if (["fedex.com", "www.fedex.com"].includes(url.hostname) && /^\/fedextrack\/?$/u.test(url.pathname)) {
    const tracking = url.searchParams.get("trknbr");
    if (tracking !== null && /^(?:\d{12}|\d{15}|\d{20}|\d{22})$/u.test(tracking)) return `shipment:fedex:${tracking}`;
    return;
  }
  const match = url.hostname === "github.com" ? /^\/([^/]+)\/([^/]+)\/(?:issues|pull)\/(\d+)(?:\/|$)/u.exec(url.pathname)
    : url.hostname === "api.github.com" ? /^\/repos\/([^/]+)\/([^/]+)\/(?:issues|pulls)\/(\d+)(?:\/|$)/u.exec(url.pathname) : null;
  return match === null ? undefined : `github:${match[1]!.toLowerCase()}/${match[2]!.toLowerCase()}:${match[3]}`;
}

export function sourceWorkResources(event: SourceEvent): string[] {
  return [...new Set([event.source.thread_id, ...(event.text.match(/https:\/\/[^\s<>"'|)]+/gu) ?? [])]
    .flatMap(value => { const resource = sourceWorkResource(value); return resource === undefined ? [] : [resource]; }))];
}

/** GitHub notifications normalize this provider-owned field separately from
 * their subject text, which may mention other unrelated issues. */
export function legacySourceWorkResources(event: SourceEvent): string[] {
  if (event.source.provider !== "github") return [];
  const subject = /^Subject API: (https:\/\/\S+)\s*$/mu.exec(event.text)?.[1];
  const resource = subject === undefined ? undefined : sourceWorkResource(subject);
  return resource === undefined ? [] : [resource];
}

type PullRequest = { owner: string; repo: string; number: number };
function pullRequest(value: string): PullRequest | undefined {
  let url: URL; try { url = new URL(value); } catch { return; }
  if (url.protocol !== "https:" || url.username || url.password || url.port) return;
  const match = url.hostname === "api.github.com" ? /^\/repos\/([\w.-]+)\/([\w.-]+)\/pulls\/([1-9]\d*)\/?$/u.exec(url.pathname)
    : url.hostname === "github.com" ? /^\/([\w.-]+)\/([\w.-]+)\/pull\/([1-9]\d*)(?:\/(?:files|commits|checks))?\/?$/u.exec(url.pathname) : null;
  if (!match || !Number.isSafeInteger(Number(match[3]))) return;
  return { owner: match[1]!.toLowerCase(), repo: match[2]!.toLowerCase(), number: Number(match[3]) };
}

/** GitHub notification titles can contain arbitrary text. Consume the entire
 * normalized subject before reading the collector's separate API locator. */
function providerPullRequest(event: SourceEvent): PullRequest | undefined {
  const header = /^Repository: ([\w.-]+\/[\w.-]+)\nType: PullRequest\nReason: [^\n]+\nUpdated: [^\n]+\nSubject: /u.exec(event.text);
  const slug = header?.[1];
  if (!header || !slug || !event.title.startsWith(slug + ": ")) return;
  const prefix = header[0] + event.title.slice(slug.length + 2) + "\nSubject API: ";
  if (!event.text.startsWith(prefix)) return;
  const url = event.text.slice(prefix.length).split("\n")[0];
  if (!url?.startsWith("https://api.github.com/")) return;
  const pr = pullRequest(url);
  if (pr && pr.owner + "/" + pr.repo === slug.toLowerCase()) return pr;
}
export function admittedPullRequest(events: readonly SourceEvent[], verifiedUrl?: string): PullRequest | undefined {
  if (!events.length) return;
  const explicit = verifiedUrl === undefined ? undefined : pullRequest(verifiedUrl);
  if (verifiedUrl !== undefined && !explicit) return;
  let selected = explicit;
  for (const event of events) {
    if (event.source.provider !== "github") { if (!explicit) return; continue; }
    const owned = providerPullRequest(event);
    if (!owned || selected && (owned.owner !== selected.owner || owned.repo !== selected.repo || owned.number !== selected.number)) return;
    selected = owned;
  }
  return selected;
}

export async function uniqueNativeOwner(hosts: readonly string[], online: readonly string[],
  lookup: (hostId: string) => Promise<readonly string[]>): Promise<{ host_id: string; thread_id: string } | undefined> {
  const connected = hosts.filter(host => online.includes(host));
  const pages = await Promise.allSettled(connected.map(async host_id => [...new Set(await lookup(host_id))].map(thread_id => ({ host_id, thread_id }))));
  if (connected.length !== hosts.length) return;
  const candidates = [];
  for (const page of pages) {
    if (page.status === "rejected") return;
    candidates.push(...page.value);
  }
  return candidates.length === 1 ? candidates[0] : undefined;
}
