# Architecture

The coordinator owns the decision to act. Each execution host owns its Codex
threads. The coordinator keeps the reference and the receipt it needs to follow
up on a particular source version or scheduled occurrence.

```mermaid
flowchart TB
    sources[Source adapters] --> journal[Source journal and checkpoints]
    journal --> review[Review exact changes and current owners]
    index[(Codex search index)] --> coordinator[Beep Boop coordinator]
    review --> coordinator
    jobs[Schedules and due checks] --> coordinator
    coordinator --> ledger[(Task state and delivery receipts)]
    coordinator -->|Authenticated worker connection| host[Owning host]
    host -->|Local app server| codex[Native Codex chat]
    codex -->|Turn ID and terminal result| ledger
    ledger --> review
    coordinator --> notices[Actionable notices]
    codex <--> user[Codex desktop, CLI, or phone]
```

## From source event to result

1. An adapter polls a configured source and submits the records and coverage
   with its previous checkpoint. The coordinator retains originals and their
   versions so replay can identify already-handled evidence.
2. Source review looks for the current owner of the source thread or work
   resource and applies the configured workflow. Routine updates can end here.
   A selected task gets a durable input for the specific versions that changed.
3. The coordinator selects the task's bound Codex thread. A new task can start
   a fresh chat on its selected host. An explicit binding can associate a task
   with an existing chat. For a verified GitHub pull request, a unique native
   PR attachment across all registered hosts can identify its existing chat.
   The host uses its local Codex profile and worktree.
4. Beep Boop records the input identity before asking Codex to run a turn.
   A busy thread keeps its pending input. If the connection drops after
   submission, the coordinator looks for the original input on that same host.
5. A terminal turn supplies the result. Beep Boop retains the task outcome,
   evidence, outstanding owner, and next check. Later source changes and due
   checks use those records to continue the work. A successful RPC acknowledges
   delivery. Task resolution requires evidence of the requested outcome.

## Process and storage ownership

| Owner | Responsibility |
| --- | --- |
| Rust coordinator and worker | Source adapters, machine registration, authenticated transport, native host effects, Codex app-server connection |
| Coordinator runtime | Pi Durable/SQLite transactions for source versions, review, job occurrences, timers, and task ownership |
| Search index | SQLite FTS5, sqlite-vec, and incremental publication of searchable Codex evidence |
| Codex on each host | Workspace, model settings, execution, approvals, live turns, and the canonical transcript |
| Codex clients | Read, reply, and arrange native chats, including pinning and unpinning |

Background work stays associated with its owning machine through a disconnect.
A host running more than one Codex profile needs a distinct service identity
for each profile it exposes. The standard deployment uses one profile per
registered machine. Codex client pins are an organizational preference. The
scheduler uses the task state and due checks independently of those pins.

## Delivery

Completed work appears in its native Codex chat. The coordinator also keeps
curated, notify-only findings in a durable inbox that can be read with
`beep-boop notices`. An inbox record is independent of a model turn. Source
admission or a new unread message alone does not generate a user-facing alert.

## Administration

`beep-boop nodes` lists registered hosts and connectivity.
`beep-boop codex-threads --host HOST_ID` reads the native catalog on one host.
`beep-boop tasks bind-codex TASK_ID --host HOST_ID --thread THREAD_ID`
attaches an existing native chat to a task. Source issues and incomplete
coverage are available in `beep-boop sources --diagnostics`. Scheduled run
receipts are available through `beep-boop jobs get JOB_ID`.
