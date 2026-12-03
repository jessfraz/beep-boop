# Architecture

The coordinator owns the decision to act. Each execution host owns its Codex
threads. Pi runs scheduled occurrences and internal investigations on the coordinator. The coordinator keeps the reference and the receipt it needs to follow
up on a particular source version or scheduled occurrence.

```mermaid
flowchart TB
    sources[Source adapters] --> journal[Source journal and checkpoints]
    journal --> review[Review exact changes and current owners]
    index[(Codex search index)] --> coordinator[Beep Boop coordinator]
    review --> coordinator
    jobs[Schedules and due checks] --> coordinator
    coordinator --> ledger[(Task state and delivery receipts)]
    coordinator -->|Scheduled work and internal checks| pi[Background Pi]
    pi -->|Tools and local outcome receipts| ledger
    pi -->|Verified update| inbox
    coordinator -->|Explicit user-facing task| host[Owning host]
    host -->|Local app server| codex[Native Codex chat]
    codex -->|Turn ID and terminal result| ledger
    ledger --> review
    coordinator -->|Curated FYI| inbox[Native Codex inbox chat]
    codex <--> user[Codex desktop, CLI, or phone]
    inbox --> user
```

## From source event to result

1. An adapter polls a configured source and submits the records and coverage
   with its previous checkpoint. The coordinator retains originals and their
   versions so replay can identify already-handled evidence.
2. Source review looks for the current owner of the source thread or work
   resource and applies the configured workflow. Routine updates can end here.
   A selected task gets a durable input for the specific versions that changed.
3. Pi runs each scheduled occurrence and checks current sources under the captured
   workflow. Pi Durable logs its model and tool activity locally. A source reviewer
   can promote a verified interactive task with an explicit reason. For that input,
   the coordinator selects the task's bound Codex thread. A new task can start
   a fresh chat on its selected host. An explicit binding can associate a task
   with an existing chat. For a verified GitHub pull request, a unique native
   PR attachment across all registered hosts can identify its existing chat.
   The host uses its local Codex profile and worktree.
4. Beep Boop records the input identity before asking Codex to run a turn.
   A busy thread keeps its pending input. If the connection drops after
   submission, the coordinator looks for the original input on that same host.
   Codex also protects a chat open in another app server with a writer lock.
   Beep Boop waits for that writer and releases its own subscription when the
   turn finishes, so a desktop or phone client can continue the chat. If
   another server holds the chat and Codex has no dated terminal record,
   Beep Boop retains the accepted turn ID and waits for its owner. A later
   turn in that same chat can establish that the earlier turn has ended.
5. A terminal turn supplies the result. Beep Boop retains the task outcome,
   evidence, outstanding owner, and next check. Later source changes and due
   checks use those records to continue the work. A successful RPC acknowledges
   delivery. Task resolution requires evidence of the requested outcome.

## Execution adapter

Source adapters record provider IDs and versions in the journal. Routing
selects a task and records the input it needs to run. The execution adapter
maps that input to a host, native chat and turn. Beep Boop keeps the receipt
so a reconnect can recover the same turn.

Pi submissions and Codex turns each retain their original executor across
reconnects. A previous native admission completes on its owning machine. A
subsequent routine check uses Pi even when the task has a native chat.

Another interactive adapter would need equivalents for
starting or continuing a chat, finding an accepted input after a disconnect,
reading its outcome and stopping its turn. The source adapters, job schedules
and source journal can be reused.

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

Beep Boop names a newly created Codex work chat from the task title before
sending its first turn. Continuing or binding an existing chat preserves its
native name, including any rename from another Codex client.

Work and its result appear in the owning Codex chat. A finding that needs
attention without more work goes into **Beep Boop Inbox** on the coordinator’s
Codex host. Its normal turn quotes the notice and asks Codex to acknowledge it.
Beep Boop keeps the original notice, a cursor, and the native delivery receipt.
Source review can correct a prior notice once its exact Inbox turn is confirmed.
Corrections to internal findings stay in the task. New decisions can still reach
the Inbox. Source review respects the requested destination and checks whether
a report already reached its requesting chat before sending another copy.
The first startup starts at the current journal position. A restart or offline
host retains subsequent notices for delivery. `beep-boop notices` reads the
journal directly.

The workflow monitor records overdue work and recovery evidence locally.
Job progress and blockers are available through job status. A verified
deadline or decision can still reach the Inbox through source review.

Beep Boop starts and continues Codex turns with full filesystem access and
approval prompts disabled. This applies to work and inbox turns, including
turns in existing chats. Codex can retain turn settings for subsequent turns
in that chat. The source workflow defines which actions have been authorized.

## Administration

`beep-boop nodes` lists registered hosts and connectivity.
`beep-boop codex-threads --host HOST_ID` reads the native catalog on one host.
`beep-boop tasks bind-codex TASK_ID --host HOST_ID --thread THREAD_ID`
attaches an existing native chat to a task. Source issues and incomplete
coverage are available in `beep-boop sources --diagnostics`. Scheduled run
receipts are available through `beep-boop jobs get JOB_ID`.


After confirming permanent deletion of private background chats, run
`beep-boop tasks retire-private-codex MANIFEST.json`. Supply a JSON array with
`task_id`, `host_id`, `thread_id` and the complete `turn_ids` for each chat.
The manifest comes from a pre-deletion audit of native turns and input:
every turn must be Beep Boop work, with no human messages or steering.

For a legacy workflow peer input, include an entry in `peer_turns` with its
`turn_id`, native `client_id`, `sender_task`, Pi `call_id`, and numeric
`sender_entry` and `result_entry` IDs. The coordinator matches the retained
native user message against the sending workflow's completed `message_task`
call and successful reply.

The coordinator checks both native catalogs on each named host, saved private
admissions and available imported user messages. It releases each idle binding
in one transaction and retains the original chat identity on its private turn
receipts and scrubs their published and staged search entries. The same
manifest can be retried after interruption. When new source
work needs the user, the task can then find or create its next Codex chat.
