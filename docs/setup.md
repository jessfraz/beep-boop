# Setup

Choose one always-on coordinator. Install Beep Boop, Codex, Rex and Tailscale
on the machines that participate. The coordinator and workers use their
existing provider credentials. Run each Beep Boop service as the user that
owns that machine’s Codex profile.

## Coordinator

```sh
nix profile add github:jessfraz/beep-boop
beep-boop init
codex app-server daemon start
beep-boop serve
```

`init` creates private settings at `~/.config/agent/config.toml`. Configure
the source adapters and job directories there. `serve` listens on the native
Tailscale interface and a private Unix socket. With the coordinator running,
`beep-boop status` reports its source-review inference account. Use
`beep-boop login` for the ChatGPT plan sign-in if that is the configured
Pi review and job provider. Native worker turns use the owning host's Codex credentials.
Beep Boop requests full access and disables interactive approval prompts on
both work and inbox turns.

## Execution machines

On each additional machine, initialize the worker using the coordinator's
Tailscale address, start the local Codex app server, and run the worker.

```sh
beep-boop --coordinator tailscale://100.64.0.10 init
codex app-server daemon start
beep-boop serve
```

`beep-boop nodes` shows which registered machines are online. Use a returned
host ID with `beep-boop codex-threads --host HOST_ID`. The catalog comes from
that host's own Codex daemon. Running a turn requires an online worker and an
authenticated Codex profile on that machine. If the managed socket is missing
or refuses the connection, Beep Boop asks Codex to start its daemon and
retries once in the same profile. Codex 0.172 honors the per-chat idle
release requested by Beep Boop. With Codex 0.163,
set `thread_unload_delay_secs` in the host’s Codex configuration to control
how quickly another app server can take over an idle chat.

Use Codex Remote to reach the execution host from a phone. Enable remote
connections for that host in Codex and use the same account on the phone.
Beep Boop's Tailscale worker connection and Codex Remote are independently
configured. Pin and unpin chats in Codex.

On macOS, the desktop app and Beep Boop can share the managed Codex daemon.
With Codex 0.172, set the desktop app’s launch environment before opening it:

```sh
launchctl setenv CODEX_APP_SERVER_WS_URL \
  "ws+unix://localhost${HOME}/.codex/app-server-control/app-server-control.sock:/rpc"
```

Use the socket in the owning profile if it has a different Codex home. The
desktop picks up the setting on its next launch. A desktop process that
already owns the host’s remote connection can keep serving the phone until
then.

## Trust

Both ends verify native Tailscale peer identity. The listener never binds to a
LAN or wildcard address. By default, authorized untagged devices belonging to
the same user are accepted. Set `trusted_user_ids` to pinned numeric Tailscale
user IDs to accept that human's authorized, untagged devices automatically,
including a new phone, without adding each device's stable node ID. The daemon
must verify that the node's user matches its identity profile; names and email
addresses never grant trust. Set `trusted_nodes` to exact stable node IDs for
tagged servers. When either list is nonempty, a peer must match a pinned node
or a pinned user under the untagged-device rule; the default same-user rule no
longer applies. For a tagged coordinator, pin its stable node ID on clients and
pin the human user IDs allowed to connect in the coordinator's private config.

When a machine has both GUI and system Tailscale daemons, set
`tailscale_socket` to the intended daemon's socket. Identity checks and
connections use that selection. Rex's embedded Tailscale identity is distinct
from the native daemon identity used by agent.

## Settings and sources

### Scheduled jobs

Keep jobs in Git and configure `job_directories = ["~/automation/scheduled_jobs"]`
on the coordinator. A job file contains a readable stable `id`, `prompt`,
`model`, `reasoning_effort`, IANA `timezone`, and one or more `[[schedules]]`,
each with its own stable `id` and anchored DTSTART/RRULE `recurrence`. See the
[example job](../examples/scheduled_jobs/daily-review.toml). IDs are unique
across jobs and within each job's schedules; renames retain their IDs. Optional
schedule `focus` and `prompt` narrow a pass while retaining the main rules.

For a job that rereads an authoritative queue, name its full-queue schedule
`queue-sweep`. This opts the job into one owner for recurring checks. Put
single-item instructions in the job prompt and the full scan in that schedule's
prompt. Sync retires individual check timers, including checks from earlier
revisions, without resolving the items. Fresh source evidence still runs.
Only the sweep gets browser tools, with structured actions rather than scripts.
Don't opt in when an item needs its own deadline.

The coordinator spaces browser actions by site across connected machines.
Overlapping actions are rejected rather than replayed later. A verification
or rate-limit response pauses that site for an hour, including across restarts.
Cleanup remains available. Each sweep visits a site once and reuses its tab.
Overlapping sweeps also share a 15-minute duplicate-visit guard.

A job can opt in to direct routing for fresh, unowned Gmail threads. Critical
routes also cover mail received since the last fully admitted scan when a
poll is late. This doesn't make the initial historical scan fresh. Use a
mailbox namespace and a few phrases that together identify the job's evidence.
The job checks the original and handles any authorized effects. Ambiguous
matches, replies and existing task links remain eligible for ordinary review.

```toml
[[mail_routes]]
account = "google.example"
all_of = ["sample catalog", "for sale"]
```

A direct route can set `preflight = ["program", "argument"]` for a
deterministic first step before model authentication. Only the local
coordinator startup catalog supplies commands. Restart after changing one.
The coordinator appends the mailbox namespace and Gmail message ID as
separate arguments, never the message text. The program must verify the
original, enforce its own authorization and be idempotent across crashes.
Print only `created`, `existing` or `skip` after verification. The receipt
belongs to the original task. A failed step leaves normal review in charge.

Enabled jobs can contribute Inbox-wide exclusions for proactive notices.
Each group needs at least one matching whole phrase. Case, whitespace and
punctuation differences are ignored. The current catalog applies even to
older waiting tasks and source reviews. Explicitly requested results aren't
filtered. To stop an existing follow-up, use `beep-boop tasks stop TASK_ID`.

```toml
[[inbox_exclusions]]
all_of = [["records desk", "filing team"], ["draft", "forward"]]
```

Run check and sync in the coordinator's checkout after editing or pulling the
files. Sync rejects remote clients so their local paths cannot select a
different working directory on the coordinator:

```sh
beep-boop jobs check --next 5
beep-boop jobs sync
beep-boop jobs list
beep-boop jobs get daily-review
beep-boop jobs retry daily-review
beep-boop jobs run daily-review
beep-boop jobs run daily-review --schedule morning
```

`check` and `sync` also accept repeated `--directory PATH` arguments. Check
validates the whole catalog and previews occurrences without applying changes.
Sync replaces the managed job catalog with that complete validated snapshot:
unchanged timers retain their deadlines, changed timers are replaced, and
removed schedules stop admitting work. Missing directories, invalid TOML or
duplicate IDs leave the applied catalog intact. An existing empty directory
can intentionally remove all jobs. Source timers are outside job sync's scope.
`get` includes the latest execution's start, finish, retry or blocking error,
and exact completed reply. Pi owns these records; inspecting them starts no
work. Older runs without a retained execution reference show unavailable
timing rather than treating admission as completion. `--json` retains the
typed result for scripts.
An active retry shows its current running state. Its previous work failure
remains saved but is not advertised as current while that exact work executes.
Planner failures, backoff and blocked work remain visible.

`retry` resumes an existing execution parked after Pi's restart limit. It keeps
the same task, occurrence and checkpoints, and does not admit another run or
move recurring timers. A parked model generation resumes with current guidance
and tools when its execution host is connected. Unknown jobs and jobs
without a parked execution are rejected. Use `run` for a separate new pass.


`beep-boop jobs run JOB_ID` admits the applied workflow under its saved model
and instructions. Use `--schedule ID` to choose among multiple schedules.
The coordinator records a separate receipt per occurrence. A task can continue
over multiple turns. Inspect its state with `beep-boop tasks read TASK_ID`.
Manual runs keep their final answer in the task, even with `--input`. Use
`--notify` only for an explicitly requested report. This does not disable
independent alerts allowed by the workflow.

Older source and job tasks can retain a Rex worker binding. On their next
source or scheduled input, Beep Boop checks the original host for that
session and verifies its Pi input receipts. To reconcile one task explicitly,
run `beep-boop tasks reconcile-legacy TASK_ID`. A live turn, uncertain receipt
or mixed chat history in the pending queue keeps the previous owner in place.
An eligible idle task releases its binding without opening a Codex chat.

### Coordinator settings

The [coordinator example](../examples/coordinator.toml) covers sources and job
directories. The [worker example](../examples/client.toml) covers connection
settings. Use `context_repositories` for the guidance shared with source work.
Pi loads the shared guidance for scheduled work, source review and background
checks. Codex loads its global and project `AGENTS.md` files on the machine
that owns the chat. A new chat starts in the job's working directory, the first
configured context repository, or the coordinator user's home, in that order.
An existing chat keeps its workspace. Beep Boop sends the task and its source
evidence to the chat using a model supported by its host.

`beep-boop tasks bind-codex TASK_ID --host HOST_ID --thread THREAD_ID`
explicitly directs future notices to that chat instead of the Inbox. Background
checks stay private. A discovered chat, title or source link alone cannot
redirect notices. Delivery waits for the bound host without posting a copy.

Sources are optional `[[sources]]` entries. Set `enabled = false` to skip a feed
without even discovering its accounts. An empty list disables external intake;
internal task outcomes remain available.

| Source | Existing authenticated tools |
| --- | --- |
| `google` | Switchboard Google namespaces and `gws` |
| `google_calendar` | Switchboard Google namespaces and `gws` |
| `github` | Switchboard GitHub namespaces and `gh` |
| `slack` | Configured read-only CLI command |
| `messages` | Switchboard Messages namespaces, or local macOS `messages` |

Omitting `namespaces` discovers all configured accounts for that provider. An
explicit selection never falls back to another account. Slack additionally needs
its account and command prefix. The source command must be available in the
service's PATH. `beep-boop sources` shows each account's coverage, last check in
local time and safe diagnostic. `--json` also retains opaque checkpoints for
scripts. An access failure is not an empty inbox.

Source review admits up to 100 events within a model-sized byte budget. Each
account gets a turn, and larger backlogs receive spare capacity. New batches use
private source-review conversations; interrupted batches retain their exact admission and
conversation. Original events, prior decisions and completed conversations stay
available, and exact-thread reads use the retained source index.

Messages reads run headlessly through the local Rex Server, using its macOS Full
Disk Access grant. Enable access for Rex Server once in System Settings;
beep-boop binaries do not need their own grant. No sessions or terminals are
created for polling. The agent's literal `messages doctor` , `messages chats` ,
and `messages read` commands, including their Switchboard equivalents, use the
same reader. Their working directory, deadline, diagnostics and output limits
are preserved. Commands run directly in an unrelated shell still use that
shell's macOS permission context.

With Messages enabled, the coordinator installs the small Rex action module at
startup, and workers check it when connecting using the coordinator's settings.
Existing Rex configuration is preserved; an unchanged module causes no reload.
Setup can also be run explicitly:

```sh
beep-boop rex install
```


## nix-darwin service

The flake exports `darwinModules.default`. Import it and reference a private
configuration file that already exists outside the Nix store:

```nix
{
  imports = [ inputs.agent.darwinModules.default ];
  services.agent = {
    enable = true;
    role = "coordinator"; # Use "worker" on the other machines.
    configFile = "/Users/example/.config/agent/config.toml";
    workingDirectory = "/Users/example";
    extraPackages = [ pkgs.gh pkgs.tailscale ];
  };
}
```

Include Rex, Switchboard and enabled provider CLIs in `extraPackages` as well.
The worker's TOML must set `coordinator`; the coordinator's must omit it.
The macOS module installs a user LaunchAgent: it starts at login and launchd
restarts it after exit. It does not run before a user logs in after reboot.
Model settings, source configuration, credentials and context stay in private
runtime files. Restart the service after changing its settings.

For generated preferences, `beep-boop config apply preferences.toml` updates
only the supplied model, context repositories, sources or polling interval in
the existing private configuration. Connection and trust settings remain local.
Invalid preferences leave the file untouched; repeated applications are a no-op.
This allows Nix to manage shared preferences without publishing machine
connection details or credentials.
