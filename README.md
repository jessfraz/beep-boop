# Beep Boop

Beep Boop watches sources, runs scheduled work in Pi, and brings verified
findings to Codex when they need attention.

~~~text
mail, Slack, GitHub, Messages       scheduled jobs and due checks
              |                                  |
              +---------------+------------------+
                              v
                  Beep Boop coordinator <---- Codex history across hosts
                              |
                       background Pi
                 tools, receipts, local logs
                              |
                    verified user-facing work
                     /                     \
            brief update                 interactive task
            Codex Inbox              Codex chat on its host
                     \                     /
                      Codex desktop, CLI, phone
~~~

The coordinator owns polling, schedules and task state. Background workers use
the configured Pi model and the coordinator's connected host tools. Inspect
a private run with `beep-boop tasks read TASK_ID` or stop its admitted work
with `beep-boop tasks stop TASK_ID`. The history index covers native Codex
conversations. Pi execution logs stay in the coordinator's local state.

```sh
beep-boop nodes
beep-boop sources --diagnostics
beep-boop jobs list
beep-boop notices
beep-boop history search "connector decision"
```

See [setup](docs/setup.md), [architecture](docs/architecture.md),
[history and search](docs/history.md), [performance](docs/performance.md),
and [builds](docs/builds.md).
