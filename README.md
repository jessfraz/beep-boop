# Beep Boop

Beep Boop watches sources and runs scheduled work in Codex. It connects new
evidence to an existing task, keeps track of unfinished work, and surfaces a
finding when it changes what someone needs to know or do.

```text
mail, Slack, GitHub, Messages       scheduled jobs and due checks
                 |                           |
                 +-------------+-------------+
                               v
                    Beep Boop coordinator
                    source ledger and routing <---- search.sqlite
                               |                  Codex history
                        task + owning host          across hosts
                               |
                +--------------+---------------+
                v              v               v
             desktop         laptop          server
             native Codex chats on their owning machines
                               |
                       Codex desktop, CLI, phone
```

One coordinator owns polling, schedules, task state, and the search index.
Each execution machine runs a Beep Boop service with access to its own
Codex profile. A task keeps its native host and thread across follow-ups.
Codex handles the conversation, tools, history, and sidebar. Work runs in
full-access chats. Curated findings that need attention without further work
appear in the dedicated Beep Boop Inbox chat.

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
