# Working on Beep Boop

Keep the source service small. Codex owns user-facing chats. Pi runs scheduled jobs, source review and background checks on the coordinator.
Pi Durable owns their local logs, receipts, source ledger and timers. Rust owns application types; generate TypeScript protocol bindings.
Use explicit state and ownership transitions, with errors instead of panics.

Use Nix for development. Run formatting, Clippy and relevant behavioral tests.
Test real producers, consumers and lifecycle boundaries. Keep real accounts,
credentials, transcripts, hostnames and private configuration out of source,
fixtures and documentation. Examples must use invented data.

The product loads user instructions from the configured Codex AGENTS.md at
runtime. Never copy those instructions into this repository.
