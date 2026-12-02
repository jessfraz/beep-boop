# Codex history and search

Codex owns the original sessions on each registered machine. Beep Boop keeps
a searchable copy of native evidence and the per-host checkpoints required to
catch up. The catalog, executable chat, and search result have different IDs.
Use the original Codex thread ID and the registered host ID for a task binding.

```text
native hosts        importer                  coordinator
  Codex threads --> list active + archived --> retained Codex items
  changes       --> resume host checkpoint      |              |
                                               v              v
                                           FTS5 text     sqlite-vec
                                               |              |
                                               +---- query ---+
```

```sh
beep-boop nodes
beep-boop codex-threads --host HOST_ID
beep-boop codex-threads --host HOST_ID --archived
beep-boop import codex
beep-boop import codex --host HOST_ID
beep-boop import status
beep-boop history search "fabrication files"
beep-boop history search "ERR_SURFACE_413" --mode keyword
```

The background history job checks registered hosts hourly. A manual import
can run between checks. Both include archived chats. Each import reads new
chats across the selected hosts before refreshing previously retained chats. Offline hosts and
unavailable attachments appear as coverage gaps. Retained Codex evidence
remains searchable while its source host is offline.

A complete inventory from the retained import ledger controls search index
membership. Reconciliation removes obsolete search owners and their text,
vector, and candidate rows. Mixed conversations contribute only entries
originating in Codex. The coordinator's source evidence, authorization,
task receipts, and future checks have their own storage and lifecycle.

The importer reuses completed item versions, resumes paginated reads, and
verifies retained checkpoints. A missing attachment is reported separately
from a missing transcript. A failed or partial scan retains its prior state.

Search uses exact source references, FTS5 text matches, and local vector
similarity. An incremental update reuses cached embeddings for unchanged
text. Results include the original native thread ID and an excerpt. Use the
owning host's native thread to read the full current exchange or continue it.
