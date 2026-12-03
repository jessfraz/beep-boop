# Codex history and search

Codex owns the original sessions on each registered machine. Beep Boop keeps
a searchable copy of native evidence and the per-host checkpoints required to
catch up. Search results carry the original Codex thread ID. Beep Boop pairs
that ID with the registered host ID when it binds a chat to a task. An older
record can lack a host ID. In that case, Beep Boop uses the host if exactly
one registered machine has a checkpoint for that chat and its native version
and timestamp match. A chat with ambiguous ownership needs an explicit binding.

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
beep-boop import codex --host HOST_A --host HOST_B --embedding-host GPU_HOST
beep-boop import status
beep-boop history search "fabrication files"
beep-boop history search "Bristol gantry" --mode literal
beep-boop history search "ERR_SURFACE_413" --mode keyword
```

Use `--mode literal` for a distinctive name, place or wording. It searches the
published full-text index for every supplied term in the same chunk, in any
order, and gives exact source references first priority. It needs no embedding
model. Keyword mode allows partial word coverage and uses vectors for fallback.
Semantic mode remains the default for related ideas expressed in different words.

The background history job checks registered hosts hourly. A manual import
can run between checks. Both include archived chats. Each import reads new
chats across the selected hosts before refreshing previously retained chats.
If a worker disconnects during a history read, the importer retries the same
page or attachment offset on that machine. Persistent outages and unavailable
attachments appear as coverage gaps. Retained Codex evidence remains searchable
while its source host is offline.

Repeat `--host` to select the machines whose chats to read. Use
`--embedding-host` to run embedding inference on a registered machine by
name or ID. The coordinator stores the index and computes embeddings locally
if the selected worker disconnects or reports a failure.

Only one import runs at a time. After a restart, an import without host
arguments resumes pending indexing. During that recovery, the first command
with explicit `--host` arguments starts reading those machines while the
existing index batch runs. Once a source scan begins, later commands follow
its progress and keep its host selection. Supplying `--embedding-host` changes
the worker for subsequent batches. The import finishes after indexing chats
committed during the scan.

On each host, the reader pages through the native catalog. Codex can omit
persisted chats with an empty sidebar preview. Beep Boop looks up their IDs
in the local Codex catalog for the active account and workspace, then asks
Codex for each chat. This includes background chats with recorded turns.

Early Codex versions wrote a different rollout format. When the native
catalog has no entry, Beep Boop can read the original JSONL on its owning
machine and index its messages under the original thread ID. These chats
stay searchable even when the installed Codex version cannot resume them.

A complete inventory from the retained import ledger controls search index
membership. Within each inventory, chats awaiting their first publication
are indexed before chats with a searchable version. The previous version
stays searchable until the refresh commits. Reconciliation removes obsolete
search owners and their text, vector, and candidate rows. Mixed conversations
contribute only entries originating in Codex. The coordinator's source
evidence, authorization, task receipts, and future checks have their own
storage and lifecycle.

A scheduled occurrence or private source review can have a historical native
Codex turn. Beep Boop uses its saved admission, machine and chat binding, and
native turn receipt to exclude that turn from keyword and semantic search.
The cleanup also removes existing chunks and vectors when an embedding worker
is offline. Personal continuations, explicit user-facing work, and the inbox
remain searchable. A mixed chat keeps its personal messages and chosen title.
A title copied from a private prompt is omitted from search results.
The search policy applies to retained originals after a native chat disappears
from its machine. Private Pi execution stays in the coordinator's local debug
history.

Background workers use `search_tasks` to find related work and original Codex
messages. After a restart, a pending lookup waits for its history connection
to reattach. Its 15-minute limit starts when the original call first ran and
includes time spent offline. For a private source review, all its lookups share
15 minutes from the time Pi first places that input. A new source input gets
its own budget. On expiry the worker receives a coverage gap and can answer
from the current source. Import and other searches continue.

The importer reuses completed item versions, resumes paginated reads, and
verifies retained checkpoints. If a local image file has disappeared, Codex
may still have recorded the image it displayed. Beep Boop retains that
rendition as inline media when it can match it to the same message or tool
call in the same turn. The retained rendition has its own digest and links
back to the file reference in the native message.
Missing attachments and missing transcripts are reported separately. A failed
or partial scan retains its prior state.

Search uses exact source references, FTS5 text matches, and local vector
similarity. An incremental update reuses cached embeddings for unchanged
text. Results include the original native thread ID and an excerpt. Use the
owning host's native thread to read the full current exchange or continue it.
