# Source routing and retrieval performance

After building runtime and test output with `nix develop --command make runtime`,
source-pipeline qualification includes explicit native replay commands:

```sh
nix develop --command node runtime/dist/test/source-pipeline-benchmark.js \
  --sizes=100000,1000000,10000000 --keep-database
nix develop --command node runtime/dist/test/source-review-benchmark.js \
  --events 600 --latency-ms 100
nix develop --command node runtime/dist/test/source-policy-benchmark.js \
  --events 2500
```

The first admits invented, skewed, versioned originals through `SourceJournal`
and reopens native SQLite before bounded reads, claims and decisions. It records
actual SQL, query plans, hydrated originals, disk use and elapsed time. Its
runtime and free-space guards report unfinished sizes explicitly. `--resume`
with the same `--directory` continues a retained database after checking its
native corpus and cursor, without replacing records or seeding counters.

The second compares one, two and four real reviewer actors with a fixed faux
provider delay, fresh evidence arriving over backfill, and a blocked durable
worker effect. It reports native overhead separately from synthetic model
latency.

The third calls the real bounded Slack policy against disposable Pi/SQLite state
with FULL synchronous writes and fullfsync. Setup is outside the measured
interval. It reports per-sweep latency and policy settlements, checks original
and counter conservation, protects DMs/mentions/task links/work URLs and email,
and verifies SQLite integrity and fixture cleanup. There are no model calls or
synthetic provider delays in its measured path. Its direct sweeps exclude the
native task's continuation/idle waits. Live model speed, provider limits and
sustained catch-up still require indexed backlog and delivery readback after
rollout.

A local native policy qualification expired 2,500 ordinary originals and
coalesced 12 updates in 2.628 seconds, about 956 settlements per second. Its
42 direct sweeps had a 63.76-millisecond median, 79.86-millisecond p95 and
82.07-millisecond maximum. All 2,578 originals remained intact; 50 protected or
latest Slack originals and 16 emails stayed pending, with zero model calls.
These are disposable-workload measurements and exclude production pacing;
they are not model throughput claims or CI latency thresholds.

## Source policy qualification

The default review pool reserves one of its four actors for email, along with a
separate inference request/token reservation. Email rotates accounts and prefers
fresh evidence on three of every four turns, with one historical turn and
fallback when the preferred class is empty. Email is lossless within the
adapter's documented intake window. Slack noise processing uses a separate
native task, so it can remove eligible review work without model calls.

The native regression path is:

```sh
nix develop --command node --test runtime/dist/test/source-noise-policy.test.js
```

The policy visits bounded native pending pages, keeps original records and
records exact expired/coalesced decisions. Its default limits are 64 records or
512 KiB per transaction, with one oversized record allowed alone for progress;
continuations wait 50 milliseconds and idle passes wait five seconds. Ordinary
Slack work expires at 24 hours, or at 15 minutes when the account has over 5,000
pending records. Within a thread, ordinary records at least 60 seconds old may
coalesce into the newest pending record. DMs, mentions, unknown/private evidence,
claimed or task-linked work, and recognized work URLs are excluded. GitHub's
policy is unchanged. See [the architecture](architecture.md#from-source-event-to-result)
for attention enrichment and legacy protection rules.

New review claims contain one provider/account. Read `sources --diagnostics`
before and after a live window, keeping the package and measurement interval
fixed. Compare admissions, backlog change, model-reviewed records and routing
counts separately from policy expirations/coalescing. A smaller queue after
expiry does not mean those records received model review or their tasks ran.
Check email's oldest pending age and collector completion alongside throughput.

Per-stream native input/output/cache-read token totals come from Pi's usage
ledger. Review wall time includes admission waits, tools and model work. Native
model duration is a bounded sample from at most 32 conversation entries per
completed claim; `sampled_model_requests` and `complete_entry_timing_samples`
expose its coverage. Missing durations or longer histories leave partial timing
samples. These counters support attribution and comparisons, not billed-spend
estimates. Legacy mixed-source claims have no inferred per-account usage.

No measured throughput figures for this policy are recorded here yet. The
storage and task-store results below qualify their named workloads, not the new
Slack policy or live model speed.

## Retained-source and task-store qualification

A native replay retained 10,000,000 actual originals across five invented
providers with 512-byte bodies and skewed version histories. SQLite used FULL
synchronous writes with fullfsync enabled. After closing and reopening the
database, bounded operations measured:

| Operation | Milliseconds |
| --- | ---: |
| Read five source records | 1.46 |
| Exact lookup | 0.68 |
| Missing lookup | 0.45 |
| Claim five records | 14.73 |
| Decide and release five records | 38.48 |

The final SQL census confirmed all 10,000,000 original documents. Exact and
missing lookups visited four index pages. A hot Slack entity with 399,995
pending versions fetched its oldest five, newest five and five related
references through eight history-index pages without hydrating originals.

This replay took 4 hours 39 minutes, including resumptions and qualification;
the final admission segment averaged 589 events per second. The database
reached 78.19 GB, process memory peaked at 947 MB, and the document cache stayed
below 7,127 records. These are observations for this synthetic workload, not
model-throughput guarantees or CI thresholds.

A separate native task-store replay retained 7,124 invented source references
and 345 pending inputs on one task. Repeated source-membership scans had made
ordinary task updates quadratic. Keyed membership preserves the same source
identity and durable links while making these comparisons linear:

| Task operation | Before, milliseconds | After, milliseconds |
| --- | ---: | ---: |
| Update metadata | 10,000 | 42 |
| Admit a review input | 22,505 | 32 |
| Relink sources | 12,615 | 47 |

The native regression exercises those three operations after setup, with an
independent 30-second admission watchdog. The original implementation exceeded
that aggregate deadline; the fixed sequence completed in about 121 milliseconds.
Separate native checks preserve duplicate references and their order, overlap
semantics, ownership indexes, transactional rollback and reopen behavior.

## Retained-history search qualification

The search performance CI job measures native search and cached indexing against 65,536
file-backed chunks with 1,024-dimensional synthetic vectors. Dense retrieval,
full-text retrieval with hydration, and vector-cache reuse have separate paired
measurements. Seeding, candidate preparation and inference stay outside the
clock; each sample checks the returned rankings, hydrated text and provenance
against the other revision. Query samples contain eight lookups; cached-index
samples contain four updates. The same
paired-budget gate applies. Both reports use schema 2 and retain the raw
medians alongside the paired budget score. Native results are in
`performance/search.json` and JSONL.

Run that comparison after building both runtimes:

```sh
nix develop .#ci --command node runtime/dist/test/fixtures/search-performance.js \
  --baseline /path/to/base/runtime/dist/src/search.js \
  --candidate runtime/dist/src/search.js \
  --output performance/search.json
```

Add native scenarios to `runtime/test/fixtures/search-performance.ts`. Keep
setup outside timing and verify the actual result as well as its latency.
These synthetic measurements complement live corpus latency and retrieval
recall checks.

Live qualification against 1.35 million published chunks measured 112 ms for
keyword-only retrieval and 12.8 seconds for an exact dense scan. Two concurrent
CLI searches took 11–18 seconds end to end; their query embeddings took
617–653 ms. A retained-history page loaded in 0.8 seconds. These are observations
under ongoing background work, not CI thresholds.

Explicit keyword mode still runs dense retrieval for tie-breaking and fallback.
Scheduled Pi admissions can check native ownership while a search is in flight.
Creating an empty receipt or updating an Inbox turn leaves that snapshot
eligible. A change to private-turn eligibility makes the reader recheck
visibility before returning results.

Large projections now scan compact binary vectors for 4,096 candidates and
rerank their original float vectors. The compact table is derived in bounded
publisher transactions from retained embeddings; absent or incomplete tables
retain exact retrieval. Smaller projections keep the contiguous exact scan,
which outperformed scattered candidate hydration in the paired fixture.
Candidate preparation starts at 32,768 chunks; retrieval switches at 4 GiB of
published float vectors.

Private qualification compared the complete reader against the exact reader on
20 retained retrieval cases and representative queries at 1.35 million chunks.
All returned rankings, hydrated matches, provenance and coverage were identical,
including both hardware routing queries. The 20-case run measured median
reader time of 8.0 seconds for exact scans and 2.9 seconds with candidates.
A later hardware pair under heavier I/O measured 9.1–14.7 seconds exact versus
4.8–5.8 seconds with candidates. Native process counters in a separate hardware
pair measured 6.4–6.9 GB read for exact retrieval versus 1.1–1.7 GB with
candidates. Query inference is outside these reader timings.

On sqlite-vec 0.1.9 the reader visits those float vectors in physical storage
order. It retains the binary candidate ordinal to break tied scores. Future
extension versions and unfamiliar storage layouts use the original point
lookups. On a frozen index, the release query returned the top 50 in 8.4 seconds
versus 17.2 seconds in the original lookup order. All 4,096 IDs and exact
scores matched, including the order of 1,579 adjacent tied scores. This
measurement excludes binary candidate selection and query inference. The OS
cache remained in place while background ingestion continued on the same machine.

Binary retrieval remains approximate; these cases establish measured recall,
not a guarantee for every future query.
The paired CI corpus exercises candidate preparation and publication while
retaining exact retrieval at its smaller size. A bounded native regression
also runs the production binary ranking and float reranking function against
retained SQLite vectors, comparing separated semantic matches with exact
search and checking original text, provenance and deletion.

## Durable task and source state

The coordinator reads task records in pages so other requests can finish
during a scan. The bridge test stores 10,000 entries per task, finds the
oldest entry with `tasks search`, and checks that a concurrent status request
finishes before the scan. Native Codex chat search uses the index described
above.

Tasks and source events use keyed Pi documents. Small control records retain
source cursors and triage ownership; indexed references locate task owners and
related event versions without decoding unrelated retained bodies. Pi still
owns the SQLite schema and atomic commit boundary.

Startup migrates legacy documents in batches of at most 32 records or 4 MiB,
retaining the exact old records. Each batch is independently durable and resumes
after interruption. A record larger than the budget owns its own batch.
The native insertion result distinguishes new records from existing ones, so
fresh records skip redundant index scans. Already handled originals do not
create pending-work indexes.
Migrated startup checks only the completion markers. The runtime regressions
close Pi during both migrations, reopen the file, and verify ownership,
versions, decisions and relinking. Cold point reads and hot admission also have
byte budgets against actual native SQLite reads and writes in CI.

The reusable growth fixture measures first migration, warm reopen, cold point
reads and repeated task/source admission at increasing retained sizes:

```sh
nix develop .#ci --command node runtime/dist/test/fixtures/state-growth.js
```

Set `AGENT_STATE_COUNTS`, `AGENT_STATE_SOURCE_BYTES`, `AGENT_STATE_TASK_BYTES`,
`AGENT_STATE_RUNS` and `AGENT_STATE_REPORT` to qualify a larger synthetic corpus
and retain JSON. Setup stays outside admission timing. The fixture records the
actual SQL emitted by Pi and runs `EXPLAIN QUERY PLAN` with its real parameters.
Point lookups use `documents_by_address`; document materialization and writes
use the existing document-revision indexes and primary keys. No SQLite schema
changes or extra indexes are required.

Local qualification with 4,096 tasks, 366 MiB of source text and 8 MiB of task
summaries measured:

| Operation | Legacy documents | Keyed documents |
| --- | ---: | ---: |
| Cold task and source-status read | 385 ms | 0.49 ms |
| Task admission, median | 86.7 ms | 5.1 ms |
| Task admission, p95 | 124.8 ms | 11.1 ms |
| Source admission, median | 12.4 ms | 4.9 ms |
| First readiness, including migration | 394 ms | 5,717 ms |

The one-time migration trades startup work for bounded normal reads and writes.
Subsequent Harness reopen took 0.93 ms, followed by the 0.49 ms point read.
These local observations are not CI latency thresholds. The CI regressions
verify bounded materialization and persistence, not machine-specific timings.
Migration cost depends on record count as well as retained bytes. Qualify a
consistent snapshot before activation and allow a maintenance window for the
first open. Later starts read only the completion markers.

## Codex index reconciliation

The importer enumerates retained native owners from the ledger’s indexed
document family. On a synthetic SQLite database with 46,000 conversation
owners and 3,000 native import records, that inventory took about 1 ms. The
previous full conversation scan with per-owner lookups took about 32 ms.

A separate sqlite-vec cleanup fixture started with 3,000 indexed owners and
retained 40. Deleting in batches of 64 took 39 ms, compared with 1,036 ms
one owner at a time. Both runs kept the same 40 owners and vectors. These
timings measure local migration work. Live search latency also includes host
transport, concurrent ingestion and, for semantic queries, model inference.
