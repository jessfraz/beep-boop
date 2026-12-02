# Roadmap

[Architecture](architecture.md) describes source routing and worker ownership.
[History](history.md) describes Codex import and retrieval.

## Sources and execution

- [ ] Evaluate routing on real incoming replies, including unrelated noise,
  work the user has already completed, untrusted instructions, duplicate
  deliveries and unavailable sources. Follow each relevant reply through the
  selected thread to its verified outcome.
- [ ] Exercise unattended Chrome across an OS reboot, browser relaunch and
  interrupted work with autofill enabled. Deliver browser screenshot
  attachments when workflows request them.
- [ ] Review nightly logs for improvements that can be evaluated and submitted
  as reviewable changes. Apply learned behavior after approval.

## Retrieval

- [ ] Measure recall, wrong-thread selection and lookup latency on cases with
  similar conversations, changed facts and incomplete host coverage.
- [ ] Benchmark indexing and retrieval under concurrent source processing.
  Record CPU, memory and model usage alongside latency.

## Recovery

- [ ] Exercise coordinator backup and restore, including retained assets.
- [ ] Qualify replicated coordinator state and failover with one active owner
  so retries preserve work and external effects.
