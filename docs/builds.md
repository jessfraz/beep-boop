# Builds and package publication

Run `make check` inside `nix develop`. It generates the Rust-to-TypeScript protocol
bindings and JSON schemas, installs and builds the background runtime, then
runs the checks owned by the Makefile.
The exporter owns TypeScript's `.js` import extension without an environment
override.

CI prepares the runtime once before installing its pinned browser fixtures, then
uses `make check-prepared` to run that same verification recipe. This target
requires an already prepared runtime. Packaged Rust checks and the native Codex
and embedding checks run on Linux and macOS. macOS runs the two live Codex
daemon tests in the dev shell, where Codex can read managed preferences.
Linux also runs them inside the package build.

Successful qualification saves compiler and dependency caches before package
publication, so publishing failures preserve useful build work. Restore and
save share one path definition and the resolved primary cache key.

Each matrix runner publishes only after all its qualification and package smoke
checks succeed. Publication is limited to pushes and manual runs on `main` in
`jessfraz/beep-boop`. Pull requests only read the public cache. Other refs do not
publish.

Qualify the final Git revision. Packaged checks include test fixtures, so
concurrent test edits change the output even when production code is identical.
Compare the release and Global Nix output paths before rollout.

Before deploying a new durable projection, retain a consistent SQLite backup
and its original application revision. Migration preserves original records and
legacy documents, but new writes do not maintain obsolete indexes. Rolling back
requires stopping the coordinator and restoring that backup with its matching
application; replacing only the binary can expose stale work.

The existing read-only Cachix action installs the client without enabling
post-build uploads. The final explicit `cachix push` receives only the immutable
output from `nix build .#beep-boop`, uploading that package's runtime closure to
`jessfraz-global-nix`. It does not scan the store or publish host configurations.
This follows Cachix's [runtime closure publication](https://docs.cachix.org/pushing#pushing-runtime-closure)
and [read-only action](https://github.com/cachix/cachix-action/tree/38b082610b782e7e93e209c35fd730d399dee866#options)
contracts.

Trusted publication requires the repository secret `CACHIX_AUTH_TOKEN`, scoped
to writing this cache. Only the final publication step receives it. A missing
credential or failed upload fails the job instead of reporting a publication
success. Global Nix can update its application pin after both platform jobs and
the other required checks succeed. This workflow does not activate any host.
