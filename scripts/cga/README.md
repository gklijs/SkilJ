# CGA regression check

Run from the workspace root:

```sh
node scripts/cga/check.mjs
node --test scripts/cga/check.test.mjs
```

The first command installs the exact CGA revision in `check.mjs`, using its
pinned nightly (including `rustc-dev`, `rust-src`, and `llvm-tools`), into
`target/cga-tool` (or `CGA_TOOL_ROOT` when set). The LLVM component supplies the library needed to link
CGA's compiler driver; it must also be installed on cache hits. The command
applies `compat.patch`, then analyzes `skilj-core` on x86_64 Linux with `cga.toml`, against the workspace's
tracked `Cargo.lock` (the same versions CI builds and tests). The baseline
records the lock's hash, so a dependency change fails the check until it is
reviewed and re-recorded with `--record`. (Until the lock was tracked, a
separate snapshot, `workspace.lock`, stood in for it; the entries below that
mention "the dependency snapshot" mean that file.)
It needs Git, Node.js 22 or newer, Rustup, network access for toolchain setup, and the usual
native build dependencies (including OpenSSL headers). It does not need
Postgres or Docker. The blocking `check-cga` CI job runs both commands.

CI sets `CGA_TOOL_ROOT` to `.ci-cga-tool`, outside Rust-cache's target
cleanup, and restores that directory with a dedicated Actions cache.
`node scripts/cga/check.mjs --tool-cache-key` prints the key without setting
up Rust or touching the workspace lockfile. It includes the CGA revision,
pinned nightly, target, and compatibility-patch hash. A tool cache hit skips
building the driver, but never skips installing its nightly components or
running the core analysis. Workspace dependencies use their existing Rust cache.

## What the check covers

This is a **partial core-library regression check**, not proof that the
server cannot panic. CGA traverses public library roots as well as binary
entry points. GraphQL, REST, demo, and other workspace crates are outside
this initial baseline. It reports possible call paths without proving
that their branch conditions can occur. Most current diagnostics are in
SQLx calls, formatting, or cleanup; they require review before being
classified as bugs.

The pinned revision includes the upstream fix for generic vtable candidates
involving `jsonschema` ([upstream issue #6](https://github.com/OpenDevicePartnership/cga/issues/6)),
so it no longer crashes there. CGA still leaves code out of the call graph in
three places, and the compatibility patch prints a `cga-gap:` line, with
compiler path names, for each:

- `generic-impl`: a `dyn Trait` call reaches only impls whose self type is
  concrete. An impl for a generic type, such as `Instrumented<T>`'s `Future`
  impl or any of `jsonschema`'s validators, is filtered out upstream without
  a message. Almost every gap is this kind.
- `unresolved-vtable`: a candidate impl that `Instance::try_resolve` can't
  resolve.
- `unnormalized-body`: a MIR body that doesn't normalize; the whole body is
  skipped.

The baseline's `analysis_gaps` holds, per kind and trait method, the number of
distinct impls left out (always 1 for an `unnormalized-body`);
`target/cga-report/stderr.log` names the impls. A higher count fails the check
and a lower one needs a re-record, so less coverage isn't read as fewer
findings. One impl replacing another under the same method goes unnoticed.

The patch also requests Cargo JSON diagnostics, sets `cga::panics` to warnings
so analysis can finish, and isolates the tool checkout's workspace. It does
not change SkilJ's normal build or suppress whole crates.

The pinned nightly cleans the primary crate before each analysis, avoiding
reliance on Cargo's replay of diagnostics and gap output.
Dependencies remain cached. A compiler/analyzer failure, invalid JSON, or a missing
successful `skilj_core` artifact/build completion fails the check, even
with `--record`. Logs and the current findings are in `target/cga-report`
and uploaded by CI even when comparison fails.

Two panic classes are not covered by this check:

- **`&str` range slicing and indexing** (`&s[a..b]`): `str` slice panics on
  non-char-boundary or out-of-bounds byte offsets are not reported by CGA, so
  string parsing must avoid fixed-offset `&str` slicing directly.
- **Integer overflow**: `[profile.cga]` inherits from `release`, where
  runtime overflow checks are disabled, so checked arithmetic or explicit
  bounds checks remain necessary wherever overflow would be a bug.

## Workspace panic-lint policy

Root `Cargo.toml` enables four Clippy lints workspace-wide under
`[workspace.lints.clippy]`: `string_slice = "warn"`, `unwrap_used = "warn"`,
`unimplemented = "warn"`, and `todo = "warn"`. Root `clippy.toml` sets
`allow-unwrap-in-tests = true` alongside the existing `sqlx::Transaction::commit`
restriction.

- **Scope of `allow-unwrap-in-tests` and integration tests (UD1 Option A):**
  Clippy's `allow-unwrap-in-tests = true` exempts `#[test]` functions and
  `#[cfg(test)]` modules, not plain helper functions in integration tests
  (`tests/*.rs`) or examples (`examples/*.rs`). All five `src/` hits were fixed
  (`skilj-core/src/db/contexts.rs`, `skilj-graphql/src/federation.rs`,
  `skilj-graphql/src/stream_gen.rs`, `skilj-test-support/src/bench.rs`), all
  fourteen `.unwrap()` calls in `skilj-core/examples/cache_pages.rs` were
  replaced with `.expect("...")`, `EventType::scheduled_payload` carries
  `#[expect(clippy::unimplemented, reason = "...")]`, and the 150 flagged
  integration-test files (including `tests/*/mod.rs`) carry
  `#![expect(clippy::unwrap_used, reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules")]`.
  Those headers were verified under the CI feature sets (default,
  `--features skilj/local,skilj/mcp`, and `--features skilj-kafka/zstd`).
  Non-CI cfg or feature combinations may hit `unfulfilled_lint_expectations`
  under `-D warnings`; resolve that by changing the affected file's header to
  `#![allow(clippy::unwrap_used, reason = "...")]`.
- **Lints kept off:** `clippy::expect_used` remains off because deliberate
  invariants use `.expect("...")` with an explanation.
  `clippy::arithmetic_side_effects` remains off because it produces high noise
  on bounded indices and SQL-backed counters.
- **Profile overflow flags do not protect library consumers:** enabling
  `overflow-checks = true` in a workspace profile affects only this workspace's
  builds; downstream applications control their own `release` profile, so
  library code must use checked, saturating, or explicitly clamped operations.
- **No `Instant + configurable Duration` (issue #329):** always bound waits
  with `skilj_retry::cap_wait` or checked arithmetic so extreme configured
  durations cannot panic on `Instant` addition. In `skilj-temporal`,
  `next_retry_deadline` caps with `skilj_retry::cap_wait` (30 years) and steps
  down through `[86_400, 3_600, 60, 1]` seconds via `checked_add` before
  falling back to `now`, avoiding reliance on assumed OS `Instant` range bounds
  and avoiding silently collapsing straight to an immediate retry.
- **Capacity clamping and terminal Kafka offsets (issue #332, UD2 Option A):**
  `EventBroadcaster::try_new` clamps capacities to `1..=1_048_576` (`1 << 20`)
  and logs a `warn` on clamping; `CommandBatcher::leader_permits` clamps both
  explicit and pool-derived counts to `1..=Semaphore::MAX_PERMITS`. In
  `skilj-kafka`, reaching `i64::MAX` logs an error and skips commit/message,
  marks the partition `exhausted` and `paused`, pauses fetching on that
  partition while already-queued `< i64::MAX` messages drain and commit, drops
  buffered post-exhaustion deliveries silently, and never resumes an exhausted
  partition (other partitions continue running).
- **Accepted SQL-backed `i64`/`INT` arithmetic:** PostgreSQL `BIGINT`
  sequences (`Event.sequence` and siblings) take roughly 292,000 years to
  exhaust at one million inserts per second. In
  `skilj-core/src/db/routes.rs:879`, SQL `attempt_count = attempt_count + 1`
  runs on PostgreSQL `INT`, which fails loudly with an overflow error rather
  than wrapping silently.
- **`skilj-core` `indexing_slicing` triage (issue #332):** running
  `cargo clippy -p skilj-core --lib -- -W clippy::indexing_slicing` found 43
  hits across 10 files (`base64.rs` 6, `blind.rs` 2, `db/approvals.rs` 1,
  `db/projection_records.rs` 1, `db/events.rs` 1, `db/commands.rs` 2,
  `db/projection_consumers.rs` 8, `db/database_url.rs` 2,
  `event_store/mod.rs` 18, `shared/mod.rs` 2). The lint stays disabled.
- **Deferred non-core CGA expansion:** expanding CGA beyond `skilj-core`
  (to `skilj-graphql`, `skilj-rest`, `skilj-mcp`, the bridges, and other
  workspace crates) is deferred until the `skilj-core` baseline shrinks.

## Reducing findings

The chrono → jiff switch (RUSTSEC-2026-0543, docs/architecture.md §254)
re-records the baseline after review because the dependency snapshot changed:
466 identities new, 389 gone, 6,449 → 6,565 occurrences. Most of the churn is
the same SQLx calls with `jiff::Timestamp`/`jiff_sqlx` in place of
`chrono::DateTime` in their types or spans. The net growth is mostly drops of a
partly built `sqlx::Query` (86 new, 8 gone): each `.bind(ts.to_sqlx())` adds a
call in the chain that the analyzer treats as one that can unwind. The two
`expect`s on `ANOTHER_INSTANCE_RETRY_DELAY` in `deadlines.rs` and `routes.rs`
already existed with chrono (only the message changed), and
`Timestamp::new(..).unwrap_or(Timestamp::now())` and
`Duration::try_from(..).unwrap_or_default()` take over from their chrono
equivalents. `cron::Schedule` and `chrono` registry findings make way for
`jiff-cron` and `jiff`. Tool, configuration and the skipped generic target
multiset are unchanged.

The issue #208 change re-records the baseline after review. Moving
`begin_command_batch_leader_tx` from `db/commands.rs` into
`db/commands/batch_leader.rs` (the architecture ratchet on `commands.rs`)
moves 14 identities to the new path unchanged. Seven are new, all from its
`command batch leader lock phases` debug event: one `Instant::now`, three
`Instant::elapsed`, two `Duration::saturating_sub` and the `tracing` macro's
`LevelFilter::current`. None can panic in practice; there is no `unwrap`,
`expect` or indexing. Tool, configuration, dependencies and analysis gaps
are unchanged.

The issue #204 change re-records the baseline after review: 7 identities
new, 7 gone, one for one. Three are `get_command_type`'s `sqlx::query` and its
two binds, whose source span is the statement it now builds with the context's
`command_types` first. The other four are the same diagnostics with closure
and `tracing::instrument` line numbers moved by the new
`HYDRATED_BOUNDED_CONTEXT_JOINS` and the doc comments in `contexts.rs` and
`schema.rs`. No new kind of path, no `unwrap`, `expect` or indexing outside
tests; tool, configuration, dependencies and the skipped generic target
multiset are unchanged.

The issue #176 batch-of-one change updates the baseline from CI's report after
review (the pinned nightly couldn't be fetched where it was written; the
comparison now lists gone findings as well as new ones, so such an update can be
made from the log). New: drops of the boxed provider futures and of the result
vector in the default `rewrap` and the shipped providers' batch-of-one `wrap`
and `unwrap`, and the SQLx calls, `Option::as_deref_mut` and drops of
`HeldLock`, the advisory-lock connection that closes itself when a rewrap is
dropped mid-run. Gone: the same SQLx calls on the old bare `PoolConnection` and
the default `rewrap`'s per-item loop, and the default batch operations' buffered streams for `InMemoryKeyProvider`, which now has batch operations of its own. Two `tracing::instrument` identities carry
closure line numbers and move with an added import. No `unwrap`, `expect` or
indexing outside tests; this accepts additional analyzed code, not fewer
potential panics.

The issue #175 data-key cache change explicitly re-records the baseline after
review. The new paths include clock queue cleanup, inline SHA-256 digest
copying, cache and flight map operations, generation `Arc`s, shared futures
and semaphore permit cleanup. The digest copy uses SHA-256's fixed 32-byte
output; the analyzer still retains its standard-library length assertion.
The shared unwrap path adds synchronization, reference-count and allocation
assertions and propagates provider-future drop behavior; the baseline keeps
these as potential panic paths, without adding suppressions or claiming they
cannot occur. Adding `Clone` to the encryption error also changes two derived
finding identities. Tool, configuration, dependencies and the skipped generic
target multiset remain unchanged. Tests cover cancellation, admission, expiry,
retirement and invalidation races, but do not establish panic freedom.

The issue #158 tag-dictionary/search change explicitly re-records the baseline
after reviewing the analyzer output. New paths include SQLx query construction,
binding and cleanup, formatting/replacement of the migration SQL, and allocation
and cleanup while building Unicode prefix bounds. Sampled backtraces reach
standard-library capacity/unsafe-precondition assertions and SQLx error/drop
paths; they are retained as potential panics, not suppressed or declared
impossible. Embedded closure line numbers also change some existing identities.
The skipped generic target multiset, tool, dependencies and configuration remain
unchanged. This baseline update accepts additional analyzed code, not a reduction
in potential panics. Database and Unicode edge tests complement the analysis;
they do not establish panic freedom.

The issue #132 large-payload change also re-records it after review: 407 new
identities, 86 gone at first record, mostly in the new `db/blobs.rs` and `blob.rs` and in the
checks added to the append paths. They are SQLx calls, formatting, cleanup,
allocation and serde derives, plus the poison-tolerant lock of the payload
warning throttle; the change adds no `unwrap`, `expect` or indexing outside
tests. Moved code and closure line numbers account for the ones gone. The
skipped generic target multiset, tool and configuration are unchanged; the
dependency snapshot grows with `object_store` in `skilj-blob-s3`. This accepts
additional analyzed code, not a reduction in potential panics.

The issue #249 root-field tier change re-records it after review: 4
identities new, 3 gone. Three are `list_accessible_grants`'s
`sqlx::query_as`, its bind and the drop of its `fetch_all` future, whose row
type and statement now carry the mapping's `level`, one for one. The fourth is
the derived `Debug` of the new three-field `AccessibleGrant`. No `unwrap`,
`expect` or indexing outside tests; tool, configuration, dependencies and the
skipped generic target multiset are unchanged.

`baseline.json` records a multiset of `(file, diagnostic, normalized source
span)`, rather than just a maximum count. Line numbers and indentation
are excluded, also where rustc names a closure or async block by its position:
moving code within a file does not create findings. A new finding cannot
be offset by removing an unrelated one. Additional occurrences of an
existing finding also fail. Identical diagnostics on identical source
spans in the same file share an identity and are counted together.

After fixing a finding, re-record:

```sh
node scripts/cga/check.mjs --record
```

Review the baseline diff with the code change. Removed findings must be
removed from the baseline; the check refuses stale allowances. Baseline
increases require explicit review of the new paths. Do not whitelist a
whole runtime or dependency crate: a whitelist match on any frame hides
the entire path. No additional whitelist is used by this baseline.

A dependency/tool/configuration update can change diagnostics. The tool
revision, target, nightly, patch hash, and config hash are recorded to
make such baseline changes explicit. Update pins and review a fresh run
together.


The 2026-11-08 security fixes review and re-record the baseline after adding
bounded JWKS expiry and database guards for protected external provenance.
The reviewed delta has 51 added finding identities (64 occurrences) and 19
removed identities (22 occurrences). The additions are in
`access_control/mod.rs`, `db/schema.rs` and `event_store/mod.rs`: clock access,
HTTP status/error handling, key-cache lock/map operations, SQLx query creation,
binding, transaction and cleanup paths, formatting, and source-content string
cleanup/iteration. Tracing closure locations and changed cache guard types also
change existing identities. These remain recorded as potential panics; this
update does not claim the dependency paths cannot panic. The source changes add
no production `unwrap`, `expect`, unchecked indexing or unsafe block. All skipped
generic targets, analyzer pins/configuration and dependency snapshot remain
unchanged. Postgres regressions verify the actual guards, concurrent upgrade
cleanup, stale writers and metadata retention; JWT regressions verify removed
keys and outage behavior. This is an explicit review of the analysis growth,
not a panic-count reduction.

Issue #171's bounded cache pages review and re-record the baseline with 20
added identities (20 occurrences) and 18 removed identities (18 occurrences);
one existing bounded-context drop identity falls from four occurrences to three.
The two SQL queries now bind an optional upper sequence bound; their changed
query strings replace existing query/bind identities and add the extra bind.
The cache's existing `partition_point`/`range` operations move into a selection
helper, with their bounds still computed from the same guarded deque. The
bounded iterator changes allocation/collection and event-vector drop paths;
tracing's embedded async-block line numbers also change identities. Sampled
backtraces lead to standard-library allocation/unsafe-precondition assertions
and SQLx/drop paths. These remain potential panics; this is not a claim of
panic freedom. No production `unwrap`, `expect`, unchecked indexing or unsafe
code is added. Tool/configuration, dependency snapshot and the skipped generic
target multiset are unchanged. Postgres parity tests and an append/erasure
interleaving exercise the changed read path.

Issue #173's authorized SQL reads review and re-record the baseline with nine
new finding identities (12 occurrences), plus one additional occurrence of the
existing formatting-macro string-drop identity. No identities are removed.
The new paths are the count query's SQLx construction, generic binding,
fetch/cancellation and cleanup, string formatting/drop, and the query value's
`Debug` derive. Reviewed sample backtraces reach standard-library formatting,
allocation/alignment precondition checks, and SQLx argument/future/error cleanup;
these remain potential panics, not a claim that the paths cannot panic. The
production change adds no `unwrap`, `expect`, unchecked indexing or unsafe code.
The tool/configuration, dependency snapshot and skipped generic target multiset
are unchanged. Differential Postgres tests and page/erasure/failover conformance
complement this partial analysis; generic page collectors remain subject to its
existing coverage limits. The benchmark-only counting allocator forwards to
`System` and is outside the core-library analysis.

Issue #191's codegen CLI refreshes the analysis dependency snapshot to record
`skilj-codegen`'s new `clap` and `tempfile` dependencies. Both packages were
already present in the snapshot; no dependency versions change. A fresh pinned
analysis leaves every finding identity/count and skipped generic target unchanged
(6,054 potential panic occurrences and 186 skipped targets). Only the baseline's
lockfile fingerprint changes; analyzer pins and configuration remain unchanged.

Issue #176's batched data-key moves review and re-record the baseline: 62 new
finding occurrences in `encryption/service.rs`, `encryption/provider.rs`,
`encryption/vault.rs` and `db/master_key.rs`, and the removal of the replaced
row-by-row loop's identities (its `wrap` future, `push` and string drops), for
6,111 potential panic occurrences in total. The new paths are the batch
grouping's vector and map allocation, iterator adaptors (`zip`, `enumerate`,
`collect`), the cache lock already used by `unwrap`, the unwrap-slot permit,
error cloning and formatting, and the drops of the batch vectors, boxed
provider futures and buffered streams. Reviewed backtraces reach
standard-library allocation and precondition checks and future cleanup; these
remain potential panics, not a claim that the paths cannot panic. The
production change adds no `unwrap`, `expect`, unchecked indexing or unsafe
code: positions are written through `get_mut`. Tool/configuration, dependency
snapshot and the 186 skipped generic targets are unchanged. The provider's
batch futures are trait-object calls, so the existing coverage limit applies
to what a provider does inside them.

The retirement fix made with it (docs/architecture.md §247) adds 11 more
occurrences in `db/master_key.rs` and `db/mod.rs`, reviewed the same way:
`contexts_with_data_keys_below`'s transaction begin and rollback, its
`query_scalar`, the vector of context names and its drop, and the
`tracing::instrument` wrappers whose identities carry a line number that the
added lines moved. The two additions decided with it - a read that clears an
unreadable mark making the context's key's rewrap pending, and the event's
`retiring_provider` - add 12 more: the conditional update's `query`, `bind`
and `execute` cleanup, `KeyService::provider_for`, the statement connections'
drops in `unwrap_row`, the `MasterKeyChange::rewrapped_for_retirement` call and
moved `tracing::instrument` identities. No `unwrap`, `expect`, unchecked
indexing or unsafe code in any of it.

Making that read's two updates one transaction, after CI found a rewrap check
running between them (docs/architecture.md §247), adds 14 more in
`db/encryption_keys.rs` and `db/master_key.rs`, reviewed the same way: the
transaction's `begin`, its future's drop, the two `deref_mut`s, `commit` and
the transaction's and the mark update's drops in `unwrap_row`; the conditional
update's `query` and three `bind`s, whose identities carry the statement's
text, which now raises `assignment_epoch` too; and four moved
`tracing::instrument` identities. No `unwrap`, `expect`, unchecked indexing or
unsafe code in it either.

Splitting `event_store/mod.rs` and `db/schema.rs` to meet the architecture
size rows re-records the baseline for code moved verbatim to
`registration_checks.rs` and `db/unupgraded.rs`. Only the file of those
identities, and the module path in some messages, changes: 6,964 potential
panic occurrences before and after. Tool, configuration, dependencies and the
skipped generic targets are unchanged.

The 2026-11-30 audit fixes (#239) review and re-record the baseline: 84 new
identities, 62 gone, 6,964 to 7,001 potential panic occurrences. The new paths
are the `SELECT 1` probe and batch failure in `ensure_leader_tx_usable`, the
forgotten-subject query now shared in `db/encryption_keys.rs`, the check and
update that resolve a forgotten deadline in `db/deadlines.rs`, and the
allocation, hash set and map, `join_all` and cleanup paths of the concurrent
unwraps in `db/decision_history.rs`, with `tracing` level checks for the added
log lines. `SequencePool` moving to `db/commands/sequence_pool.rs` changes the
file of its identities; others move with closure and `tracing::instrument` line
numbers or the shared query's new home. These remain potential panics, not a
claim that they cannot occur. The change adds no `unwrap`, `expect`, unchecked
indexing or unsafe code outside tests. Tool, configuration, dependency snapshot
and the skipped generic targets are unchanged. Postgres tests cover the batch
and deadline behavior; they do not establish panic freedom.


Pinning CGA's fix for generic dynamic dispatch (upstream issue #6, `55677e8`)
replaces the 186 skipped generic targets with analysis gaps (schema 2),
recorded from CI's log: 33 finding identities new, 37 gone, 7,005 to 7,006
occurrences. Mostly CGA, which reports a call site once, now shows another
example path for it; the one new kind of path is `tracing`'s
`LevelFilter::current` (6 occurrences). SkilJ's code, the configuration and the
dependency snapshot are unchanged. All gaps are `generic-impl`, most of them
`Debug`, `Display`, `Future` and `Stream` impls on generic wrappers. They
include `jsonschema`'s 57 validators: the upstream fix stopped the crash, but
schema validation is still not analyzed.

Reviewing the example paths found one real panic: `fire_system_event` looked up
keys for the event type as first read, then encrypted with the row it locked, so
a registration in between reached an `expect`. The retry that fixes it adds 4
occurrences, 7,010 in total: its comparison, rollback, boxed future and their
drops. Closure and async block positions are no longer part of an identity,
which merges 29 identities and changes no count.

Issue #270's parked-delivery hardening reviews and re-records the baseline: 50
finding identities new, 44 gone, 7,052 to 7,057 potential panic occurrences.
Before re-recording, the double JSON round-trips in `db/routes.rs` (including
the `serde_json::to_string(payload).expect(...)` call) and the duplicate
subject-extraction parse were removed by extracting subjects directly from
`&serde_json::Value` (`protected_subjects`, `push_sensitive_field_subjects`,
`push_blob_field_subjects`) and returning `Option<&'static str>` from
`claim_refusal`. The remaining new paths are the `FOR SHARE` query in
`lock_and_check_subjects_forgotten_since`, the shared `fetch_blob_records`
query and `filter_and_hold_blobs_for_pin` loop in `db/blobs.rs`, the
`serde_json::Value::get` lookups and rollback drop in `db/routes.rs`, the
5-field `Debug` derive on `ParkedPayloadRules`, and standard collection/drop
paths. These remain potential panics, not a claim that they cannot occur; no
production `unwrap`, `expect`, unchecked indexing or unsafe code is added.
Tool, configuration, lockfile and the 3,354 analysis gaps are unchanged.

Issue #288's parked-delivery follow-ups review and re-record the baseline: 24
finding identities new, 17 gone, 7,057 to 7,067 potential panic occurrences.
The new paths are `mentioned_subject_forgotten_since`'s SQLx query, binds,
transaction deref, and `BTreeSet`/`Vec` drops in `db/encryption_keys.rs` and
`db/routes.rs`, the extracted `subject_forgotten_since_sql`/`lock_subject_keys_sql`
queries replacing the inline `format!` spans in `db/encryption_keys.rs`, the
generalized `pg_class` array query and `Option::map_or` predicate formatting in
`db/concurrent_indexes.rs`, the batched `sqlx::raw_sql` index execution in
`db/schema.rs`, and `Vec::extend_desugared`/`format` drop in `alloc`. These remain
potential panics, not a claim that they cannot occur; no production `unwrap`,
`expect`, unchecked indexing or unsafe code is added. Tool, configuration,
lockfile and the 3,354 analysis gaps are unchanged.

Issue #273's projection and snapshot hot-path optimization review and re-record
the baseline: 158 finding identities new, 171 gone, 7,236 to 7,215 potential panic
occurrences. The new paths are `ProjectionHeader` / batched
`consumed_event_types` queries, `lock_projection_and_check_paused`, and shared
`lock_projection_states` / `write_projection_states` helpers in
`db/projection_records.rs`, plus single-write sync and snapshot fold SQLx
queries, `with_capacity` / `HashMap` / `Vec` drops, `sort_unstable`, and
`Transaction::deref_mut` in `db/projection_consumers.rs`, `db/commands.rs`, and
`db/events.rs`. These remain potential panics, not a claim that they cannot
occur; no production `unwrap`, `expect`, unchecked indexing or unsafe code is
added. Tool, configuration, lockfile and the 3,354 analysis gaps are unchanged.

The deadlock fix that follows it (docs/architecture.md §276) names
`{schema}.event_types` before the consumed-event-types junction table in
`load_consumed_event_types` and `rebuild_consumed_event_types`. Only the
statement text changed, so the six findings on those queries (three
`sqlx::query_as`, three `bind`) are re-keyed one for one to the new source
spans. No finding is added or removed; tool, configuration, lockfile and
analysis gaps are unchanged.

Issue #274's external-event batch set-writes and batched command-batch lookups
(docs/architecture.md §277) review and re-record the baseline: 641 finding
identities new, 275 gone, 7,215 to 7,605 potential panic occurrences.
Set-write command-batch helpers moved from `db/commands.rs` to
`db/commands/batch_set.rs`, and external-event dedupe and write bodies moved
from `db/events.rs` to `db/external_batch.rs` (consolidating the three key
lookup closures into `resolve_key_from`, returning `Result` from
`resolve_key_ids` when `extra_resolved` is non-empty, replacing the
external-batch `tags_json` `expect` with `map_err`, and replacing the outcome
`expect` with `flatten`). The new paths are `lookup_idempotency_keys`,
`lock_projections_and_check_paused`, batched `decision_history` Phase 1
`encryption_keys` lookup, `record_blob_claims_with_timestamps`,
`create_and_insert_external_events_as_set`, and `ExtraEventIndex` collection
and drop paths. These remain potential panics, not a claim that they cannot
occur; no production `unwrap`, `expect`, unchecked indexing or unsafe code is
added. Tool, configuration, lockfile and the 3,354 analysis gaps are unchanged.

Issue #275's cross-instance, auth, write-path, and cache optimizations
(docs/architecture.md §278) review and re-record the baseline: 294 finding
identities new, 155 gone (5,586 to 5,725), 7,605 to 7,772 potential panic
occurrences.
Single-parse JSON helpers moved from `event_store/mod.rs` to
`payload_json.rs`, and command-batch commit/recheck/query/publish helpers moved
from `db/commands.rs` to `db/commands/batch_leader.rs` (including the existing
`Option::expect` on non-empty re-check tags, moved verbatim). The new paths are
`ClockCache` (`clock_cache.rs`, using `RwLock` with poison recovery and no
`unwrap`/`expect`/indexing/`%`), `BlindIndex`'s borrow-keyed derived-key cache
(`blind.rs`), joined `access_tokens` and `role_access_mappings` queries
(`db/tokens.rs`, `db/access.rs`), `list_events_by_sequences` (`db/events.rs`),
queue-guarded transactional `notify_events_appended_on` / `commit_and_notify`
(`db/mod.rs`), `prepare_resolved_role_command` (`db/command_submission.rs`), and
sharded `EventCache` with `std::sync::RwLock` shard map and windows (never held
across `.await`) and two-slot `watch`-based single-flight `freshen`/`warm`
(`event_cache.rs`). These remain potential panics, not a claim that they cannot
occur; no production `unwrap`, `expect`, unchecked indexing, `%`, or unsafe code
is added. Tool, configuration, lockfile and the 3,354 analysis gaps are
unchanged.

Moving `skilj_events` notifications out of the write transaction
(docs/architecture.md §278, issue #275's follow-up) reviews and re-records it
again: 7,772 to 7,770 potential panic occurrences. Most of the churn is the
seven `commit_and_notify` call sites and the notify statements, which now run
on the pool instead of the write transaction. The new paths are
`AppendNotifier` (`db/append_notifier.rs`: an unbounded `mpsc` channel, its
`send`, and one task draining it, started through
`tokio::runtime::Handle::try_current`) and `notify_payloads` (`db/mod.rs`).
Removing `db::broadcast_appended_events` and `db::broadcast_appended_batch`,
which nothing called any more, and `notify_events_appended_on` only removes
findings: 7,770 to 7,753 potential panic occurrences.
They remain potential panics; no production `unwrap`, `expect`, unchecked
indexing, `%`, or unsafe code is added. Tool, configuration, lockfile and the
3,354 analysis gaps are unchanged.

Issue #276 part 1's uncompressed `blob_bytes` storage and batched blob access
lookups (docs/architecture.md §279) review and re-record the baseline: 55
finding identities new, 22 gone (5,764 to 5,797), 7,847 to 7,897 potential
panic occurrences. The new paths are `ensure_blob_tables`'s two-boolean
catalog query and standalone `ALTER TABLE ... SET STORAGE EXTERNAL` branch
(`db/blobs.rs`), `bounded_context_shape`'s `pg_type` storage join,
`shape_key`'s storage-suffix handling, `diff_shape`'s unmanaged-column
storage branch, `ddl_locks`'s `ACCESS EXCLUSIVE` reporting, and
`storage_shape_line` (`db/preflight.rs`, `preflight.rs`),
`get_bounded_context_with_conn` (`db/contexts.rs`),
`list_active_private_field_grants_for_grantee_with_bc` (`db/schema.rs`),
`hydrate_events_with_commands` and `load_events_and_commands_by_ids_with_bc`
(`db/events.rs`), and the batched, per-page connection-scoped
`blob_reference_page`, `blob_access_for_mapping`, and `blob_access_for_token`
loops (`db/blobs.rs`).
These remain potential panics, not a claim that they cannot occur; no
production `unwrap`, `expect`, unchecked indexing, `%`, or unsafe code is
added. Tool, configuration, lockfile and the 3,354 analysis gaps are
unchanged.

Issue #331's master-key scheduled rotation overflow fix
(docs/architecture.md §290) re-records the baseline: 1 finding identity gone,
1 new, total unchanged at 8,006 potential panic occurrences and 3,354 analysis
gaps. `<jiff::Timestamp as std::ops::Add<jiff::SignedDuration>>::add` on
`state.rotated_at + every > now` in `skilj-core/src/db/master_key.rs` is
removed, and CGA conservatively records `jiff::Timestamp::duration_since` on
`now.duration_since(state.rotated_at) < every` (as already present for
`deadlines.rs` and `routes.rs`). Tool, configuration, lockfile and analysis
gaps are unchanged.

Issue #332's panic-lint and overflow-hardening pass (docs/architecture.md §293)
re-records the baseline from 8,005 to 8,003 potential panic occurrences with
3,354 analysis gaps unchanged. Replacing `contexts_by_name.get_mut(&name).unwrap()`
in `skilj-core/src/db/contexts.rs` removes one `Option::unwrap` finding and
reduces the `Option<Box<BoundedContext>>` drop count from 2 to 1, while
updating the source spans of `Box::new`, that drop, and `HashMap::get_mut`.
Tool, configuration, lockfile and analysis gaps are unchanged.

Issue #335's owner-scope enforcement and transactional revalidation for
capability delegation and private-field sharing (docs/architecture.md §§31,
124, 228, 229, 233, 272) review and re-record the baseline: 172 finding
identities new, 67 gone (5,908 to 6,013), 8,032 to 8,199 potential panic
occurrences. The new paths are `access_control::authorize_private_field_grant_listing`
(`access_control/mod.rs`), internal `begin_repeatable_read_only` (`db/mod.rs`),
`db::get_role_on` and `db::lock_roles_share` (`db/roles.rs`),
`db::get_active_role_access_mapping_on`, `lock_active_role_access_mapping`,
`lock_active_role_access_mapping_share`, `change_mapping_capability_impl`
(matching missing-context `RowNotFound`, locking only `actor_role_id` when the
context is absent before calling `access_control::require_active_superadmin`,
and locking actor `FOR SHARE OF m` / target `FOR UPDATE OF m` in ascending
`role_id` order), `change_mapping_capability_checked_with_trail`, internal
`list_capability_delegation_on` (using `get_active_role_access_mapping_on`'s
joined role row directly), `list_capability_delegation_snapshot` (with
explicit `tx.rollback().await`), and `mappings_from_rows_on` (`db/access.rs`,
while `mappings_from_rows` keeps per-query `pool` checkouts outside snapshots),
and the extracted `db/private_field_grants.rs` module (internal
`list_private_field_grants_on` acquiring `ACCESS SHARE` locks on
`{schema}.commands` and `{schema}.private_field_grants` in `DROP SCHEMA ...
CASCADE` OID order, mapping `super::is_missing_schema` directly to
`GrantNotActive` without savepoint round trips, and returning grantor-filtered
rows directly without re-running `list_private_field_grants`;
`list_private_field_grants_snapshot` with explicit `tx.rollback().await`;
private `grants_from_rows_on`, `collect_grant_lookup_ids`,
`hydrate_private_field_grants`, and per-query `pool` `grants_from_rows`; and
revalidating `grant_private_field_access_with_trail`, which rejects non-active
grant inputs, maps missing-context `RowNotFound` to `GrantNotActive`, loads
named event/command authorization fields in a single joined
`SELECT ... FOR SHARE OF et`/`ct` query without hydrating originating commands
and projecting record payloads only when an `Addressed` private field is
checked, and reaches `grant_private_field_access_for_event`/`_for_command`).
These remain potential panics (SQLx calls, `HashMap`/`BTreeSet` operations,
cloning, formatting, `tracing`, and drops), not a claim that they cannot occur;
no production `unwrap`, `expect`, unchecked indexing, arithmetic overflow, or
unsafe code is added. Tool, configuration, lockfile and the 3,354 analysis gaps
are unchanged.
