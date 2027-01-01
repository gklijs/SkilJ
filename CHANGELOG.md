# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(Cargo-style for `0.x`: patch releases within a minor series are
compatible, and a breaking change needs the next minor release - see
README.md, "Status and stability").

## [Unreleased]

- **Snapshot owner fails closed after retraction refold:** when a retraction
  triggers a snapshot row's reset + refold and the surviving history proves no
  owner (the retracted event was the only carrier of the owner tag), the row's
  `owner` is now written as `NULL` instead of the stale pre-retraction value
  being resurrected by the catch-up upsert's same-version `COALESCE`. A
  scope-restricted admin could otherwise keep `inspectSnapshot` access to a
  snapshot row after the event granting that ownership was retracted
  (docs/architecture.md §27, §235, §276).

### Fixed

- **Owner-scope enforcement on admin capability delegation and private-field
  grants** (issue #335, docs/authorization.md §§4, 7, 10, 11,
  docs/architecture.md §§31, 124, 228, 229, 233, 272):
  - Scoped admins (`RoleAccessMapping.scope = Some(s)`) may now call
    `grantCapability` and `revokeCapability` only on active target grants with
    the exact same `scope` (unscoped or other-tenant targets fail with
    `grant_scope_mismatch`), and `capabilityDelegation` filters returned active
    grants to matching scope for scoped ordinary admins while keeping
    unscoped admins and superadmins holding an active admin grant
    bounded-context-wide (a superadmin without an active admin grant still
    receives `grant_not_active`).
  - `grantPrivateFieldAccessForEvent` and `grantPrivateFieldAccessForCommand`
    now enforce `event_owner_scope_satisfied` / `command_owner_scope_satisfied`
    for named records and refuse blanket (recordless) shares — including
    field-specific blanket grants — from scoped grants with
    `grant_scope_mismatch`.
  - `listPrivateFieldGrants` now checks cross-grantor authorization via
    `access_control::authorize_private_field_grant_listing` before looking up
    a foreign `grantorRoleId`: self-listing remains open to every active caller,
    non-admins fail with `insufficient_access_level`, and scoped admins fail
    with `unscoped_admin_required` (unscoped admins retain cross-grantor
    oversight).
  - Capability changes (`db::change_mapping_capability_checked_with_trail` /
    `db::change_mapping_capability_with_trail`) and private-field grants
    (`db::grant_private_field_access_with_trail`) now lock `bounded_contexts`
    (`FOR KEY SHARE`), `roles` (`FOR SHARE`), and `role_access_mappings`
    (`FOR SHARE OF m` on the acting admin mapping and `FOR UPDATE OF m` on the
    target mapping for capability changes, in ascending `role_id` order;
    `FOR SHARE OF m` on the grantor mapping for private-field grants), and
    `db::grant_private_field_access_with_trail` additionally locks the named
    record's `{schema}.event_types` or `{schema}.command_types` row `FOR SHARE`
    in a single joined lookup (serializing concurrent type re-registrations
    that tighten `owner_tag_key` or alter `private_fields` without hydrating
    originating commands or transferring record payloads unless an `Addressed`
    private field is checked), rejects non-active or pre-revoked grant inputs, and
    revalidates live authorization and record owner scope inside the write
    transaction before writing or appending to the access trail. Library
    callers of `skilj_core::db::change_mapping_capability_with_trail` and
    `skilj_core::db::grant_private_field_access_with_trail` that previously
    supplied unmapped, revoked, non-active, or out-of-scope actors/grantors or
    grants now receive `GrantNotActive`, `RoleNotActive`, `NotSuperadmin`,
    `CapabilityNotDelegable`, `GrantScopeMismatch`, or
    `PrivateFieldGrantNotActive` instead of succeeding.
    `capabilityDelegation` and `listPrivateFieldGrants` now read authorization,
    role lookups, and rows from a single `REPEATABLE READ READ ONLY` snapshot
    (closed explicitly with `rollback()` before returning the pooled
    connection).

- **Arithmetic overflow hardening, capacity clamping, and workspace clippy panic
  lints** (issue #332, docs/architecture.md §79, §293):
  - Enabled `clippy::string_slice`, `clippy::unwrap_used`,
    `clippy::unimplemented`, and `clippy::todo` as workspace warnings in root
    `Cargo.toml` with `allow-unwrap-in-tests = true` in `clippy.toml`, fixed or
    replaced all non-test hits (`src/` and `skilj-core/examples/cache_pages.rs`),
    and added `#![expect(clippy::unwrap_used, reason = "...")]` to the 150
    flagged integration-test files (documented in `scripts/cga/README.md`).
  - Added `schema_version_overflow` (`event_store::Error::SchemaVersionOverflow`,
    HTTP 500) using `checked_add(1)` for `register_event_type`,
    `register_command_type`, and `register_projection`.
  - Clamped `EventBroadcaster::try_new` capacity to `1..=1_048_576` (`1 << 20`)
    with a `warn` log on clamping, and clamped `CommandBatcher::leader_permits`
    (explicit and pool-derived defaults) to `1..=Semaphore::MAX_PERMITS`.
  - Hardened retry/attempt counters (`skilj-retry`, `skilj-bridge`,
    `skilj-temporal`, `skilj-core/src/db/deadlines.rs`) with
    `saturating_add(1)`, TUI reconnect backoff with `saturating_mul(2)`,
    `skilj-temporal` retry deadlines via `skilj_retry::cap_wait` with
    conservative `checked_add` step-down fallbacks, and Kafka inbound offset
    tracking/commits with `checked_add(1)` plus terminal partition exhaustion
    and pause at `i64::MAX`.

- **Sensitive/private field redaction and encryption now fail closed for
  non-object JSON payloads and unresolvable nested paths** (SEC-04): a
  payload that parses as valid JSON but is not an object (a bare string,
  number, boolean, or array), or an object whose declared nested path's
  outer segment is not an object, was previously echoed verbatim by
  `redact_payload` (MCP read path) and stored in plaintext by
  `try_protect_sensitive_fields_from_value` (write path), because the
  declared sensitive/private field could not be located and the code
  returned the payload unchanged. Both paths now fail closed — the write
  is refused with `sensitive_field_unresolvable`, and MCP tools show a
  redaction marker — matching the `render_parked_delivery` SEC-04
  precedent. A permissive schema (one without a top-level
  `"type": "object"`) admits such payloads, since JSON Schema
  `properties`/`required` are no-ops on non-object instances.

### Upgrading from 0.4

- Each bounded context's `projection_partition_progress` and
  `snapshot_partition_progress` tables get a nullable `partition_count`
  column, added by an idempotent startup patch (part of the unreleased
  schema level 2, no new global migration). Existing rows get `NULL`, read
  as "count unknown, trust it", so a deploy onto a context whose
  `PARTITION_COUNT` didn't change is a no-op.
- Remaining audit `54e1cf9` security & performance fixes (docs/architecture.md
  §275):
  - **GraphQL `ExpensiveFieldBudget` & `_entities` bounds:** `ExpensiveFieldBudget`
    now accounts for `FederationOptions::prefix` via `Naming` and counts
    unprefixed `_entities`; `_entities` rejects `representations.len() >
    max_events_per_read.max(1)` with `query_too_expensive` before allocating
    and deduplicates/groups keys in `O(N)` while preserving deterministic order.
  - **SQL-indexed owner scoping on `command_proposals` and `parked_deliveries`:**
    Both tables persist SQL-maintained plain `tags` with child lookup tables
    (`command_proposal_tags`, `parked_delivery_tags`), row sync triggers, 10
    concurrently built `MANAGED_INDEXES` (`build_concurrent_indexes`), and a
    one-time `SHARE ROW EXCLUSIVE` SQL backfill on pre-0.5 contexts (reported
    by `skilj::preflight::inspect` as `command_proposal_scoping_tags` and
    `parked_delivery_scoping_tags`). Scoped `commandProposals` and
    `parkedDeliveries` queries execute directly in SQL without cross-tenant or
    full-history scans, and `approveCommand`/`rejectCommand`/
    `retryParkedDelivery`/`discardParkedDelivery` evaluate live `owner_tag_key`
    against persisted tags using `serde_json`-aligned scalar formatting.
  - **Atomic key-file writes:** `KeyFileProvider::write` now writes to a
    CSPRNG-suffixed sibling temp file created via `OpenOptions::create_new(true)`
    (mode `0o600` on Unix), fsyncs, and atomically renames, cleaning up on error.
  - **Path-only HTTP telemetry & OTel parity:** `trace_request` across
    `skilj-graphql`, `skilj-rest`, `skilj_rest::blobs::router`, and
    `skilj_mcp::http::router` (behind `skilj-mcp`'s `http` feature) logs
    `path` instead of `uri` (omitting query strings), uses `MatchedPath` for
    bounded `http.route` metrics, extracts W3C `traceparent`, and records
    `http.server.request.duration`.

- Blob download, blob upload, and bounded-context archival authorization were
  hardened (#271, docs/architecture.md §274):
  - `GET /v1/blobs/{boundedContext}/{id}` (`skilj_core::db::blob_access_for_mapping`)
    now requires `AccessLevel::Admin` to download blobs referenced only by
    commands (matching `fetchCommands`); `Read` and `Write` roles now receive
    `404 blob_not_found` for command-only blobs while still downloading
    event-referenced blobs.
  - `POST /v1/blobs/{boundedContext}` now rejects revoked or opt-in-disabled
    writing tokens (`403 token_not_active`, `external_creation_not_allowed`,
    `direct_creation_not_allowed`, `rest_trigger_not_allowed`), validates
    `subjectKey` (`1..=256` non-control chars, non-reserved `400
    subject_key_reserved`) and `subjectValue` (`1..=1024` non-control chars)
    before reading the body stream, requires `Role` uploads (`blob-upload`) to
    match a `BlobField` declared on a registered `EventType` or `CommandType`
    in the context (`400 invalid_request`), and enforces `subjectValue == scope`
    (`403 grant_scope_mismatch`) for scoped callers when the subject ties to
    `owner_tag_key`.
  - `archiveBoundedContext` (`skilj_core::bootstrap::archive_bounded_context`)
    now requires an **unscoped** active `Admin` grant (`scope == None`),
    rejecting tenant-scoped admin grants with `unscoped_admin_required`.

- Roles have an optional `identity_subject_key`: the kind of data subject
  (a sensitive field's subject key) the role's identity is. With it set, a
  role without `can_read_sensitive` reads a sensitive field only when the
  field's subject value is its `external_subject` *and* its subject key is
  this one; before, the value alone decided, so an identity equal to some
  other kind of subject's value read that subject's fields too (audit
  2026-11-30). Existing roles keep the value-only match until it is set:
  give each with `setRoleIdentitySubjectKey(roleId, identitySubjectKey)`,
  and new ones with `createRole`'s `identitySubjectKey` or
  `IdpConfig::with_identity_subject_key`, the default for roles created
  without one. Migration `0012` adds the nullable column. In Rust,
  `Role` has the new field, `access_control::create_role` takes it, and
  `event_store::sensitive_field_is_granted` takes the field's subject key.

- skilj moved from chrono to jiff, because chrono is unmaintained
  (RUSTSEC-2026-0543), which fails `cargo deny check` for every crate that
  depends on it directly (docs/architecture.md §254). Every timestamp in
  the public API is now a `jiff::Timestamp` instead of a
  `chrono::DateTime<Utc>`, and every signed duration a
  `jiff::SignedDuration` instead of a `chrono::Duration`. In application
  code: `Utc::now()` becomes `Timestamp::now()`, `chrono::Duration::hours(1)`
  becomes `SignedDuration::from_hours(1)`, `a - b` between two timestamps
  becomes `a.duration_since(b)`, and a payload's date fields use
  `jiff::Timestamp`/`jiff::civil::Date`/`jiff::civil::Time` with schemars'
  `jiff02` feature in place of `chrono04`. The JSON Schemas schemars derives
  for them are the same as chrono's, so registered event and command types
  stay compatible.
- The jiff move changes no schema: timestamps are stored as before,
  GraphQL (`+00:00`) and REST (`Z`) render them as before, with 0, 3, 6 or 9
  fractional digits, and input parses as before.
- Keyed command retries reuse the original proposal while it is pending or
  approving, including after a parked command redrive and while a committed
  approval is being finalized. The REST and GraphQL response fields stay
  the same. (#219)
- The upgrade builds `deadlines_claimable`,
  `command_proposals_open_idempotency`, and `encryption_keys_by_subject`
  concurrently, then drops the old replaced indexes. Both the schema level and
  minimum compatible level are 2. Stop 0.4 before running migration. Preflight
  identifies legacy duplicate proposal groups for administrative settlement
  before retrying the upgrade. See the 0.5 procedure in `docs/deployment.md`.
  (#218, #219, #288)
- The same level-2 upgrade installs the bounded-context sequence primary key,
  replica identity for tag references, and validated checks on deadline
  statuses, blob states and blob pin kinds. If PostgreSQL reports invalid
  legacy data during validation, correct the affected rows and retry
  migration. (#220)
- `SchemaChanges::Refuse` requires the valid open-proposal index. Optional
  concurrent index work (`deadlines_claimable` and
  `encryption_keys_by_subject`) still runs in the concurrent index background
  task.
- Global migration 0011 ties encryption key assignments to their bounded
  context (#221). It deletes assignments whose bounded context no longer
  exists, adds a foreign key that removes an assignment with its bounded
  context, and gives each bounded context a `generation` and each master
  key state row an `incarnation`. It also raises a recorded schema level
  and minimum compatible level to 2 in the same transaction, so 0.4
  refuses the database even if the upgrade is interrupted. The schema
  level stays 2.
- The migration keeps an assignment that is older than its bounded context
  (`assigned_at` before `created_at`). Such an assignment may have been made
  for a deleted bounded context with the same name. Every startup logs a
  warning naming each such bounded context, without key material, and the
  preflight report lists them (`PreflightReport::key_assignments_to_check`).
  Check each one against the admin context's `EncryptionKeyAssigned`
  history. Assigning the bounded context a key again (`assignMasterKey`,
  its own key or the default) replaces the assignment and is the one way to
  clear the warning.
- The migration clears every scheduled deletion of a bounded-context key,
  since one may have been counted from a deleted context's assignment. The
  tick schedules each again, a full `retire_after` from then, so a pending
  key deletion happens at most one grace period later than it would have.
- `skilj-codegen --diagnostic-format json` writes `{"version":2,...}`: each
  diagnostic's `code` is now specific and stable, one per rule
  (`tag_on_sensitive_field`, `duplicate_field`, `unknown_field_type`, ...),
  and the former code (`parse`, `semantic`, `io`, `generation`, `drift`,
  `usage`) is in the new `category`. Read `category` where you read `code`.
  Each diagnostic also has `hint` and `guide`, `null` when absent. Exit
  statuses are unchanged; import's notes document stays version 1. A field
  type the format doesn't have (`type = "uuid"`) is now `unknown_field_type`
  with its position rather than a TOML error, and text-mode argument errors
  print `usage: ...`. (#224, docs/codegen-cli.md)
- `skilj_codegen::ValidationProblem` is `#[non_exhaustive]` (only
  skilj-codegen builds one) and gains `code`, `hint`, `guide`, `span` and
  `category()`, and `skilj_codegen::Error::Invalid` carries
  `Vec<ValidationProblem>` instead of `Vec<String>`; its `Display` is
  unchanged. `generate` and `validate` report an unknown field type as
  `Error::Invalid`/a problem instead of `Error::Toml`. (#224)
- `skilj_core::Error::BatchFailed` gains `rejected`, true when the error it
  copies was a `decide()`'s rejection, which then gives no hint or guide.
- `skilj_rest::error::ErrorBody` and `ItemErrorBody` are `#[non_exhaustive]`
  and gain `hint` and `guide`; `skilj_graphql::gql_types::BatchItemError` is
  `#[non_exhaustive]` and gains `hint` and `guide`, and GraphQL's
  `BatchItemError` type the nullable fields of the same names. (#224)
- `Skilj::builder().build()` logs each registration it skips
  (`skipped_no_access`) as a warning, and a failed reconciliation as an
  error, itself.
  skilj-demo and the template no longer log the skipped list, and the
  template's server installs a `tracing_subscriber::fmt()` subscriber
  (`RUST_LOG`, `info` by default) to show them; a project generated from an
  older template that printed `report.skipped_no_access` can drop that.
  (#224)
- `build()`'s configuration refusals have codes of their own instead of
  `database_error` (#225, docs/architecture.md §259): `invalid_pool_size`,
  `blind_index_key_missing`, `invalid_master_key_configuration`,
  `blind_tag_not_declared`, `blind_tag_mismatch`, `blind_subject_tag_missing`,
  `blind_subject_tag_is_blind`, `blind_snapshot_conflict`,
  `invalid_consistency_query`, `retraction_conflict` and
  `invalid_federation_options`, as the new `skilj_core::Error::Configuration`
  variant. The message reads as before; code matching
  `Error::Database(sqlx::Error::Configuration(_))` matches
  `Error::Configuration { .. }` instead.
- Local mode no longer stops a server it didn't start (#225). A start that
  failed - another server running on the data directory - used to stop that
  server's Postgres as a side effect. Now it fails with
  `local::Error::InUse`, naming the cause and the command that stops it,
  `<postgres bin>/pg_ctl stop -D <data dir>`. A Postgres a killed server left
  running is therefore not stopped by the next start any more: every start
  fails until that command is run. A start that times out may leave its own
  server running. A start that fails before its server runs removes the data
  directory, with `cleanup`, only when it created and initialized it itself.
  Starts on one data directory take turns, holding a lock on
  `<data_dir>.lock` (`local::lock_file`) while they make or start the
  cluster; so do `start_existing` and a `cleanup` shutdown, which holds it
  until the files are removed. The lock file stays, also after a `cleanup`
  shutdown. A `LocalPostgres` with `cleanup` dropped without `shutdown`
  still stops its embedded server, but removes its files only when no start
  or shutdown holds the data directory's turn at that moment; as root, the
  system backend's server keeps running when dropped, as before. A
  `cleanup` shutdown no longer removes `<data_dir>.log` and
  `<data_dir>.sockets` on the embedded backend, which never makes them, and
  on the system backend (as root) only when that server's start created
  them; a file or directory of that name that was there before stays.
- A project generated from the template keeps what the server adds to the
  builder in `src/lib.rs`: `BOUNDED_CONTEXTS`, which `seed_admin` is given,
  and `configure(setup, builder)`, shared by `src/bin/server.rs` and the new
  `src/bin/doctor.rs`. A project made earlier keeps working; to add the
  doctor, move those there (the `skilj-bootstrap` guide), and add
  `default-run = "server"` to its `Cargo.toml`, so a bare `cargo run` still
  picks the server.

- A non-superadmin's GraphQL schema now carries only the root fields it
  can use (#249, docs/architecture.md §265): a caller with an active
  admin-level mapping on some bounded context gets the admin and read
  ones, any other authenticated caller only the read ones (`projection`,
  `projectionSchema`, `epoch`, `listPrivateFieldGrants`, `submitCommand`,
  `submitCommands`, the private-field grant mutations, `allEvents`,
  `eventsByType`, `projectionUpdates`). A client calling a field outside
  its caller's tier gets GraphQL's unknown-field validation error (no
  `extensions.code`, no `data`) instead of `not_superadmin`,
  `grant_not_active` or `insufficient_access_level`: an agent with a
  write grant calling `rejectCommand` or `commandProposals`, for one.
  A superadmin and a caller with no credential are served the same
  schema as before, and so is the published federation description. In
  Rust, `skilj_graphql::federation::PUBLISHED_ROOT_FIELDS` is replaced by
  the read tier of `skilj_graphql::root_fields::ROOT_FIELD_TIERS`,
  `projection_types::Visibility` gains `reach`, and
  `skilj_core::db::list_accessible_grants` returns `AccessibleGrant`s
  (with the mapping's `level`) instead of tuples.

- Local mode's embedded Postgres creates a new data directory on
  PostgreSQL 19.0.0 instead of 18.6.0 (#207, docs/architecture.md §266).
  An existing data directory created on 18 keeps running on 18.6.0,
  unchanged: local mode reads its `PG_VERSION` and runs the pinned
  release of that major. A data directory of any other major is refused
  with the new `local::Error::UnsupportedPostgresMajor`. To move an 18
  data directory to 19, dump it with the 19 client tools and restore it
  into a new data directory (docs/postgres-compatibility.md, "Local
  mode"). As root, local mode runs the system's Postgres as before.

- `skilj_core::db::broadcast_appended_events` and
  `skilj_core::db::broadcast_appended_batch` are removed (#275,
  docs/architecture.md §278). Every write path, and `CommandBatcher`,
  already publishes, caches and notifies other instances after its commit;
  `db::commit_command_batch` and `db::submit_command_batch` only commit, so
  a caller driving those directly no longer has a way to push their events
  live and should submit through `CommandBatcher` instead.

### Changed

- Every transaction commits through `skilj_core::db::commit`, which first
  checks that Postgres hasn't aborted the transaction: `COMMIT` on an
  aborted transaction rolls it back without an error, so code that caught
  a failed statement and carried on would report writes that never
  happened. The 2026-11-30 fix covered the command batch only; this covers
  every commit, at the cost of one round trip each. `clippy.toml` disallows
  `Transaction::commit` everywhere else; a savepoint is released with
  `db::release_savepoint` (docs/architecture.md §271).
- `Cargo.lock` is tracked, and CI builds, lints and tests with `--locked`.
  The workspace ships binaries, and CI, the CGA panic analysis and the
  advisory check now see the same dependency versions;
  `scripts/cga/workspace.lock`, the analysis's separate snapshot, is gone
  (docs/architecture.md §271).
- REST resolves a token and refuses it when it isn't active in one place,
  `resolve_token`, for every route, and the MCP agent endpoint uses the same
  `skilj_core::access_control::require_active`; the `event_store` rules still
  check it too. No answer changes (docs/architecture.md §271).

- On PostgreSQL 19 a bounded context's tag-index trigger resolves every
  tag id in one `INSERT ... ON CONFLICT DO SELECT` instead of two
  statements; 15 to 18 keep the function they had. Provisioning installs
  the variant for the server's major, and startup swaps in the right one
  either way (after a `pg_upgrade` to 19, say) without locking `events`.
  Released versions leave the 19 variant alone. A database restored from
  19 into an older major needs this release started first: its appends
  fail until the function is swapped back. `db::server_major` and
  `db::DO_SELECT_MAJOR` say which major a server is and where `DO SELECT`
  starts; the recorded bounded context shape has a hash per major for that
  function (`db::expected_bounded_context_shape`). (#209,
  docs/architecture.md §268)
- Introspection, GraphiQL's docs and an agent reading the schema no
  longer offer a GraphQL root field that always fails for the caller's
  credential: each root field has a tier (superadmin, admin, read or
  bootstrap), declared once in `skilj_graphql::root_fields`, and both the
  per-caller schema and federation's `@inaccessible` marking derive from
  it. Types only the left-out fields reach are left out too. (#249)
- skilj-demo's server and the template's server use jemalloc
  (`tikv-jemallocator`) as their global allocator, except on MSVC. glibc's
  and musl's malloc slow down when Tokio frees a value on a different
  worker thread from the one that allocated it. The libraries still set
  no allocator; docs/performance.md, "The global allocator", says why an
  application serving skilj should set one, and how. The template's
  Dockerfile installs `make`, which jemalloc's build needs.
- `skilj_core::db::forget_assignments_of_deleted_contexts` is deprecated and
  does nothing: the database removes an assignment with its bounded context.
- Breaking for code that builds command batches itself:
  `warm_up_event_types_and_encryption_keys` now returns a third value, the
  bounded context's `ContextGeneration` the keys were read in, and
  `BatchedCommand` has a new `generation` field to carry it. Pass on what
  the warm-up answered; `None` is right only when it resolved no keys. A
  command carrying the generation of a bounded context deleted since is
  refused alone. `PreflightReport` has a new `key_assignments_to_check`
  field; the struct is `#[non_exhaustive]`, and the field defaults when an
  older report is read.
- `rotate_master_key` refuses a requested rotation of a bounded-context key
  skilj keeps no state for, with the missing-row error. A recording, or a
  scheduled rotation, of such a key does nothing.
- The deadline poll reads due deadlines through `deadlines_claimable`
  instead of scanning the table: 0.05 ms instead of 19.8 ms per tick on
  300,000 resolved deadlines (docs/performance.md, "The deadline poll").
- An index a startup patch adds to a table that grows with traffic is built
  concurrently, by startup in default mode and `migrate`, one bounded context
  at a time, and by the new `concurrent_indexes` background task in either
  mode, which also rebuilds an index an interrupted build left invalid.
  `MigrateOptions::lock_timeout` bounds its waits, failing with the same
  `55P03`. The preflight report's `TableLock.mode` can be `SHARE UPDATE
  EXCLUSIVE`, and its summary lists concurrent index work.
- chrono → jiff 0.2 (`jiff::Timestamp`, `jiff::SignedDuration`), with
  `jiff-sqlx` for Postgres, and the `cron` crate → `jiff-cron`, its fork on
  jiff with the same 7-field expressions. Schedules still run in UTC.
  chrono stays in the dependency tree only through `object_store` and the
  Temporal client crates.

### Added

- PostgreSQL 19 support (#207, docs/architecture.md §266): skilj now
  supports PostgreSQL 15 through 19, with a focused compatibility job on
  `postgres:19-alpine` beside 15 and 18. None of 19's incompatibilities
  (`json_array()` over no rows, `standard_conforming_strings`, JIT,
  `io_workers`) affects skilj's SQL (docs/postgres-compatibility.md).
  `local::postgres_version` is now `=19.0.0`, the release a new local data
  directory gets.

- Benchmark comparisons of one commit on two Postgres servers (issue #208,
  docs/performance.md "Comparing two Postgres servers").
  `node scripts/bench/compare.mjs --baseline-image <image> --candidate-image
  <image>` starts both servers from local images (never pulling) with
  identical durable settings and the settings whose defaults changed between
  18 and 19 pinned (`jit`, `default_toast_compression`, the I/O workers),
  builds the benchmark binaries once from the checkout, and removes the
  containers afterwards, also on SIGINT or SIGTERM;
  `SKILJ_BENCH_BASELINE_URL` and `SKILJ_BENCH_CANDIDATE_URL` take two servers
  the caller runs instead, and a setting that differs between the two fails
  the run. With
  `SKILJ_BENCH_SERVER_STATS=1` every recorded scenario also carries the WAL it
  wrote (with full-page images, through `pg_walinspect`) and the heap fetches
  through `event_tag_refs_lookup`; `command_throughput` records the sequence
  row's `SELECT ... FOR UPDATE` statement time per batch leader, a client-side
  time (one round trip plus the wait for the row lock), from the batcher's new
  `command batch leader lock phases` debug event, which splits what `command
  batch leader lock wait` measures; a lock pass reads `pg_stat_lock` on 19.
  `tag_read_bench` now writes records too. The report of PostgreSQL 18.6
  against 19.0 is in `docs/benchmarks/postgres-18-vs-19/` (the summary, the
  environment and how to rerun it; the raw records, logs and plans are not
  kept) and
  docs/performance.md "PostgreSQL 18 and 19": on that (noisy) machine
  throughput and latency were inconclusive (the 3-trial verdicts did not hold
  up against how much a server's own throughput moved between runs); WAL per
  appended event was within 3% in medians (within about 1% outside
  `external/1p` and `external/8p`) and the sequence statement time within
  noise; 19 fetched about 15% fewer heap tuples per command when re-reading
  an unvacuumed hot history.

- Commands as AI-agent tools (#229, docs/architecture.md §263,
  docs/ai-agents.md). `CommandType` gains the provided methods
  `agent_callable()` (default `false`), `description()` and
  `rejection_kinds()`, and a `.skilj.toml` `[[command_type]]` the keys of
  the same names; nothing is stored and the schema is unchanged. A marked
  command is a tool `<bounded_context>-<CommandName>` whose input is
  `{payload, idempotency_key?}`, with a self-contained schema (no `$ref`,
  `$defs` or `$schema`). `build()` refuses a marked command whose tool name
  is invalid or over 64 characters, or whose payload is recursive
  (`agent_tool_refused`). `SkiljBuilder::agent_tool_definitions()` returns
  the definitions as JSON without a database, and the `mcp` binary prints
  them with `mcp agent-tools`. Behind the `mcp` feature,
  `Skilj::agent_router()` serves them over MCP's Streamable HTTP transport
  at `POST /v1/mcp` (JSON answers, no SSE, stateless, `403` for a request
  with an `Origin` header) for a JWT's Role, authorized exactly as GraphQL's
  `submitCommand`, or a `CommandToken`, authorized exactly as
  `POST /v1/commands/trigger`; a call submits through the usual pipeline
  and answers accepted, deduplicated, pending approval, or rejected with its
  kind. `SkiljBuilder::agent_endpoint_url` turns on OAuth discovery
  (RFC 9728 metadata, a `resource_metadata` challenge) and then accepts
  only JWTs whose `aud` is that URL (`agent_endpoint_url_invalid`,
  `agent_endpoint_needs_identity_provider`). skilj-demo marks
  `DepositMoney` and `WithdrawMoney` and serves the endpoint. In Rust:
  `Tool::name` returns `String`, `Server::tool_names` `Vec<String>`, and
  `skilj-mcp` gains `Server::handle_message`,
  `Server::hide_failure_details`, the `agent` module and, behind its new
  `http` feature, the `http` module; `skilj_core` gains `agent_tools` and
  `db::prepare_role_command`, `db::prepare_token_command` and
  `db::role_access_mapping`, which GraphQL and REST now share with the
  agent tools. New codegen codes: `empty_description`,
  `empty_rejection_kind`, `duplicate_rejection_kind`.
- Read-only MCP servers for debugging a running application (#227,
  docs/architecture.md §262), for local and development databases, never
  production. A new crate, `skilj-mcp`, holds the protocol (MCP over
  stdio), the tools that need only the database and the redaction
  (`[redacted: sensitive]`, `[redacted: private]`; no payload is
  decrypted; a rejection's reason and error messages are shown as the
  application wrote them). A tool that panics answers an error and the
  server keeps serving. `skilj-inspector mcp` serves
  `list_bounded_contexts`, `describe_bounded_context`, `read_events` and
  `command_history` (the newest `limit` matching events, default 50, with
  `total` and `truncated`) with the default query of the stored tag
  mappings. skilj's new `mcp` feature adds
  `skilj::mcp::run(args, bounded_contexts, register, configure)`, which an
  application runs from its own binary as it runs the doctor: the same
  tools, `command_history` with the registered `consistency_query()`,
  `replay_command` (the decision replayed with `dry_run_command`, writing
  nothing; refused when a sensitive field is involved) and
  `reconciliation_state` (the doctor's findings, a preview of what startup
  would do). `--local` connects to a running local-mode server, found with
  the new `skilj::local::running_database_url`. Every connection is
  read-only. The template and skilj-demo have `src/bin/mcp.rs`, and the
  template's README says how to add it to Claude Code and Codex. In
  `skilj-core`: `db::read_command_history` (the read half of
  `resolve_command_submission`), `db::list_recent_events_matching`,
  `db::redact_database_password` (doctor's password redaction, moved) and
  a public `event_store::payload_field_value_mut`.
- The template's wallet from a `.skilj.toml` (#226, docs/architecture.md
  §260): `cargo generate ... --define domain=toml` generates
  `templates/skilj-template` with the wallet's event and command types
  declared in `src/wallet.skilj.toml`, a `build.rs` that generates them with
  `skilj-codegen`, and the decisions and projection in `src/wallet/mod.rs`.
  The default, `domain=rust`, is the hand-written `src/wallet.rs` as before.
  The `skilj`, `skilj-uniqueness` and `skilj-large-payloads` guides start
  with what to change in a `.skilj.toml` (and `skilj-codegen check`), keeping
  Rust for what one can't express; docs/agent-guidance.md describes the
  trade-offs of the two variants. The agent guides' evaluation tasks that
  add or change types run on both variants, and result records and the
  scoreboard carry the variant. `scripts/agent-guides/check.mjs` checks the
  `.skilj.toml` keys a guide shows against `skilj-codegen`'s format. The
  template checks now generate with cargo-generate
  (`scripts/template-generate.sh`, 0.23.14 in CI).

- `doctor` (#225, docs/architecture.md §259): `SkiljBuilder::doctor` checks
  whether an application's types will work before a server starts, and
  writes nothing. It reports every problem as a finding with a stable code,
  severity, the bounded context, type and fields it names, and a hint and
  guide: what `build()` would refuse about the configuration and each
  declaration, without a database; with one, every type against the stored
  one (`schema_incompatible` names each field and what changed), the
  registrations a missing grant skips, the stored blind tags and data keys,
  and `preflight()`'s report. Warnings `command_reads_nothing`,
  `command_tag_unmatched` and `encryption_master_key_not_configured`; a name
  two Rust types register is `duplicate_registration`.
  `skilj::doctor::run` is the command line of the template's new
  `cargo run --bin doctor` (`--format json`, `--local` for local mode's
  data), exiting 1 on an error. New: `skilj::dev::Setup`,
  `KeyFileProvider::open_without_creating`, `LocalPostgres::start_existing`,
  `local::Error::InUse` and `NoDatabase`, `schema_incompatibilities`, the
  `*_declaration_problems` functions and `db::get_event_type_before_upgrade`
  and `get_command_type_before_upgrade` in `skilj-core`. Doctor can't predict
  what only writing shows: folding history into a new synchronous
  projection, migrations, the database role's permissions, a key
  provider's writes.
- Hints and guide pointers on codes (#224, docs/architecture.md §258). A
  GraphQL error's `extensions` and a REST error body carry `hint` (what to
  change, one line) and `guide` (`<skill>` or `<skill>#<anchor>`, a section
  of a guide in `skilj/agent-guides/`) next to `code` where a guide section
  explains the code, from one table (`skilj_core::error::GUIDANCE`,
  `guidance(code)`, `SkiljRejection::hint`/`guide`), and so do batch items:
  REST's `ItemErrorBody` and GraphQL's `BatchItemError`. A `decide()`'s
  business rejection never has them. `skilj-codegen` diagnostics carry
  specific codes with the same two fields, and `build()` logs
  `skipped_no_access` and a failed reconciliation with `code`, `hint` and
  `guide`.
- `skilj::error_codes` (`skilj/src/error_codes.md`): the one table of every
  codegen, GraphQL, REST and startup code, with its hint and guide, and of the
  rejection kinds skilj's own checks give (retractions, doubts, the default
  `decide()`).
  `node scripts/agent-guides/check.mjs` holds it to the codes the sources
  produce, to the two Rust tables and to the guides (`codes` rule,
  `scripts/agent-guides/non-code-names.txt`).
- `skilj_core::db::build_concurrent_indexes`, `build_concurrent_indexes_until`,
  `pending_concurrent_index_work`, `ConcurrentIndexOutcome` and
  `CONCURRENT_INDEX_APPLICATION_NAME`, and
  `BoundedContextReport::concurrent_index_work` (docs/architecture.md §256).
- A `skilj` plugin for Claude Code and Codex, from this repository's marketplace (`claude plugin
  marketplace add gklijs/SkilJ`, `codex plugin marketplace add gklijs/SkilJ`). Its
  `skilj-new-project` skill generates a project from the template, links the guides of its skilj
  version as skills, runs the quickstart and says what to ask for next. CI runs the skill's
  commands against the generated template (docs/architecture.md §252).
- `skilj-codegen import --from <source> <model> <bounded_context>` writes a `.skilj.toml` from a
  model made with an Event Modeling tool: `emhcl` (`emhcl export` JSON, replacing the
  `emhcl_import` example, with the same output), and, as experimental sources, `em-json` (Event
  Modeling Specification JSON: Nebulit's Event Modeling app for Miro, and what the prooph board
  route writes) and `evml` (the event-modeling-tools text language). `skilj_codegen::import` is
  the library side; `skilj_codegen::Error` gains an `Evml` variant. See
  [`docs/modeling-tools.md`](docs/modeling-tools.md) (docs/architecture.md §253).
- The `skilj-event-modeling` guide finds a model in the project and imports it, reads a prooph
  board over its MCP server, and shows how to keep an application's rules in an optional Allium
  file beside the model.
- `skilj::dev::DevAdmin::create_event_read_token(bounded_context, event_type, from)` and
  `skilj::dev::ReadFrom` mint a REST event read token in development, the credential a bridge
  such as `skilj-temporal` reads with. `ReadFrom::Now` is pinned when the token is minted (the
  GraphQL `LATEST` anchors at the first read instead); the `skilj-temporal` guide shows it
  (docs/architecture.md §257).
- Seven more evaluation tasks for the agent guides, ten in all, so every guide is exercised by
  one; `scripts/agent-guides/eval/check.sh` reports pass, fail or skipped per step; `run.sh`
  writes a result record per run, `suite.sh` runs every task for one agent, and `summarize.mjs`
  turns the records into the scoreboard in `docs/agent-guidance.md` (docs/architecture.md §257).

### Fixed

- `forgetSubject` no longer crypto-shreds a re-provisioned encryption key
  under a concurrent overlapping erasure. The destroy step matched the key
  row by subject identity (`subject_key`, `subject_value`,
  `status = 'active'`) rather than by the validated row's `id`, and
  discarded `rows_affected`, so a second erasure still running from a stale
  read of a key the first erasure already destroyed could latch onto a
  freshly re-provisioned key (docs/architecture.md §107: data written after
  an erasure gets a new key) and crypto-shred it, making all post-erasure
  data written under it permanently unreadable while returning `Ok` with a
  payload describing the stale key it never destroyed. The destroy is now
  scoped to `WHERE id = $n AND status = 'active'` via the new
  `destroy_encryption_key_by_id`, the resolver reads with
  `get_active_encryption_key_with_id`, and a zero-row destroy returns
  `encryption_key_not_active` instead of silent success. The mutation
  payload is built from the row actually destroyed (`RETURNING`).

- An in-flight (`approving`) command proposal's blob pin was dropped by
  `collect_blobs` as soon as the proposal was claimed, because the pin-deletion
  condition checked `status = 'pending'` only. If the approval outlasted one
  `blob_orphan_grace`, the blob was orphan-collected and the approval failed
  permanently with "the blob was deleted". The condition now keeps the pin
  while the proposal is `pending` or `approving`, matching the spec's
  `ReleaseBlobPin` rule (a holder is released only when "found gone") and the
  invariant that a proposal that exists can always be approved as far as its
  blobs go (docs/architecture.md §239).

- A sensitive field whose `subject_field` names the same payload path as
  another sensitive field's `field` (an alias), or a duplicate `field`
  entry, is now rejected at registration with `sensitive_field_subject_alias`
  (`400` over REST/GraphQL, with hint and guide). The in-place encryption
  loop mutates the parsed payload while reading each `subject_field` from
  it; an alias would read an earlier field's ciphertext instead of the
  plaintext subject the pre-resolution pass collected, panicking the key
  lookup deterministically on every write. The write path also now
  snapshots subject values from the pre-mutation tree, so a pre-existing
  aliased type in the database cannot panic. Both event types and command
  types are covered, and `declaration_problems` reports it for `doctor`.

- A race between `rebuildProjection` and `discardProjectionRebuild` could
  resurrect a discarded rebuild and auto-promote it. Both mutations were
  unlocked read-then-act over separate pool connections:
  `transition_projection_rebuild_to_building` deleted the pending row
  without checking the row count and inserted a `building` row without
  locking or re-checking, so a concurrent discard could be silently undone
  and the background catch-up worker would fold and promote the resurrected
  (possibly schema-incompatible) rebuild, overwriting the live projection
  registration — unrecoverably on an archived bounded context.
  `discardProjectionRebuild` likewise reported success even when a
  concurrent transition had already moved the pending row, deleting 0 rows.
  Both writers now lock the parent `projections` row `FOR NO KEY UPDATE`
  and re-check the pending row under the lock (the same treatment
  `upsert_projection_rebuild` and `promote_projection_rebuild` already
  applied); the transition refuses with `no_projection_rebuild_staged`
  when the pending row is gone, and the discard refuses with the same error
  when it deletes 0 rows.
- A fractional number in a tagged field no longer gets a tag that depends on
  dependency versions (the derive_tags number rule in specs/skilj.allium):
  - The tag text is written with zmij, named directly, instead of through
    serde_json's `Display`, whose formatter is the application's serde_json
    version's choice: up to 1.0.128 it used ryu, which gives a longer form
    for some values (`2e23` as `1.9999999999999998e+23`, where zmij gives
    `2e+23`).
  - serde_json's `float_roundtrip` is enabled by skilj itself rather than
    only through jsonschema. Without it a decimal is read up to one step off
    (`123456789012345.67` as `...69`), and gets a different tag.
  - `extract_plain_tags`, the SQL behind owner-scoped proposal and parked
    delivery listings, now derives the same text (`scoping_tags v3`). It used
    PostgreSQL's float output, which matches ryu, so a scoped admin could
    miss their own proposal when its owner tag was such a value. It no longer
    depends on `extra_float_digits`. Startup replaces the function and
    re-derives the stored tags of `command_proposals` and
    `parked_deliveries`, as for v2. `bounded_context_shape.txt` is
    re-recorded.
  Event tags already stored keep their text. Only fractional values where
  the two formatters differ are affected: 3 of the 602 doubles tested.
- Hardened authorization across blob downloads, blob uploads, and bounded-context
  archival (#271, docs/architecture.md §274):
  - `skilj_core::db::blob_access_for_mapping` now gates `command_id` references
    on `mapping.level == AccessLevel::Admin` (and checks active grant/role
    status and matching bounded context), preventing `Read` and `Write` roles
    from downloading blobs attached only to accepted commands whose events do
    not carry the blob (including event-less commands).
  - `POST /v1/blobs/{boundedContext}` now enforces writing-token active status
    and type opt-in flags via `event_store::check_external_event_token_access`,
    `check_direct_creation_token_access`, and `check_command_token_access`,
    validates `subjectKey`/`subjectValue` bounds and `subject_key_reserved`
    ahead of declared-`BlobField` checks and body streaming, enforces declared
    `BlobField` presence for `Role` uploads, and enforces owner scope
    (`403 grant_scope_mismatch`) for scoped tokens and grants while preserving
    §107 fresh key provisioning after `forgetSubject`.
  - `skilj_core::bootstrap::archive_bounded_context` (and `rule
    ArchiveBoundedContext`) now enforces `access_mapping.scope.is_none()`,
    preventing tenant-scoped admins from archiving shared bounded contexts.

- 28 tests in seven `skilj-core` test files passed without running when the
  test database's migration failed: they turned the error into a skip
  without the `skipping:` line CI looks for. A migration failing now fails
  the test in every test file, since it is the code under test failing, and
  `scripts/ci.test.mjs` refuses test setup that skips a failed migration or
  a failed connection silently (docs/architecture.md §271).

- Appending many events in one statement - a large command batch, or a
  bulk `INSERT ... SELECT` into `events` - no longer slows down
  quadratically in the tag-index trigger, which read every distinct tag of
  the statement again for each of its events: the tag read benchmark's
  1,000,000 events in one insert take 40 s on PostgreSQL 18.6 instead of
  not finishing in 27 minutes, and a statement of 1,024 events 74 ms
  instead of 252 ms. Both
  variants of the trigger function (15 to 18, and 19) are changed, and
  startup replaces the function of existing bounded contexts without
  locking `events`; released versions leave the new one alone. The
  recorded bounded context shape has the new hashes (#258,
  docs/architecture.md §270).
- `build()` and `migrate` no longer fail with `SchemaUpgradeRequired`
  ("command_proposals_open_idempotency has an unexpected definition") when
  another instance hard-deletes a bounded context while the startup check of
  the open proposal indexes reads it. The check walks every bounded context
  and read the index twice; an index gone between the reads was taken for a
  foreign one. It is now skipped with its bounded context, or treated as
  missing if its table is still there, and an index whose definition really
  differs is still refused (docs/architecture.md §256).
- `preflight::inspect`, and so `migrate` (its before and after reports), a
  `SchemaChanges::Refuse` start and `skilj-inspector`, no longer fail when
  another instance hard-deletes a bounded context during the inspection.
  The inspection reads in one snapshot, which still listed the deleted
  bounded context while the reads that resolve against the current catalog
  failed on it ("unexpected null", or a relation that does not exist). It
  is now redone on a fresh snapshot when the bounded context it failed on
  is no longer registered, or registered again, at most 5 times; a
  bounded context that stays registered still fails it as before
  (#257, docs/architecture.md §256).
- A command batch whose shared transaction was aborted by a failing read in
  one command's decision now fails as a whole. Before, when no later
  statement surfaced the abort, Postgres turned the `COMMIT` into a
  rollback without an error and commands accepted earlier in the batch were
  answered `Accepted` and published to subscribers and the event cache,
  although nothing was written (audit 2026-11-30).
- A deadline stored before one of its subjects was forgotten is resolved
  `forgotten` (its payload cleared) when it comes up to fire, retry or park,
  including one that was mid-firing when `forgetSubject` ran; it no longer
  submits the forgotten values under a fresh key or parks them in the clear.
  `retryParkedDelivery` discards a route or deadline delivery parked before
  its subject was forgotten instead of redriving it (audit 2026-11-30).
- Parked-delivery hardening follow-ups (#288, docs/architecture.md §273):
  `encryption_keys_by_subject` (`(subject_key, subject_value)`, non-partial)
  is provisioned on new bounded contexts and built concurrently on existing ones
  so forgotten-subject lookups and `FOR SHARE` park checks avoid sequential
  scans across destroyed keys; `POST /v1/parked-deliveries` falls back to
  matching scalar leaves in `request` against destroyed keys for the type's
  declared protected `subject_key`s (`FOR SHARE`) when a protected type's
  payload yields no declared subject; and `deadline_expiry` firing plus
  `CrossContextRoute`/`Deadline` redrives are tested against command types
  declaring only `BlobField::with_subject(...)`.
- A connection lost during a command's `COMMIT` is reported with the new
  code `commit_outcome_unknown` instead of `database_error`, for the
  submitter and every command batched with it: the command may have been
  applied, and resending it with its idempotency key says which (audit
  2026-11-30).
- Data-key unwraps made while holding a bounded context's write lock use 16
  provider slots of their own instead of queueing behind the 64 shared with
  readers, and a decision's history unwraps its subjects' keys concurrently
  rather than one round trip after another (audit 2026-11-30).
- A scheduled event type registered again with other `sensitive_fields` while
  one of its occurrences was being fired, as a rolling deployment can do, no
  longer panics the scheduler's tick: the occurrence is fired under the new
  declaration, with keys for it.
- A bounded context created under the name of a deleted one no longer
  inherits the deleted context's encryption key (#221). The assignment used
  to be forgotten by the next master-key check; it is now removed in the
  deleting transaction. A write that read the deleted context before calling
  the key provider is refused when it ends after the deletion, rather than
  storing data keys or ciphertext of the deleted context in the new one.
  This covers events, commands (each command of a batch alone), proposals,
  secrets, blob uploads, scheduled events and the background rewrap. A
  data key wrapped under a key version retired, or a key deleted, while
  the provider answered is wrapped again instead of being stored. A
  context-scoped `rotateMasterKey` for a context deleted meanwhile is
  refused instead of rotating the default key. A delayed check no longer
  records a deleted bounded-context key again.
- `revoke_secret` now takes the bounded-context generation lock
  (`lock_expected_generation`) before the per-secret advisory lock, closing
  the lifetime race the #221 generation mechanism left open for revocation:
  a revoke that read the context before a `hard_delete_bounded_context` +
  re-create under the same name used to land on the new lifetime's tables and
  irreversibly crypto-shred its active secret (NULLing `wrapped_key`/
  `wrap_nonce`), with no recovery even against the master key. It now
  refuses with the missing-row error, as `put_secret_value` already did
  (docs/architecture.md §230).
- Revoking a role with several grants no longer deadlocks (`40P01`) with
  startup's access-trail baseline running at the same time: it now locks
  all of the role's grants before recording the first `AccessRevoked`.
- Command writes, subject erasure and blind-key rotation work with a
  PostgreSQL publication that includes every table. (#220)
- `GREATER_THAN`/`LESS_THAN` filters now work on every date and time field
  schemars derives a schema for (docs/architecture.md §255). A time-only
  field (`jiff::civil::Time`, `format: partial-time`) used to be refused as
  an invalid filter, and a date-time without an offset
  (`jiff::civil::DateTime`, `format: partial-date-time`) was accepted but
  never matched. An instant and an offset-less date-time are still not
  ordered against each other: such a filter matches nothing.
- A command submitted to a bounded context while that bounded context is
  being deleted no longer fails with a database deadlock (`40P01`), and the
  deletion no longer fails because of it. The command's type lookup now
  locks the bounded context's table before `roles`, in the order the
  deletion takes them, and the command reads as having an unknown command
  type, as it does after the deletion (docs/architecture.md §251).
- An approval policy `deadline_seconds` too large to add to `now` without
  overflowing `jiff::Timestamp` is now refused with `invalid_approval_policy`
  at registration (and by the doctor's startup check), the same as a
  non-positive one, instead of being stored and later panicking every
  proposal write. `write_proposal`'s `expires_at` arithmetic now uses checked
  addition and surfaces an overflow as `invalid_approval_policy` rather than
  panicking, so a value that bypassed the gate (a pre-existing row or a
  direct DB write) no longer drops the connection on submissions or aborts
  the whole deadline batch on each tick. The `command_approval_policies`
  CHECK mirrors the bound for new tables; existing tables keep the older
  `> 0` CHECK until rebuilt, with the Rust gate as primary.

- `skilj::dev::seed_admin` no longer grants Admin access onto an archived
  bounded context. After a developer archived a context via the admin
  console, the next server start silently re-granted onto it, and
  `SkiljBuilder::build()` failed with `bounded_context_archived` with no
  in-product recovery. `seed_admin` now skips a non-`Active` context (logging
  a warning), so `build()` reports its types as `skipped_no_access` and
  succeeds — matching the designed behavior for a context the reconciliation
  role has no grant on, and the rule
  `access_control::grant_role_access_mapping` already enforced
  (docs/architecture.md §220).

- `dryRunCommand` and `capabilityHistory` are now counted by the GraphQL
  `ExpensiveFieldBudget` (docs/architecture.md §72). Both read stored
  history per call, but were missing from `EXPENSIVE_FIELDS`, so a single
  authenticated request could alias either field many times - each alias
  performing an uncapped history-scaling read - while counting zero against
  `max_expensive_fields`. They now count like `countEvents`, `queryEvents`
  and the other history-scaling root fields, so aliasing past the budget is
  refused with `query_too_expensive`.

### Documentation

- `specs/skilj.allium` is now the specification of both implementations,
  skilj and skilj-clj, which share one database layout. Its Rust- and
  library-specific wording is neutral: "compiled into the binary" is
  "declared in the application's code", and so on. A new *Implementations*
  section in its header states the shared-database contract and that
  releases keep step. The text a numeric tag value becomes is now an exact
  rule in the `derive_tags` contract instead of "what serde_json writes".
  No rule changed.
- Every public item of `skilj-graphql`, `skilj-bridge` and `skilj-codegen` is documented, and
  those crates now fail CI on an undocumented one, as the other library crates already did.
  Every crate takes its lints from the workspace's `[workspace.lints]`, which adds two clippy
  checks: a library crate's public enum is `#[non_exhaustive]`, and every `#[allow(...)]`
  gives its reason.
- A command that retracts a release must refuse once a claim or a release of
  the value stands after it (docs/architecture.md §235, which said a claim
  only). After a retraction of an already released claim, retracting an
  earlier release otherwise lets a second identity claim the value. An
  application that wrote such a command to the old rule needs the same
  change.
- `docs/architecture-index.md` lists every section of `docs/architecture.md`,
  one line each with its number, link and title, so an agent finds the one
  section it needs without reading the whole file. It is generated by
  `node scripts/architecture-index.mjs --write`, and CI fails when it falls
  behind the headings. It replaces the hand-written table of contents, which
  had drifted (it missed 64 sections). An `llms.txt` at the repository root
  maps the documentation for agents; its links and the index's are checked
  like the agent guides' (docs/architecture.md §261, issue #228).
- A seventh agent guide, `skilj-agents`, for an application whose commands an
  AI agent issues: which agent, run and tool call caused a command and its
  events (a Role per agent as `client_id`, the run as `correlationId`, the
  tool call as `causationId`), how to find them afterwards, and a person
  approving what the agent proposes - the answers, the retry rules, and what
  the agent sees of an approved, rejected, expired or retracted proposal.
  docs/ai-agents.md has the same for people, and
  `skilj-demo/tests/agent_refunds.rs` is the worked example
  (docs/architecture.md §264, issue #230).
- Withdrawing one's own command proposal was documented as always allowed.
  It is allowed even where self-approval isn't, but it is `rejectCommand`,
  which needs an Admin grant (and the type's approval role, when set), so a
  proposer with only a write grant, an AI agent for one, can't withdraw it.
  The skilj guide's command-type reference, docs/authorization.md §6,
  docs/architecture.md §214 and the rustdoc of
  `CommandType::approval_allows_self_approval` and `CommandApprovalPolicy`
  say so now.
- skilj-demo's banking `DepositMoney` now rejects a deposit whose amount
  would overflow the account's balance past `i64::MAX`, instead of
  accepting it and letting the balance fold wrap (release) or panic in the
  sync projection's transaction (debug). `DepositMoney` reads the account's
  history to check this, so it no longer declares `reads_nothing`; its
  `amount > 0` rule is unchanged, and the balance fold
  (`apply_money_event`, `AccountBalance::project`,
  `AccountBalanceSnapshot::fold`) uses `checked_add`/`checked_sub` as
  defense in depth. A withdrawal that frees headroom allows a subsequent
  deposit that would otherwise have overflowed.

### Security

- Federation SDL poisoning via unvalidated projection enum values: enum
  value names from a stored projection's JSON Schema are now validated
  with `is_valid_graphql_name` before being registered into the GraphQL
  schema, and `type_block` now parses the SDL before extracting a type
  block. An unscoped Admin of a published bounded context could
  previously register a projection with an enum value containing newlines
  (e.g. `A\ntype Subscription {\n\tb: Int\n}\nB`); async-graphql writes
  enum value names unquoted into the exported SDL, so the injected text
  appeared at column 0 and, with a naming prefix, `type_block`'s
  first-match raw-text search copied the attacker's fake `Subscription`
  block into the published federation SDL served via `_service { sdl }`.
  Invalid enum values are now skipped (the field falls back to opaque
  JSON if all values are invalid), and a corrupted SDL fails to parse
  so no block is extracted.

- `createBoundedContextFromTemplate`/`resyncBoundedContextFromTemplate`
  now mirror the template's command approval policies onto the tenant.
  Previously the command-type rows were copied but the approval-policy
  rows were not, so a command type that required human approval in the
  template required none in the tenant - submissions committed directly
  with no proposal. Resync backfills missing policies without clobbering
  ones a tenant admin set, and never removes a tenant policy the
  template later dropped.

## [0.4.0] - 2026-11-13

### Upgrading from 0.3

- Stop every 0.3 instance before the first instance of this release starts,
  and don't restart one afterwards. This release adds global migration 0010,
  and 0.3 refuses a database with a migration it doesn't know (sqlx's
  `VersionMissing`). Going back to 0.3 means restoring the backup taken before
  the upgrade. `scripts/check-upgrade-pair.sh` checks exactly this pair.
- First run `SkiljBuilder::preflight` with production's configuration against
  a restored copy. The first startup replaces protected external source content
  with `[redacted]` in every bounded context (docs/architecture.md §240), under
  a lock that blocks event writes. The report lists it per bounded context,
  with the events table's estimated size. To run it as a separate step, use
  `skilj::preflight::migrate` with a `lock_timeout`, then start the
  application with `SchemaChanges::Refuse`.

### Added

- `retraction::requiring_target_tags`: a retraction, doubt or lift on the
  condition that its target carries the command's own value of the tag keys
  named, or the store refuses it with `retraction_target_mismatch` or
  `doubt_target_mismatch` (docs/architecture.md §235, issue #189). For a
  decision that names its target by position and reads the target's history
  through a tag of its payload. The store compares the command's own tags, so a
  blind tag by its hash, which a decision can't compute. Nothing is registered
  or stored: the keys are a condition on that append.
- Reproducible benchmark comparisons (issue #190, docs/performance.md
  "Comparing two commits"). `node scripts/bench/compare.mjs --baseline <rev>
  --candidate <rev>` builds both commits' benchmark binaries, runs a
  representative set of `command_throughput`, `inbound_throughput` and
  `projection_catch_up_throughput` scenarios for several alternating trials,
  and reports raw samples, dispersion and environment metadata. The
  benchmarks write versioned JSON records through `SKILJ_BENCH_RECORD`; a
  weekly workflow runs the comparison against a durable Postgres. Broken
  runs fail it; throughput deltas are informational.
- An upgrade preflight (issue #188, docs/architecture.md §249,
  docs/upgrade-preflight-design.md). `skilj::preflight::inspect` reports
  what starting this release would change in a database without changing it:
  pending global migrations, every bounded context's missing columns,
  indexes, constraints, triggers and functions, the patches that rewrite rows
  or block writes (with estimated row counts, exact on request), and what
  can't be determined. Everything it reads runs in one read-only transaction.
  `SkiljBuilder::preflight` adds the key-provider and blind-index checks and
  what reconciliation would do with each declared type, on read-only
  connections. The report serializes to JSON and holds names, counts and codes
  only.
- `skilj::preflight::migrate` upgrades the schema and nothing else: the global
  migrations, the admin context, every bounded context's patches. It takes
  an optional `lock_timeout`, for a deploy job that owns the schema change.
  `SkiljBuilder::schema_changes(SchemaChanges::Refuse)` makes `build()` refuse
  with `schema_upgrade_required` instead of upgrading. The default is
  unchanged.
- A schema compatibility level. A release records its level and the oldest
  level allowed to keep running against the schema it upgraded
  (`skilj_schema_compatibility`, global migration 0010). An older release
  refuses with `schema_too_new`. sqlx's `VersionMissing` is no longer the
  guard: a release a newer one declares compatible can start with
  migrations it doesn't know. Releases up to 0.3.0 still refuse a database
  this release has migrated, and docs/deployment.md has the upgrade
  procedure. `scripts/check-upgrade-pair.sh` runs the previous release and
  this one against one database in CI.

- Guides for coding agents ship inside the `skilj` crate, in `agent-guides/`: the six skills that
  were in `.claude/skills/` (types, bootstrap, uniqueness, large payloads, event modeling,
  Temporal), so a project has the ones written for its skilj version. Claude Code and Codex both
  load them as skills. A project generated from `skilj-template` gets an `AGENTS.md` (where the
  domain code is, the rules a decision and a schema change keep, the checks, which guide a task
  needs) and `scripts/skilj-guides.sh`, which prints the guides' directory and with `--link` links
  them into `.claude/skills` and `.agents/skills`. See docs/agent-guidance.md (issue #185,
  docs/architecture.md §248).
- The guides now cover what they had fallen behind on: `owner_tag_key`, `private_fields`, commands
  that need approval, `decide_with` and `consistency_query` in the `CommandType` listing,
  `Projection::PARTITION_COUNT` and `OWNER_TAG_KEY`, and `skilj::dev::seed_admin` for local
  development in place of writing rows through `skilj_core::db`. CI compares them with the
  workspace's traits, names and paths, and runs a reference solution of three tasks (add a command,
  evolve an event, add a sensitive field) against the generated template.

- `skilj_codegen::emhcl::import` turns the JSON `emhcl export` writes for an
  [Event Modeling HCL](https://event-modeling-hcl.github.io) model into a
  `.skilj.toml` for one bounded context, with the rejection kinds of each
  command's scenarios as comments; `cargo run -p skilj-codegen --example
  emhcl_import` runs it from the command line. A scenario error without a
  `<kind>: ` prefix becomes the generic kind `rejected`. A type the format
  can't express is left out with a note. `skilj_codegen::Error` gains a `Json` variant
  (docs/architecture.md §243).

- `KeyProvider::unwrap_batch` and `KeyProvider::wrap_batch`, with default
  implementations that call `unwrap` and `wrap` at most
  `KeyProvider::batch_concurrency()` at a time (eight unless overridden), and
  `KeyService::unwrap_batch` (issue #176). A key provider of your own keeps
  compiling; override the two when it has a batch operation, or
  `batch_concurrency` when it is behind a rate limit.
- `EncryptionDataKeysRewrapped` has an optional `retiring_provider`: the key
  whose retirement had a bounded context's left-behind data keys tried once
  more (docs/architecture.md §247).

### Changed

- Moving a bounded context's data keys to another key, or off the legacy
  master key, asks each key once per batch of 200 instead of twice per data
  key. `VaultTransitProvider` uses Transit's batch `decrypt` and `encrypt`:
  1,000 data keys at 5 ms a request move in 0.12 s instead of 13 s
  (docs/architecture.md §246).
- The shipped key providers answer a single `wrap` or `unwrap` as a batch of
  one: `VaultTransitProvider`'s single unwrap is Transit's batch `decrypt`
  with one item. `KeyProvider::rewrap`'s default is now `unwrap_batch` then
  `wrap_batch` instead of one data key after the other, so a provider of your
  own without a `rewrap` rotates in batches too; a failed wrap now fails its
  rewrap batch rather than each item (docs/architecture.md §250, issue #176).
- Command batch preparation moves resolved histories and snapshot states into
  the queue instead of deep-copying them (issue #172, ownership stage).
  `CommandBatcher::prepare_command` returns an opaque `PreparedCommand` consumed
  by `submit_prepared`; the existing borrowed `submit` API remains available.
  Conflict checks and failed set-write replay are unchanged.

### Fixed

- `VaultTransitProvider` no longer marks a whole batch of data keys
  unreadable when Vault refuses the request itself - a 400 without per-item
  results that isn't `encryption key not found`, or a 404 such as a mount
  that isn't there. It fails the batch as `encryption_key_provider_refused`,
  and the rewrap stops to be retried; a single unwrap answers the same
  (docs/architecture.md §250).
- A rewrap dropped mid-run - `Skilj::shutdown` aborting its loop - gave its
  connection back to the pool still holding the rewrap's advisory lock, so
  later rewraps of that key and bounded context were skipped for as long as
  the pool kept the connection. The connection is now closed instead
  (docs/architecture.md §250).

- Two instances starting at the same time against a bounded context from an
  older release could fail with a duplicate-key error on Postgres's catalog.
  Both found a table, column or function missing and both created it. The
  loser now runs the idempotent patches again under an advisory lock for that
  bounded context, so it waits for the winner instead of racing it to the
  next missing object (docs/architecture.md §249). An up-to-date bounded
  context still takes no lock.

- A master key's retirement no longer waits on data keys that a bounded
  context left under it when it moved to a key of its own - marked unreadable
  during the move, or readable again since. They held it up, a
  `retireImmediately` leak response included, until the context's own key
  rotated. They are now tried once more before the key retires: what unwraps
  moves to the context's key, the rest is marked again
  (docs/architecture.md §247).
- A data key marked unreadable that a later read unwraps is rewrapped under
  its bounded context's key at the next check. It stayed where it was until
  that key's next rotation, and kept a key the context no longer used from
  being deleted (docs/architecture.md §247).
- Appending an event no longer reads the whole tag dictionary. The trigger
  that indexes an event's tags checked for new tags with a sub-select
  PostgreSQL answered by scanning `event_tag_values` once per inserted event,
  so the cost of an append grew with the number of tags a bounded context had
  ever used: 1.5 ms per event at 10,000 tags and 5.2 ms at 30,000, against
  0.07-0.09 ms now. Loading 200,000 events went from 451 to 8,762 events/s
  with 10,000 tags and from 98 to 7,958 events/s with 55,000. An existing
  bounded context gets the new trigger function the first time this version
  brings it up to date; nothing is locked and no data changes
  (docs/architecture.md §245).

### Documentation

- Add a task-oriented documentation index, wallet tutorial, multi-entity DCB
  guide and deployment guide. Move environment troubleshooting out of
  CONTRIBUTING while preserving architecture history and anchors (issue #184).
- Explain SQLx client-buffer retention, its per-connection memory cost, and
  opt-in pool hooks in the performance guide and `SkiljBuilder::pool_options`.
  Add a SQLx-only two-cycle allocation/RSS and latency probe; pool defaults
  remain unchanged.
- `docs/event-modeling-hcl.md` maps Event Modeling HCL onto skilj and sets a
  naming convention: `id_attribute` fields are DCB tags keyed by the field name,
  scenario errors are `"<kind>: <reason>"`, and an API screen on
  `POST /v1/commands/trigger` allows REST triggering. The README points to it,
  and the `skilj-event-modeling` skill can write its summary as an `.em.hcl`
  model following it.
- The spec's `ProcessCommand` states what was already the behaviour: an
  idempotency key is matched without comparing payloads, so a submission
  reusing an accepted key for a different payload is answered `Deduplicated`
  with the first submission's events, and its own payload is never decided
  (issue #189).

## [0.3.0] - 2026-11-04

### Upgrading from 0.2

- **PostgreSQL 15 or later is required** (docs/architecture.md §232): the
  tag dictionary uses `UNIQUE NULLS NOT DISTINCT`.
- **Plan a maintenance window for large histories.** The first start on
  0.3 interns every bounded context's event tags: it locks event writes
  while it backfills `event_tag_values` and `event_tag_refs` from the
  existing events, then replaces the `event_tags` table with a
  compatibility view. Reads go on meanwhile, and a restart repeats it
  safely (§232).
- **Projections holding sensitive data stay encrypted unless they declare
  `Projection::SUBJECT_KEY`.** 0.2 decrypted a projection's state for a
  sensitive reader; 0.3 decrypts only with keys from the declared subject
  namespace, so declare it on every projection that should keep doing so
  (§231).
- **A staged or building rebuild now pauses live folding** unless the
  projection declares `Projection::LIVE_FOLD_COMPATIBLE`. A synchronous
  projection paused this way refuses writes with `live_fold_paused` until
  the rebuild is promoted, so declare it where the new fold keeps the old
  state's schema and meaning (§231).
- Payloads larger than 256 KiB are refused by default; see Changed below.
- **Private-field grants reach less, including ones already made.** A grant
  opens a field only while its grantor is that field's own default reader
  and an active Role, so sharing both fields of a mixed record now takes a
  grant from each party; see Security below (§233).
- **A sensitive field with a value but no usable `subject_field` is now
  refused** with `sensitive_field_without_subject`, where 0.2 stored it in
  plaintext; see Security below.

### Added

- Payload size limits (issue #132, docs/architecture.md §238):
  `SkiljBuilder::payload_limits` bounds a stored command payload, event
  payload and external event source message, each on its own and measured
  as stored. A larger one is refused with `payload_too_large` (413 over
  REST) on every write path - commands single and batched, the events a
  `decide()` returns, direct and external events single and batched, and
  scheduled events - and one above the warning threshold is logged, at most
  once a minute per type. A superadmin overrides both values per bounded
  context with `setPayloadLimits`, read under the write lock at no extra
  round trip.
- Blob references (issue #132, docs/architecture.md §239): a payload
  carries a `BlobRef` (`{"$blob": id, "sha256", "size", "media_type"}`)
  in place of large bytes, in fields a type declares with `blob_fields`
  (registered, a `blobFields` argument on the GraphQL registration
  mutations, `type = "blob"` in `.skilj.toml`). A `$blob` anywhere else is
  refused, and an append checks every reference under the write lock.
  `POST /v1/blobs/{boundedContext}` uploads, for a Role holding the
  `blob-upload` capability or a writing token whose type declares a blob
  field. `GET /v1/blobs/{boundedContext}/{id}` downloads, for a caller who
  can read a referencing record with that field visible, and answers 404
  otherwise. `BlobField::with_subject` seals the bytes under the subject's
  data key; `forgetSubject` stops serving them and removes them. Unreferenced
  blobs are collected after `SkiljBuilder::blob_orphan_grace` (24 hours),
  except while a parked delivery or pending approval holds them.
  `db::PostgresBlobStore` is the default store, `SkiljBuilder::blob_store`
  takes another, and the new crate `skilj-blob-s3` keeps bytes in S3.
  `SkiljBuilder::max_blob_bytes` defaults to 64 MiB.
- Bridges: `InboundMapping::blobs` names message fields to upload as blobs.
  A message refused as too large is logged, counted and moved past, not
  parked (docs/architecture.md §238).
- GraphQL: `blobs` on `QueriedEvent` and `QueriedCommand`, `blobFields` on
  `EventType` and `CommandType`.
- `skilj-tui` downloads the shown events' blobs with `b`; `skilj-inspector`
  marks events holding references.
- Retractions and corrections: `SkiljBuilder::retractions()` (or
  `retractions_owned_by`) registers a built-in `EventRetracted`. A decision
  emits one with `skilj::retraction::retract`, or `corrected` for a retraction
  and its replacement in one append, and the store copies the retracted
  event's tags onto it, a blind tag's hash included, so a value can't stay
  taken because a tag was forgotten. `Retractable`, `standing` and
  `ValueClaims` fold around them, and `correction_query` and `claim_query`
  are the matching consistency queries. A snapshot's state leaves retracted
  events out without any code in its fold; a projection consumes the
  retraction and takes the contribution out itself. `build()` refuses
  retractions next to a command type using `snapshot()`; use a
  `QueryItemMapping::snapshot` item (issue #133, docs/architecture.md §235).
- Doubt: `SkiljBuilder::doubts()` (or `doubts_owned_by`) registers the built-in
  `EventDoubted` and `DoubtLifted`. A decision marks an event as under
  investigation with `skilj::retraction::doubt` and clears it with `lift_doubt`,
  or a retraction ends it; `open_doubts` tells a decision what's in doubt. It's
  a marker: the event still counts, and snapshots don't change. `build()` refuses
  doubts next to a command type using `snapshot()` (issue #133,
  docs/architecture.md §236).
- `inspectEvent` answers `retractedBy` and `doubtedBy`, and `skilj-inspector` and
  `skilj-tui` (the `s` key in the query tab) show them.
- `.skilj.toml`: `retractions = true` and `doubts = true` register the built-in
  types, and `retractable = true` on a command type gives its `decide_*`
  `Retractable` events.
- As-of reads: `queryEvents(upToSequence:)` and `GET /v1/events?upToSequence=`
  serve what was known at a sequence, and each generated projection type has
  `asOfSequence`, the last event folded into that instance (docs/architecture.md
  §237).
- `skilj_test_fixture::corrections`: race scenarios to run against your own
  commands by implementing `UniqueValueCommands`: a correction racing a claim,
  corrections racing each other, and a retraction followed by a new claim
  (issue #133).
- A private-field grant may name the one field it shares: an optional
  `field` argument on `grantPrivateFieldAccessForEvent` and
  `grantPrivateFieldAccessForCommand`, and `field` on `PrivateFieldGrant`
  and on the `PrivateFieldAccessGranted` trail event. Named, it opens that
  field alone, and the grantor must be that field's own default reader; a
  field its type doesn't declare private is refused with
  `private_field_not_declared`. Omitted, it covers every field, as far as
  the Security entry below allows. The `field` column is added at startup
  (issue #155, docs/architecture.md §233).
- Used-tag discovery (issue #158, docs/architecture.md §232): GraphQL
  `searchUsedTags(boundedContext, key, prefix, limit, eventTypeName)`, for an
  admin mapping, and REST `GET /v1/events/tags?key=&prefix=&limit=`, for an
  event read token and its own event type, answer the distinct values under
  a tag key that visible events carry, by literal prefix. At most 100 (20
  by default, and never more than `max_events_per_read`), within the
  caller's owner scope; a null value only for an empty prefix. Rust:
  `db::search_used_tags`.
- `Projection::SUBJECT_KEY` names the subject namespace whose keys decrypt
  a projection's state, and `Projection::LIVE_FOLD_COMPATIBLE` lets live
  folding continue while a rebuild is staged (docs/architecture.md §231).
- A projection's `OWNER_TAG_KEY` is now registered, as
  `projections::Projection::owner_tag_key`, and shown on `TypeRegistration`
  and `CapabilityOverview`. Changing it reconciles without a rebuild
  (§231).
- `CommandDispatcher::key_service()`, defaulted to `None`, gives the
  command engine the key service it decrypts history with. The facade wires
  it; a custom dispatcher overrides it (§231).

### Changed

- `EventType` and `CommandType` have a `blob_fields` field, and
  `register_event_type`, `register_command_type`, `db::propose_command` and
  `InboundMapping` a new argument or field (issue #132).
- Payloads larger than 256 KiB are now refused by default (§238). Raise
  the limit with `SkiljBuilder::payload_limits`, or per bounded context
  with `setPayloadLimits`, if you store larger ones today.
- **Breaking:** `PrivateFieldGrant` has a new public `field`, and
  `grant_private_field_access_for_event` and `_for_command` a new `field`
  parameter; `None` covers every field, as far as the Security entry below
  allows.
- **Breaking:** the registered `projections::Projection` struct has a new
  public `owner_tag_key` field, so building one by hand needs it (§231).
- **Breaking:** `skilj-codegen`'s `BoundedContextSpec` has new public
  `retractions` and `doubts` fields, and `EventTypeSpec` and `CommandTypeSpec`
  a `blobs` field (`CommandTypeSpec` also `retractable`), so building one by
  hand needs them. Parsing a `.skilj.toml` is unaffected.
- `decide()` receives the selected history decrypted, whatever the
  submitting caller may read; the incoming command was already plaintext.
  Folds, the event cache and a rejection's matching events still hold
  ciphertext. When a selected sensitive value can't be decrypted because
  its subject was forgotten, the command is rejected with
  `sensitive_history_unavailable`, blind-index uniqueness checks included
  (§231).
- A command's default consistency matching leaves out tags with no value.
  They are still stored and an explicit query still selects them; a command
  whose default tags are all null reads no history (§231).
- Event subscriptions catch up on any span of missed history in pages of
  `max_events_per_read`, rechecking grants and field permissions per page,
  and a client can reconnect with its last processed sequence (§231).
- Event tags are interned in a per-context dictionary (`event_tag_values`,
  `event_tag_refs`); `event_tags` remains as a view (§232).
- `skilj-core`'s `db` module is split into submodules by responsibility;
  the public `db::` paths are unchanged (§231).
- Dependencies: `async-nats` 0.50 -> 0.51, `jsonschema` 0.58 -> 0.60,
  `postgresql_embedded` 0.21 -> 0.22, `sha2` 0.10 -> 0.11. `skilj::local`'s
  error type wraps `postgresql_embedded::Error`, so a caller matching on it
  sees the new crate's type.
- `skilj-kafka` no longer needs a system libcurl: its `ssl` and
  `ssl-vendored` features, one of them the default, build curl from source
  for the header librdkafka includes, and link it statically. With
  `default-features = false` the header is still needed on the system
  (docs/architecture.md §234).

### Security

- A private-field grant, including one already made, opens a field only
  while its grantor is that field's own default reader. An addressee's
  record-wide grant no longer opens the creator's `own` fields, a creator's
  no longer opens a field addressed to someone else, and a per-record grant
  stops reaching a field its grantor can no longer read after a
  re-registration (docs/architecture.md §233).
- A sensitive field whose value is present but whose `subject_field` is
  absent (or not a scalar) is no longer stored in plaintext. The write is
  refused with `sensitive_field_without_subject`; the infallible
  `protect_sensitive_fields` wrapper fails closed by nulling every
  sensitive leaf instead. A declared field whose leaf is absent is still
  skipped.
- A revoked Role's outgoing private-field grants stop granting at the
  next read, per-record and blanket alike: a grant now counts only while
  its grantor is active. The rows stay `active`; ending them with the
  Role is a separate change.
- Private-field entitlement is decided per field rather than per record:
  an `own` field is visible to the record's creator, and an `addressed`
  field to the party *that field's* `addressee_field` names. A type
  declaring both no longer lets the addressee read the creator's own
  fields or the creator read what was addressed to someone else.
  Record-level `is_default_private_reader` still decides who may grant.

### Fixed

- Inserting a private-field grant for a nonexistent command returns
  `row_not_found` instead of panicking, for raw and access-trail writes.
- Malformed payloads, invalid read-token state, lease overflow and a
  failure of the secure random source return errors instead of panicking;
  rendering a malformed payload fails closed, a poisoned cache recovers,
  and an error building the Vault client is returned. A pinned Call Graph
  Analyzer check guards `skilj-core` against new panic paths in CI.
- Spec: the projection subscription a surface offers and the rule that
  creates it now share one name, the blob upload actor covers writing
  tokens, the blob lifecycle names what triggers each step and gains the
  byte removal step, `SetPayloadLimits` refuses negative limits as the code
  does, and listing proposals, parked deliveries and master keys has rules
  of its own. Encryption key provisioning is a rule
  (`ProvisionEncryptionKey`), `decide()`, `process_command` and field
  encryption have contracts, every token starts active through one rule, and
  `allium check` warnings are down from 14 to 0.
- Spec: an idempotency key is scoped to the submitting caller
  (`client_id`) as well as the bounded context and command type, matching
  `ProcessCommand`; the contradictory "not to the submitting Role"
  sentence is gone (issue #137).

## [0.2.0] - 2026-10-27

### Changed (breaking)

- Capabilities replace the `Role.name` team gate (issue #17,
  docs/architecture.md §228). `RoleAccessMapping` gains `capabilities` and
  `delegable`; `Projection::TEAM_ONLY` becomes `REQUIRES_CAPABILITY`, the
  `team` private-field kind becomes `capability` (GraphQL `PrivateFieldKind`
  `TEAM` is now `CAPABILITY`, `PrivateField.team` is now `capability`), and
  a grant opens a gate only by holding the capability: not by its level,
  not by being a superadmin, and no longer by its Role's name. Anything
  that required a team name now fails closed until the capability is
  granted. A caller without the capability gets `Projection_not_found`, not
  `not_on_required_team`. Migration `0007` adds the two columns.
- A projection requiring a capability is left out of a caller's GraphQL
  schema unless the caller holds it, and a grant or revoke applies on the
  caller's next request. `registerProjection` takes `requiresCapability`
  and the `Projection` type exposes it.

- The encryption master key lives in a key provider (docs/architecture.md
  §230). `SkiljBuilder::encryption_master_key` is replaced by
  `key_provider(...)`: `VaultTransitProvider` keeps the key in a Vault or
  OpenBao Transit key and it never enters the process; `KeyFileProvider` is a
  key file skilj manages, for local use (`skilj::local::key_file`);
  `InMemoryKeyProvider` is for tests. `KeyService` replaces
  `EncryptionMasterKey` as the handle in `GraphqlState` and the core APIs.

### Upgrading from 0.1

- **Not a rolling upgrade.** Stop every 0.1.x instance before the first
  0.2.0 instance starts, and don't roll back to 0.1.x once one has. 0.2.0
  writes `admin` events with the new `SKILJ_RECORDED` origin as soon as it
  starts, and 0.1.x panics when it reads an event origin it doesn't know
  (issue #121).
- Startup widens the `admin` bounded context's `events.origin_kind` check,
  registers eight access event types there (and brings the schema of one already registered up to date) and baselines existing grants. A
  grant made by writing `role_access_mappings` directly (as local mode's
  seed does) has no history until the next start baselines it.
- Run the new migration (`0007`, applied at startup); existing grants get
  empty `capabilities` and `delegable`.
- In Rust: rename `Projection::TEAM_ONLY = Some("x")` to
  `REQUIRES_CAPABILITY = Some("x")`, `PrivateFieldKind::Team` to
  `Capability` and `PrivateField.team` to `capability`. Code that builds
  a `RoleAccessMapping` by hand needs `capabilities` and `delegable`
  (`Default::default()` for none).
- Grant the capability to every grant that used to match the team's Role
  name: `grantCapability(roleId, boundedContext, capability)`. Until then
  the gated projection is absent from their schema and reads as
  "not found" - it fails closed. `capabilityOverview` lists what is
  required against what is held.
- GraphQL clients: `PrivateFieldKind` `TEAM` is now `CAPABILITY`, the
  private field's `team` is now `capability`, and the error code
  `not_on_required_team` is gone.
- Superadmins no longer pass a gate by being superadmin; grant them the
  capability like anyone else.
- Replace `.encryption_master_key(EncryptionMasterKey::from_bytes(key))` with
  a `.key_provider(...)`, and keep the old key as
  `.legacy_encryption_master_key(EncryptionMasterKey::from_bytes(key))` until
  the background task has moved every existing data key to the provider (one
  `EncryptionDataKeysRewrapped` event per bounded context, and
  `masterKeys[].rewrapPending` false). Startup refuses to start
  without it while such data keys are stored
  (`encryption_legacy_master_key_required`).
- Migration `0008` (applied at startup) adds `encryption_master_keys` and
  `encryption_key_assignments`; startup adds `encryption_keys.key_provider`,
  `master_key_version`, `unreadable_since` and their index to every bounded
  context.

### Added

- Capability management (docs/architecture.md §228): GraphQL
  `grantCapability`, `revokeCapability`, `setDelegableCapabilities`,
  `capabilityDelegation` and `capabilityOverview`; `RoleAccessMapping`
  exposes `capabilities` and `delegable`. A context admin can hand out the
  capabilities a superadmin allowed it to (`delegable`) to other grants in
  its context, never to its own.

- The access trail (docs/architecture.md §229): every grant, revoke, capability
  change and `delegable` change of a `RoleAccessMapping` is also an event in the `admin` bounded
  context, written in the same transaction as the change, with the acting
  Role in the payload. GraphQL `capabilityHistory(roleId, boundedContext,
  asOf)` (superadmin) answers what a grant held at a past instant. Grants
  from before the upgrade get one `AccessBaselined` event at startup, so
  history begins at the upgrade and says so for earlier times. Events carry
  a new origin, `SKILJ_RECORDED`. Sharing the private fields of a record
  (`grantPrivateFieldAccessFor...`, `revokePrivateFieldAccess`) is recorded
  too, as `PrivateFieldAccessGranted` and `PrivateFieldAccessRevoked`. Deleting
  a bounded context records the end of each of its active grants (`AccessRevoked`
  with reason `bounded_context_deleted`, and `PrivateFieldAccessRevoked`), so
  `capabilityHistory` stops reporting them as held. Archiving records nothing.

- Ordered batch submission (#116, docs/architecture.md §227): GraphQL
  `submitCommands`, `POST /v1/commands/trigger/batch` and
  `POST /v1/events/external/batch`. Up to `max_items_per_batch` (100 by
  default, `SkiljBuilder::max_items_per_batch`) commands or external events
  in one call, decided or created in the order given, each answered as it
  would be sent alone, one answer per item in order. Not a transaction: a
  rejected or refused item doesn't stop the items after it. A call over the
  limit is refused whole (`batch_too_large`). A client that needs its
  commands in order no longer has to wait for each answer before sending
  the next: from one caller, a batch reaches the throughput of many
  concurrent ones.
- `CommandBatcher::decide_and_submit_many` and
  `db::create_and_insert_external_events`, the core of both.
- `stopAtFirstFailure` on the two REST batch routes: every item after the
  first that fails answers `not_processed` (409) and is not processed, so a
  caller that relies on order - a broker bridge, a dedupe watermark - can
  send the rest again after dealing with it (docs/architecture.md §227).
- The Kafka, AMQP and NATS bridges send the messages they have already
  received through the batch routes, in order, with `stopAtFirstFailure`; a
  message that fails is retried and parked on its own as before. Configure
  it with `InboundBatching { max_items, linger }` (100 and zero by default)
  through the new `run_inbound_until_with`; `InboundBatching::off()` sends
  one message a call. `run_inbound` and `run_inbound_until` batch with the
  defaults. Against an older skilj without the batch routes, a bridge goes
  on one message at a time.

- Master key rotation without restarts: `master_key_rotation(MasterKeyRotation::new().every(..).retire_after(..))`
  for a schedule, and the superadmin mutation
  `rotateMasterKey(boundedContext, retireImmediately)` for a leak; the
  `masterKeys` query shows where each key stands. Every instance rewraps
  the data keys in the background (Vault rewraps them without the data key
  leaving it) and, after the grace period (30 days by default) or at once,
  retires the old versions at the provider so they no longer unwrap
  anything. A rotation made at the provider directly is picked up too.
- Keys per bounded context: `assignMasterKey(boundedContext, key, create)`
  gives a bounded context a key of its own at the provider (created by
  skilj, or an existing one such as a customer's), or the shared default key
  back; its data keys move in the background, and it rotates and retires on
  its own. A key skilj created is deleted at the provider once no bounded
  context uses it and the grace period has passed - erasing a deleted
  tenant cryptographically; one it didn't create is only let go of.
- Every step is an event in the `admin` context: `EncryptionMasterKeyRotated`,
  `EncryptionDataKeysRewrapped`, `EncryptionMasterKeyRetired`,
  `EncryptionKeyAssigned` and `EncryptionKeyDeleted`. A data key no
  configured key can unwrap is marked unreadable and no longer holds up a
  rotation; the next rotation, or a read that succeeds, clears the mark.
- A key a superadmin brought (`assignMasterKey` without `create`, or one
  that already existed) is followed - its own rotations recorded and its
  data keys rewrapped - but never rotated on skilj's schedule or retired by
  skilj.
- REST answers 503 when the key provider can't be reached.
- Startup refuses a key whose name matches but whose material doesn't
  (`encryption_key_material_changed`): a key file recreated at its path,
  another Vault cluster with the same key path.
- Startup refuses data keys wrapped by another provider
  (`encryption_key_provider_changed`), and data keys from before key
  providers without the key that wrapped them.

- `EventOrigin::Unknown { kind }`: an event whose origin was written by a
  newer skilj version sharing the database - mid rolling deploy, or after
  a rollback - reads back with that origin's kind instead of panicking
  the reader. GraphQL's `EventOrigin.kind` answers the kind as that
  version would. Writing an event with an `Unknown` origin is refused with
  `Unsupported` (issue #121).
- `skilj-kafka` features `ssl`, `ssl-vendored`, `gssapi` and `zstd`,
  passing through to rdkafka's, so `security.protocol=SSL`/`SASL_SSL`,
  `SCRAM-SHA-*`, Kerberos and `compression.type=zstd` no longer need a
  matching `rdkafka` line in your own manifest. TLS is on by default
  (`ssl-vendored`: OpenSSL built from source and linked statically, so
  the binary still runs in a `FROM scratch` image); it needs perl and make
  at build time, and `default-features = false` drops it (issue #124).

### Fixed

- Local mode ran its Postgres with fsync off - `postgresql_embedded` always
  starts the server with `-F`, and the root path passed `-F` too - so an operating-system crash or power loss
  could lose committed data or corrupt the data directory. It now runs with
  fsync on (docs/architecture.md §226).

- The template's Dockerfile builds on arm64 as well as amd64: it no
  longer names `x86_64-unknown-linux-musl`, which Alpine's arm64 Rust
  image lacks. CI now builds the image (issue #123).

- `skilj-tui`'s live views work against an `https://` endpoint: its
  websocket client is now built with TLS, so subscriptions over `wss://`
  no longer fail with "TLS support not compiled in".

## [0.1.1] - 2026-10-22

### Fixed

- Local mode (`skilj::local`, the template's quickstart, `skilj-demo --local`)
  failed to start on any machine without Postgres already installed:
  `invalid value for parameter "TimeZone": "UTC"`. The newest 18.x build
  (18.6.1) loses its bundled UTC timezone on extraction, an upstream bug
  (theseus-rs/postgresql-embedded#263). Local mode now installs exactly
  18.6.0 (docs/architecture.md §224).
- Local mode says why it can't start instead of failing obscurely: without
  the system's time zone data it names the missing file and the `tzdata`
  package (`local::Error::MissingTimezoneData`), and running as root
  without the system's Postgres it says what to install
  (`local::Error::NoSystemPostgres`). The variable naming those binaries is
  now `SKILJ_LOCAL_PGBIN`; `SKILJ_TEST_PGBIN` is still read
  (docs/architecture.md §225).
- The template's and `skilj-demo`'s servers print a startup error's message
  rather than its `Debug` form, so these messages reach the reader.

### Changed

- The repository moved from Codeberg to GitHub
  (https://github.com/gklijs/SkilJ), issues and pull requests included,
  with their numbers kept (docs/architecture.md §222). CI runs on GitHub
  Actions instead of Woodpecker, with the same checks. A security
  vulnerability can be reported privately through GitHub's "Report a
  vulnerability" form as well as by email (SECURITY.md), and new issues
  start from bug-report and feature-request templates.
- The published crates have crates.io keywords and categories, so a
  search for "event-sourcing", "cqrs" or "dcb" finds them.
- `skilj-template` runs without a database: with no `DATABASE_URL` set,
  its server starts an embedded Postgres (skilj's local mode, through a
  default `local` feature the Dockerfile builds without), and it prints
  ready-to-paste commands to try. The README opens with this quickstart,
  and CI runs it (`scripts/check-template.sh`).

## [0.1.0] - 2026-10-19

### Added

- `skilj::dev` (docs/architecture.md §220): `seed_admin(database_url,
  name, bounded_contexts)` creates missing bounded contexts and a new
  Admin role over them, and `DevAdmin::create_command_token` mints a REST
  command token once `build()` has registered the type. The template's
  and `skilj-demo`'s servers use it instead of `skilj_core::db`. A
  development shortcut: production claims the bootstrap secret instead.

- A supported single-user local mode (docs/architecture.md §216,
  issue #100). The `skilj` crate's `local` feature exposes
  `skilj::local::LocalPostgres`, which installs, starts and owns an
  embedded Postgres in a persistent data directory (platform default, or
  `SKILJ_LOCAL_DATA_DIR`), creates the database and returns its URL;
  `shutdown()` stops it and `cleanup: true` deletes the data. The demo
  server starts it with `--local` or `SKILJ_LOCAL_MODE=1`, with
  `SKILJ_LOCAL_PORT`/`SKILJ_LOCAL_DATABASE`/`SKILJ_LOCAL_CLEANUP` and
  local mode taking precedence over `DATABASE_URL`. Same schema,
  migrations and API as production. The superuser password is generated
  randomly per data directory and kept owner-only in `<data_dir>.pgpass`
  (a Postgres superuser can run programs as the server's user, so it is a
  real secret); `display_url()` gives a printable URL without it. The
  Postgres major version is pinned to 18, so a newer major is never
  installed onto an existing data directory. Running as root uses the
  system's Postgres binaries as the `postgres` user, with the same random
  password over TCP and peer authentication on a private socket (never
  `trust`), and refuses a data directory or socket directory that is a
  symbolic link; `cleanup: true` also removes the password file.
- Generic command approval (docs/architecture.md §214, issue
  #98). `CommandType::requires_approval()`, `approval_role()` and
  `approval_deadline_seconds()` make a submission a pending
  `CommandProposal` instead of running `decide()`; approval runs the
  ordinary submission pipeline at approval time. New
  `skilj_core::approvals` types, `command_approval_policies`/
  `command_proposals` tables (patched into existing contexts at startup),
  `db::propose_command`/`approve_command_proposal`/
  `reject_command_proposal`/`list_command_proposals`/
  `list_command_proposals_page`, GraphQL `commandProposals` (paged with
  `after` and each proposal's `cursor`, at most `max_events_per_read` per
  call, docs/architecture.md §218)/`approveCommand`/`rejectCommand` plus
  `SubmitCommandPayload.pendingApproval`/`proposalId`,
  `CommandType.requiresApproval`/`approvalPolicy`, new
  `registerCommandType` arguments, and REST `CommandTrigger`'s
  `pendingApproval`/`proposalId`. Approval decisions are GraphQL-only
  because they are attributed to a `Role`; REST submissions still create
  proposals. New error codes `command_proposal_not_found`,
  `command_proposal_not_pending`, `command_proposal_expired`,
  `insufficient_approval_role` and `invalid_approval_policy`. Fired
  deadlines and cross-context routes targeting an approval-required type
  create a proposal too (`db::propose_if_approval_required`), instead of
  submitting it with no approver. An `approving` claim older than
  `APPROVAL_CLAIM_STALE_AFTER` (left by a crash) can be taken over, and is
  first settled against what already committed. Proposals stay decidable
  after their type's policy is removed. Self-approval is off by default:
  the account that proposed may not approve (`self_approval_not_allowed`,
  matched on the human's `external_subject`, so a second Role for the
  same subject is still refused, while a REST token or internal path
  resolves to no Role and any admin may approve those), though it may
  still reject (withdraw); a type opts in with
  `CommandType::approval_allows_self_approval()` or
  `registerCommandType(approvalAllowsSelfApproval: true)`, exposed as
  `CommandApprovalPolicy.allowsSelfApproval`. An approver's owner
  `scope` confines proposals as it confines `fetchCommands`: one for
  another owner is left out of `commandProposals` and is
  `command_proposal_not_found` to `approveCommand`/`rejectCommand`.
  `forgetSubject` finishes the bounded context's pending proposals
  encrypted for the subject with a new terminal status `forgotten`
  (GraphQL `FORGOTTEN`, `db::forget_subject_in_command_proposals`,
  docs/architecture.md §221), since they could never be approved; an
  approval that finds a subject forgotten some other way records the
  proposal `forgotten` too, and fails with
  `command_proposal_subject_forgotten`, instead of returning it to
  pending.
- Documented external-worker guarantees around private fields
  (docs/architecture.md §215, issue #99): `EventReadToken`
  REST reads redact every private field unconditionally and serve
  sensitive fields as ciphertext, the GraphQL read paths render through
  the same entitlement checks, and database credentials, projection/
  snapshot state and owner scope remain deliberate boundaries. New
  regression test `an_external_read_token_never_sees_a_private_field`.
- The firing time, and a deadline's expiry, are handed to `decide()`
  (docs/architecture.md §213, issue #97). `DecisionContext
  { now, deadline: Option<DeadlineContext> }` is built by the framework
  and read through the new `Decision::now()`/`Decision::deadline()`:
  `now` is the submission's own instant (no clock in `decide()`, so a
  decision stays deterministic and a test can inject any `now`), and
  `deadline` (present only for a deadline firing) carries `scheduled_at`
  (the row's `fire_at`), `deadline_at` (its `expires_at`) and `expired`.
  `DeadlineSpec.expires_at: Option<DateTime<Utc>>` and a nullable
  `deadlines.expires_at` column add the expiry; `None` is the unchanged
  one-shot and is never expired. `skilj-test-fixture`'s `GivenEvents`
  gains `.now()`/`.deadline()`. New: `plugin::DecisionContext`,
  `plugin::DeadlineContext`,
  `Decision::now`/`deadline`/`context`, `ErasedDeadlineSpec.expires_at`.
- Per-entity recurrence for deadlines, with a missed-run policy
  (docs/architecture.md §212, issue #95):
  `DeadlineSpec.recurrence: Option<RecurrenceSpec>` turns a one-shot
  deadline into the first firing of a chain. `RecurrenceSpec` carries the
  same 7-field cron expression the global scheduler evaluates, a
  `MissedRunPolicy` (`Skip`/`FireOnce`/`FireAll`), and a validity window
  (`start_at`/`end_at`/`valid_until`). Each firing inserts the next
  pending row (deterministic id, `ON CONFLICT DO NOTHING`) before marking
  itself `fired`, so a cancel ends the chain and a crash re-fires
  idempotently. The `deadlines` table gains nullable recurrence columns,
  patched into existing bounded contexts at startup. New:
  `plugin::MissedRunPolicy`, `plugin::RecurrenceSpec`,
  `plugin::next_recurrence_fire_at`, `ErasedDeadlineSpec.recurrence`
  (breaking for code constructing it directly), and facade re-exports
  `MissedRunPolicy`/`RecurrenceSpec`.
- Blind tags: uniqueness on personal data (docs/architecture.md §205). A
  `TagMapping::blind::<B>(field)` tags a payload field with
  `HMAC-SHA256(key, normalize(value))` instead of the value, so a
  command's consistency query can check that an email address is
  registered once while the address is only ever stored encrypted. A
  blind mapping may name a sensitive or private field. Each constraint is
  declared by a new plugin trait, `BlindTag` (`TAG_KEY`, `normalize()`,
  `NORMALIZER_VERSION`, `ERASURE`), registered with
  `SkiljBuilder::blind_tag::<B>()` or `#[auto_register]`, and hashed with a
  key derived per bounded context and tag key from the new
  `SkiljBuilder::blind_index_key`, separate from the encryption master
  key. `BlindErasure::WithSubject` makes `forgetSubject` remove the hashes
  from the subject's events and commands, freeing the value;
  `BlindErasure::Keep` keeps it taken. Ready-made normalizers in
  `skilj::normalize`. New error codes `blind_tag_not_declared` (retried
  by another instance, like `no_decider_registered`), `blind_tag_mismatch`,
  `blind_tag_key_in_use`, `blind_normalizer_changed` and
  `invalid_blind_tag_mapping`. GraphQL `TagMapping` gains `blind`, and
  `TagMappingInput` an optional `blind`. Each bounded context gets a
  `blind_tags` table, added at startup.
- Looking a blind tag up by its plaintext (docs/architecture.md §207):
  GraphQL `TagInput` takes `plaintext: true`, and `queryEvents`/
  `countEvents` hash the value as stored, so a client can check whether
  an address is taken before submitting the command that would be
  rejected. Needs `can_read_sensitive`; refused otherwise with
  `blind_tag_lookup_not_granted`. New: `event_store::QueryTag`,
  `resolve_query_tags`.
- Startup refuses a `blind_index_key` other than the one a bounded
  context's blind tags were hashed with (`blind_index_key_changed`,
  docs/architecture.md §208): `blind_tags` stores a fingerprint of each
  constraint's derived key, as it stores the normalizer version, so a
  rotated, lost or mistyped key can't silently make every value claimable
  again. Tenants made from a template record their own.
- Rotating the blind-index key (docs/architecture.md §209):
  `SkiljBuilder::previous_blind_index_keys([old, ...])` next to a new
  `blind_index_key`. A reconciling instance rewraps every stored blind tag
  under the new key at startup, from the stored tag alone - no plaintext,
  so forgotten subjects' kept tags are covered too - in events, the tag
  index, commands and snapshot rows. Running instances notice under the
  write lock; a command decided with old-generation tags is decided once
  more. New codes `blind_index_key_not_configured` and
  `blind_tags_rotated`, both retried by another instance.
- `TagMapping::new(key, field)`, `SensitiveField::new(field, subject_key,
  subject_field)` and `BlindErasure::with_subject(subject)`.
- `.skilj.toml` (`skilj-codegen`): `sensitive = [{ field, subject_key,
  subject_field }]` on a type, and `[[blind_tag]]` tables generating a
  `BlindTag` impl, with every tag on its key generated as
  `TagMapping::blind` (docs/architecture.md §206). Generated tag mappings
  are written `Vec::from([...])`.
- A `skilj-uniqueness` skill for uniqueness rules, steering personal data
  to blind tags; the `skilj` and `skilj-event-modeling` skills point to it.

### Changed

- `skilj-graphql`'s Rust API is internal, like `skilj-retry`'s and
  `skilj-bridge`'s: a patch release never breaks it, a minor one may
  without migration notes (docs/architecture.md §220). The GraphQL
  contract it serves is covered as before; serve it with
  `Skilj::graphql_router()`.
- Every public item of `skilj-core` outside its hidden modules is
  documented, and the crate is `#![warn(missing_docs)]`. docs.rs builds
  `skilj` with the `local` feature, so `skilj::local` is documented.

- `skilj-core`'s internal modules - `db`, `command_batcher`,
  `cross_instance`, `event_cache`, `template_cache` and `slow_command` -
  and `BlindIndex::with_templates` are `#[doc(hidden)]` and outside the
  compatibility promise (docs/architecture.md §220). They stay `pub` and
  keep working. `PgPoolOptions`, which `SkiljBuilder::pool_options` takes,
  is re-exported as `skilj::PgPoolOptions`.

- **Breaking:** every public error enum is now `#[non_exhaustive]`
  (docs/architecture.md §217): `skilj_core::Error`,
  `skilj_core::approvals::Error`, `skilj_codegen::Error`,
  `skilj_rest::RestError`, `skilj_tui`'s `ClientError`, each bridge's
  `BridgeError` and `skilj::local::Error`, joining those that already
  were. A `match` on one from outside its crate needs a `_` arm; in
  return, a new error variant is no longer a breaking change.
- **Breaking:** every other public enum of the library crates is now
  `#[non_exhaustive]` too (docs/architecture.md §219): the status and
  outcome enums (`SubmitCommandOutcome`, `CommandProposalStatus`,
  `ProjectionRegistration`, ...), the options a consumer builds
  (`MissedRunPolicy`, `CrossContextRouteStartFrom`, `FilterOperator`,
  `InboundAction`, ...) and `skilj_bridge::SkiljError`. New
  `skilj_core::Error::Unsupported` (code `unsupported`) and, on each
  broker bridge's `BridgeError`, `Unsupported` and `OtherSkilj`: what an
  older crate answers for a variant a newer one added.
  `Subscription::set_access_mapping` is new.
- Minimum supported Rust version declared: `rust-version = "1.95"` on
  every crate, checked in CI.
- README.md gained a "Status and stability" section stating what a 0.1.x
  release promises and which crates it covers; `skilj-macros`,
  `skilj-retry` and `skilj-bridge` are documented as internal.
- CI runs `cargo deny check` (`deny.toml`: advisories, licenses, bans,
  sources) and an MSRV build; RELEASING.md runs `cargo semver-checks`
  before each publish.
- `skilj`, `skilj-rest`, `skilj-retry`, `skilj-test-fixture` and
  `skilj-macros` document every public item, enforced by
  `#![warn(missing_docs)]`.
- `db::list_command_proposals` takes the reading admin's `scope`.
- `CommandDispatcher::dispatch_with` and `dispatch_from_snapshot`,
  `CommandType::decide_from_snapshot`, and the facade's
  `DeciderFn`/`DecideFromSnapshotFn` take a `&DecisionContext`
  (docs/architecture.md §213, issue #97); `db::
  resolve_command_submission`, `db::submit_command` and
  `db::decide_and_submit_command` thread it through
  (`decide_and_submit_command` gains an `Option<DeadlineContext>`), and
  `db::dry_run_command` takes a `now`. `Decision::new` takes the context.
  `DeadlineSpec`/`ErasedDeadlineSpec` gain `expires_at`. Breaking for code
  implementing or calling these directly.
- Tag reads go through the `event_tags` table, and the GIN index on
  `events.tags` (`events_by_tags`) is no longer created; startup drops it
  from existing bounded contexts with `DROP INDEX CONCURRENTLY`
  (docs/architecture.md §210). Commands that read their history by tag
  (no consistency query of their own) ran 3.5-4.5x faster in
  `command_throughput`'s spread workload; the latest event of several types
  for a long-lived tag is one index probe per type instead of a sort of the
  tag's history; blind-tag erasure no longer scans the tag index. Reading a
  long-lived tag's whole history is about 10% slower. A rolled-back older
  version still works, its tag reads as sequential scans.
- New ignored benchmark `skilj/tests/tag_read_bench.rs`.
- `TagMapping` has a `blind` field: a struct literal needs `blind: false`,
  or use `TagMapping::new`. Stored registrations are unchanged (the field
  is left out of the JSON when false).
- `event_store::derive_tags` and `derive_query` take a
  `blind::BlindIndex` and the bounded context, and return a `Result`;
  `derive_plain_tags` is the infallible form for plain mappings.
  `process_command`, `create_external_event`/`create_direct_event`, their
  `check_*` forms and `db::create_and_insert_external_event`/`_direct_event`
  take the index too; `CommandDispatcher::blind_index()` supplies it on
  the command path. `CommandAuthorised` no longer carries
  `consistency_tags`.
- The event cache refills a bounded context's window when its
  registrations stamp changes, rather than only reloading the types, so
  an erasure that rewrites tags reaches every instance's cache.
- `skilj-temporal`'s Temporal integration test no longer depends on
  `temporalio-sdk-core`'s `ephemeral-server` feature (dev-only,
  docs/architecture.md §34): that feature's `zip = "^8.4"` is
  unresolvable now that crates.io has yanked every `zip` release before
  9.0.3 (three HIGH archive-extraction advisories, Oct 2026), and no
  fixed 8.x exists. The test downloads and launches the
  `temporal-test-server` itself, unpacking the `.tar.gz` with
  `tar`/`flate2` and the Windows `.zip` with the fixed `zip` 9.

## [0.0.10] - 2026-10-11

### Added

- Warnings when a command is slow (docs/architecture.md §203): its read
  before the lock over `SkiljBuilder::slow_command_read_warning(d)`
  (default 250 ms), and one `decide()`, before the lock or again under it
  after a conflict, over `slow_command_decide_warning(d)` (default 10 ms).
  Both defaults come from the throughput bench. At most one of each a
  minute per command type. They report the events read or decided on, so
  a long history can be told apart from a busy pool or an expensive
  `decide()`, and name the remedies. Turn them off with
  `no_slow_command_read_warning()` and `no_slow_command_decide_warning()`.
  New: `skilj_core::slow_command::SlowCommandWarnings`,
  `CommandBatcher::with_slow_read_warning`/`with_slow_decide_warning`,
  `ResolvedCommandSubmission::read_time`/`decide_time`, and `debug` events
  `command optimistic read` and `command decide under lock`. The
  throughput bench prints the read and the decides per scenario.
- Snapshots as consistency query items (docs/architecture.md §202):
  `QueryItemMapping::snapshot::<S>(field)` hands the command snapshot
  `S`'s state for the tag value `field` derives, with every later event
  carrying that value folded in by the framework. A query holds any
  number of them next to ordinary items, so a command with several tags
  (a transfer between two accounts) can decide on a snapshot per tag
  value, plus whatever else it reads. Every event carrying such a value
  conflicts with the command and is folded in before it decides again.
  New: `CommandType::decide_with(payload, &Decision)`, which the framework
  now calls (its default calls `decide()`, which gained a default of its
  own); `Decision::events()`, `Decision::snapshot::<S>(value)`;
  `Snapshot::fold_for(state, tag_value, event)` (default calls `fold()`,
  which gained an empty default); `CommandDispatcher::dispatch_with` and
  `CommandDispatcher::snapshots` (defaulted);
  `SnapshotDispatcher::fold_value` (defaulted); `plugin::SnapshotState`;
  GraphQL `QueryItemMapping.snapshot`. `build()` refuses a snapshot item
  over an unregistered snapshot, on another tag key, with other than one
  tag mapping, or with event types or `latest`. skilj-demo's
  `WithdrawMoneyFast` uses one. `snapshot()` with `decide_from_snapshot()`
  still works, and is superseded. skilj-test-fixture's `GivenEvents` calls
  `decide_with()` and takes `.snapshot::<S>(tag_value, state)`.

- `QueryItemMapping::nothing()`: a command type whose `decide()` needs no
  history declares `consistency_query()` as `vec![QueryItemMapping::nothing()]`
  (docs/architecture.md §201). Its commands read no events before the lock
  or under it, and nothing committed meanwhile conflicts with them, while
  `tag_mappings()` still tag them for owner scoping. `build()` refuses
  `nothing()` next to other items or with `latest`. skilj-codegen:
  `reads_nothing = true` on a `[[command_type]]`. skilj-demo's
  `DepositMoney` uses it. On one hot account, in-process, such a command
  ran at 2,500-5,000 commands/s from 8 callers up, against 110-160 for a
  deposit folding the account's history and 330-420 for one deciding
  from a snapshot; with a millisecond added to every round trip,
  430-1,520 against 160-270 and 280-380. `command_throughput.rs` has the
  workload as `hot-none`.

- A command type can declare a consistency query, DCB's query items:
  `CommandType::consistency_query()` returns `QueryItemMapping`s, each
  naming event types and tags (all of which an event must carry), and
  optionally how many of the newest matches it needs (`.latest()` for
  one, `.last(n)` for n) (docs/architecture.md §198). `decide()`
  then gets only what the query selects, and only an event matching the
  query conflicts with the command. The default, no query, is unchanged:
  every event carrying any of the command's tags. Typed items read a new
  per-bounded-context `event_tags` table, kept by a trigger on `events`
  and backfilled on the first `build()`, so finding a company's latest
  lifecycle event no longer reads every event with the company's tag.
  `build()` refuses an item naming an event type the bounded context
  doesn't register, a tag that isn't one of the command type's
  `tag_mappings()`, an item with neither types nor tags, `last(0)`, and a query
  together with `snapshot()`. Each command records its query in
  `commands.consistency_query`. New: `QueryItemMapping`, `QueryItem`,
  `CommandDispatcher::consistency_query` (defaulted),
  `db::ensure_event_tags_index`, `db::list_events_matching_query_cached`.
  GraphQL `CommandType.consistencyQuery` shows the query as the answering
  instance has it compiled, and skilj-codegen generates one from
  `[[command_type.query]]` tables. skilj-demo's `OpenCourse` uses one.
  A snapshot's refold after a `VERSION` bump reads through `event_tags`
  too, about four times faster than through the GIN index on long
  histories. A bounded context an older instance adds during a rolling
  deploy gets the table and the column from the first newer instance to
  meet it; adding the column no longer locks command reads during the
  backfill (docs/architecture.md §200).

- `scripts/load-demo.py` drives a running skilj-demo with N concurrent REST
  clients and then checks Postgres: no gap in the event sequence, one event
  per accepted command, and the projection agreeing (docs/architecture.md
  §199).

- `command_throughput.rs` can add a network round trip between skilj and
  Postgres (`SKILJ_BENCH_LATENCY_MS`), run several instances on one bounded
  context (`SKILJ_BENCH_INSTANCES`) and set the commands per scenario
  (`SKILJ_BENCH_COMMANDS`). docs/performance.md has the figures at +1 ms
  (docs/architecture.md §196).

- `/graphql` as an Apollo Federation v2 subgraph, for Apollo Router (2
  and the 3.0 preview), Hive Router or Gateway, Cosmo, or schema
  stitching to compose into a larger graph (docs/architecture.md §194):
  `SkiljBuilder::graphql_federation(FederationOptions::new().prefix("ledger").publish("banking"))`.
  Every type and root field gets the prefix. Only the published bounded
  contexts, never one made from a template, are in the description a
  router composes (`_service`, or `Skilj::federation_sdl()` for a deploy
  pipeline), and only the surfaces a grant faces at read or write level;
  the admin surface stays callable directly and is `@inaccessible`.
  Projection types are entities keyed by `projectionKey`, resolved through
  `_entities` under the caller's own grant. skilj-tui has
  `--graphql-prefix`, and skilj-demo's server `SKILJ_FEDERATION_PREFIX`.
  CI composes the published description with Apollo's and Hive's
  composition; `scripts/federation-smoke.sh` runs it behind real routers.

- `SkiljBuilder::statement_cache_capacity(n)` (docs/architecture.md §193,
  issue #56): how many prepared statements each pooled
  connection keeps. Every bounded context brings its own statements, and
  with 32 or more busy bounded contexts sqlx's default of 100 cost up to
  a quarter of command throughput. `build()` warns when the capacity is
  under 10 per active bounded context. Sizing, with the Postgres memory it
  costs, is in docs/performance.md. The default is unchanged. New:
  `db::connect_with_statement_cache`,
  `db::effective_statement_cache_capacity`.

- Deployment settings in docs/performance.md (docs/architecture.md §192,
  issue #55). The one that matters is for `skilj-kafka`'s
  producer: `linger.ms=0` takes an outbound mapping from about 165 to about
  2,000 events/s, because the bridge produces one record at a time. A
  benchmark, `producer_settings_throughput`, is in
  `skilj-kafka/tests/kafka_bridge.rs`.

- A checked-in copy of what `skilj-codegen` generates for skilj-demo's
  `banking.skilj.toml` (docs/architecture.md §191, issue #54),
  compared by `skilj-demo/tests/generated_code.rs`, so a change to the
  spec or the generator shows up in review. Re-record with
  `SKILJ_RECORD_GENERATED=1`.

- Command dry-runs (docs/architecture.md §185, issue #47): what
  a command would decide right now, with nothing persisted - no command,
  event, sequence number, encryption key or idempotency record. GraphQL's
  `dryRunCommand` query is Admin-only and returns the would-be events,
  rendered under the read rules, and the matching events. `POST
  /v1/commands/dry-run` takes the command's own `CommandToken` and
  answers only `accepted` and a rejection's reason and kind.

- `skilj/tests/coresident_pgbench.rs`, a benchmark of what an application
  sharing skilj's Postgres loses (docs/architecture.md §184,
  issue #46), with results in docs/performance.md.

- A conformance suite across GraphQL and REST (docs/architecture.md
  §179, issue #43): `skilj/tests/conformance.rs` runs the same
  command submissions and event reads over both tracks, compares each
  outcome with a checked-in transcript, and requires the two tracks to
  agree unless the scenario is catalogued as a deliberate divergence
  with its reason.

- `build()` warns for every projection that consumes an event type with
  private fields: they reach `project()` unredacted, and whatever of
  them a projection keeps in its state, every reader of that projection
  sees, whatever their private-field grants. Now stated in the spec and
  docs (docs/architecture.md §177, issue #48), along with the
  same for snapshots and cross-context routes; nothing is refused.

- Database epochs (docs/architecture.md §176, issue #42): event
  reads return the database's `epoch` (system identifier and timeline),
  which changes after a failover to an asynchronous standby or a
  point-in-time restore. `GET /v1/events` (`epoch=` with `after`),
  `POST /v1/events/consume/ack` (`epoch`) and the GraphQL `allEvents`/
  `eventsByType` subscriptions (`epoch` with `fromSequence`) refuse a
  position from another epoch with `epoch_changed` (409 over REST)
  instead of skipping the events that now carry its sequences. GraphQL
  gains a root `epoch` field. A change is logged at `error` and counted
  (`skilj.database.epoch_changes`); migration 0006 adds `skilj_epoch`.
  The bridges and skilj-tui send the epoch back and start over on a
  refusal. `skilj_bridge::ack` takes the epoch (breaking).

### Changed

- `db::commit_command_batch` takes an
  `Option<&slow_command::SlowCommandWarnings>` last, to check each
  `decide()` again under the lock (docs/architecture.md §203); pass `None`
  for no warnings.
- A snapshot folds an event into every value of its tag key the event
  carries, not the first only (docs/architecture.md §202): a transfer
  tagged with two accounts updates both accounts' states, through
  `Snapshot::fold_for`. Stored rows from earlier versions are no longer
  trusted: a command folds the value's history instead, and catch-up
  refolds the row the next time an event touches the value, as after a
  `VERSION` bump. `snapshots.snapshot_version` now carries a flag bit for
  this; `db::get_snapshot_state` and `inspectSnapshot` report the version
  without it, and 0 for a row folded before.
- **Breaking:** `db::submit_command` and `CommandBatcher::submit` take the
  snapshot items' states (`&[SnapshotState]`, after the snapshot context),
  `BatchedCommand` and `ResolvedCommandSubmission` have a
  `snapshot_states` field, and `QueryItemMapping`/`QueryItem` a `snapshot`
  field (docs/architecture.md §202).

- Snapshot catch-up folds 100 events per transaction, reading and writing
  each row once per chunk instead of once per event, and refolds the rows a
  `Snapshot::VERSION` bump reset with one history read for all of them. A
  partitioned async projection's catch-up reads and writes each key once per
  tick instead of once per event. Both several times faster;
  docs/performance.md has the figures (docs/architecture.md §197). New
  benchmark: `skilj-core/tests/snapshot_catch_up_throughput.rs`.

- Fewer round trips before the batch lock: a token's bounded context is
  remembered after its first read (its status is still read every time),
  and a bounded context is read with its creating role and template in one
  statement instead of up to four (docs/architecture.md §199). New:
  `db::get_projection_states_and_owners`.

- Federation's `_entities` reads a page of instances of one projection
  with one grant check and one statement for their rows, instead of
  per instance (docs/architecture.md §199).

- **Behaviour change:** without `SkiljBuilder::pool_options(...)`, the pool
  no longer pings a connection each time it is taken (sqlx's
  `test_before_acquire`). Most statements before the batch lock go straight
  to the pool, so that ping cost a round trip each: at 1 ms to Postgres, one
  caller's command went from 36 to about 26 ms. After a database restart or
  failover, each idle pooled connection now fails one statement before it is
  replaced. New: `skilj::default_pool_options()`; pass `PgPoolOptions::new()`
  to `pool_options` to have the ping back (docs/architecture.md §196).

- Five fewer round trips per command: a committed batch notifies other
  instances of all its events in one statement instead of one per event
  before answering its callers; the batch lock statement sets the idle
  timeout itself; the batch's savepoint opens with its first write and is
  never released; and a command type is read with its bounded context in
  one statement. At +1 ms to Postgres, one caller went from 46 to 36 ms per
  command (docs/architecture.md §196). New:
  `db::broadcast_appended_batch`.

- A command batch folds its events into each sync projection at once: the
  rows they touch are locked and read in one statement, folded in memory and
  written back in one, instead of two statements per key per event
  (docs/architecture.md §196).

- A command batch re-checks its commands' reads with one tag query over
  all their consistency tags, instead of one query per command under the
  bounded context's lock (docs/architecture.md §196).

- A command batch is decided first and then written as a set: one
  multi-row insert each for its commands, events, encryption-key links and
  idempotency keys, and one sequence update, instead of several statements
  per command under the bounded context's lock. A batch that fails that
  way is replayed one command at a time, as before (docs/architecture.md
  §196).

- A command no longer copies its consistency tags' whole history twice
  while its batch holds the bounded context's lock: the consistency
  boundary is a plain maximum, and the history is only extended when the
  re-check under the lock found something (docs/architecture.md §196).
  New: `event_store::consistency_boundary`.

- **Breaking:** `GET /v1/events`' `nextCursor` is now
  `"{sequence}@{epoch}"`, so a client that passes it back as `after` is
  refused with `409 epoch_changed` after a failover without sending
  `epoch` itself (docs/architecture.md §195). `after` still accepts a bare
  sequence, unchecked as before. A client that parsed `nextCursor` as a
  number must treat it as an opaque string.

- `DEFAULT_IDEMPOTENCY_KEY_RETENTION` is now 48 hours instead of one hour
  (docs/architecture.md §195). It also governs the per-message keys NATS
  and AMQP `Record` messages and keyed parked redrives are deduplicated by
  (§175), so at one hour a bridge outage of more than an hour created
  redelivered messages' events twice. Set `idempotency_key_retention` to
  keep the old window.

- **Breaking:** a projection state field named `projection_key` (GraphQL `projectionKey`)
  is now left out of its projection's GraphQL type, with a warning: the
  name is reserved for the federation entity key, federated or not, so
  turning federation on never changes a type's fields (docs/architecture.md
  §194). In `skilj-graphql`, the type and field builders in `gql_types` and
  `resolvers` take a `&Naming`, `GraphqlState` has `naming` and
  `federation`, `projection_types::build` takes the naming and whether the
  schema is federated, and a projection type's fields resolve against a
  `ProjectionInstance` rather than the bare state. skilj-tui's
  `graphql::spawn_live_events` takes the server's name prefix.

- A command deciding from a snapshot reads the events since the
  snapshot from the event cache, when the cache still holds them,
  instead of always from Postgres once the bounded context outgrew the
  cache. Tag-filtered event queries with an `after` position benefit the
  same way (docs/architecture.md §188, issue #51).

- A command's DCB pre-read is cheaper in a bounded context with more
  events than the event cache holds (1000 by default): once the cache's
  window no longer reaches back to the first event, the pre-read goes
  straight to Postgres instead of first freshening a window it can't be
  served from - one database round trip less per command. When the
  window does hold the whole history, only the matching events are
  copied out of it, not all of them (docs/architecture.md §187,
  issue #50).

- Async projection catch-up folds up to 100 events per transaction
  instead of one, and reads and writes each projection's keys once per
  chunk instead of once per event: 25-50x faster in the new
  `projection_catch_up_throughput` benchmark. An event whose fold fails
  still leaves the events before it committed. A registration or
  promotion of a projection now waits for the chunk being folded into
  it, a few milliseconds (docs/architecture.md §182, issue
  #52).
- `skilj-kafka`'s `run_inbound` dispatches the partitions it is assigned
  concurrently, one message in flight per partition, instead of one
  message at a time for the whole consumer. Messages of one partition
  are still dispatched in offset order, and a message that keeps failing
  now holds up only its own partition. A partition with
  `INBOUND_PARTITION_BUFFER` messages waiting is paused until they
  drain. `run_inbound_until`'s `stop` now lets dispatches already in
  flight finish and commit. Messages from different partitions reach
  skilj in a less predictable order than before; the crate docs now
  state that messages whose order matters must share a Kafka key
  (docs/architecture.md §174, issue #60).
- `skilj-kafka`, `skilj-amqp` and `skilj-nats` acknowledge outbound
  events to skilj once per contiguous run - one call for a whole page
  in the common case - instead of once per event. Events are still
  delivered one at a time, in order, and never acknowledged past one
  that failed. A failed acknowledgement now re-delivers the whole run
  rather than one event (still at-least-once). The outbound loop the
  three shared by copy now lives in `skilj-bridge`
  (`outbound_cycle`, `OutboundSink`); the bridges' public APIs are
  unchanged (docs/architecture.md §171, issue #40).

### Removed

- `SkiljBuilder::pool_options_performance_optimized()`: it sized the pool
  from the application host's cores, which could give fewer connections
  than sqlx's default. docs/performance.md now has pool sizing guidance
  instead (docs/architecture.md §186, issue #49). Use
  `pool_options(...)`.

### Fixed

- `build()` brings every bounded context's schema up to date even when
  something earlier in the same process marked it current, such as another
  instance's background tick (docs/architecture.md §204). It used
  `ensure_bounded_context_current`, whose once-per-process shortcut could
  skip the §198 patches; it now calls the new
  `db::make_bounded_context_current`, which always runs them.

- A projection rebuild's promotion, or a new sync projection's
  registration, no longer waits for another instance's catch-up chunk
  while holding the bounded context's sequence lock, which stalled every
  write to it for the chunk's length (docs/architecture.md §195).

- `POST /v1/events/external` ignores an `Idempotency-Key` header when the
  body has a `dedupe` cursor, as 0.0.9 did, instead of refusing the request
  with `dedupe_and_idempotency_key`: gateways add the header to every POST
  (docs/architecture.md §195).

- The bridges no longer redeliver a message forever when its
  `Idempotency-Key` is longer than 255 characters or starts with `skilj-`:
  such a key is sent as `bridge-sha256:<hex>` instead, on the message and
  its parked-delivery report (docs/architecture.md §195). New:
  `skilj_bridge::wire_idempotency_key`.

- Instances starting together against a bounded context from before the
  registrations counter (docs/architecture.md §189) could fail `build()`
  on a duplicate `CREATE`. It is now patched in under an advisory lock
  (§195).

- `skilj-kafka`'s producer example set `compression.type=zstd`, which
  fails at producer creation with this crate's build of librdkafka
  ("libzstd not available at build time"). It now uses `lz4` and
  `linger.ms=0`, and the docs say how to get zstd (docs/architecture.md
  §192).

- `build()` refuses a pool of fewer than 2 connections
  (`skilj::MIN_POOL_CONNECTIONS`). The cross-instance listener keeps one
  connection for good, so with a pool of 1 every request failed after
  the acquire timeout (docs/architecture.md §186).

- Registering a sync projection over existing history could deadlock
  against the catch-up folding the same projection: the history fold
  locked state rows before the projection row. It now takes the
  projection row first, the order catch-up and promotion use
  (docs/architecture.md §182).

- Reads of an archived bounded context served no events, over GraphQL
  and REST, whenever the event cache held them; the history is retained
  and is served again. Cached events also stopped matching their own
  type after it was re-registered or, for a scheduled type, after each
  fire, and a live subscription stopped delivering a type's new events
  after a re-registration. Rules now compare bounded contexts and types
  by name, not by every field of a copy loaded at another time
  (docs/architecture.md §179).

- A command's re-check under the bounded context's lock started at the
  last event its consistency tags already had - for a new key, the start
  of history - so every command re-read its tags across the whole history
  while holding the lock, costing more as the bounded context grew. It now
  starts where the command's optimistic read ended. Same DCB guarantee;
  measured in the new `command_throughput` benchmark and refreshed in
  docs/performance.md (docs/architecture.md §178, issue #45).
  `db::submit_command` and `CommandBatcher::submit` take the read's
  position as a new last parameter (`None` keeps the old behaviour), and
  the per-command `command decide delta query` log is now `debug`.
- After a failover or restore, the event cache kept serving events the
  database had lost - to queries and to `decide()` - until a restart: a
  promoted standby keeps the table's OID, the cache's only stamp. Windows
  are now stamped with the database epoch too (docs/architecture.md §176).
- `skilj-nats` and `skilj-amqp` could lose inbound `Record` messages.
  JetStream redelivers an unacknowledged message after newer ones, and an
  AMQP broker returns a released message after later deliveries. The
  external-message watermark then took the redelivery for one already
  recorded, the bridge acknowledged it, and it was never created - after
  an ordinary bridge restart, for instance. `POST /v1/events/external`
  now accepts an `Idempotency-Key` header, a per-message key
  (`external_message_keys`, kept for `idempotency_key_retention`, refused
  together with `dedupe`). A keyed redelivery returns the original
  event's `sequence`. NATS sends `{stream}:{stream_sequence}`, and AMQP
  `{group-id}:{group-sequence}` or its `message-id`. Parked external
  events keep their key and are retried under it. Kafka is unchanged. In
  `skilj-core`, `create_and_insert_external_event` takes
  `Option<ExternalEventDedupe>` and `CreateExternalEventOutcome::Redelivered`
  carries `sequence` (docs/architecture.md §175, issue #59).

- Retrying a parked inbound external event (`retryParkedDelivery`) could
  silently lose it. When the bridge's request carried a `dedupe` cursor
  and later messages on the same partition had been recorded since, the
  retry was taken for a stale redelivery: nothing was created and the
  parked row was deleted as if it had succeeded. A retry now dedupes
  under a cursor of its own per parked row, so it is created. The one
  case this trades away: an original attempt that committed without the
  bridge hearing back and was parked anyway is created twice on retry
  (docs/architecture.md §173, issue #58).
- Two projections whose generated GraphQL type names collide
  (`{a_b}` + `c` against `{a}` + `b_c`, or a nested `{parent}_{field}`
  against another top-level name) are now resolved the same way on every
  schema build, in every process. The winner was decided by
  `HashMap` iteration order over bounded contexts, so it could differ
  between runs - and change between two builds in one run, which meant a
  caller could be served one projection and, after an unrelated
  registration change, be served the other. `list_bounded_contexts` and
  `list_projections_for_bounded_context` now return name order
  (docs/architecture.md §168).
- `skilj-kafka`'s docs said the producer's `enable.idempotence` keeps an
  event that is produced again (after its acknowledgement to skilj
  failed) from landing in Kafka twice. It doesn't: it only covers the
  producer's own internal retries, so outbound delivery is at-least-once
  and Kafka consumers must tolerate duplicates. The crate docs now say
  so, with a "Producer configuration" section (docs/architecture.md
  §169).

## [0.0.9] - 2026-10-01

### Added

- `skilj-bridge`: the skilj side `skilj-kafka`, `skilj-amqp` and
  `skilj-nats` share - consuming and acknowledging events, sending an
  inbound message as an external event or command trigger, reporting a
  parked delivery, partition ownership, the HTTP client and the wire
  DTOs. The bridges, and `skilj-temporal` for consume/ack and its HTTP
  client, now depend on it instead of each carrying its own copy; their
  public APIs are unchanged (the moved types are re-exported
  under the same names). A new crate to publish, after `skilj-retry`
  (docs/architecture.md §165).
- `skilj_retry::MessageRetry`/`RetryDecision`: one message's retry state
  and the park-or-wait decision after each failure, including §161's
  "another instance can" refusals. The Kafka, AMQP and NATS inbound loops
  now share it instead of each carrying its own copy
  (docs/architecture.md §161).
- `SkiljBuilder::deadline_retention(Duration)` (default 30 days) and
  `keep_resolved_deadlines_forever()`: a background task deletes
  deadlines resolved (fired, cancelled, parked or forgotten) longer ago
  than the retention, in bounded batches. Pending and firing deadlines
  are never deleted. Each `deadlines` table used to keep one row per
  deadline ever scheduled (docs/architecture.md §163).
- `skilj_retry::ANOTHER_INSTANCE_CODES`/`another_instance_can_do_it`/
  `ANOTHER_INSTANCE_RETRY_DELAY` and `skilj_core::Error::another_instance_can_do_it`:
  the refusals (`no_decider_registered`, `sync_projection_not_declared`)
  that mean "this instance can't do it, another can"
  (docs/architecture.md §161).
- `skilj_temporal::run_with_retry`/`run_until_with_retry`: `run` with a
  `skilj_retry::RetryPolicy` for failed dispatches. Once a bounded policy
  is exhausted the event is logged, acknowledged and skipped, instead of
  holding up every event behind it - a `Signal` for a workflow that has
  already completed fails on every attempt. `run`/`run_until` keep
  retrying forever, as before (docs/architecture.md §147).
- `skilj-tui --token-command` (`SKILJ_TOKEN_COMMAND`): a shell command
  printing a JWT, run at startup and again whenever the server refuses
  the token as expired - the live feed reconnects with the fresh one,
  and a refused query is retried once - so a session outlives any one
  token. `--token` is no longer required when it's given
  (docs/architecture.md §137).
- `run_outbound_until`/`run_inbound_until` in `skilj-kafka`,
  `skilj-amqp` and `skilj-nats`, and `skilj_temporal::run_until`: the run
  loops, stopping once a given future resolves - after the message or
  cycle in flight, instead of the task being aborted mid-delivery (which
  can duplicate an outbound event). The existing `run_*` functions are
  unchanged (docs/architecture.md §129).
- `Skilj::shutdown(timeout) -> ShutdownReport`: stops the background
  loops (projection/snapshot catch-up, routes, deadlines, scheduled
  events, key retention, the cross-instance listener) after the tick each
  is in, aborts any still busy at the timeout, then closes the connection
  pool. Dropping a `Skilj` still stops nothing. The template's server
  now shuts down gracefully on Ctrl-C/SIGTERM (docs/architecture.md
  §123).
- `SubmitCommandPayload.matchingEventsTruncated: Boolean` - whether a
  rejection's `matchingEvents` left out events for the
  `max_events_per_read` cap (docs/architecture.md §118).
- `SkiljBuilder::application_version(u64)`: an ever-increasing version
  stamped on every `EventType`/`CommandType`/`Projection` registration
  this process makes at startup. A process older than a registration's
  stamp leaves it untouched (reported in `ReconciliationReport::kept_newer`),
  so two versions running side by side - a rolling deploy, a rollback, an
  old instance restarting mid-rollout - no longer undo each other's
  registrations at every startup (flags, a projection's consumed event
  types and so a full rebuild each time). Unset, startup behaves as
  before. A new `registered_by_version` column is added to each bounded
  context's registration tables on first use.

### Changed

- Deadlines, cross-context routes and the Kafka/AMQP/NATS bridges' inbound
  path no longer spend their retry policy on a `no_decider_registered` or
  `sync_projection_not_declared` refusal, and never park for one: the
  work is retried after 10 seconds, when an instance that declares the
  command type or projection can take it. During a rolling deploy these
  used to use up all the attempts and park work that nothing was wrong with
  (docs/architecture.md §161).
- An event that a sync projection consumes is refused with the new
  `sync_projection_not_declared` (REST `503`) on an instance that
  doesn't declare that projection - an older version mid rolling deploy,
  say - instead of being committed with the projection skipping it for
  good. Another instance that declares it can take the write
  (docs/architecture.md §160).
- `db::resolve_data_keys_for_reading`'s accumulator is now
  `HashMap<(String, String), Option<DataKey>>`: a granted subject with no
  active key (forgotten, or never provisioned) is recorded as `None`, so
  a page of events about one forgotten subject looks its key up once
  instead of once per event (docs/architecture.md §155).
- Event subscriptions read the caller's grant, private-field grants and
  decryption keys once per batch of events rather than once per event -
  a resumed subscription replaying a thousand events used to cost
  thousands of queries (docs/architecture.md §154).
- `allEvents`/`eventsByType` refuse a `fromSequence` past the bounded
  context's latest committed sequence with `from_sequence_not_committed`,
  and `GET /v1/events` refuses such an `after` with `400`. Accepted, the
  subscription silently dropped every event up to that value, and the
  REST cursor came back unchanged, skipping them (docs/architecture.md
  §148).
- `registerProjection` (and a Rust `Projection::consumed_event_types()`)
  refuses a consumed event type named more than once, with
  `duplicate_consumed_event_type` - consumed event types are a set
  (docs/architecture.md §145).
- `GraphqlLimits` gains `websocket_init_timeout` and
  `websocket_ping_interval` (breaking for code building it without
  `..Default::default()`) (docs/architecture.md §136).
- `skilj_graphql::auth::resolve_role_from_connection_init` also returns
  the credential's expiry, `Option<(Role, SystemTime)>` (breaking for
  direct callers). New `skilj_core::access_control::verify_jwt` returns
  a `VerifiedJwt { subject, valid_until }` (docs/architecture.md §135).
- `db::fire_due_deadlines` takes the registered cancels as a new
  `cancels` argument (breaking for direct callers) (docs/architecture.md
  §131).
- `CancelDeadlineInfo` gains `deadline_schedule_source_event_type`
  (breaking for code constructing it directly) (docs/architecture.md
  §130).
- `skilj_graphql::resolvers::load_private_field_grants` takes the
  reader's `Role` (docs/architecture.md §124).
- `db::commit_command_batch` no longer takes a `pool` argument, and
  `skilj_graphql::GraphqlState` gains `parked_delivery_retry_permits`
  (breaking for direct callers) (docs/architecture.md §117).
- `db::sync_projections_for_bounded_context` is replaced by
  `db::sync_projection_names`, which runs on the caller's transaction and
  returns names; `insert_event_and_update_sync_projections_in_tx` takes
  `sync_projections: &[String]` (breaking for direct callers)
  (docs/architecture.md §116).
- `db::fire_due_deadlines` takes a `retry_policy` argument, and
  `ParkedDeliveryKind` (GraphQL `ParkedDeliveryKind`) gains `Deadline`
  (`DEADLINE`) - breaking for direct callers and for exhaustive matches
  on the kind (docs/architecture.md §115).
- `CommandBatcher::submit` and `decide_and_submit` take the command
  and projection dispatchers as `&Arc<dyn …>` instead of `&dyn …`, so
  the batch can run on its own task (breaking for direct callers;
  `Skilj`'s REST and GraphQL surfaces already hold them as `Arc`s)
  (docs/architecture.md §114).
- REST reads no longer re-walk events a filter or the token's scope
  excluded. On a page shorter than `max_events_per_read`, `GET
  /v1/events`' `nextCursor`, and an auto-advance `consume` cursor, now
  move to the highest sequence the read examined, not the last event
  served - so a narrow filter or a tenant-scoped token in a busy
  context no longer re-reads everything after its last match on every
  poll. A manual-ack cursor does the same on a call that serves
  nothing. A full page still stops at its last event. `nextCursor` can
  therefore be ahead of the last event a page contains; keep one
  `filter` for a whole walk (docs/architecture.md §112). Breaking for
  direct callers of `event_store::consume_events_page`, which takes a
  new `scanned_through` argument (`db::collect_scanned_event_page`
  supplies it).
- Authenticating a GraphQL request (HTTP, or a WebSocket's
  `connection_init`) no longer loads the whole `roles` table: it looks up
  the one active Role claiming the verified subject, through the unique
  index that already existed for it (`db::active_roles_by_external_subject`).
  The table grows with every user a deployment registers, so this was a
  per-request cost growing with it (docs/architecture.md §110).

- A tag-filtered `queryEvents` or `countEvents` no longer loads every
  event carrying the tag before paging or counting: both now walk the tag
  index a chunk (`max_events_per_read`) at a time, like their untagged
  forms. A broad tag - a customer or tenant touched by most of a bounded
  context's history - used to be loaded whole on every such call.
- **Wire:** `projection(..., waitForSequence:)` with a sequence past the
  bounded context's latest committed event is now refused at once with
  `wait_for_sequence_not_committed`, instead of polling until
  `projection_query_wait_timeout` and failing with
  `projection_caught_up_timed_out`. Any reader could otherwise make each
  query - ten per request, with aliases - cost the whole timeout in
  database polling. The legitimate wait also got cheaper: it polls one
  column, backing off from 20 ms to 250 ms, instead of a three-query
  lookup every 20 ms (~250 lookups for a 5 s wait, now about 25).
- **Behaviour:** idempotency keys now expire. A recorded key
  deduplicates for `SkiljBuilder::idempotency_key_retention` (default
  one hour, `DEFAULT_IDEMPOTENCY_KEY_RETENTION`) and is then deleted by a
  background task (about once a minute, in batches); a submission bearing
  it afterwards is a new command. Keys used to be kept forever, so the
  table grew with every keyed submission - all three bridges key every
  message. `keep_idempotency_keys_forever()` restores the old behaviour.
  Each instance starts sweeping `min(retention, 1 hour)` after it starts,
  so recovery right after an outage longer than the retention (a
  reclaimed deadline, a route re-reading its source, a broker
  redelivering an uncommitted message) still finds its keys.
  Set the retention longer than anything may retry one key: a client or
  Temporal activity retry, a bridge re-reading old broker messages, a
  `CrossContextRoute` retry policy, or a `retryParkedDelivery` redrive of
  an attempt that may have committed. Instances sharing a database are
  governed by the shortest retention among them.
- **Wire:** `parkedDeliveries` returns at most `max_events_per_read`
  rows, newest parked first (`firstFailedAt` descending; it was
  `lastFailedAt`, which moved rows on every failed retry), and pages with
  a new `after` argument taking the last row's new `cursor` field. It
  used to load the bounded context's whole parked backlog - one row per
  message when a bridge hits a poison topic - with full request bodies,
  in one response. It now also counts toward `max_expensive_fields`.
- Live `allEvents`/`eventsByType` subscriptions re-checked the caller's
  grant, resolved decryption keys and read private-field grants - two
  to three database round trips - for *every* event committed in the
  bounded context, before discovering most weren't theirs (another event
  type, a failed filter). They now check the event type, filters and
  sequence first (new pure `event_store::subscription_selects`) and do
  the database work only for events they deliver.
- **Wire:** `allEvents`/`eventsByType` with a `fromSequence` below the
  latest committed event now deliver the events committed in between
  first, in order, then the live feed, with none twice. Previously they
  only filtered live events, so the documented handoff - read back up to
  a sequence, then subscribe from it - lost every event committed
  between the read and the subscribe, and a reconnect after
  `subscription_lagged` lost the span it was meant to recover. The span
  is capped at `max_events_per_read` (type-specific for `eventsByType`);
  a longer one refuses the subscription with `resume_span_too_large`
  (read back with `queryEvents` first). Without `fromSequence` nothing
  changes.
- **Breaking (wire):** `GET /v1/events`, `GET /v1/events/consume` and
  GraphQL `queryEvents` now return at most `max_events_per_read` events
  per call (default 1000), oldest first, instead of everything after the
  cursor - and load history in chunks rather than all at once, so one
  read of a long history can no longer exhaust memory. Page on with
  `after`=`nextCursor` (`GET /v1/events`) or `afterSequence` = the last
  returned `sequence` (`queryEvents`) until a call returns no events;
  consume continues from its cursor as before. New
  `SkiljBuilder::max_events_per_read`; `skilj_rest::router` takes it as
  a new parameter. `skilj-tui`'s query view pages with `n`. The spec
  models the cap as `config.max_events_per_read`.
- **Breaking (wire):** GraphQL `fetchCommands` returns
  `[QueriedCommand!]!` (`id`, `createdAt`, `payload`) instead of
  `[String!]!`, at most `max_events_per_read` per call in the order the
  commands were recorded, and takes `afterCommandId` (the last returned
  `id`) to page on. It used to load and render the bounded context's
  whole command history, in no particular order, with a database round
  trip per command.
- Idempotency keys starting with `skilj-parked-delivery:` are now
  reserved, like `skilj-cross-context-route:` and `skilj-deadline:`, and
  a caller-supplied one is rejected with
  `reserved_idempotency_key_prefix`.
- `skilj-amqp`: `fe2o3-amqp`/`fe2o3-amqp-types` 0.17 -> 0.18 (upstream now
  ships both; verified against the real Artemis broker tests).
- `skilj-core`: `jsonschema` 0.56 -> 0.58 (checked the two intervening
  releases' changelogs against this crate's own narrow usage -
  `validator_for`/`is_valid` only, `default-features = false` - none of
  the breaking changes apply; picks up upstream fixes for a `oneOf`
  canonicalization bug and two numeric-keyword panics).
- OpenTelemetry stack 0.32 -> 0.33 (`opentelemetry`, `opentelemetry-http`,
  `opentelemetry_sdk`, `opentelemetry-otlp`, `opentelemetry-appender-tracing`)
  and `tracing-opentelemetry` 0.33 -> 0.34. No code changes needed. An
  application installing its own tracer/meter provider must move to the
  0.33 line as well: `opentelemetry`'s globals are per crate version, so a
  0.32 provider would silently receive none of skilj's spans or metrics.

### Fixed

- An instance whose code doesn't declare an async projection - an older
  version during a rolling deploy, or one sharing the database - walked
  it in background catch-up anyway, found nothing to fold, and advanced
  its `caught_up_to`. The events in between were never folded by anyone.
  Catch-up now leaves projections it doesn't declare to an instance that
  does (docs/architecture.md §160).
- Startup reconciled declared types before patching bounded contexts'
  schemas, and reconciliation reads the registration tables' current
  columns. An instance registering a type on a bounded context from
  before `private_fields` (or another later column) failed startup with
  `column ... does not exist`. Reconciliation now runs after the patches.
  Upgraded bounded contexts also now get the `CHECK` on
  `access_tokens.start_from` that a fresh one has (docs/architecture.md
  §159).
- Restarting an instance took an `ACCESS EXCLUSIVE` lock on about twenty
  tables of every bounded context (among them `events`), and a `SHARE`
  lock on several more, even when there was nothing to change: Postgres
  takes the lock for `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` and
  `CREATE INDEX IF NOT EXISTS` before checking. Queued behind any
  long-running read, each lock held up every query after it on that
  table. The startup schema patches now check the catalog first and
  run only when something is missing (docs/architecture.md §158).
- Startup warmed a bounded context's event cache before patching its
  schema. The warm-up reads `metadata_correlation_id`/
  `metadata_causation_id`, so a bounded context from before those columns
  existed failed startup before the patch adding them ran. The warm-up
  now runs last (docs/architecture.md §158).
- A bounded context hard-deleted by another instance while this one was
  starting failed `Skilj::build()`. Startup lists every bounded context
  and then warms and patches each, and the deleted one's tables were
  gone. Building the GraphQL schema's projection types had the same
  race: at startup, after a registration change, and for each caller's
  scoped schema, where it failed the request. So did `forgetSubject`'s
  sweep of every bounded context's deadlines. A bounded context that no
  longer exists is now skipped (docs/architecture.md §157).
- Catching up an async projection could deadlock against another
  instance promoting that projection's rebuild: the fold locked a state
  row and then the projection row, promotion the other way round.
  Postgres aborted one of them and the tick was retried. The fold now
  locks the projection row first (docs/architecture.md §156).
- skilj-tui's live feed resumes from now when the server refuses its
  remembered position with `from_sequence_not_committed` (the bounded
  context was recreated), instead of retrying the same refused position
  on every reconnect (docs/architecture.md §148).
- After a `Snapshot::VERSION` bump, the next event for a tag value reset
  its snapshot and folded only that event into it, so decisions using the
  snapshot ran on state missing the tag's whole earlier history. A reset
  (or new) snapshot row is now folded from the tag's full history
  (docs/architecture.md §152).
- A projection rebuild could be promoted with the wrong state when more
  than one instance catches up: an instance working from a stale snapshot
  could delete state another instance had just folded, or - after a
  `rebuildProjection` restarted a running build - keep folding the old
  state and mark the restarted rebuild caught up. Each fold now re-checks
  the rebuild's position under a lock (docs/architecture.md §151).
- A `fire_once` scheduled event type more than 1000 occurrences behind
  (a per-second schedule after ~17 minutes of downtime) never fired
  again: each scheduler tick walked 1000 occurrences from the same
  position without reaching the last. It now raises the latest due
  occurrence directly (docs/architecture.md §150).
- The Kafka, AMQP and NATS bridges park an inbound message that isn't
  JSON on its first failure instead of retrying it through the whole
  retry policy, and the parked request keeps its content (as a JSON
  string) instead of `null`. The AMQP bridge rejects a message whose
  body isn't data sections (e.g. an `amqp-value`) instead of leaving it
  unsettled, where it held link credit for good and could stall the
  receiver (docs/architecture.md §144).
- Caller-supplied idempotency keys had no length bound, though one is
  stored per accepted command; keys over 255 characters are now refused
  as `idempotency_key_too_long` (400 on REST) (docs/architecture.md §134).
- Unreleased regression from the fire-waits-for-cancels change: a
  registered cancel whose source bounded context had been hard-deleted
  failed every fire tick of the bounded context holding its deadlines,
  so none of them fired. A gone cancel source now holds nothing
  (docs/architecture.md §133).
- `forgetSubject` left pending deadlines alone, though they hold their
  target command's payload in plaintext - so one naming the forgotten
  subject still fired later, re-creating its data under a fresh key.
  Such deadlines, in every bounded context that targets the erased one,
  are now resolved with a new `forgotten` status and their payload
  cleared (docs/architecture.md §132).
- A deadline could fire although its cancelling event was committed
  before it came due - when the cancel loop hadn't processed it yet (a
  paid order still cancelled). A due deadline now waits until every
  cancel that can reach it has processed its source events up to the
  deadline's `fire_at` (docs/architecture.md §131).
- A `CancelDeadline` could lose to its own `ScheduleDeadline`: when the
  cancel loop reached the cancelling event before the schedule loop had
  created the deadline, the cancel matched nothing and the deadline fired
  anyway (a paid order still cancelled). Cancels now wait for their
  schedule to have processed every source event that precedes them
  (docs/architecture.md §130).
- Every authenticated REST request read its bearer token twice - once
  for its kind, once for the token. The token is now read once, and the
  kind only looked up to tell 401 from 403 when that read finds nothing
  (docs/architecture.md §128).
- Every event and command write compiled its type's JSON Schema anew
  (about 60 µs for an ordinary schema, against 0.2 µs to validate).
  Compiled validators are now cached by schema text, at most 256
  (docs/architecture.md §127).
- `fetchCommands` and command listings looked up each command's type
  row by row, and every GraphQL resolver returning a bounded context
  listed every role access mapping in the deployment (two lookups each)
  to show one context's grants - `boundedContexts` did that per context.
  Both now batch their lookups, and a context's grants are read for that
  context alone through a new index (migration `0005`)
  (docs/architecture.md §126).
- Reading many events resolved each command-triggered event's
  originating command row by row, several queries each - a few thousand
  queries for a 1000-event page. All multi-event reads (REST reads,
  `queryEvents`/`countEvents` beyond the cache, projection catch-up,
  cache warm-up) now resolve them in one batch (docs/architecture.md
  §125).
- Every event or command read - and every event a subscription
  delivers - loaded all private-field grants in the bounded context, with
  two or more queries per grant. Reads now load only the reader's own
  active grants, through the existing grantee index, in three queries
  however many there are (docs/architecture.md §124).
- Event filters and query tags are bounded: at most 32 filters per read
  or subscription, each value at most 4096 characters (`invalid_filter`),
  and at most 32 tags per `queryEvents`/`countEvents` (new
  `too_many_tags`). Every filter runs against every event examined, and
  every tag was its own condition in the tag-index query
  (docs/architecture.md §122).
- An `IS_LIKE` event filter allocated pattern-length x value-length
  memory for every event it examined - a gigabyte for a 10k-character
  pattern against a 100k-character value - reachable with a REST
  `EventReadToken`. Matching now runs in linear memory (bit-parallel),
  and patterns over 1024 characters are rejected as `invalid_filter`
  (docs/architecture.md §121).
- `inspectEvent`'s `origin.triggeringCommandPayload` returned the
  originating command's payload as stored - its private fields in
  plaintext to any Admin. It is now rendered as `fetchCommands` renders
  it (docs/architecture.md §120).
- `parkedDeliveries`, `retryParkedDelivery` and `discardParkedDelivery`
  returned parked requests raw - never-encrypted sensitive fields and
  private fields in plaintext - and let a scope-restricted Admin see and
  act on every owner's rows. Requests are now masked per caller, and a
  scoped Admin handles only its own owner's rows (docs/architecture.md
  §119).
- A rejected `submitCommand`'s `matchingEvents` returned events as
  stored: private fields in plaintext to any Admin, events owned by
  others to a scope-restricted Admin, and no limit on how many. They are
  now scoped, rendered and capped as `queryEvents` serves them - at most
  `max_events_per_read`, the most recent (docs/architecture.md §118).
- The rest of that stall (docs/architecture.md §117): a command's
  idempotency-key lookup, DCB conflict check and newly needed
  encryption keys, and a new sync projection's registration, now all run
  on the transaction holding the lock. Cross-context route ticks, which
  each hold a lock connection for the whole tick, are capped at half the
  pool - with as many routes as connections, none used to fire.
  Concurrent `retryParkedDelivery` calls wait for one of half the pool's
  permits before taking their lock connection.
- A lock holder no longer waits for a second pooled connection while
  its competitors hold the rest. REST `consume` read events through the
  pool while holding its per-token lock, and every event write read its
  bounded context's sync projections through the pool while holding the
  sequence lock; with as many concurrent consumers of a token, or writers
  to a context, as the pool had connections, all of them stalled until
  the acquire timeout and failed (docs/architecture.md §116).
- A deadline whose command failed with an error - say a payload its
  command no longer accepts after a deploy - was re-fired every five
  minutes forever, never surfaced to an operator, and each failure
  aborted the rest of that tick's due deadlines. Failing deadlines are
  now retried with backoff (`SkiljBuilder::deadline_retry_policy`,
  default as for routes: 5 attempts) and then parked in the target
  bounded context as a new `DEADLINE` parked-delivery kind, which
  `retryParkedDelivery`/`discardParkedDelivery` handle like a parked
  route delivery; a redrive reuses the deadline's reserved idempotency
  key, so it never runs the command twice. A cancel while a retry is
  pending still wins. Other due deadlines keep firing
  (docs/architecture.md §115).
- A client disconnecting while its command led a batch
  (`CommandBatcher`, the group commit behind REST
  `/v1/commands/trigger`, GraphQL `submitCommand` and parked-delivery
  redrive) took its batch-mates down with it. Its dropped request
  rolled back the shared transaction, and up to 255 other callers got
  `BatchFailed` for commands they never got to make. If the drop came
  after the commit, they got `BatchFailed` for commands that *had*
  committed - inviting a duplicate retry - and those events weren't
  broadcast. The batch now runs on its own task and always finishes and
  answers everyone (docs/architecture.md §114).
- Registering a new sync projection while writes were committing could
  silently lose history. The projection was stored as sync and its
  history folded afterwards; a write landing first created a key's
  state at the new event, and the fold then skipped every earlier event
  for that key. A projection with no history yet could likewise miss a
  matching event committed as it was registered. New sync projections
  are now backfilled while hidden from writers and made sync under the
  bounded context's sequence lock, so every event is folded exactly
  once. Affects startup reconciliation, the `registerProjection`
  mutation and template instantiation (`db::create_projection`). Async
  projections' `caught_up_to` also no longer moves backwards when two
  instances catch up at once (docs/architecture.md §113).
- A manual-ack `GET /v1/events/consume` that served nothing still
  claimed the checkout lease, so for the next `read_cursor_checkout_lease`
  (default 5 minutes) every poll on that token returned nothing - new
  events included - unless the client acknowledged a batch it was never
  given. An empty page now claims nothing (docs/architecture.md §112).
- Writing an event or command with a sensitive field for a *new*
  subject could panic if, at that moment, another write provisioned the
  subject's key and a `forgetSubject` destroyed it before this one read
  it back (`get_or_create_encryption_key`'s "vanishingly unlikely"
  `expect`). It now provisions again - a fresh key, as for any data
  written after an erasure.
- `skilj-tui`'s live events tab showed a bogus `null` event whenever the
  server ended its subscription with an error (`subscription_lagged`, a
  cross-instance gap, a revoked grant), then stopped updating while
  still showing itself connected, and never reconnected - after any drop
  the TUI had to be restarted. It now reports the error, marks the feed
  disconnected, and resubscribes with backoff from the last sequence it
  showed, so the server replays what it missed.
- `templates/skilj-template` didn't compile: it pinned `schemars` 0.8
  while skilj uses `schemars` 1 (so no payload satisfied `JsonSchema`),
  called `create_command_token` without its `scope` argument, and still
  named skilj 0.0.7. It now builds against 0.0.8, and CI builds it
  against the workspace (`scripts/check-template.sh`) so it can't
  silently break again.
- `docs/rest-event-reading.md` said a manual-ack batch that wasn't
  acknowledged is served again by the next fetch. For the checkout lease
  (5 minutes by default) the same token is served *nothing*; the guide
  now says so, and to retry a failed batch in memory instead.
- An instance running an **older** version of the application couldn't
  start once a newer version had registered a type with an added
  optional field or tag mapping: its startup reconciliation re-registered
  the older shape and `build()` failed with `schema_incompatible` (or
  `tag_mapping_key_dropped`). That broke rollbacks across any additive
  change, and restarts of not-yet-upgraded instances mid-rollout. When
  the stored registration is itself a valid evolution of the one the
  process declares, startup now keeps the stored (newer) registration,
  logs a warning, and lists the type in the new
  `ReconciliationReport::kept_newer`. A change neither side evolves into
  still fails, and the explicit GraphQL registration mutations are
  unchanged. The same holds for a `Projection` whose state schema a
  newer version extended.
- `skilj-nats`: retrying one inbound message for longer than the
  consumer's `ack_wait` (30 s by default; the default retry policy's
  backoff reaches minutes) had JetStream redeliver it underneath the
  retry loop, and every redelivered copy was dispatched again once the
  original finished - four dispatches for one message in the test. While
  waiting between retries the bridge now sends in-progress acks every
  half `ack_wait`, keeping the message claimed.
- `skilj-temporal`: `run` dropped the events a cycle was served when a
  dispatch failed, and relied on consuming them again - but a manual-ack
  consume claims what it serves for `read_cursor_checkout_lease` (five
  minutes by default), so the same token got nothing back until then. Any
  transient Temporal failure, including the `Signal`-before-`Start` race
  its own docs said "retries next `poll_interval`", stalled that mapping
  for the whole lease. `run` now keeps each mapping's served but
  unacknowledged events and retries them next cycle. `poll_once` is
  unchanged.
- `skilj-amqp`: when a message exhausted its retries and reporting it
  to `POST /v1/parked-deliveries` failed too, the delivery was left
  unsettled - held by the receiver's link until the connection closed, so
  never redelivered while the bridge kept running, and holding a unit of
  link credit (enough of them stalled the receiver). It is now
  *released*, so the broker redelivers it and the next round of retries
  reports it.
- `skilj-kafka`: `run_inbound` could **lose** an inbound message. When a
  message exhausted its retries and reporting it to
  `POST /v1/parked-deliveries` failed too (skilj still unreachable), it
  logged "not committing, will redeliver" and moved on - but Kafka
  offsets are cumulative, so the next message in the partition
  succeeding committed past it: never processed, never parked, never
  redelivered. The report is now retried with backoff until it succeeds
  before the bridge moves on. (`skilj-amqp`/`skilj-nats` settle each
  message individually, so an unsettled one is redelivered and was never
  at risk.)
- Archiving a bounded context stopped commands and events from the
  GraphQL and REST surfaces, but not from the library's own internal
  submissions: a `CrossContextRoute` targeting it, a deadline firing into
  it, and `retryParkedDelivery` of a route delivery all still committed
  commands and events into the archived context. Every command is now
  refused for an archived context where it is decided, whatever path it
  took; a route parks the refused delivery as usual, and a deadline whose
  target is archived is resolved without submitting (as one whose target
  command type is unregistered already was) instead of being reclaimed
  and refused every few minutes forever.
- Live `allEvents`/`eventsByType` subscriptions delivered events in the
  order they were *published* to this instance, not commit order, and
  could skip one entirely: two concurrent commits publish in either
  order, and in a multi-instance deployment another instance's earlier
  event routinely arrives (via `NOTIFY`) after this instance's own later
  one. A subscription now tracks the bounded context's sequence: on a
  jump, it loads the skipped events from Postgres and delivers them first
  (they are already committed, since commits happen in sequence order),
  and drops late arrivals it has already delivered. A jump over more than
  `max_events_per_read` events ends the subscription with
  `subscription_lagged`.
- The in-memory event cache could **silently skip or duplicate events**.
  Each committed event was appended to its bounded context's window
  unconditionally, but commits don't arrive in order: another
  instance's event (which this cache never hears of) or a concurrent
  commit's slower post-commit step can sit in between. Appending event 12
  to a window ending at 10 left a hole the next read trusted as
  complete, since the window's highest sequence matched the database's. So
  `GET /v1/events`, `GET /v1/events/consume` (whose cursor then moved past
  the missing event for good), `queryEvents`, `countEvents` and the
  cross-context-route/deadline catch-ups could all miss it. A read that
  loaded an event from Postgres just before its committing instance's own
  append added it twice. The window now only grows contiguously from
  local commits and skips events it already holds; anything else is
  filled from Postgres on the next read.
- Reading a bounded context that a concurrent `DeleteBoundedContext` had
  just removed panicked (seven `.expect()` sites in `skilj-core::db`)
  instead of returning an error; it now returns `RowNotFound` like any
  other database error.
- Follow-up sweep of the same panic shape one level deeper: reading an
  `EventType`/`CommandType`/`Command` row that a concurrent
  `DeleteBoundedContext` had just taken out from under an in-flight
  `list_events`/`list_events_from`/access-token/command-conversion call
  also panicked instead of erroring (11 more sites, via new
  `require_event_type`/`require_command_type`/`require_command`
  helpers). Two lookalike sites were checked and deliberately left as
  panics: their own batch query already fails loudly on a dropped schema
  before ever reaching the lookup, so a miss there is a genuine data
  inconsistency, not this race.
- Same shape again, in `skilj-graphql`'s `retryParkedDelivery`: a
  `CrossContextRoute`-kind `ParkedDelivery`'s own `target_bounded_context`
  can be hard-deleted independently of (and long after) the context the
  delivery is parked and retried in, and the `ExternalEvent`/
  `CommandTrigger` token lookups have the same gap for their own,
  narrower window. All three used to panic on a stale reference; retrying
  a stranded delivery now fails gracefully and leaves the row parked,
  like any other failed redrive. New `skilj_core::error::Error::
  row_not_found()` gives `skilj-graphql` the same error shape `db`'s own
  `require_*` helpers use, without a new `sqlx` dependency just for it.
- Same shape a third time, in four `skilj-graphql` mutations/queries that
  each write or read a `BoundedContext` and then immediately reload it
  with a nested `.expect("...it must still be there")`:
  `archiveBoundedContext`, `deleteBoundedContext`,
  `resyncBoundedContextFromTemplate`, and - the widest window of the
  four, an admin "list everything" query looping over every listed
  context doing real per-item work - `boundedContexts`. All four can
  have a concurrent `deleteBoundedContext` land in the gap; all four now
  return an ordinary `BoundedContext_not_found` GraphQL error instead of
  panicking. A fifth, identical-looking site in `addBoundedContext` was
  checked and left alone: `deleteBoundedContext` requires `Archived`,
  and a context this call just inserted is `Active`, so that one
  genuinely cannot race - documented inline instead of "fixed" into a
  false positive.
- Same shape a fourth time, in `skilj-rest`'s `resolve_token` - the
  highest-traffic version found yet, since it runs on *every*
  authenticated REST request, not just an occasional admin action.
  `access_token_kind` and the matching `TokenLookup::get` each
  independently re-resolve a bearer token's own bounded context; a
  concurrent `DeleteBoundedContext` landing between the two used to
  panic with "a real bug" instead of the ordinary `401
  UnrecognisedCredential` a caller whose token has genuinely vanished
  should see either way.
- Same shape a fifth time, and the most serious: async `Projection`
  catch-up. `catch_up_bounded_context` re-reads each `building`
  `ProjectionRebuild` after its fold pass and `.expect()`ed it was still
  there, but another instance's overlapping tick promoting it, or a
  `DeleteBoundedContext` landing mid-tick, removes it. Because every
  bounded context's catch-up runs on the one task `SkiljBuilder::build()`
  spawns, that single panic silently stopped async projection catch-up
  for the whole process until restart. The vanished rebuild is now
  skipped. Two lookups of a projection's consumed event types
  (`consumed_event_types`/`rebuild_consumed_event_types`, behind
  `get_projection`/`get_projection_rebuild`) had the same race and now
  return `RowNotFound` via `require_event_type`. New regression test
  uses a Postgres trigger to land the removal in the exact gap every run.
- A bounded context added at runtime (`addBoundedContext`) lacked
  `parked_deliveries`' unique index until the next restart, so every
  `insert_parked_delivery` into it (a `CrossContextRoute` exhausting its
  retries, or `POST /v1/parked-deliveries`) failed on its `ON CONFLICT`.
  Provisioning now creates the index itself.
- `retryParkedDelivery` panicked on a stored `request` body that didn't
  match its kind's wire shape. It now returns an ordinary
  `invalid_parked_delivery_request` error and leaves the row parked.
- JWT authentication rejected concurrent requests with
  `unknown_signing_key` while the IdP's JWKS was being fetched. The first
  request to miss the key cache started the fetch; every other miss
  during it was turned away by the refetch rate limit. So each cold
  start, and each IdP signing-key rotation, 401'd whatever requests
  arrived during that fetch. Concurrent misses now wait for the one
  in-flight fetch and use its result.
- `retryParkedDelivery` could redrive one parked delivery twice: two
  concurrent retries of the same row (a double-click, two operators, a
  client retrying after a timeout) each read it and each resubmitted it.
  Retries of one row are now serialized; the loser gets
  `ParkedDelivery_retry_in_progress` or `ParkedDelivery_not_found`.
  Command-kind redrives also now carry an idempotency key, so a redrive
  whose command committed but whose row delete failed doesn't land a
  second time. A `CrossContextRoute` redrive reuses the route's own
  client id (`cross-context-route`, previously `parked-delivery-retry`)
  and the exact key the route's original attempt used, so an attempt
  that committed despite reporting a failure dedupes too. An
  `ExternalEvent` redrive without a bridge-supplied `dedupe` cursor gets
  one of its own (per parked row), so it can't land twice either.
- A parked `CommandTrigger` delivery was redriven without the
  `Idempotency-Key` its original request carried (a header, so not part
  of the parked body). If that original attempt had committed and only
  the response was lost, `retryParkedDelivery` created the command a
  second time. `POST /v1/parked-deliveries` now accepts `idempotencyKey`
  (the original header) for `command_trigger` reports, and the redrive
  reuses it. `skilj-kafka`, `skilj-amqp` and `skilj-nats` send it.
- `ProjectionQuery`: two projections whose generated GraphQL type names
  collided (`{bounded_context}_{projection}` is ambiguous once either
  contains `_`) were both served, one silently rendered through the
  other's type. A projection or state field whose name isn't a valid
  GraphQL name produced a schema clients couldn't parse. Such a
  projection is now left out of the schema with a logged reason, and
  querying or subscribing to it returns `projection_not_in_schema`; an
  unusable or duplicate field name drops just that field.

- Several paths loaded a bounded context's entire event history into
  memory: `countEvents`, every event subscription (on each subscribe and
  reconnect, only to find the latest sequence), projection registration
  (including every projection's reconciliation at startup, only to check
  whether any consumed event exists), `CrossContextRoute`/deadline
  catch-up ticks, async projection/rebuild and snapshot catch-up, and a
  new sync projection's history fold. Each now reads a chunk at a time,
  uses a single aggregate query, or (catch-up) handles at most 1000
  events per tick and continues on the next.

- `event_cache_warm_up_count(0)` - a natural way to turn the event
  cache off - made every cache-backed read (`GET /v1/events`, consume,
  `queryEvents`, catch-up) silently return no events, after loading the
  whole history on each call. Zero now disables the cache (reads go to
  Postgres). A cold cache window (e.g. a bounded context added at
  runtime) now fills from the recent tail instead of loading the whole
  history. `event_broadcast_capacity(0)` no longer panics in `build()`.
- `skilj-retry`: `next_backoff` panicked for a `max_backoff` of
  `Duration::MAX` or a negative multiplier - inside background retry
  loops, stopping them - and callers storing a due time turned a
  backoff too large for chrono into a zero delay (an immediate, endless
  retry) or overflowed the addition. `next_backoff` is now total, and
  the new `RetryPolicy::next_attempt_at` saturates; the cross-context
  route and the Kafka/AMQP/NATS bridges use it.
- `skilj-codegen` validated nothing beyond the TOML's shape: an invalid
  type or bounded-context name panicked inside `build.rs`, a field named
  `type` was reported as a bug in skilj-codegen, duplicates and name
  collisions surfaced as rustc errors inside generated code, and a tag
  naming an undeclared field only failed at startup registration. Each
  is now a named problem in a new `Error::Invalid`, all reported at
  once; keyword field names (`type`) are supported as raw identifiers.
- Re-registering a scheduled `EventType` (as every instance does at
  startup) wrote back the `schedule_position`/`last_fired_at` it had
  read, so a scheduler firing in between was undone and the occurrence
  fired again. Registration now leaves both to the scheduler, except
  for the position set when scheduling is newly enabled.
- `POST /v1/events/consume/ack` ran outside the per-token lock consume
  uses, so two concurrent acknowledgements could both pass the "no
  regression" check and the lower one land last - moving a manual-ack
  cursor backwards and redelivering events - and an ack could interleave
  with a consume's claim. Acks are now serialized with consume.
- When an instance's cross-instance listener lost its Postgres
  connection, it reconnected silently and every `NOTIFY` sent meanwhile
  was lost unnoticed: a type or bounded context registered on another
  instance stayed missing from this instance's GraphQL schema until some
  later registration change, and live `allEvents`/`eventsByType`
  subscriptions here silently skipped the events other instances
  committed in the gap. The listener now reports the loss
  (`cross_instance::Message::Resync`, after re-listening); the instance
  rebuilds its schema and template cache, and live event subscriptions
  end with `subscription_lagged` - as on a local lag - so clients resume
  from their last sequence. `projectionUpdates` refetches instead. New
  `EventBroadcaster::signal_gap`/`subscribe_gaps`.
- No outbound HTTP request had a timeout. The GraphQL JWKS fetch runs
  under a single-flight lock, so an IdP endpoint that accepted the
  connection and then stalled held that lock forever: every later
  cache miss queued behind it, and after the next key rotation no one
  could log in until restart. The fetch is now bounded
  (`JwksCache::DEFAULT_FETCH_TIMEOUT`, 10 s; `with_fetch_timeout`). Likewise
  a request stuck on a half-open connection stalled a Kafka/AMQP/NATS
  outbound loop or `skilj_temporal::run` forever; each crate now has
  `http_client()` (30 s request, 10 s connect timeout, `HTTP_REQUEST_TIMEOUT`)
  which its own loops use and which `run_inbound`'s documentation asks
  callers to pass.
- A panic in application plugin code run by a background task (a
  `Projection::project` or `Snapshot` fold, a `CrossContextRoute`, a
  deadline, a scheduled event's projections) ended that task for every
  bounded context for the rest of the process's life: one buggy async
  projection in one bounded context silently stopped async projection
  catch-up everywhere. Each bounded context's (or route's) unit of work
  now runs with its panic contained: logged at `error`, counted as
  `skilj.background_task.errors{reason="panicked"}`, rolled back and
  retried next tick, while every other unit carries on.

### Security

- A deadline kept its target command's plaintext payload after it
  resolved (fired, cancelled or parked), for good, and `forgetSubject`
  only cleared pending deadlines. So a forgotten subject's data stayed
  readable in every deadline that had already fired for it. Resolving a
  deadline now clears its payload, and `forgetSubject` also clears the
  payload of an already-resolved deadline naming the subject
  (docs/architecture.md §162).
- `parkedDeliveries` and `forgetSubject` looked up a parked delivery's
  target type or token for every row they examined - several queries per
  row, over every parked row for a scoped grant filling a page. The
  lookups are now memoized per target for the length of a scan
  (docs/architecture.md §153).
- `queryEvents`, `countEvents`, `allEvents` and `fetchCommands` look up
  each distinct name in `eventTypes`/`commandTypes` once. A list
  repeating one name made a query per entry - some 200,000 for a
  request body's worth (docs/architecture.md §143).
- A token id alone no longer tells anyone its token exists. `revokeToken`
  answered `AccessToken_not_found` for a missing id and something else
  for a real one, even with no credential; it now requires a caller and
  refuses both alike. The REST routes' `403 wrong_token_variant` was
  given for another kind's id whatever the secret; a wrong secret is now
  always `401 unrecognised_credential` (docs/architecture.md §142).
- `POST /v1/events/external` and `POST /v1/events/direct` now check the
  token and payload before touching the database. A revoked token, or
  any payload failing its schema, could create an encryption key for
  every subject value it named, and took the bounded context's sequence
  lock; a revoked adapter's redelivery was answered `redelivered`
  instead of refused (docs/architecture.md §141).
- `GET /v1/events/consume` and `GET /v1/events` now refuse a revoked
  token, an invalid filter or a type closed to reads before loading any
  events. A new `Latest`/`AtTime` consumer's start position is found by
  scanning the event type's whole history, and that scan ran first - so
  a revoked credential, or a first call missing `mode`, could make every
  request scan it (docs/architecture.md §140).
- The superadmin-only GraphQL mutations (`deleteBoundedContext`,
  `createBoundedContextFromTemplate`, `resyncBoundedContextFromTemplate`,
  `grantRoleAccessMapping`, and the role ones) now refuse a
  non-superadmin before looking anything up. They answered `not_found`
  for a missing bounded context but `not_superadmin` for an existing one,
  so any authenticated Role could probe which bounded contexts exist;
  `createRole`/`grantRoleAccessMapping`/`addBoundedContext` also read a
  whole table before refusing (docs/architecture.md §139).
- GraphQL introspection no longer lists other tenants' bounded contexts.
  The schema names a type after every bounded context with a projection
  and introspection needed no credential, so anyone could enumerate the
  bounded contexts `boundedContexts` keeps to superadmins, with their
  projections' shapes. Now a superadmin is served the full schema, any
  other Role one with only the bounded contexts it has access to, and a
  caller with no credential one with none and no introspection. Querying
  another bounded context's projection type now fails validation, the
  same as for one that doesn't exist (docs/architecture.md §138).
- A GraphQL websocket that never sends `connection_init` is closed after
  `GraphqlLimits::websocket_init_timeout` (default 10s, close code 4408),
  and the server pings every `websocket_ping_interval` (default 30s),
  dropping a connection that has sent nothing - not even the automatic
  pong - for two intervals. Both kinds used to be held open forever, a
  vanished client's subscriptions with them. Clients that treat any
  non-text frame as an error must skip ping frames; skilj-tui does
  (docs/architecture.md §136).
- A GraphQL websocket now closes (code 4403, "credential expired") when
  the JWT from its `connection_init` expires, `exp` plus the usual
  leeway. The token was only checked when the connection opened, so the
  connection and every subscription started on it later kept serving its
  role indefinitely. Clients reconnect with a fresh token
  (docs/architecture.md §135).
- A JWT whose `nbf` (not before) claim is still in the future is now
  refused. `jsonwebtoken` skips that check unless asked, so a token
  issued to become valid later was accepted immediately. A token with no
  `nbf` is unaffected; the check allows the same clock leeway as `exp`
  (docs/architecture.md §111).
- The superadmin bootstrap secret didn't end at its first claim: each
  process kept it in memory and only refused it while an active
  superadmin existed, so after every superadmin was revoked the
  originally printed secret - possibly days old in shipped logs - worked
  again on every process that hadn't restarted. It is now consumed by the
  first claim (and by any claim once a superadmin exists); a restart while
  no active superadmin exists prints a new one, as the spec intends.
  Separately, two concurrent claims (e.g. on two instances, each with its
  own secret) could both succeed; the "no active superadmin" check now
  runs atomically with the insert. `Skilj::bootstrap_secret()` now returns
  `Option<String>`.
- Startup re-registration could silently **remove** a type's
  protections for every instance: an older version of the application
  (restarting mid-rollout, or rolled back to) that didn't declare a
  sensitive field, private field or owner tag key a newer version had
  added took it out of the shared registration - so the field was stored
  in plaintext from then on (and beyond `forgetSubject`'s reach), shown
  to every reader, or the type's owner scoping switched off. Startup
  now keeps any protection the stored registration has that the process
  lacks (logged, reported in the new
  `ReconciliationReport::kept_protections`); removing one deliberately
  takes the explicit GraphQL registration mutation.
- Hard-deleting a bounded context frees its name for reuse, but the
  in-memory event cache keyed its windows by name and never evicted
  them: a bounded context recreated under the same name (for example a
  new tenant given a deleted one's name) was served its **predecessor's**
  cached events by every cache-backed read - `GET /v1/events`, consume,
  `queryEvents`, `countEvents`, command decisions - on every instance
  that had cached them, and once the new context's sequence passed the
  old window its own events were mixed in. Each window now records the
  identity of the `events` table it was filled from (read together with
  the latest sequence, in the same query) and is refilled when that
  changes.
- REST and GraphQL error responses carried raw database error text in
  `message` - Postgres messages naming schemas (`bc_<bounded context>`,
  i.e. tenant names), constraints and SQL fragments - including to a
  caller whose token lookup failed before authentication completed. A
  `database_error` (or `migration_error`) now answers with a generic
  message (a vanished row and an exhausted connection pool keep their own
  distinguishable wording), and the raw cause is logged at `error` in the
  request's span, findable by the `trace_id`/`traceId` the response
  carries. New `SkiljRejection::internal_detail`.
- A **scoped** admin grant (one owner/tenant's view of a bounded context)
  could escape its scope through REST tokens: it could mint an
  unrestricted or another owner's `EventReadToken`/`ExternalEventToken`/
  `DirectCreationToken`/`CommandToken` and read or write every owner's
  records with it, and revoke other owners' tokens. A scoped admin now
  mints only tokens with its own scope - an omitted scope inherits it,
  another is refused with `token_scope_beyond_grant` - and revokes only
  tokens carrying its own scope. Unscoped (staff) admins are unaffected.
- `forgetSubject` left the forgotten subject's data in plaintext in
  `parked_deliveries`: a parked row holds the request exactly as it was
  submitted (a bridge's event or command body, a route's target command
  payload), never encrypted, so destroying the subject's key didn't touch
  it. Any admin could still read it via `parkedDeliveries`, and
  `retryParkedDelivery` would re-create the subject's data under a fresh
  key. `forgetSubject` now first deletes every parked delivery in the
  bounded context whose request names the subject through its target
  type's sensitive fields (or, when that type can't be resolved, mentions
  the subject value anywhere).
- **Breaking (API):** GraphQL JWT verification ignored the `aud` claim
  entirely (`validate_aud = false`), so a token the configured IdP
  issued to *any other* application - same issuer, same signing keys,
  same `sub` - was accepted as that user, with that user's skilj Role.
  `IdpConfig::new` now takes the expected audience
  (`new(jwks_endpoint, issuer, audience, signing_algorithm)`), more can
  be added with `IdpConfig::with_additional_audience`, and a token
  whose `aud` matches none of them, or that has no `aud`, is rejected
  with `jwt_verification_failed`. Set it to the client id this
  deployment has at the IdP.
- `schema_ident` now escapes `"` in a bounded context name when quoting
  it as a Postgres schema identifier. Not reachable today (every name is
  validated at creation and looked up before use), but the quoting was
  documented as a second line of defence and wasn't one.
- `/graphql` had no per-request limits. The body was read whole, with no
  size cap, before authentication (an unauthenticated multi-megabyte
  request was read and executed; multipart parts were spilled to temp
  files unbounded), queries had no depth or complexity limit, and
  aliasing one history-reading field many times multiplied the per-read
  page cap. New `SkiljBuilder::graphql_limits(GraphqlLimits { .. })`:
  `max_request_body_bytes` (default 2 MiB, `413` beyond it),
  `max_depth` (24), `max_complexity` (2000) and `max_expensive_fields`
  (10 selections of `queryEvents`/`countEvents`/`fetchCommands`/
  `projection` per request, aliases included; `query_too_expensive`
  beyond it). The defaults fit the standard introspection query. The
  body cap also applies to each GraphQL websocket message, which used to
  accept axum's default 64 MiB, unauthenticated. And one websocket
  connection may run at most `max_subscriptions_per_connection`
  subscriptions at once (default 100; `too_many_subscriptions` beyond
  it).
- `POST /v1/parked-deliveries` could be used by one bridge credential to
  overwrite another credential's parked delivery: the dedup key was
  `(source, kind, identifier)` only, so reporting the same (guessable)
  identifier upserted the caller's own `request` body onto the other
  token's row, which `retryParkedDelivery` then redrives under that
  *other* token's authority. The unique key now includes the access
  token; a startup migration moves existing schemas onto it and drops
  the old index. The route also now rejects a revoked token (`403`,
  nothing downstream re-checks it) and a `request` body that isn't its
  kind's route shape (`400 invalid_parked_delivery_request`).

- Lockfile bump of `rustls` 0.23.44 -> 0.23.45 for RUSTSEC-2026-0285
  (TLS 1.3 handshake messages accepted across encryption level
  boundaries). Reached only through optional/dev TLS paths (OTLP export
  over `reqwest`, `fe2o3-amqp`, testcontainers' `bollard`); no source
  change needed.

## [0.0.8] - 2026-09-19

### Added

- Group-commit command batching: concurrent commands to the same bounded
  context now share one lock acquisition and one commit, raising measured
  single-bounded-context throughput from ~27/s to ~45-60/s in the
  `skilj-helpdesk` load test. Includes several rounds of round-trip cuts
  inside the held lock (issues #32, #35, #36). See
  [docs/architecture.md §58-§62](docs/architecture.md) and the new
  [docs/performance.md](docs/performance.md).
- New builder options `command_batch_max_size` (default 256) and
  `command_batch_max_concurrent_leaders` (default half the pool), plus
  `CommandBatcher::with_max_batch_size` / `with_max_concurrent_leaders` and
  `command_batcher::DEFAULT_MAX_BATCH_SIZE`.
- `command_batch_idle_in_transaction_timeout` builder option: a backstop
  that lets Postgres kill a stuck batch leader and release the
  bounded-context lock.

### Changed

- **Breaking (pre-1.0):** `Error::BatchFailed` is now
  `BatchFailed { code, message }` instead of `BatchFailed(String)`. Its
  `code()` reports the original error's code rather than a fixed
  `database_error`.
- Per-batch timing log lines are now `debug` instead of `info`.

### Fixed

- A batch leader whose request future was dropped (client disconnect,
  timeout) could leave later commands to that bounded context waiting
  forever; stranded followers now get a retryable `BatchFailed` and the
  next request becomes leader.
- More than the max batch size queued commands could leave the remainder
  unprocessed forever; the leader now keeps draining until the queue is
  empty.
- Batch leaders are capped so they cannot exhaust the connection pool
  waiting on each other.

## [0.0.7] - 2026-09-17

### Added

- `Metadata` on commands and events gains `correlation_id`/`causation_id`:
  a durable, queryable thread from a submitted command through every
  event and cross-context command it triggers, distinct from the
  ephemeral OTel trace id already carried on REST/GraphQL error
  responses. Every stored `Command` ends up with a `correlation_id`
  (generated when the caller omits one); `causation_id` is `null` for a
  root command and set to the causing event's own stable name otherwise.
  See [docs/architecture.md §44](docs/architecture.md#correlation-causation-ids)
  (issue #18).
- New `skilj-test-fixture` crate: a given/when/then harness for
  exercising a plugin's own `decide()`/`project()` directly, in memory -
  no Postgres, no license required for a full HTTP round trip just to
  check whether a decision function returns the right event. See
  [docs/architecture.md §45](docs/architecture.md#given-when-then-test-fixture)
  (issue #19).
- Native one-shot, per-entity deadlines: `plugin::ScheduleDeadline`/
  `CancelDeadline` schedule a deferred command tied to a specific
  entity's own tags - "cancel this order if it has no time to die within
  30 minutes without payment" - and cancel it if the awaited event
  happens first, without reaching for the much heavier `skilj-temporal`
  for a single deferred command. See
  [docs/architecture.md §46](docs/architecture.md#native-deadlines)
  (issue #20).
- Dead-letter/parking for failed event and message handler delivery:
  `CrossContextRoute`'s catch-up loop and the `skilj-kafka`/`skilj-amqp`/
  `skilj-nats` bridges now share one backoff/attempt-cap policy (new
  `skilj-retry` crate) instead of retrying a poison delivery forever on
  every poll tick, blocking every occurrence behind it. Past the attempt
  cap, the occurrence is parked to an operator-visible surface instead
  of looping - a failing delivery finally gets to live and let die,
  rather than take the whole route down with it. See
  [docs/architecture.md §47](docs/architecture.md#parked-deliveries)
  (issue #21).
- New GraphQL subscription `projectionUpdates`: the subscription
  counterpart to `ProjectionQuery`, pushing the already-computed
  `Projection` state itself so a client wanting "push me the current
  balance whenever it changes" no longer has to subscribe to raw events
  and reimplement `project()`'s own fold client-side. See
  [docs/architecture.md §49](docs/architecture.md#49-a-graphql-subscription-for-projections-projectionupdates-issue-23)
  (issue #23).
- Segmented/parallel event processing: async `Projection` and `Snapshot`
  catch-up can now be spread across a fleet of instances, each claiming
  and processing its own segment via `pg_advisory_xact_lock`, for
  workloads where one instance redundantly redoing the same idempotent
  work isn't enough - the world, as it turns out, is not always enough.
  The `skilj-kafka`/`skilj-amqp`/`skilj-nats` bridges gain the same
  per-partition split, on top of a newly-closed double-publish gap
  (`ReadCursor.checked_out_at`) where two concurrent instances of the
  same mapping could otherwise both be served, and both act on, the
  identical unacknowledged batch. See
  [docs/architecture.md §50](docs/architecture.md#50-investigation-segmentedparallel-event-processing-for-horizontal-scale-out-issue-25)
  through
  [§54](docs/architecture.md#54-bridge-partitioning-skilj-kafkaskilj-amqpskilj-nats-on-top-of-53)
  (issue #25).

### Fixed

- A real cross-instance double-fold bug in async `Projection` catch-up,
  found while checking issue #25's "is the redundant work actually
  idempotent?" premise directly instead of trusting the existing design
  notes: two instances racing the same fold could each apply an
  overlapping batch of events, double-counting some of them. See
  [docs/architecture.md §50](docs/architecture.md#50-investigation-segmentedparallel-event-processing-for-horizontal-scale-out-issue-25).
- A fire-vs-cancel race in `CancelDeadline` (§46): `fire_due_deadlines`
  could still exercise a deadline's license to fire its command after a
  concurrent `catch_up_cancel_deadline` tick had already revoked it,
  because the row was only marked `'fired'` after the side effect ran.
  See [docs/architecture.md §55](docs/architecture.md#55-closing-the-canceldeadline-fire-vs-cancel-race).
- A duplicate parked-delivery race in `catch_up_cross_context_route`
  (§47): two instances polling the same route concurrently could both
  read the same near-exhausted retry state and both park a row for the
  identical failure - not quite diamonds are forever, but two rows for
  one real failure was one too many. Retry-state reads and writes are
  now lock-guarded and atomic. See
  [docs/architecture.md §56](docs/architecture.md#56-closing-the-parked-delivery-duplication-race-in-catch_up_cross_context_route).

## [0.0.6] - 2026-09-13

### Added

- `EventReadToken` and `CrossContextRoute` no longer unconditionally start
  at the very beginning of history. `createEventReadToken` gains an
  optional `startFrom` (`BEGINNING` default, unchanged; `LATEST` skips
  straight past current history so only events from then on are delivered),
  plus `startAtSequence`/`startAtTime` for replaying from a chosen
  mid-history point - exactly one of the four may be given. The Rust-only
  `plugin::CrossContextRouteStartFrom` trait const gives a route the same
  four choices (`Beginning`/`Latest`/`AtSequence`/`AtTime`), seeded on its
  first-ever catch-up tick. Wiring a new side effect (e.g.
  `UserRegistered` -> send a welcome email, or a new `EventTypeMapping`
  onto a Temporal workflow) against an event type with existing history no
  longer replays every historical occurrence through it by default. See
  [docs/architecture.md §43](docs/architecture.md#43-stopping-a-new-subscriber-from-replaying-all-of-history).

### Changed

- `docs/architecture.md`'s top-level sections now carry stable,
  number-independent anchors instead of GitHub's auto-generated
  number-dependent slugs, so a `§NN` citation elsewhere in the repo no
  longer breaks the next time a section is added, removed, or
  renumbered. Every existing `§N`/`§N.M` citation - in `docs/architecture.md`
  itself, other `.md` files, and Rust `///`/`//!` doc comments - now links
  against the new anchors. New `scripts/check-section-refs.sh`, wired
  into CI, scans every tracked file for `§N` citations and fails the
  build if a top-level number no longer resolves to a current heading.
  No behavior change.

## [0.0.5] - 2026-09-08

### Added

- Optional `dedupe: { partitionKey, sequence }` on `POST /v1/events/external`
  (`ExternalEventIngestion`): lets an adapter for an at-least-once
  message source (Kafka, Kinesis, Pulsar, and similar partitioned-log
  systems) submit a message's own partition and sequence number so a
  redelivery after a crash-before-commit creates no second event,
  instead of the caller needing to build this themselves. A compact
  per-`(adapter, partition)` watermark, not a row per message - sound
  because these sources already guarantee strictly increasing delivery
  order within one partition. Response gains `redelivered: bool`;
  `sequence` is `null` on a redelivery. Omitting the pair changes
  nothing. See [docs/architecture.md §39](docs/architecture.md#external-message-dedup-create-external-event).
- New `skilj-kafka` crate: a bridge between skilj's own event stream and
  Kafka, both directions. Outbound, a mapped `EventType` is produced to
  a Kafka topic (message key derived from a DCB tag) via the same
  `GET /v1/events/consume`/`POST /v1/events/consume/ack` mechanism
  `skilj-temporal` already uses. Inbound, a Kafka topic maps to either
  `ExternalEventIngestion` (redelivery-safe via the `dedupe` mechanism
  above) or `CommandTrigger` (redelivery-safe via `Idempotency-Key`),
  a per-mapping choice - both derive their own key from the message's
  own `"{topic}:{partition}"`/offset. See [docs/architecture.md §40](docs/architecture.md#skilj-kafka-bridge).
- New `skilj-amqp` crate: `skilj-kafka`'s own sibling for any AMQP 1.0
  broker (Solace PubSub+, Azure Service Bus, ActiveMQ Artemis) via
  `fe2o3-amqp` (pure Rust). Outbound, a mapped `EventType` is sent to an
  AMQP address with a DCB tag as `group-id` and the event's own sequence
  as `group-sequence`. Inbound, an address maps to `ExternalEventIngestion`
  or `CommandTrigger`; both use the message's own `group-id`/
  `group-sequence` or `message-id` properties for redelivery safety when
  the sender populated them (optional in AMQP 1.0, unlike Kafka's own
  broker-guaranteed offsets - omitted gracefully when absent, never an
  error). See [docs/architecture.md §41](docs/architecture.md#skilj-amqp-bridge).
- New `skilj-nats` crate: a third bridge sibling, for NATS JetStream via
  `async-nats`. Outbound, a mapped `EventType` is published to a subject
  with a DCB tag as a `Skilj-Correlation-Key` header and
  `"{bounded_context}:{sequence}"` as `Nats-Msg-Id` (getting JetStream's
  own native, server-side idempotent-publish deduplication for free).
  Inbound, a subject maps to `ExternalEventIngestion` (always
  redelivery-safe - JetStream's own `(stream, stream_sequence)` is
  broker-assigned on every message, never optional) or `CommandTrigger`
  (via `Nats-Msg-Id` when an upstream sender populated one). See
  [docs/architecture.md §42](docs/architecture.md#skilj-nats-bridge).

## [0.0.4] - 2026-09-04

### Security

- `ProjectionQuery` had no whole-projection access gate: a projection
  could declare a `team`-kind private field on the events/commands it
  was built from, but nothing stopped a Role of any name from reading
  the projection itself. New `Projection.TEAM_ONLY` (deployed
  configuration only, not a spec field) rejects a query unless the
  caller's Role carries the required name, composing with the existing
  owner-scope check rather than replacing it (issue #17).
- The `projectionSchema` GraphQL field was missed by the fix above: a
  Role off the required team could still read a `TEAM_ONLY` projection's
  declared name/schema/schemaVersion through it even though `projection`
  itself correctly refused the same projection's data. Now gated
  identically to `projection`.
- `CrossContextRoute`'s own background task (added below) derived its
  idempotency key as `"{route.name}:{sequence}"` into the same shared
  `idempotency_keys` table `submitCommand`/command triggering write
  into - which has no caller/client_id column at all. A Write-level
  caller who knew or guessed a route's name and an upcoming sequence
  number could pre-plant that exact key, causing the route's real
  delivery to be silently deduplicated away with no error. Caught and
  fixed before this release: a reserved `skilj-cross-context-route:`
  key prefix for the route's own internal use, rejecting any
  caller-supplied idempotency key that uses it at both the REST trigger
  and `submitCommand` GraphQL wire boundaries. See docs/architecture.md
  [§36](docs/architecture.md#cross-context-route).
- Investigating the fix above surfaced a second, more serious,
  **already-shipped** issue in `idempotency_keys` (live since 0.0.2, not
  new to this release): its key was `(command_type_name,
  idempotency_key)` only, not scoped per caller at all. In a bounded
  context with multiple tenants (owner-tag scoping,
  `RoleAccessMapping`/`CommandToken` `scope`) submitting the same
  `CommandType`, two unrelated tenants choosing the same idempotency-key
  string - plausible with business-derived keys (an order id, an
  invoice number), no attacker needed - would silently collide: the
  second tenant's real command never ran, and they received sequence
  numbers belonging to the first tenant's own event stream. Fixed by
  scoping `idempotency_keys`' key to `(command_type_name, client_id,
  idempotency_key)`, migrated onto every already-provisioned bounded
  context (self-hosted deployments on 0.0.2/0.0.3 should upgrade).
  **Breaking, deliberately, for one edge case**: a genuine retry of a
  request submitted just before this migration runs will no longer be
  recognised as a duplicate (pre-migration rows are retired, not
  reused) - accepted in exchange for fully closing the collision above
  rather than leaving any part of it open. See [docs/architecture.md §37](docs/architecture.md#idempotency-keys-client-id-scoping).

### Added

- `plugin::CrossContextRoute`: a single-hop, stateless reaction - when a
  registered `EventType` commits in its own bounded context, submit a
  `CommandType`'s own payload into a *different* bounded context, going
  through that command's real `decide()`/`submit_command` path like any
  other caller. The answer to "cross bounded contexts without an
  external system like Temporal" for the common single-hop case;
  deliberately not a Saga/process manager - a route that needs more than
  one hop should reach for the `skilj-temporal` pairing instead. Driven
  by a new shared background task (`SkiljBuilder::cross_context_route::<R>()`,
  `.cross_context_route_poll_interval(Duration)`) with its own durable,
  per-route cursor and idempotency-keyed submissions (the Security
  entry above covers a namespace-collision issue in this mechanism,
  found and closed before release), so a redelivered/retried catch-up
  tick is exactly as safe as any other idempotency-keyed submission
  already is. See [docs/architecture.md §36](docs/architecture.md#cross-context-route).
- `skilj_core::db::decide_and_submit_command`: the "optimistic `decide()`,
  then locked `submit_command`" sequence `skilj-rest`'s command-trigger
  route and `skilj-graphql`'s `submitCommand` resolver each ran inline is
  now one shared, real-Postgres-tested function, used by both of them
  and by `CrossContextRoute`'s own background task.
- `plugin::upcast_payload`/`UpcastStep`: sugar for a hand-written
  `BoundedContextEvent::try_from_event` that needs to interpret a
  payload differently depending on which schema_version it was written
  under (`Metadata.version`) - a declared chain of pure JSON transforms
  instead of a repeated `match` per event type. Doesn't relax
  `schema_is_backwards_compatible`'s additive-only contract or touch
  registration in any way; operates entirely on the raw JSON before
  final deserialization (issue #14).
- `docs/temporal-integration.md`: documents pairing skilj with Temporal
  via its existing `Idempotency-Key` on `submitCommand`/command
  triggering, keyed by `{run_id}:{activity_id}` per Temporal's own
  documented Activity-idempotency guidance - no new skilj code, phase 1
  of the plan in [`docs/architecture.md` §34](docs/architecture.md#skilj-temporal-plan).
- New `skilj-temporal` crate (phases 2-3 of the same plan): a bridge
  from skilj's own event stream (`GET /v1/events/consume`/`POST
  /v1/events/consume/ack`) to Temporal's client API, starting or
  signaling a workflow execution correlated by a fixed
  `"{bounded_context}:{tag_key}:{tag_value}"` convention over a
  configured DCB tag. Speaks only Temporal's thin `temporalio-client`
  gRPC client, never the full `temporalio-sdk` worker/Activity-authoring
  crate - zero dependency on any other skilj crate, independently
  usable like `skilj-tui`.
- `SkiljBuilder::pool_options`/`db::connect_with`: configurable Postgres
  connection pool sizing/timeouts (`sqlx::postgres::PgPoolOptions` -
  `max_connections`, `min_connections`, `acquire_timeout`, ...),
  previously hardcoded to `sqlx`'s own bare default (10 connections, no
  timeouts) with no way to tune it at all. `db::connect`'s own default
  behaviour is unchanged for every existing caller.

### Changed

- Every direct dependency brought to its latest major version:
  `thiserror` 1→2, `base64` 0.22→0.23, `toml` 0.8→1, `prettyplease`
  0.2→0.3, `syn` 2→3, `tokio-tungstenite` 0.29→0.30, `reqwest` 0.12→0.13,
  `axum-extra` 0.10→0.12, `jsonwebtoken` 9→11, `schemars` 0.8→1, `sqlx`
  0.8→0.9. Most were drop-in; `jsonwebtoken` 11 now requires explicitly
  selecting a crypto backend (`aws_lc_rs`, already used elsewhere in the
  dependency graph); `schemars` 1's JSON Schema output moved `$ref`
  targets from `#/definitions/` to `#/$defs/` (handled for both the new
  and old shape, since a schema stored under 0.8 keeps its old shape
  until next re-registered); `sqlx` 0.9 requires proof that dynamic SQL
  strings aren't injectable - every schema-qualified query (a per-tenant
  Postgres schema name interpolated via `format!`) now wrapped in
  `AssertSqlSafe`, independently audited against the pre-change source
  to confirm no other content moved. No behavior change from any of
  this - verified via the full existing test suite, unchanged.

## [0.0.3] - 2026-09-03

### Security

- Cross-tenant read access: any grant with bounded-context-level access
  (`RoleAccessMapping`/`EventReadToken`) could read another tenant's
  projection instances, raw events, commands, or snapshots, regardless
  of who they actually belonged to. `RoleAccessMapping.scope`/
  `EventReadToken.scope` now gate every read against a per-record
  derived owner (a declared `owner_tag_key`), fail-closed whenever
  ownership can't be affirmatively proven. Applied consistently across
  `ProjectionQuery`, `QueryEvents`/`CountEvents`/`InspectEvent`,
  `FetchEvents`/`ConsumeEvents`, `EventSubscription`, `CommandQuery`/
  `FetchCommands`, `InspectSnapshot`, and the initial grant
  `createBoundedContextFromTemplate` makes for a new tenant.
- Cross-tenant write access: the identical gap existed on the write
  side - even after the read-side fix above, a scope-restricted grant
  or token could still blindly submit a command or create an event for
  another tenant's records. Closed across `submitCommand`, REST command
  triggering, and REST event creation (`ExternalEventToken`/
  `DirectCreationToken`), using the same owner-tag mechanism.
- A REST scope-mismatch rejection returned an HTTP 500 instead of 403 -
  latent until the write-side fix above made it reachable at all; fixed
  alongside it.

### Added

- Private fields: a new field-level visibility mechanism alongside
  `sensitive_fields` - a field visible by default only to its own
  creator (`own`), to any Role in a named team (`team`), or to the
  party its own payload addresses (`addressed`), with self-service
  sharing (`grantPrivateFieldAccessForEvent`/`ForCommand`,
  `revokePrivateFieldAccess`, `listPrivateFieldGrants`) and no
  encryption involved anywhere - a plain read-time redaction, not a
  cryptographic one, since none of the three need to survive an
  erasure request the way `sensitive_fields` does.
- `EventType`/`CommandType.owner_tag_key` and `RoleAccessMapping.scope`/
  `EventReadToken.scope`/`ExternalEventToken.scope`/
  `DirectCreationToken.scope`/`CommandToken.scope`, all exposed on the
  wire (`registerEventType`/`registerCommandType`'s own `ownerTagKey`
  argument, and each token's own `scope` field on the object returned
  by minting it).
- `createBoundedContextFromTemplate` accepts an optional `scope` for the
  tenant's own initial grant.

### Fixed

- A panic (`role_access_mappings row references a bounded_contexts row
  that no longer exists`) when a bounded context was hard-deleted while
  an unrelated concurrent read was in flight - a stale row is now
  treated as gone rather than corrupt.

## [0.0.2] - 2026-08-30

### Added

- Templated bounded-context tenants (issue #13): a new
  `createBoundedContextFromTemplate`/`resyncBoundedContextFromTemplate`
  GraphQL surface lets an operator stamp out a new tenant `BoundedContext`
  from an existing one's current `EventType`/`CommandType`/`Projection`
  registrations in a single call - no Rust redeploy per tenant. See
  `specs/skilj.allium`'s `surface BoundedContextTemplating` and
  `docs/architecture.md`.
- An optional idempotency key on command submission (issue
  #12), backwards compatible - a key is generated at random whenever
  the caller omits one, so existing callers see no behavioural change.
- Four new filterable scalar `FilterOperator`s: geo, color, IP, and enum.
- `SkiljBuilder::build()`'s startup warm-up and background pollers now
  fan out concurrently across bounded contexts instead of one at a time
  (issue #15) - startup latency no longer scales linearly with
  bounded-context count.

### Fixed

- A same-instance dispatch-resolution race, an unbounded orphaned-tenant
  window on a bad role ID, a panic on a legitimate concurrent-delete
  race, and (the most consequential) deleting a template silently and
  permanently breaking command dispatch for every one of its tenants -
  all found by an `ultrareview` pass and fixed with real, decisively
  verified regression tests.
- Six places where documentation had drifted from the `Snapshot`
  concept's own introduction.

### Changed

- Three repeated GraphQL/DB boilerplate shapes (token-creation
  mutations, list-query resolvers, access-token getters) consolidated
  into shared macros - pure refactor, no behavioural change.

## [0.0.1] - 2026-08-28

First published release of the `skilj` workspace: `skilj-macros`,
`skilj-core`, `skilj-graphql`, `skilj-rest`, `skilj`, `skilj-codegen`,
`skilj-tui`, and `skilj-inspector`.

An event-sourced, DDD-style library for building Postgres-backed
applications around a Dynamic Consistency Boundary (DCB), with GraphQL
and REST surfaces, a declarative codegen path for bounded contexts, and
two Ratatui-based operator consoles. See
[`docs/architecture.md`](docs/architecture.md) and
[`specs/skilj.allium`](specs/skilj.allium) for the full design and
behavioural specification.

[Unreleased]: https://github.com/gklijs/SkilJ/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/gklijs/SkilJ/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/gklijs/SkilJ/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/gklijs/SkilJ/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/gklijs/SkilJ/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/gklijs/SkilJ/compare/v0.0.10...v0.1.0
[0.0.10]: https://github.com/gklijs/SkilJ/compare/v0.0.9...v0.0.10
[0.0.9]: https://github.com/gklijs/SkilJ/compare/v0.0.8...v0.0.9
[0.0.8]: https://github.com/gklijs/SkilJ/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/gklijs/SkilJ/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/gklijs/SkilJ/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/gklijs/SkilJ/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/gklijs/SkilJ/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/gklijs/SkilJ/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/gklijs/SkilJ/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/gklijs/SkilJ/releases/tag/v0.0.1
