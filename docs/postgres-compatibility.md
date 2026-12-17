# PostgreSQL compatibility

Skilj supports PostgreSQL 15 through 19, using the latest minor release of
each major. PostgreSQL 15 is the minimum because the schema uses
`UNIQUE NULLS NOT DISTINCT`. New majors are added explicitly after testing;
prereleases are not supported. Review this range when PostgreSQL releases a
new major or an included major reaches end of life, following
[PostgreSQL's version policy](https://www.postgresql.org/support/versioning/).
Raising the minimum follows the project's minor-release policy. A supported
major does not mean every optional extension or managed-service configuration
has been tested.

The required `test` check includes the existing complete test suite on
`postgres:17-alpine`, plus focused compatibility jobs on `postgres:15-alpine`,
`postgres:18-alpine` and `postgres:19-alpine` on pull requests, pushes to main
and manual dispatch.
Major image tags receive current minor releases. Version 16 is within the
supported range but has no dedicated job. Each compatibility job uses a
separate disposable service, checks `SHOW server_version_num` before database
writes, and fails if the service is unavailable or reports the wrong major.
There is no local-server fallback in these jobs.

The focused suite reuses whole integration-test binaries:

| Target in `skilj/tests/` | Scenarios |
| --- | --- |
| `startup_bounded_contexts` | Fresh startup, unchanged schema, missing columns/indexes, reconciliation, upgrade of the checked-in `v0_0_1_bounded_context.sql` historical fixture, and deletion during startup |
| `conformance` | Accepted/rejected commands, idempotent retry and key misuse, dry runs, event reads, tag search, credentials and archived contexts through REST and GraphQL, checked against the recorded transcript |
| `sync_projections` | A REST command updates a synchronous projection persisted in PostgreSQL |
| `async_projections` | A REST command eventually updates a background asynchronous projection |
| `decrypt_on_read` | Sensitive event reads with grants and subject ownership, and reads with no encryption needed |
| `blind_tags` | Blind-tag uniqueness, concurrent conflicts, erasure, retention, key rotation, startup validation and authorized plaintext lookup |
| `scoping_tags_plans` | SQL scoping-tag extraction vs Rust `serde_json` parity, skewed `EXPLAIN (ANALYZE)` index plans (including `command_trigger`), pre-0.5 rewrite reporting and concurrent `MANAGED_INDEXES`, disjoint owner keys, fail-closed parking, live re-registration concurrency, and in-memory visibility differential parity |

And one in `skilj-core/tests/`:

| Target in `skilj-core/tests/` | Scenarios |
| --- | --- |
| `tag_indexed_events` | Tag-indexed reads, the dictionary reached only through its index, the tag trigger variant for the server's major swapped without a lock on `events`, the previous trigger function replaced at startup, a statement of many events indexed in full, and two appends of one new tag sharing its dictionary id |

`scripts/ci-test.sh` runs these with `--nocapture` and the existing no-skip
guard. Compilation, setup, version mismatch, failed tests and any `skipping: `
message fail the job. The required `test` aggregator fails if any matrix
job (15, 18 or 19) fails or is skipped. Existing full-suite shards, doctests, ignored
benchmark defaults, broker tests and Temporal tests retain their coverage.

## PostgreSQL 19 changes checked

PostgreSQL 19 lists four incompatibilities that could reach an application's
SQL. None of them affects Skilj; its SQL, configuration and scripts were
searched for each, and the focused suite passes on 19.0:

- `json_array()` over a query returning no rows now returns `[]`, not
  `NULL`. Skilj never calls `json_array()`; it builds JSON with
  `jsonb_build_object` and aggregates.
- `standard_conforming_strings` is always on. Skilj never sets it and uses no
  backslash escapes in ordinary string literals, nor `E'...'` strings.
- JIT is off by default. Skilj never sets `jit`; its queries do not rely on it.
- `io_workers` is replaced by `io_min_workers` and `io_max_workers`. Skilj sets
  no server configuration of that kind; local mode sets only
  `listen_addresses` and `fsync`.

## What runs differently on 19

On PostgreSQL 19 a bounded context's tag-index trigger,
`index_event_tags()`, resolves every tag id in one
`INSERT ... ON CONFLICT DO SELECT`; on 15 to 18 it keeps two statements
(docs/architecture.md §268). Provisioning installs the variant for the
server's major, and startup replaces the other one, so a bounded context
provisioned on 18 and moved to 19 with `pg_upgrade` gets the 19 variant at
its next startup. The swap replaces the function alone: it locks no table
and waits for no writer. Released versions leave the 19 variant alone, so a
rolling deploy doesn't swap it back.

PostgreSQL doesn't support moving a database to an older major. A database
restored from 19 into an older server anyway has the 19 variant, which the
older server can't run: every append fails until it is replaced. This
release replaces it at startup, before serving. An older release started
there first doesn't, so start this release (or a later one) first.

## Reproduce locally

Install `psql` and `pg_isready` on PATH and use a disposable PostgreSQL server.
Every binary drops and recreates its own named database. Use a superuser
because the `blind_tags` test creates a `FOR ALL TABLES` publication.
For example, from the repository root:

```sh
docker run --rm -d --name skilj-pg15 -e POSTGRES_PASSWORD=postgres \
  -p 127.0.0.1:15415:5432 postgres:15-alpine
export CI_TEST_GROUP=postgres CI_POSTGRES_MAJOR=15
export CI_POSTGRES_HOST=127.0.0.1 CI_POSTGRES_PORT=15415
export CI_POSTGRES_USER=postgres CI_POSTGRES_PASSWORD=postgres CI_POSTGRES_DB=postgres
bash scripts/ci-test.sh --setup-only
bash scripts/ci-test.sh --build-only
time bash scripts/ci-test.sh
docker stop skilj-pg15
```

Repeat with image `postgres:18-alpine`, `CI_POSTGRES_MAJOR=18`, and with
`postgres:19-alpine`, `CI_POSTGRES_MAJOR=19`, each on a free port.
These scripts construct `DATABASE_URL` from `CI_POSTGRES_*`; setting
`DATABASE_URL` alone does not select their server. `--build-only` needs no
database, but still requires the explicit expected major for this group.
Do not run two copies against the same server: their named databases collide.

## Cost and limits

Each additional CI job has a 30-minute timeout and uploads its test output and
Cargo timing report, including on failure. Compile and test steps are separate
so their costs can be compared. Only one compatibility job saves the shared Rust
cache on main (the 15 job). Measure these reports before expanding to a scheduled full
matrix; the focused jobs do not multiply broker or Temporal containers.

Local validation on 2026-12-11 passed all 52 tests of the six binaries on PostgreSQL 19.0
(`postgres:19-alpine`, `server_version_num` 190000) with no skips, and the
same run with `CI_POSTGRES_MAJOR=18` against that server failed the version
check before any database write.

Local validation on 2026-11-09 passed all 26 tests on both PostgreSQL 15.19
and 18.6 with no skips. Building the selected binaries with an existing
dependency cache took 31.83 seconds; the two test runs took 54.38 and 40.58
seconds respectively. They ran concurrently on a shared development machine,
so these are a scope/cost check, not GitHub runner estimates or a performance
comparison between PostgreSQL versions. Cold-build and runner costs remain
to be measured from CI artifacts.

This tests selected SQL paths across majors, not every SQL statement on every
version. It does not test PostgreSQL in-place major upgrades, arbitrary
historical Skilj databases, mixed Skilj releases during rolling deployment,
or failover across PostgreSQL majors. The historical fixture checks Skilj's
schema migration on each selected server, not `pg_upgrade`.

## Local mode

Local mode (`skilj::local`, the `local` feature) runs an embedded PostgreSQL
pinned to one exact release per major, because a data directory only opens
under the major that created it. As a non-root user, local mode installs and
runs that release itself:

- a new data directory is created on PostgreSQL 19.0.0;
- a data directory an earlier release created on PostgreSQL 18 keeps running
  on 18.6.0, unchanged;
- a data directory of any other major is refused
  (`local::Error::UnsupportedPostgresMajor`).

Running as root, local mode cannot run the embedded server (`initdb` refuses
root) and runs the system's PostgreSQL instead, by the same rule: an existing
data directory on the installed major that created it, a new one on the newest
installed major. The pins above do not apply there; the system decides which
releases are installed.

Local mode never moves a data directory to a newer major. To move an 18 data
directory to 19, dump it and restore it into a new data directory, with the 19
client tools (a dump has to be taken with the newer major's `pg_dumpall` or
`pg_dump`):

1. Start local mode on a new, empty data directory once, so the embedded
   19.0.0 release is installed in `~/.theseus/postgresql/19.0.0` and its
   server runs. Keep it running.
2. Start the application on the 18 data directory as well (another
   `SKILJ_LOCAL_DATA_DIR`). `skilj::local::running_database_url` gives its
   URL, and its password is in `<data_dir>.pgpass`.
3. Dump the 18 server and restore into the 19 one, for example:

   ```sh
   B19=~/.theseus/postgresql/19.0.0/bin
   PGPASSWORD="$(cat old.pgpass)" "$B19/pg_dumpall" -h 127.0.0.1 -p <18 port> \
     -U postgres > all.sql
   PGPASSWORD="$(cat new.pgpass)" "$B19/psql" -h 127.0.0.1 -p <19 port> \
     -U postgres -d postgres -f all.sql
   ```

   `role "postgres" already exists` is expected. `pg_dump -Fc` of the one
   database and `pg_restore` work as well.
4. Stop both, and point the application at the new data directory.

This was tested with the embedded 18.6.0 and 19.0.0 releases (2026-12-11).
