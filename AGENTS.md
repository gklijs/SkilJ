# AGENTS.md

Build, test, and lint instructions for the skilj workspace.

## Build

```sh
cargo build --workspace
cargo build --workspace --all-targets
```

## Test

```sh
cargo test --workspace
```

The CI pipeline (`scripts/ci-test.sh`, which runs `cargo test --workspace -- --nocapture`) additionally checks that no test silently skips. A test may skip when a service is missing, and must say so with a `skipping:` line; a migration failing is the code under test failing, so it fails the test (`scripts/ci.test.mjs` checks the test sources for both, docs/architecture.md §271). It runs against a `postgres` service container via `DATABASE_URL`, falling back to a Postgres inside the CI step's own container when that service doesn't answer (docs/architecture.md §166). `bash scripts/ci-test.sh` reproduces that setup and run by hand.

CONTRIBUTING.md's "What the tests do and don't verify" lists which guarantees hold by construction, which the tests verify, and which nothing verifies (docs/architecture.md §183). In particular, no SQL is checked at compile time, so the Postgres suites are its only check.

`skilj/tests/conformance.rs` compares what GraphQL and REST answer against the checked-in `skilj/tests/fixtures/conformance.transcript`, and against each other (docs/architecture.md §179). When a change to either surface is intended, re-record it with `SKILJ_RECORD_CONFORMANCE=1 cargo test -p skilj --test conformance` and review the diff; a deliberate difference between the surfaces goes in the test's `DIVERGENCES` catalogue with its reason.

`skilj-demo/tests/generated_code.rs` compares what `skilj-codegen` generates for `skilj-demo/src/banking.skilj.toml` against the checked-in `skilj-demo/tests/fixtures/banking_generated.rs` (docs/architecture.md §191). After an intended change to either, re-record it with `SKILJ_RECORD_GENERATED=1 cargo test -p skilj-demo --test generated_code` and review the diff.

`skilj-core/src/db/sql/bounded_context_shape.txt` is the schema a bounded context has once startup patched it, which `skilj::preflight::inspect` compares against (docs/architecture.md §249). After a change to provisioning or a startup patch, re-record it with `SKILJ_RECORD_SHAPE=1 cargo test -p skilj --test startup_bounded_contexts` on PostgreSQL 15-18, and then on 19 as well when what runs differently there changed (a function line's trailing ` 19:<hash>` is its hash on 19, docs/architecture.md §268), review the diff, and raise `skilj_core::preflight::SCHEMA_LEVEL` if the change will be released (RELEASING.md).

`skilj/tests/graphql_federation.rs` compares the federation description skilj publishes, under two prefixes, against the checked-in `skilj/tests/fixtures/federation/` (docs/architecture.md §194). After an intended change, re-record it with `SKILJ_RECORD_FEDERATION=1 cargo test -p skilj --test graphql_federation` and review the diff; `scripts/check-federation-composition.sh` (Node.js) then composes the fixtures with Apollo's and Hive's composition, as CI does. `scripts/federation-smoke.sh` runs skilj-demo behind real Apollo and Hive routers; it downloads them, so it is local only.

Some integration tests require external services:
- **Postgres** — `skilj-core`, `skilj`, `skilj-inspector` and `skilj-demo` integration tests use `DATABASE_URL` when it is set, and otherwise fall back to `postgresql_embedded`. Set `DATABASE_URL` to a real Postgres to avoid embedded-server issues. `DATABASE_URL` supplies the server, not the database: every test binary drops and recreates a named database of its own on it (docs/architecture.md §167), so the role needs `CREATEDB`.
- **Kafka** (`skilj-kafka`), **AMQP** (`skilj-amqp`), **NATS** (`skilj-nats`) — these tests use `testcontainers-modules` and need a reachable Docker daemon. They skip gracefully if Docker is unavailable, except in CI, where any skip fails the build (docs/architecture.md §223).
- **S3** (`skilj-blob-s3`) — one test runs against an S3Mock container and needs a reachable Docker daemon, like the brokers; the other uses `object_store`'s in-memory backend.
- **Temporal** (`skilj-temporal`) — downloads Temporal's test server from temporal.download on first run and skips if it can't. Where that host is blocked, set `SKILJ_TEMPORAL_TEST_SERVER` to a `temporal-test-server` binary; the Java SDK's GitHub releases publish it (`temporal-test-server_<version>_linux_amd64.tar.gz`).

## Lint

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
```

`clippy.toml` disallows `sqlx::Transaction::commit`: commit with `skilj_core::db::commit`, which refuses a transaction Postgres already aborted instead of letting `COMMIT` roll it back silently. Release a savepoint with `skilj_core::db::release_savepoint` (docs/architecture.md §271).

Every crate opts into the root `Cargo.toml`'s `[workspace.lints]` with `[lints] workspace = true`; a new crate must too. Two clippy lints there guard rules below: `exhaustive_enums` (a library crate's public enum is `#[non_exhaustive]`; the tools `skilj-tui` and `skilj-inspector`, whose library halves exist only for their tests, and `skilj-demo`, an unpublished example application, opt out) and `allow_attributes_without_reason` (every `#[allow(...)]` says why with `reason = "..."`).

## Dependencies

```sh
cargo deny check
```

`deny.toml` allows only licenses compatible with distributing skilj under MIT OR Apache-2.0; an advisory that does not apply goes in its `ignore` list with the reason.

`Cargo.lock` is tracked, and CI builds, lints and tests with `--locked`, so a dependency change is a change to it, made in the same diff. The CGA baseline records the lock's hash: after `cargo update`, re-record it ("Panic analysis" below, docs/architecture.md §271).

## Docs

```sh
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

The documentation site (docs.skilj.dev, docs/architecture.md §267) is built with mdBook from `docs/*.md` and `skilj/agent-guides/`; install the pinned version with `cargo install mdbook --locked --version 0.5.4`:

```sh
node scripts/docs-site/build.mjs
node --test scripts/docs-site/build.test.mjs scripts/docs-site/site.test.mjs
```

A new doc goes in `scripts/docs-site/SUMMARY.md` (where it appears on the site) or `scripts/docs-site/exclude.txt` (with the reason); the build fails otherwise, and on a broken link or anchor, or an mdBook warning such as a bare `Vec<T>` outside backticks. Links outside the site become GitHub links at `--ref`. The site is written to `target/docs-site/book`, with `llms.txt`, `llms-full.txt` and each page's markdown next to its HTML. `node scripts/docs-site/site.mjs` builds the whole versioned site (each minor release from 0.5.0 under `/X.Y/`, from its tag, and `/main/`; `--main worktree` for uncommitted changes) into `target/docs-site/site`; `.github/workflows/docs.yml` deploys it to Cloudflare (the Worker `skilj-docs`, `scripts/docs-site/wrangler.jsonc`) on a release tag and on main (RELEASING.md).

`skilj`, `skilj-core`, `skilj-rest`, `skilj-graphql`, `skilj-bridge`, `skilj-codegen`, `skilj-retry`, `skilj-test-fixture`, `skilj-macros` and `skilj-blob-s3` have `#![warn(missing_docs)]`, which clippy's `-D warnings` makes an error: a new public item there needs a doc comment.

Every public enum of the library crates is `#[non_exhaustive]` (docs/architecture.md §217, §219), and a new one must be too: match one from another crate with a `_` arm that answers `skilj_core::Error::Unsupported` (or the bridge's `BridgeError::Unsupported`). Adding a variant therefore compiles everywhere - search for the enum's matches in the other crates and handle it there.

## Guides for application authors

This file is for work on skilj itself. What an agent needs to build an application with skilj is in `skilj/agent-guides/`: seven skills, shipped inside the `skilj` crate, and linked from `.claude/skills/` (Claude Code) and `.agents/skills/` (Codex). Edit them there, never through a copy (docs/architecture.md §248, docs/agent-guidance.md).

```sh
node scripts/agent-guides/check.mjs
node --test scripts/agent-guides/check.test.mjs
```

The check fails when a guide shows a trait other than as it is, names something the workspace's code doesn't contain, shows a `.skilj.toml` table or key `skilj-codegen/src/spec.rs` doesn't read, or links to a file that is gone. A change to `EventType`, `CommandType`, `Projection` or another trait a guide lists, or to the `.skilj.toml` format, therefore needs the guide updated in the same diff. A name that only a guide's own example uses goes in `scripts/agent-guides/illustrative-names.txt`. The template's `AGENTS.md` is checked once per variant of the template (below).

The template has two variants, chosen by its cargo-generate placeholder `domain` (docs/architecture.md §260): `rust`, the default, with the hand-written `src/wallet.rs`, and `toml`, with `src/wallet.skilj.toml`, a `build.rs` and `src/wallet/mod.rs`. The scripts that build the template generate it with cargo-generate (`scripts/template-generate.sh`; install it with `cargo install cargo-generate --locked --version 0.23.14`) and take `--domain rust|toml`. After a change to the template, run `scripts/check-template.sh` for both.

`scripts/agent-guides/eval/check-solutions.sh` applies the reference solution of every evaluation task in `scripts/agent-guides/eval/tasks/` to a generated project, on each variant the task runs on (`eval_variants` in `lib.sh`), and runs `check.sh` on it (`--no-run` skips starting its server; `--only` and `--variant` narrow it; `temporal-activity` runs Temporal in Docker, `temporalio/temporal:1.5.0`). When one stops applying or passing, fix the guide or the solution, and record it again with `scripts/agent-guides/eval/record-solution.sh <task> <project> [--variant toml]`, which writes `solutions/<task>.patch` or `solutions/<task>.toml.patch` (docs/agent-guidance.md, docs/architecture.md §257, §260). The scripts take a lock with `flock`, so they need Linux. After changing the evaluation scripts:

```sh
node --test scripts/agent-guides/eval/summarize.test.mjs
python3 -m unittest scripts/agent-guides/eval/test_compare_import.py
node scripts/agent-guides/eval/summarize.mjs --check
```

`run.sh` and `suite.sh` with `claude` or `codex` cost an agent session per task and are run by hand; the free harness agents `none` and `reference` test the pipeline. Their result records go in `scripts/agent-guides/eval/results/` and docs/agent-guidance.md's scoreboard (`summarize.mjs --write`), committed together; point `SKILJ_EVAL_RESULTS` elsewhere for a run that isn't to be committed.

## Panic analysis (CGA)

The blocking CI check analyzes `skilj-core` with a pinned [Call Graph Analyzer](https://github.com/OpenDevicePartnership/cga), pinned nightly, and a checked-in compatibility patch. Run:

```sh
node scripts/cga/check.mjs
node --test scripts/cga/check.test.mjs
```

The baseline compares finding identities and occurrence counts, so removing one finding cannot offset an unrelated new one. After an intended reduction, run `node scripts/cga/check.mjs --record` and review `scripts/cga/baseline.json`'s diff. Compiler failures and new analysis gaps (code CGA leaves out of the call graph, printed by the compatibility patch) fail the check. Tool/config changes require an explicit baseline update.

Coverage is partial: `dyn Trait` calls reach no impl for a generic type (tracked as analysis gaps), and GraphQL, REST, and other crates are outside the initial baseline. This does not establish that requests cannot panic. See `scripts/cga/README.md` for coverage, setup, artifacts, the compatibility patch, the workspace panic-lint policy (`unwrap_used`, `string_slice`, `unimplemented`, `todo`), accepted SQL-backed `i64`/`INT` arithmetic rationales, `skilj-core` `indexing_slicing` triage, and deferred non-core CGA expansion. `[profile.cga]` is release with opt-level 2; normal builds stay on stable.

## CI checks

The full CI pipeline (see `.github/workflows/ci.yml`; GitHub Actions, docs/architecture.md §222) runs these as parallel jobs. Steps 8-9 run per whole-binary test shard (`business`, `app`, `libraries`), aggregated by the required `test` check; 10-11 stay together. Coverage (15) runs on `main` and manual dispatch in its own workflow (`.github/workflows/coverage.yml`); 16 and 19 are weekly workflows:
1. actionlint — checks the workflow file itself, including shellcheck on its `run:` blocks
2. `scripts/check-section-refs.sh` — validates all "§N" citations in `docs/architecture.md`; the same job runs `node scripts/architecture-index.mjs --check` (`docs/architecture-index.md`, the index of the sections, is what the script generates from `docs/architecture.md`'s headings; after adding, removing or retitling a section, regenerate it with `--write`, docs/architecture.md §261), `node scripts/agent-guides/check.mjs`, which holds `skilj/agent-guides` to the workspace's traits, names and paths and checks the links of `llms.txt` and the index, `node scripts/agent-guides/eval/summarize.mjs --check` (docs/agent-guidance.md's scoreboard matches the committed result records), and the evaluation scripts' tests
3. `scripts/check-template.sh` — generates `templates/skilj-template` with a pinned cargo-generate and builds it against this workspace, for each variant (`--domain rust`, then `--domain toml`, docs/architecture.md §260), then runs its quickstart (embedded Postgres, a deposit accepted, an overdraft rejected, `scripts/template-quickstart.sh`) and its doctor (`scripts/template-doctor.sh`: without a database, on the quickstart's data, after an incompatible change, and next to a live and a killed server, docs/architecture.md §259); `--no-run` skips the run but not the doctor without a database. The same job runs `scripts/check-new-project-skill.sh` (what the `skilj` plugin's `skilj-new-project` skill tells an agent to run, run as written on that project, and the plugin's manifests in step with the workspace version, docs/architecture.md §252), then `scripts/check-upgrade-pair.sh` (the previous release's template on an empty database, this workspace upgrading it with its data intact, the previous release then refusing the upgraded database; it fetches the previous release's tag, docs/architecture.md §249), then (`agent-guide-solutions`, its own job, with Docker for Temporal) `scripts/agent-guides/eval/check-solutions.sh`: the generated project finds the agent guides, and the reference solution of each evaluation task applies, passes and answers over REST
4. `scripts/check-federation-composition.sh` — composes the recorded federation descriptions with Apollo's and Hive's composition
5. `cargo fmt --all -- --check`
6. `cargo deny check` — RustSec advisories, licenses, banned crates and sources, per `deny.toml`
7. `cargo +1.95 check --workspace --lib --bins` — the declared minimum supported Rust version (`rust-version` in `Cargo.toml`) still builds
8. `scripts/ci-test.sh --setup-only` — settles the CI job's Postgres before the long build, preferring the `services:` container and falling back to one inside the job's own container
9. `CI_TEST_GROUP=<group> bash scripts/ci-test.sh --build-only`, then `scripts/ci-pull-images.sh` (the container tests' images, from Google's mirror of Docker Hub, so Docker Hub's pull limit can't skip them; a new image a test names goes in its list, which `scripts/ci.test.mjs` checks), then `scripts/ci-test.sh` with the same group — `cargo test --workspace -- --nocapture` against that database, plus the guard that fails the build if any test skipped (Postgres, brokers or Temporal)
10. `cargo clippy --workspace --all-targets -- -D warnings`
11. `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
12. `scripts/check-spec.sh` — `allium check` on `specs/skilj.allium`: fails on an error, or on more warnings than the script's `MAX_WARNINGS` (a ratchet; lower it when a warning is fixed)
13. `cargo machete` — no unused dependency; one kept on purpose goes in the crate's `[package.metadata.cargo-machete] ignored` with its reason
14. `cargo semver-checks` on the library crates against their latest release, pull requests only. Blocking: a breaking change fails it until the minor version is bumped in the same diff. A crate not yet on crates.io has no baseline and fails the whole job, so it goes in the step's `--exclude` until its first release (`skilj-mcp` for now)
15. `cargo llvm-cov` — on pushes to `main` and manual workflow dispatch, line coverage of the full test run, in the job summary and as an lcov artifact. Informational (`continue-on-error`), no threshold
16. `cargo mutants` — weekly (`.github/workflows/mutants.yml`), on the access trail and the `*_with_trail` writers against the `access_trail` tests. Surviving mutants are listed in the job summary. Informational
17. `scripts/check-template-docker.sh` — builds `templates/skilj-template`'s Dockerfile against this workspace and starts the image, for both variants (its own job, needs Docker)
18. `node scripts/cga/check.mjs` — pinned partial `skilj-core` panic analysis; fails on new findings, new analysis gaps, or analyzer failures. Its Node.js regression tests run in the same job.
19. `node scripts/bench/compare.mjs` — weekly and on manual dispatch (`.github/workflows/benchmarks.yml`), a representative set of the `#[ignore]`d benchmarks on a baseline and a candidate commit, against a durable Postgres 19.0 with fixed settings. Fails when a run skips, crashes, loses a workload or a sample, or runs non-durable; throughput deltas are informational. See docs/performance.md, "Comparing two commits". The same script also compares the checkout on two Postgres servers, by hand or on manual dispatch with `mode` `servers`, where the workflow pulls the images first (`--baseline-image`/`--candidate-image`, local images it starts and removes and never pulls itself; or `SKILJ_BENCH_BASELINE_URL`/`SKILJ_BENCH_CANDIDATE_URL`), with the server's WAL, heap-fetch and lock statistics per scenario (docs/performance.md, "Comparing two Postgres servers"; the PostgreSQL 18 and 19 report is `docs/benchmarks/postgres-18-vs-19/summary.md`; its raw records, logs and plans are not kept, its README gives the command that writes them again)
20. `scripts/check-architecture.sh` — [Atlas](https://github.com/flowerornament/atlas), pinned to a commit, checks the change against `.config/architecture.toml`: the crate graph, files over their size, module names in more than one place, public surface per crate and module-header citations. The numbers there are ratchets: a change that fixes one lowers it in the same diff, and raising one says why. Informational (`continue-on-error`) for now. Atlas expands no macro and evaluates no `#[cfg]`
21. `node scripts/docs-site/build.mjs` — builds the documentation site with the pinned mdBook (docs/architecture.md §267), after its tests: every doc in `scripts/docs-site/SUMMARY.md` or `exclude.txt`, every link and anchor resolving, no mdBook warning. Builds main's version only; the `Docs` workflow (`.github/workflows/docs.yml`) builds every version and deploys it to Cloudflare on a release tag and on main

Run `node --test scripts/ci.test.mjs scripts/cga/check.test.mjs scripts/agent-guides/check.test.mjs scripts/bench/compare.test.mjs scripts/agent-guides/eval/summarize.test.mjs scripts/architecture-index.test.mjs scripts/docs-site/build.test.mjs scripts/docs-site/site.test.mjs` after changing CI scripts.
The CI regression suite checks that sharding covers every integration target exactly once,
preserves doctests and `skilj/local`, and still fails when a service-dependent test skips.
The required `test` check also includes focused PostgreSQL 15/18/19 compatibility jobs;
the full suite stays on 17. `CI_TEST_GROUP=postgres` selects their eight integration
binaries and requires `CI_POSTGRES_MAJOR`. These runs verify the server major and
refuse fallback servers; see docs/postgres-compatibility.md for local reproduction.
`CI_TEST_GROUP` defaults to `all` locally. `--build-only` needs no database and records timings.
Most Rust dependency caches save on `main`; semver saves within the PR because it is PR-only.
Template builds and the CGA tool binary have separate caches; see docs/architecture.md §222.
