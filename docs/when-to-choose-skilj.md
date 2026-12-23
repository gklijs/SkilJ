# When to choose SkilJ

SkilJ is a Rust library for event-sourced applications on PostgreSQL 15–19. It
uses **Dynamic Consistency Boundaries (DCB)** instead of fixed per-aggregate
streams, generates GraphQL, REST, and opt-in MCP command surfaces from your
registered types, and builds per-subject crypto-shredding and blind-tag
uniqueness into the same Postgres database — with no separate event store or
message broker required.

Use this page to decide whether SkilJ fits your system, compare trade-offs
against common alternatives, and see what limits apply before writing code.

## Comparing the options

This table compares durable architectural properties only — no synthetic
benchmarks or moving release numbers.

| Dimension | SkilJ | `cqrs-es` | EventStoreDB / KurrentDB | Marten | DIY `axum` + `sqlx` + `async-graphql` |
| --- | --- | --- | --- | --- | --- |
| Language / runtime | Rust library | Rust library | Dedicated server with polyglot gRPC/HTTP clients | .NET (C#) library | Rust libraries |
| Storage engine | PostgreSQL 15–19 (tables + SQL) | Pluggable (`postgres-es`, others) | Custom log-structured event store engine | PostgreSQL | PostgreSQL (or any store you pick) |
| Consistency model | DCB tag-union consistency queries inside one bounded context | Fixed aggregate stream (`Aggregate` trait) | Named event streams with expected-version concurrency | Named event streams (fixed aggregate or custom stream IDs) | Whatever you design and maintain |
| Built-in API surfaces | GraphQL (optional Apollo Federation + subscriptions), REST, opt-in Streamable HTTP MCP (`POST /v1/mcp`) | Bring your own HTTP/GraphQL/MCP layer | Store gRPC/HTTP APIs; bring your own domain GraphQL/REST/MCP | Library API; bring your own HTTP/GraphQL/MCP layer | Hand-written and kept in sync yourself |
| Projections & snapshots | Built-in sync/async projections and `Snapshot`s | `Query` views and aggregate snapshots | Server-side projections; client-side read models | Built-in inline/async projections and snapshot aggregations | Hand-written and kept in sync yourself |
| Personal data erasure & unique PII | Built-in `SensitiveField` per-subject crypto-shredding, `forgetSubject`, and `BlindTag` HMAC uniqueness | Roll your own | Roll your own | Roll your own | Roll your own |
| Operational footprint | Your Rust service + PostgreSQL (bridges and S3 blobs opt-in) | Your Rust service + chosen store | Your services + separate store cluster to run and back up | Your .NET service + PostgreSQL | Your Rust service + PostgreSQL (highest bespoke code cost) |

**Choose SkilJ** when you are building a Rust service on PostgreSQL, want
multi-entity invariants checked atomically without sagas, need GDPR erasure and
uniqueness on personal data, or want scoped GraphQL, REST, and AI-agent MCP
surfaces without operating extra infrastructure.

## Low lock-in guarantees

Adopting a pre-1.0 library is easier when your data, wire protocols, and
license remain standard:

- **Standard PostgreSQL 15–19 tables and SQL.** Each bounded context lives in
  its own Postgres schema, using standard tables and SQL you can inspect, back
  up, or export with `pg_dump`. Startup performs automatic, forward-only
  upgrades; `SkiljBuilder::preflight` inspects pending changes read-only and
  `skilj::preflight::migrate` runs upgrades as a standalone step
  ([deployment guide](deployment.md#upgrade-with-a-restore-plan)). Take a
  backup before upgrading production, as there is no downgrade tool.
- **Standard wire protocols.** Clients talk GraphQL (with optional Apollo
  Federation subgraph support and live WebSocket subscriptions), REST, and
  stateless Streamable HTTP MCP at `POST /v1/mcp` — not a proprietary binary
  protocol.
- **Dual `MIT OR Apache-2.0` license.** See [`LICENSE-MIT`](../LICENSE-MIT) and
  [`LICENSE-APACHE`](../LICENSE-APACHE). No source-available or commercial
  runtime restriction applies.
- **Zero extra infrastructure beyond Postgres.** Event storage, consistency
  checking, projections, snapshots, deadlines, idempotency keys, approvals,
  and blob storage all run on Postgres. Message-broker bridges (Kafka, AMQP
  1.0, NATS JetStream), Temporal integration, and S3 blob storage
  (`skilj-blob-s3`) are opt-in crates. For local trials with no database
  installed, the `local` feature runs an embedded Postgres (new data
  directories start on 19.0.0; existing 18 ones stay on 18.6.0; see
  [local mode](postgres-compatibility.md#local-mode)).

## Deterministic coding-agent guardrails

SkilJ keeps application code verifiable whether a person or a coding agent
writes it:

- **Version-matched agent guides.** Seven task skills live under
  [`skilj/agent-guides/`](../skilj/agent-guides/README.md) and ship inside the
  `skilj` crate itself, so an agent always reads guidance matching the exact
  dependency version. `scripts/agent-guides/check.mjs` checks those guides
  against the workspace's traits, names, `.skilj.toml` keys, and error codes
  ([agent guidance](agent-guidance.md)).
- **Static pre-startup checks (`doctor`).** Generated projects include a
  `doctor` binary (`templates/skilj-template/src/bin/doctor.rs`), invoked as
  `cargo run --bin doctor` inside the generated project (it is not a binary in
  the `skilj` workspace root, the same way the template's `mcp` binary is
  scoped). Built on `skilj::doctor::run` and `SkiljBuilder::doctor`, it runs
  the same pre-startup configuration checks `SkiljBuilder::build` uses
  internally — plus read-only database checks wrapping
  `SkiljBuilder::preflight` — reporting every problem at once with stable codes
  from [`skilj/src/error_codes.md`](../skilj/src/error_codes.md) and matching
  guide pointers.
- **Pure decision and projection fixtures.** `skilj-test-fixture` runs
  `command::GivenEvents` and `projection::GivenEvents` directly against your
  `CommandType::decide()` and `Projection::project()` functions with no
  database and no HTTP server, while `skilj_test_fixture::corrections` tests
  retraction/uniqueness races against real Postgres.
- **Declarative `.skilj.toml` and Event Modeling import.** `skilj-codegen`
  validates `.skilj.toml` specs (`skilj-codegen check`) and imports bounded
  contexts from Event Modeling HCL (supported; see
  [Event Modeling HCL](event-modeling-hcl.md)) as well as Event Modeling JSON
  and `.evml` (experimental; see [modeling tools](modeling-tools.md)).
  Generated files cover flat required payloads, tags, sensitive fields, blind
  tags, blobs, and queries; `decide_*` functions, projections, snapshots,
  scheduling, approvals, and `Option`/nested/enum fields stay hand-written
  Rust.

## When not to choose SkilJ

Do not pick SkilJ if any of these are hard requirements:

- **You cannot or will not run PostgreSQL.** SkilJ is Postgres-only by design
  (PostgreSQL 15–19; the schema uses `UNIQUE NULLS NOT DISTINCT`, added in 15;
  see [PostgreSQL compatibility](postgres-compatibility.md)).
- **A single bounded context needs thousands of sustained commands per
  second.** Commands in one bounded context are serialized through one row
  lock with group-commit batching. Measured single-caller and hot-key rates are
  in the hundreds per second per context (reaching the low thousands per
  second only for spread keys — 404 commands/s with 1 caller, 3,100 with 80 —
  or no-history commands via `QueryItemMapping::nothing()` — 2,500–5,000 from
  8 callers up — under high concurrency in in-process benchmarks without
  fsync), while separate bounded contexts scale independently. See
  [performance and tuning](performance.md) for durable fsync and networked
  numbers.
- **You want classic aggregates or a polyglot direct-append event store.**
  Services in other languages reach SkilJ over GraphQL, REST, MCP, or the
  Kafka, AMQP 1.0, NATS JetStream, and Temporal bridges rather than writing to
  SkilJ's tables directly.
- **You need a 1.0 stability guarantee or commercial vendor support.** SkilJ
  is pre-1.0 and maintained by one person. It follows Cargo-style semver on
  `0.x`, marks library public enums `#[non_exhaustive]`, and enforces MSRV
  1.95 in CI, with no vendor SLA or LTS branch.
- **You require an independent third-party security audit.** The design has
  gone through internal review rounds documented in
  [`docs/architecture.md`](architecture.md), but has had no independent
  third-party audit. Only the latest release receives security fixes
  ([`SECURITY.md`](../SECURITY.md)).

## Deep-dive guides

Evaluate the three core problems SkilJ is built to solve:

- [Dynamic Consistency Boundaries (DCB) in Rust on PostgreSQL](dcb-rust-postgresql.md) — check multi-entity invariants atomically in one bounded context without sagas, with contention limits and verified Rust and `.skilj.toml` snippets.
- [GDPR crypto-shredding and blind-tag uniqueness in Postgres](gdpr-crypto-shredding.md) — encrypt personal data per subject, erase it with `forgetSubject`, and enforce uniqueness with HMAC-SHA256 blind tags.
- [Scoped, auditable AI-agent writes via MCP](mcp-agent-writes.md) — expose opt-in commands as MCP tools with rejection kinds, idempotency keys, human approval, and honest provenance boundaries.

Related operational references: [performance and tuning](performance.md),
[deployment and upgrades](deployment.md),
[PostgreSQL compatibility](postgres-compatibility.md),
[agent guidance](agent-guidance.md), and
[Event Modeling HCL](event-modeling-hcl.md).
