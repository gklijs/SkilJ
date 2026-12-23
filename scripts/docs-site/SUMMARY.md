# Summary

[SkilJ documentation](index.md)

# Evaluate SkilJ

- [When to choose SkilJ](when-to-choose-skilj.md)
- [Dynamic Consistency Boundaries (DCB) in Rust on PostgreSQL](dcb-rust-postgresql.md)
- [GDPR crypto-shredding and blind-tag uniqueness in PostgreSQL](gdpr-crypto-shredding.md)
- [Scoped, auditable AI-agent writes via MCP](mcp-agent-writes.md)

# Learn the model

- [Build and test a wallet](wallet-tutorial.md)
- [Check two entities in one decision](courses-dcb.md)
- [Designing with Event Modeling HCL](event-modeling-hcl.md)
- [Bring your modeling tool](modeling-tools.md)

# Build an application

- [Validate and preview a skilj model](codegen-cli.md)
- [Authorization flows](authorization.md)
- [skilj behind an AI agent](ai-agents.md)
- [Reading events over REST](rest-event-reading.md)
- [Large payloads](large-payloads.md)
- [Pairing skilj with Temporal](temporal-integration.md)

# Operate

- [Operate a SkilJ application](deployment.md)
- [Performance and tuning](performance.md)
- [PostgreSQL compatibility](postgres-compatibility.md)
- [Environment troubleshooting](troubleshooting.md)

# Coding agents

- [Guidance for coding agents](agent-guidance.md)
- [The agent guides](agent-guides/README.md)
  - [skilj: add a type](agent-guides/skilj/SKILL.md)
    - [Event types](agent-guides/skilj/references/event-type.md)
    - [Command types](agent-guides/skilj/references/command-type.md)
    - [Projections](agent-guides/skilj/references/projection.md)
    - [Registration](agent-guides/skilj/references/registration.md)
    - [Common mistakes](agent-guides/skilj/references/common-mistakes.md)
  - [skilj-event-modeling](agent-guides/skilj-event-modeling/SKILL.md)
    - [DCB tags](agent-guides/skilj-event-modeling/references/dcb-tags.md)
    - [Output format](agent-guides/skilj-event-modeling/references/output-format.md)
    - [Event Modeling HCL](agent-guides/skilj-event-modeling/references/emhcl.md)
    - [Modeling tools](agent-guides/skilj-event-modeling/references/modeling-tools.md)
    - [Allium](agent-guides/skilj-event-modeling/references/allium.md)
  - [skilj-bootstrap](agent-guides/skilj-bootstrap/SKILL.md)
    - [Production flow](agent-guides/skilj-bootstrap/references/production-flow.md)
    - [Local development shortcut](agent-guides/skilj-bootstrap/references/local-dev-shortcut.md)
  - [skilj-uniqueness](agent-guides/skilj-uniqueness/SKILL.md)
    - [Blind tags](agent-guides/skilj-uniqueness/references/blind-tags.md)
  - [skilj-large-payloads](agent-guides/skilj-large-payloads/SKILL.md)
  - [skilj-temporal](agent-guides/skilj-temporal/SKILL.md)
  - [skilj-agents](agent-guides/skilj-agents/SKILL.md)

# Internals

- [Architecture index](architecture-index.md)
- [Architecture history](architecture.md)
- [Upgrade preflight design](upgrade-preflight-design.md)
- [Disjoint consistency boundaries (#158)](disjoint-consistency-boundaries.md)
- [PostgreSQL, UUIDs and commit batches (#158)](dcb158-postgres-experiment.md)
- [Read replicas with WAIT FOR LSN (#210)](read-replicas-wait-for-lsn.md)
- [Performance review 2026-11-08](performance-review-2026-11-08.md)
- [Security audit 2026-11-08](security-audit-2026-11-08.md)
