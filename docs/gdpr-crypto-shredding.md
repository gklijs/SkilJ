# GDPR crypto-shredding and blind-tag uniqueness in PostgreSQL

Event-sourced systems face a direct tension under GDPR right-to-erasure rules:
the log is append-only, yet personal data such as an email address must be
erasable — and often must also stay unique across customers. SkilJ handles
both inside PostgreSQL without rewriting payloads or storing personal data in
plain tags.

For the full operational workflow and error table, see the
[`skilj-uniqueness` agent guide](../skilj/agent-guides/skilj-uniqueness/SKILL.md)
and [authorization flows](authorization.md).

## Why plain tags conflict with personal data

Plain tags (`TagMapping::new`) store values in the clear in `events.tags`,
`event_tags`, `commands.consistency_tags`, the event cache, and API responses.
Registration therefore refuses a plain tag on any sensitive field
(`sensitive_field_tag_overlap`; `tag_on_sensitive_field` in `skilj-codegen`).

To keep uniqueness as an ordinary DCB consistency query without leaking
personal data, SkilJ separates two mechanisms:

1. **Per-subject payload encryption (`SensitiveField`).**
   `SensitiveField::new("email", "customer", "customer_id")` encrypts `email`
   under a data key owned by the `customer` identified by `customer_id`,
   wrapped by a configured `KeyProvider` (such as `VaultTransitProvider` or
   `KeyFileProvider`).
2. **Keyed, normalized blind tags (`BlindTag`).**
   `TagMapping::blind::<CustomerEmail>("email")` tags events and commands with
   `HMAC-SHA256(derived_key, normalize(value))` instead of the address itself.

## What `forgetSubject` erases and destroys

When an Admin calls `forgetSubject` for a subject in a bounded context
([`specs/skilj.allium`](../specs/skilj.allium),
[`docs/architecture.md` §91](architecture.md#forget-subject-parked-deliveries),
[§132](architecture.md#forget-subject-deadlines),
[§205](architecture.md#blind-tags),
[§221](architecture.md#forgotten-proposals),
[§239](architecture.md#blob-references)):

- **Events and commands.** Destroying the subject's data key makes every
  sensitive payload field encrypted under it unreadable.
- **Blind tags (`BlindErasure::with_subject`).** In one transaction before the
  data key is destroyed, SkilJ strips the blind hash from `events.tags`,
  `event_tags`, `commands.consistency_tags`, and `consistency_query` items, and
  bumps the registrations generation so event caches refill. The freed value
  can then be registered again.
- **Pending command proposals.** Proposals naming the subject move to
  `forgotten` (approving fails with `command_proposal_subject_forgotten`).
- **Pending deadlines and parked deliveries.** Copies holding sensitive data
  are erased before key destruction; parked deliveries are swept again right
  after destruction commits, serialized against REST park writes via
  `FOR SHARE` on `encryption_keys`.
- **Encrypted blobs (Postgres or S3).** Blobs declared with
  `BlobField::with_subject` — stored in Postgres or
  `skilj_blob_s3::S3BlobStore` — are marked `deleted` immediately, and
  background collection removes their bytes asynchronously (at most about
  60 seconds later; see [large payloads](large-payloads.md)).

## Blind-tag properties and limits

Each `BlindTag` implements `TAG_KEY`, `NORMALIZER_VERSION`, `ERASURE`, and
`normalize`:

- **Separate derived keys.** Each `(bounded_context, tag_key)` gets its own
  HMAC key derived via HKDF-SHA256 from `BlindIndexKey`, kept separate from the
  encryption master key. The same email hashes differently across bounded
  contexts.
- **Ready-made normalizers.** `normalize::email` (trim, lowercase; no Gmail
  dot or `+` folding) and `normalize::compact_uppercase` (remove spaces,
  uppercase) cover common cases; custom `normalize` functions can also mix in
  an application pepper.
- **Erasure choice.** `BlindErasure::with_subject("customer")` removes the
  hash on `forgetSubject` (requiring the plain `customer` tag on every type
  carrying the blind tag). `BlindErasure::Keep` retains the hash so banned or
  one-time values stay taken — note that a kept hash remains **pseudonymous
  personal data** and requires a retention justification.
- **Startup checks and rotation.** SkilJ stores a fingerprint of each derived
  key and refuses to start on a mismatch (`blind_index_key_changed`). Rotate
  with `previous_blind_index_keys` (rewrapping stored hashes without needing
  plaintext; prior backups remain exposed). Changing `NORMALIZER_VERSION` is
  refused at startup (`blind_normalizer_changed`).
- **Authorized plaintext lookup.** Clients cannot compute the hash. GraphQL
  `TagInput` accepts `plaintext: true`, which requires `can_read_sensitive` on
  an Admin-level grant (`blind_tag_lookup_not_granted` otherwise).
- **One bounded context.** Blind tags do not cross bounded contexts; give a
  cross-context uniqueness rule its own registry bounded context.

## Decrypted history in `decide()` and retractions

`CommandType::decide()` receives **decrypted copies** of earlier events
matched by its consistency query. If a read hits an event whose subject was
forgotten, it fails with `sensitive_history_unavailable`. Even with decrypted
copies available, uniqueness rules should decide on *which events matched*
(never by comparing field values).

To correct a mistyped unique value without losing history, enable
`.retractions()` and emit `skilj::retraction::retract`
([§235](architecture.md#retractions)): the store copies the old event's tags
onto `EventRetracted`, freeing the old value even when blind. A retraction
**does not erase** — `forgetSubject` does — and its `reason` is stored in the
clear, so never put personal data in it.

## Minimal Rust snippet

Matching `skilj-core/src/plugin/mod.rs` and the annotated guide in
[`skilj/agent-guides/skilj-uniqueness/references/blind-tags.md`](../skilj/agent-guides/skilj-uniqueness/references/blind-tags.md):

```rust
use skilj::{auto_register, normalize, BlindErasure, BlindTag, CommandType, EventType};
use skilj_core::shared::{CommandDecision, EventSpec, QueryItemMapping, SensitiveField, TagMapping};

pub struct CustomerEmail;

#[auto_register(BOUNDED_CONTEXT)]
impl BlindTag for CustomerEmail {
    const TAG_KEY: &'static str = "email";
    const NORMALIZER_VERSION: u32 = 1;
    const ERASURE: BlindErasure = BlindErasure::with_subject("customer");
    fn normalize(value: &str) -> String {
        normalize::email(value)
    }
}

fn customer() -> TagMapping {
    TagMapping::new("customer", "customer_id")
}
fn email(field: &str) -> TagMapping {
    TagMapping::blind::<CustomerEmail>(field)
}
fn encrypted(field: &str) -> SensitiveField {
    SensitiveField::new(field, "customer", "customer_id")
}

// On EmailClaimed, EmailReleased, and RegisterCustomer:
// tag_mappings() -> vec![customer(), email("email")]
// sensitive_fields() -> vec![encrypted("email")]
//
// RegisterCustomer::consistency_query():
fn latest_claim_or_release() -> Vec<QueryItemMapping> {
    vec![QueryItemMapping::types(&["EmailClaimed", "EmailReleased"])
        .tagged(vec![email("email")])
        .latest()]
}
```

## Equivalent `.skilj.toml` declaration

Adapted from [`skilj-demo/tests/customers.skilj.toml`](../skilj-demo/tests/customers.skilj.toml)
(`decide_*` stays hand-written Rust):

```toml
bounded_context = "customers"

[[blind_tag]]
name = "CustomerEmail"
key = "email"
normalize = "email"
erasure = "with_subject"
subject = "customer"

[[event_type]]
name = "EmailClaimed"
fields = [
    { name = "customer_id", type = "string" },
    { name = "email", type = "string" },
]
tags = { customer = "customer_id", email = "email" }
sensitive = [{ field = "email", subject_key = "customer", subject_field = "customer_id" }]

[[event_type]]
name = "EmailReleased"
fields = [
    { name = "customer_id", type = "string" },
    { name = "email", type = "string" },
]
tags = { customer = "customer_id", email = "email" }
sensitive = [{ field = "email", subject_key = "customer", subject_field = "customer_id" }]

[[command_type]]
name = "RegisterCustomer"
fields = [
    { name = "customer_id", type = "string" },
    { name = "email", type = "string" },
]
tags = { customer = "customer_id", email = "email" }
sensitive = [{ field = "email", subject_key = "customer", subject_field = "customer_id" }]

[[command_type.query]]
event_types = ["EmailClaimed", "EmailReleased"]
tags = ["email"]
latest = 1
```

## Further reading

- [`skilj-uniqueness` agent guide](../skilj/agent-guides/skilj-uniqueness/SKILL.md) — key rotation, normalizer rules, retractions, and the full blind-tag error table.
- [Authorization flows](authorization.md) — grants, `can_read_sensitive`, and field-level protection.
- [Large payloads](large-payloads.md) — encrypted blobs in Postgres or S3 and their erasure lifecycle.
