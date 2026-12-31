# Common mistakes and what they actually mean

Every error below is a real `skilj_core::error::Error`/
`skilj_core::event_store::Error` variant - not paraphrased, taken
directly from `skilj-core/src/event_store/mod.rs`/`error.rs`. Each
entry shows the variant and, in parentheses, the code it surfaces as in
a GraphQL error's `extensions.code` and a REST error body's `code` - the
literal code, which `skilj/src/error_codes.md` lists with every other.
Most also carry a `hint` and a `guide` next to the code; for the
registration and submission errors here the guide is the `skilj` skill's
"If a registration or a submission gets rejected", which links to this
page.

## At registration time

**`InvalidSchema`** (`invalid_schema`) - the derived JSON Schema itself isn't well-formed.
Almost never happens by hand (it's `schemars`-derived, not hand-written)
- if you see this, check the `Payload`/`State` struct actually derives
`JsonSchema` and doesn't use a type `schemars` can't represent.

**`InvalidTagMapping`** (`invalid_tag_mapping`) / **`InvalidSensitiveField`**
(`invalid_sensitive_field`) - a `TagMapping`/
`SensitiveField`'s `field` (or `subject_field`) names something the
schema doesn't declare, or something that isn't a scalar/list-of-scalar
leaf (a nested object, an array of objects, or more than one level of
dotted nesting). Fix: check the exact field name against the `Payload`
struct's own field names (typos are the usual cause), and check it's
actually a leaf - see `event-type.md`'s "field shape rule" section for
exactly what's allowed.

**`SensitiveFieldTagOverlap`** (`sensitive_field_tag_overlap`) - the same `field` appears in both
`tag_mappings()` and `sensitive_fields()` on the same type. Tag the
*subject* field instead if you need both an indexed tag and an
encrypted field pointing at the same conceptual subject. If the point
was to match on the sensitive value itself (a uniqueness check on an
email address), make the mapping blind - `TagMapping::blind::<B>` with a
`BlindTag` declaring the key; see the `skilj-uniqueness` skill.

**`InvalidBlindTagMapping`** (`invalid_blind_tag_mapping`) - a blind mapping's key is the type's
`owner_tag_key`, or the type is scheduled (`system_triggered_allowed`).
An owner is compared with a grant's plain scope, so tag it plainly.

**`BlindTagMismatch`** (`blind_tag_mismatch`) / **`BlindTagKeyInUse`**
(`blind_tag_key_in_use`) / **`BlindNormalizerChanged`**
(`blind_normalizer_changed`) - a tag key's blindness or normalizer
disagrees with what the bounded context stores: blind here and plain on
another type, made blind while a registered type maps it plainly, or a
`BlindTag::NORMALIZER_VERSION` other than the stored one. The
`skilj-uniqueness` skill's error table has the fixes.

**`InvalidOwnerTagKey`** (`invalid_owner_tag_key`) - `owner_tag_key()` names a key that isn't one
of the type's own `tag_mappings()` keys. Map the owner field as a tag
first.

**`InvalidPrivateField`** (`invalid_private_field`) - a `PrivateField` names a field the schema
doesn't declare, or its `capability`/`addressee_field` doesn't fit its
`kind`: `Capability` needs `capability`, `Addressed` needs
`addressee_field`, and neither is set otherwise.

**`InvalidBlobField`** (`invalid_blob_field`) - a blob field that's empty, declared twice, not in
the schema, has half a subject, overlaps a sensitive field, or changes or
drops an existing subject. See the `skilj-large-payloads` skill.

**`SchemaIncompatible`** (`schema_incompatible`) - re-registering an existing type with a schema
change that would break an existing reader: a field removed, an existing
field tightened from optional to required, or a field's type changed.
Fix: add new fields as `Option<T>`, never remove, narrow, or retype an
existing one. If you need a genuine reshape (rename a field, change its
type, split/merge fields) rather than an additive change, that's not
something a schema revision can express at all. The options (reasoning
in docs/architecture.md §33) are: a new,
differently-named type; a custom serde `Deserialize`; reshaping inside
`Projection::project()`; or `skilj_core::plugin::upcast_payload`/
`UpcastStep`, sugar for branching on `event.metadata.version` inside a
hand-written `BoundedContextEvent::try_from_event` to interpret an old
payload differently without a new registered type at all.

Not this error: an *older* version of the application starting after a
newer one registered the type (a restart mid-rollout, or a rollback).
When the stored registration is a valid evolution of the one this
process declares, startup keeps the stored one and lists the type in
`ReconciliationReport::kept_newer` instead of failing. The explicit
`registerEventType`/`registerCommandType` mutations still refuse it.
Likewise startup never *removes* a sensitive field, private field, owner
tag key, or a projection's `requires_capability` that the stored
registration has (reported in `ReconciliationReport::kept_protections`):
deleting one from your type and redeploying does not turn it off - that
takes the explicit registration mutation. When you add `ownerTagKey` to
an existing projection at runtime through a trivial `registerProjection`
call, only future folds stamp `owner`; pre-existing `projection_state`
rows keep `owner = NULL`, so scoped readers fail closed on those
instances until you run `rebuildProjection`.

**`TagMappingKeyDropped`** (`tag_mapping_key_dropped`) - re-registering with a `tag_mappings()` that
drops a `key` an earlier registration already used. A tag key, once
live, can't be un-mapped - if you need to stop tagging a field, that's
also effectively a new type.

**`MissingScheduleOrPolicy`** (`missing_schedule_or_policy`) - `EventType::system_triggered_allowed()`
returns `true` but `system_triggered_schedule()`/`missed_occurrence_policy()`
weren't both overridden. See `event-type.md`'s scheduling section - both
are required together, no default for either.

## At submission/creation time (not registration)

**`blind_tag_not_declared`** - the type maps a tag key blind, but the
process handling the request declares no `BlindTag` for it (or has no
`blind_index_key`), so it can't hash the value and refuses rather than
store it in the clear. Every instance serving the bounded context needs
the `BlindTag` and the same key; a deadline or route retries this on
another instance.

**`blind_index_key_changed`** (at startup) - a `BlindTag`'s stored key
fingerprint isn't this process's: its `blind_index_key` differs from the
one the bounded context's blind tags were hashed with. Configure the
original key. To replace a key, rotate it: the new one as
`blind_index_key`, the old one in `previous_blind_index_keys` (see the
`skilj-uniqueness` skill).

**`blind_index_key_not_configured`** - the bounded context's blind tags
were rotated to a key this process isn't configured with, or it lacks the
previous keys. Configure both on every instance; meanwhile another
instance takes the work over.

**`PayloadDoesNotMatchSchema`** (`payload_does_not_match_schema`) - the JSON payload handed to a command
submission (or a direct/external event creation) doesn't validate
against the registered schema. If this happens for a payload you
believe is correct, check the schema actually registered matches what
you expect - `schemars` output can surprise you for `Option<T>` (renders
as a type array, `["string","null"]`, not a second optional marker) and
for enums (renders via `$ref`, even for a plain unit enum).

**`UnregisteredEventType(name)`** (`unregistered_event_type`) - a `CommandType::decide()` returned
`EventSpec { event_type: "SomeName", .. }` (or a `Projection`'s
`consumed_event_types()` named it) where `"SomeName"` isn't a real,
registered `EventType::NAME` in this bounded context. Usually a typo,
or an event type added to the enum/`decide()` body but never given its
own `#[auto_register(BOUNDED_CONTEXT)] impl EventType for ...` block.

**`NoDeciderRegistered`** (`no_decider_registered`) - a command submission named a `CommandType`
that's registered in the *database* (so `RegisterCommandType` succeeded
at some point) but this particular running process never registered a
Rust `impl CommandType` for it - the process-local `CommandDispatcher`
has no `decide()` to call. Usually means the binary that's actually
serving requests is missing an `#[auto_register(...)]`'d type (or a
`.command_type::<T>()` call) that a *different* binary/process
registered into the database. Check you're editing the same binary
that's actually running.

## Not an error, but easy to miss

**Nothing registered, no error at all** - a bounded context created but
never granted access to your `reconciliation_role` registers nothing on
any deploy, every time; skilj only logs a warning per skipped
registration (`code=skipped_no_access`). Check `report.skipped_no_access`
(returned from `.build()`) rather than assuming a clean `Ok` means
everything registered - see `registration.md`. With the project's `mcp` server configured,
its `reconciliation_state` tool lists every registration startup would
skip this way, with the bounded context it is in.
