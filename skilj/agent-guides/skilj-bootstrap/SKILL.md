---
name: skilj-bootstrap
description: >
  Create a brand-new skilj bounded context and get it to the point
  where a process's own reconciliation loop can actually register
  EventType/CommandType/Projection types onto it - superadmin bootstrap,
  addBoundedContext, granting the reconciliation Role Admin access, and
  the #1 gotcha (a bounded context with no grant is skipped with a
  warning, not an error). Triggers on "create a new bounded context", "set up
  skilj from scratch", "bootstrap the superadmin", "why is my
  bounded context/type not being registered", or "ReconciliationReport
  shows skipped_no_access". Do NOT use for adding a type to a bounded
  context that already has admin access sorted out - that's the `skilj`
  skill. Do NOT use for the GraphQL/REST wire contract itself, IdP login
  UI, or skilj-tui - those are skilj's own implementation, not this
  bootstrapping sequence.
---

# skilj-bootstrap

A freshly created `BoundedContext` is inert on purpose - `AddBoundedContext`
grants nobody access to it, deliberately, not an oversight (see
`docs/architecture.md` §1.5). Getting from "nothing exists yet" to "my
process's own `.reconciliation_role(...)` can register types onto it"
needs a handful of steps in a specific order, over a surface the
`skilj` skill doesn't cover at all.

## The one thing every mistake here comes back to

**Reconciliation never bypasses access control.** `.reconciliation_role(external_subject)`
names a real, pre-existing `Role`, looked up directly at startup (no
JWT - this is an internal process, not a request). It then calls
`RegisterEventType`/`RegisterCommandType`/`RegisterProjection` exactly
as if that Role's own `RoleAccessMapping` were being used by a human
admin over GraphQL - because it is the same rule, the same grant, just
automated. **A bounded context that Role has no `Admin`-level grant on
is skipped for that pass, not an error** - it shows up in
`ReconciliationReport.skipped_no_access`, skilj logs a warning per
skipped registration (`code=skipped_no_access`, with a `hint` and this
section as its `guide`), and `.build()` still succeeds. If your types
"aren't registering" and nothing looks wrong in your
`EventType`/`CommandType` code, check that list first, before anything
else. A registration is skipped when:

- the bounded context doesn't exist (yet);
- the reconciliation role has no active, unscoped `Admin` grant on it -
  an owner-scoped grant (`scope` set) is skipped too. For a blind-index
  key rotation, an `Admin` grant on the tenant's template works as well;
- for a projection, an event type it consumes isn't registered in the
  bounded context.

## Two paths - pick based on what you're building

- **A real deployment** → [references/production-flow.md](references/production-flow.md):
  claim the once-only bootstrap secret to create a superadmin, then
  everything else happens over the GraphQL admin console
  (`addBoundedContext`, `createRole`, `grantRoleAccessMapping`) - a
  human or an automated setup script acting as that superadmin, not
  application code.
- **A demo, a test, or local dev** → [references/local-dev-shortcut.md](references/local-dev-shortcut.md):
  `skilj::dev::seed_admin` creates the bounded contexts and a `Role` with
  Admin access to them, the shortcut `skilj-demo/src/bin/server.rs` and a
  project generated from skilj-template take. Convenient, not the
  production flow - a real deployment doesn't have code that creates
  Roles and grants.

Both paths end at the same place: a `Role` with an `Admin`-level
`RoleAccessMapping` on the bounded context, ready to be named in
`.reconciliation_role(that_role.external_subject)`.

## After the grant exists

```rust
let (skilj, report) = Skilj::builder(database_url)
    .bounded_context("banking")
    .auto_register() // or .event_type::<T>()/.command_type::<T>()/.projection::<T>() by hand
    .reconciliation_role(external_subject)
    .identity_provider(idp_config) // only if GraphQL Role-auth is needed - see below
    .build()
    .await?;

assert!(report.skipped_no_access.is_empty(), "check the grant actually landed");
```

This is where the `skilj` skill picks up - which trait to implement for
a new `EventType`/`CommandType`/`Projection`, `#[auto_register]`, and
what a rejected registration's error actually means.

## In a project generated from skilj-template

The template splits that builder call so its `doctor` binary checks
exactly what the server starts with (`docs/architecture.md` §259):

- `src/lib.rs` holds `BOUNDED_CONTEXTS`, every bounded context the
  application uses. The server gives it to `seed_admin`, which creates
  them and grants its role Admin, and `cargo run --bin doctor` reports a
  registration in any other bounded context as `skipped_no_access`. A new
  bounded context's name goes there.
- `src/lib.rs`'s `configure(setup, builder)` adds everything besides the
  types: `.key_provider(...)`, `.blind_index_key(...)`,
  `.identity_provider(...)`. Both `src/bin/server.rs` and
  `src/bin/doctor.rs` call it, with a `skilj::dev::Setup` saying where they
  run: `setup.local_data_dir` is local mode's data directory, where key
  files go, and `setup.create_key_files` is `false` for doctor, which
  writes nothing.
- So a key read from a file never creates the file when
  `create_key_files` is false: `KeyFileProvider::open_without_creating`
  instead of `KeyFileProvider::open` (it holds a fresh key in memory, and
  stored data keys are then refused as they would be for a new file), and
  a missing blind index key file is made in memory only, never written.
- The template comes in two variants, chosen at generation with
  `--define domain=rust` (the default) or `--define domain=toml`: `rust`
  hand-writes the `wallet` bounded context in `src/wallet.rs`; `toml`
  declares its event and command types in `src/wallet.skilj.toml`, from
  which `build.rs` generates them, with the `decide_*` functions and the
  projection in `src/wallet/mod.rs`. A new
  bounded context in the `toml` variant is a new `src/<name>.skilj.toml`,
  one more `generate(...)` line in `build.rs`, and a module that includes
  the generated file, as `src/wallet/mod.rs` does; or a hand-written
  module, in either variant.

Run `cargo run --bin doctor` after a change, and
`cargo run --bin doctor -- --local` with the server stopped before
starting it (the `skilj` skill's "Doctor" section says how to read it).

A local-mode server that was killed can leave its Postgres running. The
next start then fails without stopping it - local mode never stops a
server it didn't start - and its error gives the command that stops it,
`<postgres bin>/pg_ctl stop -D <data directory>`. Run that, then start
again.

## Keys the builder needs before the first deploy

- `.key_provider(...)` when any type has `sensitive_fields()` - where the
  encryption master key lives (`docs/architecture.md` §230). Without one,
  writing a sensitive payload is refused with
  `encryption_master_key_not_configured`.
  - Production: `VaultTransitProvider::from_env("skilj")` (reads `VAULT_ADDR`
    and `VAULT_TOKEN` or `VAULT_TOKEN_FILE`), a Vault or OpenBao Transit key
    created with `vault write -f transit/keys/skilj`. The key never enters
    the process.
  - Local / quick start: `KeyFileProvider::open(path)` - a key file skilj
    creates on first use; with local mode, `skilj::local::key_file(&data_dir)`
    puts it next to the data. Losing the file loses every sensitive field.
    Where nothing may be written (`doctor`),
    `KeyFileProvider::open_without_creating(path)`.
  - Rotation: `.master_key_rotation(MasterKeyRotation::new().every(..).retire_after(..))`
    for a schedule, and the superadmin mutation
    `rotateMasterKey(boundedContext: "..", retireImmediately: true)` for a
    leak (without `boundedContext`, the shared default key). Each instance
    rewraps the data keys in the background and retires the old version at
    the provider after the grace period (30 days by default) - then it no
    longer unwraps anything, a backup taken before included.
  - A bounded context's own key: `assignMasterKey(boundedContext: "..",
    key: "tenant-a", create: true)` - isolated from the others, rotated on
    its own, and deleted at the provider after the grace period once its
    context is deleted (erasing it). Without `create`, an existing key (a
    customer's) is used and only let go of, never deleted. The Vault token
    then needs the same rights on those keys, plus `create`/`delete` for
    keys skilj creates.
  - Everything is recorded as events in the `admin` context
    (`EncryptionMasterKeyRotated`, `EncryptionDataKeysRewrapped`,
    `EncryptionMasterKeyRetired`, `EncryptionKeyAssigned`,
    `EncryptionKeyDeleted`); `masterKeys` shows where each key stands.
  - Upgrading data from before key providers: also configure
    `.legacy_encryption_master_key(EncryptionMasterKey::from_bytes(old))`
    until the background task has moved those data keys to the provider;
    startup refuses without it (`encryption_legacy_master_key_required`).
- `.blind_index_key(...)`, a `[u8; 32]` identical on every instance, when
  any `BlindTag` is declared (a uniqueness rule on personal data) -
  `build()` refuses a `BlindTag` without it, and an instance missing the
  `BlindTag` refuses those commands with `blind_tag_not_declared`. Startup
  refuses a key other than the one already used (`blind_index_key_changed`);
  a leaked one is rotated with `previous_blind_index_keys`. The
  `skilj-uniqueness` skill covers it.

## `.identity_provider(...)` is a separate axis, easy to conflate with the above

Granting a Role `Admin` access via `RoleAccessMapping` is *authorization*
- what that Role can do once identified. `.identity_provider(IdpConfig::new(jwks_url, issuer, audience, algorithm))`
is *authentication* - how a GraphQL caller's bearer JWT gets verified
into a `Role` at all. Omitting it entirely still lets `.build()` and
`createSuperadmin` work (that one mutation has no Role-based actor
behind it), but no other GraphQL resolver can ever authenticate anyone
- there's no bearer JWT that would resolve to a verified subject
without a configured IdP to verify it against. REST tokens
(`CommandToken`/`EventReadToken`/etc.) are unaffected either way - they
carry their own `id.secret` credential, not a JWT.

`audience` is required: the `aud` value the IdP puts in tokens issued for
this deployment (usually its client id there). A token without a matching
`aud` - including one the same IdP issued to a different application - is
rejected with `JwtVerificationFailed`. If users reach skilj through more
than one client registration, add each with
`.with_additional_audience(...)`.
