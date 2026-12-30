//! Builds the one unified GraphQL schema - see docs/architecture.md
//! §5.1. [`SchemaRegistry`] is the live, rebuildable holder of it:
//! `skilj::SkiljBuilder::build()` builds one up front and every
//! `Skilj::graphql_router()` call shares it, and
//! `skilj::cross_instance`'s dispatch loop calls
//! [`SchemaRegistry::rebuild`] whenever a `skilj_registration_changed`
//! `NOTIFY` arrives - from this process's own registration mutations
//! (every one of which also `NOTIFY`s itself, see `db::
//! notify_registration_changed`'s own doc comment) or another instance's.
//! The two cases are indistinguishable on purpose and handled
//! identically: a projection registered anywhere becomes queryable
//! everywhere, without a restart, matching `@guarantee
//! RegistrationReachesEveryInstance` in specs/skilj.allium. This also
//! fixes the same-process version of the identical gap this module used
//! to carry as a known limitation ("a projection registered after
//! `graphql_router()` was called won't gain a `ProjectionResult` member
//! until the process restarts") - multi-instance deployment was simply
//! the trigger for finally building it.

use crate::gql_types;
use crate::naming::Naming;
use crate::projection_types::{self, Visibility};
use crate::resolvers;
use crate::root_fields::{RootFieldReach, RootFieldTier};
use crate::GraphqlState;
use async_graphql::dynamic::{
    Field, Object, Schema, SchemaBuilder, Subscription, SubscriptionField, Type,
};
use skilj_core::access_control::{AccessLevel, Role};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};

/// Most per-caller schemas kept at once (one per distinct set of
/// accessible bounded contexts, held capabilities and root-field reach); past it
/// unreferenced entries are replaced using second-chance clock eviction.
const MAX_SCOPED_SCHEMAS: usize = 1024;

struct ScopedClockEntry {
    key: Visibility,
    generation: u64,
    schema: Arc<Schema>,
    referenced: AtomicBool,
}

struct ScopedClockCache {
    capacity: usize,
    index: HashMap<Visibility, usize>,
    slots: Vec<Option<ScopedClockEntry>>,
    hand: usize,
}

impl ScopedClockCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            index: HashMap::new(),
            slots: Vec::new(),
            hand: 0,
        }
    }

    fn get(&self, key: &Visibility, generation: u64) -> Option<Arc<Schema>> {
        let &idx = self.index.get(key)?;
        let entry = self.slots.get(idx)?.as_ref()?;
        if entry.generation != generation {
            return None;
        }
        entry.referenced.store(true, Ordering::Relaxed);
        Some(entry.schema.clone())
    }

    fn insert(&mut self, key: Visibility, generation: u64, schema: Arc<Schema>) {
        if self.capacity == 0 {
            return;
        }
        if let Some(&idx) = self.index.get(&key) {
            if let Some(Some(entry)) = self.slots.get_mut(idx) {
                entry.generation = generation;
                entry.schema = schema;
                entry.referenced.store(true, Ordering::Relaxed);
                return;
            }
            self.index.remove(&key);
        }
        if self.slots.len() < self.capacity {
            let idx = self.slots.len();
            self.slots.push(Some(ScopedClockEntry {
                key: key.clone(),
                generation,
                schema,
                referenced: AtomicBool::new(true),
            }));
            self.index.insert(key, idx);
            return;
        }
        let len = self.slots.len();
        if len == 0 {
            return;
        }
        let mut idx = if self.hand >= len { 0 } else { self.hand };
        let mut victim = idx;
        for _ in 0..=len {
            let next = idx.saturating_add(1);
            let wrapped = if next >= len { 0 } else { next };
            match self.slots.get(idx).and_then(Option::as_ref) {
                Some(entry) if entry.referenced.load(Ordering::Relaxed) => {
                    entry.referenced.store(false, Ordering::Relaxed);
                    idx = wrapped;
                }
                None | Some(_) => {
                    victim = idx;
                    self.hand = wrapped;
                    break;
                }
            }
        }
        if let Some(slot) = self.slots.get_mut(victim) {
            if let Some(old) = slot.replace(ScopedClockEntry {
                key: key.clone(),
                generation,
                schema,
                referenced: AtomicBool::new(true),
            }) {
                self.index.remove(&old.key);
            }
            self.index.insert(key, victim);
        }
    }

    fn clear(&mut self) {
        self.index.clear();
        self.slots.clear();
        self.hand = 0;
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.index.len()
    }
}

type ScopedInFlight =
    std::sync::Mutex<HashMap<(Visibility, u64), tokio::sync::watch::Receiver<Option<Arc<Schema>>>>>;

struct ScopedLeaderGuard<'a> {
    in_flight: &'a ScopedInFlight,
    key: (Visibility, u64),
    tx: Option<tokio::sync::watch::Sender<Option<Arc<Schema>>>>,
}

impl Drop for ScopedLeaderGuard<'_> {
    fn drop(&mut self) {
        // Remove the entry and drop `tx` without caching errors so woken
        // waiters retry cleanly instead of observing a stale failure.
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        map.remove(&self.key);
        drop(map);
        drop(self.tx.take());
    }
}

/// Holds the live schema behind an `RwLock<Arc<Schema>>`, so a request in
/// flight keeps using whichever `Arc<Schema>` it already cloned out even
/// if [`rebuild`](SchemaRegistry::rebuild) replaces the held one
/// concurrently - the lock is held only for the clone, never across
/// request handling, and a read never tears (it sees either the old schema
/// or the new one). Replaced `arc-swap`'s lock-free `ArcSwap` with `std`
/// here; nothing needed the lock-free load, only the cheap, consistent
/// snapshot.
///
/// The live schema holds every bounded context's projection types, named
/// after the bounded context. Only a superadmin is served it: anyone else
/// gets a schema built from just the bounded contexts they have access
/// to - none, for a caller with no credential - so neither introspection
/// nor a query's validation errors reveal which other bounded contexts
/// (tenants) exist (docs/architecture.md §138). Nor does it carry a root
/// field the caller can never use (§265). Those are built on demand and
/// cached per [`Visibility`] until the next rebuild.
pub struct SchemaRegistry {
    current: std::sync::RwLock<Arc<Schema>>,
    /// Bumped by every [`rebuild`](SchemaRegistry::rebuild); a scoped
    /// schema built under an older one is stale.
    generation: AtomicU64,
    scoped: std::sync::RwLock<ScopedClockCache>,
    scoped_in_flight: ScopedInFlight,
    /// The published description (docs/architecture.md §194), with the
    /// generation it was built under.
    published: std::sync::Mutex<Option<(u64, Arc<PublishedDescription>)>>,
    /// Held while the published description is built, so concurrent
    /// requests after a rebuild wait for one build instead of each
    /// making their own.
    publishing: tokio::sync::Mutex<()>,
}

/// What a router composes when `/graphql` is a federation subgraph
/// (docs/architecture.md §194), and the one-field schema that answers
/// `_service` with it.
pub struct PublishedDescription {
    /// The subgraph SDL `_service { sdl }` answers with.
    pub sdl: Arc<String>,
    /// The one-field schema that answers `_service`.
    pub service: Schema,
}

impl SchemaRegistry {
    /// Builds the initial schema - `SkiljBuilder::build()`'s own call
    /// site (`skilj/src/lib.rs`), the same "one shared, process-wide
    /// thing, constructed once in `.build()`" register
    /// `event_broadcaster`/`revocation_broadcaster`/`event_cache`
    /// already live in.
    pub async fn build(state: GraphqlState) -> skilj_core::error::Result<Self> {
        let schema = build(state, None).await?;
        Ok(Self {
            current: std::sync::RwLock::new(Arc::new(schema)),
            generation: AtomicU64::new(0),
            scoped: std::sync::RwLock::new(ScopedClockCache::new(MAX_SCOPED_SCHEMAS)),
            scoped_in_flight: Default::default(),
            published: Default::default(),
            publishing: Default::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        let schema = static_builder(&Naming::default(), false, false, RootFieldReach::All)
            .finish()
            .expect("static schema builds without database");
        Self {
            current: std::sync::RwLock::new(Arc::new(schema)),
            generation: AtomicU64::new(0),
            scoped: std::sync::RwLock::new(ScopedClockCache::new(MAX_SCOPED_SCHEMAS)),
            scoped_in_flight: Default::default(),
            published: Default::default(),
            publishing: Default::default(),
        }
    }

    /// The live schema, with every bounded context's projection types -
    /// what a superadmin is served. Requests go through
    /// [`for_caller`](SchemaRegistry::for_caller).
    pub fn current(&self) -> Arc<Schema> {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The schema `caller` is served: the full one for a superadmin,
    /// otherwise one with only the projection types of bounded contexts
    /// `caller` has an active mapping to (docs/architecture.md §138), and
    /// only the root fields it can use (§265): the admin and read ones for
    /// a caller with an active admin-level mapping on some bounded context,
    /// the read ones for any other. A caller with no credential gets every
    /// root field and no projection type.
    pub async fn for_caller(
        &self,
        state: &GraphqlState,
        caller: Option<&Role>,
    ) -> skilj_core::error::Result<Arc<Schema>> {
        let visible = match caller {
            Some(role) if role.superadmin => return Ok(self.current()),
            Some(role) => {
                let mut visible = Visibility {
                    reach: RootFieldReach::Read,
                    ..Visibility::default()
                };
                for grant in skilj_core::db::list_accessible_grants(&state.pool, &role.id).await? {
                    if grant.level == AccessLevel::Admin {
                        visible.reach = RootFieldReach::Admin;
                    }
                    let bounded_context = grant.bounded_context;
                    visible.capabilities.extend(
                        grant
                            .capabilities
                            .into_iter()
                            .map(|c| (bounded_context.clone(), c)),
                    );
                    visible.contexts.insert(bounded_context);
                }
                visible
            }
            None => Visibility::default(),
        };
        self.scoped(state, visible).await
    }

    /// The schema with only `visible`'s projection types and root fields,
    /// cached per [`Visibility`] until the next
    /// [`rebuild`](SchemaRegistry::rebuild).
    async fn scoped(
        &self,
        state: &GraphqlState,
        visible: Visibility,
    ) -> skilj_core::error::Result<Arc<Schema>> {
        self.scoped_with(visible, |v| {
            let state = state.clone();
            async move { Ok(Arc::new(build(state, Some(&v)).await?)) }
        })
        .await
    }

    async fn scoped_with<F, Fut>(
        &self,
        visible: Visibility,
        mut build_fn: F,
    ) -> skilj_core::error::Result<Arc<Schema>>
    where
        F: FnMut(Visibility) -> Fut,
        Fut: std::future::Future<Output = skilj_core::error::Result<Arc<Schema>>>,
    {
        let mut retried = false;
        loop {
            let generation = self.generation.load(Ordering::Acquire);
            if let Some(schema) = self
                .scoped
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&visible, generation)
            {
                return Ok(schema);
            }
            let key = (visible.clone(), generation);
            let coordination = {
                let mut in_flight = self
                    .scoped_in_flight
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(rx) = in_flight.get(&key) {
                    Err(rx.clone())
                } else {
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    in_flight.insert(key.clone(), rx);
                    Ok(ScopedLeaderGuard {
                        in_flight: &self.scoped_in_flight,
                        key,
                        tx: Some(tx),
                    })
                }
            };
            match coordination {
                Ok(mut guard) => {
                    // Double-check after registering in `scoped_in_flight` in
                    // case a prior leader populated the cache right before us.
                    if let Some(schema) = self
                        .scoped
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&visible, generation)
                    {
                        if let Some(tx) = guard.tx.take() {
                            let _ = tx.send(Some(schema.clone()));
                        }
                        return Ok(schema);
                    }
                    let schema = build_fn(visible.clone()).await?;
                    if self.generation.load(Ordering::Acquire) == generation {
                        self.scoped
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(visible, generation, schema.clone());
                    }
                    if let Some(tx) = guard.tx.take() {
                        let _ = tx.send(Some(schema.clone()));
                    }
                    drop(guard);
                    return Ok(schema);
                }
                Err(mut rx) => {
                    if let Some(schema) = rx.borrow().clone() {
                        return Ok(schema);
                    }
                    match rx.changed().await {
                        Ok(()) => {
                            if let Some(schema) = rx.borrow().clone() {
                                return Ok(schema);
                            }
                        }
                        Err(_) => {
                            if let Some(schema) = rx.borrow().clone() {
                                return Ok(schema);
                            }
                        }
                    }
                    if retried {
                        return build_fn(visible).await;
                    }
                    retried = true;
                }
            }
        }
    }

    /// What a router composes when `/graphql` is a federation subgraph
    /// (docs/architecture.md §194): the schema for the bounded contexts
    /// `state.federation` publishes, leaving out any made from a template
    /// (`@guarantee TenantsAreNeverPublished`) or no longer there, as
    /// federation SDL. The same for every caller, credential or not.
    /// `None` when `/graphql` isn't a subgraph. Built once per
    /// [`rebuild`](SchemaRegistry::rebuild), from the scoped schema a
    /// caller granted on exactly those bounded contexts is served.
    pub async fn published(
        &self,
        state: &GraphqlState,
    ) -> skilj_core::error::Result<Option<Arc<PublishedDescription>>> {
        let Some(options) = &state.federation else {
            return Ok(None);
        };
        let cached = |generation| {
            self.published
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .filter(|(built_at, _)| *built_at == generation)
                .map(|(_, published)| published.clone())
        };
        let generation = self.generation.load(Ordering::Acquire);
        if let Some(published) = cached(generation) {
            return Ok(Some(published));
        }
        let _building = self.publishing.lock().await;
        let generation = self.generation.load(Ordering::Acquire);
        if let Some(published) = cached(generation) {
            return Ok(Some(published));
        }
        // Nobody is asked for a capability here: a projection requiring
        // one is not published.
        let visible = Visibility {
            contexts: skilj_core::db::list_bounded_contexts(&state.pool)
                .await?
                .into_iter()
                .filter(|bc| bc.template.is_none() && options.published().contains(&bc.name))
                .map(|bc| bc.name)
                .collect(),
            capabilities: BTreeSet::new(),
            // Every root field: federation marks the unpublished ones
            // `@inaccessible` instead of leaving them out.
            reach: RootFieldReach::All,
        };
        let schema = self.scoped(state, visible).await?;
        let sdl = Arc::new(crate::federation::published_sdl(&schema));
        let published = Arc::new(PublishedDescription {
            service: crate::federation::service_schema(sdl.clone()),
            sdl,
        });
        if self.generation.load(Ordering::Acquire) == generation {
            *self
                .published
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some((generation, published.clone()));
        }
        Ok(Some(published))
    }

    /// [`published`](SchemaRegistry::published)'s SDL alone.
    pub async fn published_sdl(
        &self,
        state: &GraphqlState,
    ) -> skilj_core::error::Result<Option<Arc<String>>> {
        Ok(self.published(state).await?.map(|p| p.sdl.clone()))
    }

    /// Rebuilds from scratch and atomically swaps in the result. `state`
    /// is passed fresh by the caller each time rather than stored on
    /// `Self` - nothing here needs to remember it between calls, and
    /// storing it would just be a second copy of what every caller
    /// already holds (`Skilj` itself, via `skilj::cross_instance`'s
    /// dispatch loop).
    pub async fn rebuild(&self, state: GraphqlState) -> skilj_core::error::Result<()> {
        let schema = build(state, None).await?;
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(schema);
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.scoped
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        *self
            .published
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        Ok(())
    }
}

/// `Query`, `Mutation` and `Subscription`, with the root fields `reach`
/// admits (docs/architecture.md §265). `has_projections` adds the fields
/// that answer with a projection's generated type, which only exist once
/// one does. `federated` marks every root field outside
/// [`RootFieldTier::Read`] `@inaccessible` (docs/architecture.md §194):
/// the fields a grant doesn't face at read or write level.
///
/// Every field's tier is looked up in
/// [`ROOT_FIELD_TIERS`](crate::root_fields::ROOT_FIELD_TIERS) whatever the
/// reach, so a field missing from that table fails the first build, which
/// `SkiljBuilder::build()` makes at startup, rather than a request; the
/// unit tests below fail on it first.
fn root_types(
    n: &Naming,
    federated: bool,
    has_projections: bool,
    reach: RootFieldReach,
) -> (Object, Object, Subscription) {
    let tiered = |name: &str, field: Field| -> Option<Field> {
        let tier = root_field_tier(name);
        if !reach.admits(tier) {
            return None;
        }
        Some(if federated && tier != RootFieldTier::Read {
            field.inaccessible()
        } else {
            field
        })
    };

    let projection = tiered("projection", resolvers::projection_query::field(n));
    let query_fields = [
        tiered(
            "boundedContexts",
            resolvers::bounded_context_directory::field(n),
        ),
        tiered(
            "capabilityOverview",
            resolvers::capability_management::capability_overview_field(n),
        ),
        tiered(
            "capabilityHistory",
            resolvers::capability_management::capability_history_field(n),
        ),
        tiered(
            "masterKeys",
            resolvers::master_key_rotation::master_keys_field(n),
        ),
        tiered(
            "capabilityDelegation",
            resolvers::capability_management::capability_delegation_field(n),
        ),
        tiered(
            "projections",
            resolvers::type_registration::projections_field(n),
        ),
        tiered(
            "scheduledEventTypes",
            resolvers::type_registration::scheduled_event_types_field(n),
        ),
        tiered(
            "eventTypes",
            resolvers::type_registration::event_types_field(n),
        ),
        tiered(
            "commandTypes",
            resolvers::type_registration::command_types_field(n),
        ),
        tiered("queryEvents", resolvers::event_query::query_events_field(n)),
        tiered(
            "searchUsedTags",
            resolvers::event_query::search_used_tags_field(n),
        ),
        tiered("countEvents", resolvers::event_query::count_events_field(n)),
        tiered(
            "inspectEvent",
            resolvers::event_query::inspect_event_field(n),
        ),
        tiered("epoch", resolvers::event_query::epoch_field(n)),
        tiered(
            "inspectSnapshot",
            resolvers::snapshot_query::inspect_snapshot_field(n),
        ),
        tiered(
            "fetchCommands",
            resolvers::command_query::fetch_commands_field(n),
        ),
        tiered(
            "commandProposals",
            resolvers::command_approval::command_proposals_field(n),
        ),
        tiered(
            "dryRunCommand",
            resolvers::command_submission::dry_run_command_field(n),
        ),
        tiered(
            "listPrivateFieldGrants",
            resolvers::private_field_grant_management::list_private_field_grants_field(n),
        ),
        tiered(
            "parkedDeliveries",
            resolvers::parked_deliveries::parked_deliveries_field(n),
        ),
        tiered(
            "projectionSchema",
            resolvers::projection_query::schema_field(n),
        ),
        projection.filter(|_| has_projections),
    ];
    let mutation_fields = [
        tiered(
            "createSuperadmin",
            resolvers::superadmin_bootstrap::field(n),
        ),
        tiered(
            "rotateMasterKey",
            resolvers::master_key_rotation::rotate_master_key_field(n),
        ),
        tiered(
            "assignMasterKey",
            resolvers::master_key_rotation::assign_master_key_field(n),
        ),
        tiered(
            "createRole",
            resolvers::access_management::create_role_field(n),
        ),
        tiered(
            "setRoleIdentitySubjectKey",
            resolvers::access_management::set_role_identity_subject_key_field(n),
        ),
        tiered(
            "revokeRole",
            resolvers::access_management::revoke_role_field(n),
        ),
        tiered(
            "grantRoleAccessMapping",
            resolvers::access_management::grant_role_access_mapping_field(n),
        ),
        tiered(
            "revokeRoleAccessMapping",
            resolvers::access_management::revoke_role_access_mapping_field(n),
        ),
        tiered(
            "grantCapability",
            resolvers::capability_management::grant_capability_field(n),
        ),
        tiered(
            "revokeCapability",
            resolvers::capability_management::revoke_capability_field(n),
        ),
        tiered(
            "setDelegableCapabilities",
            resolvers::capability_management::set_delegable_capabilities_field(n),
        ),
        tiered(
            "addBoundedContext",
            resolvers::bounded_context_creation::field(n),
        ),
        tiered(
            "createBoundedContextFromTemplate",
            resolvers::bounded_context_templating::create_bounded_context_from_template_field(n),
        ),
        tiered(
            "resyncBoundedContextFromTemplate",
            resolvers::bounded_context_templating::resync_bounded_context_from_template_field(n),
        ),
        tiered(
            "archiveBoundedContext",
            resolvers::bounded_context_archival::field(n),
        ),
        tiered(
            "deleteBoundedContext",
            resolvers::bounded_context_deletion::field(n),
        ),
        tiered(
            "setPayloadLimits",
            resolvers::payload_limits::set_payload_limits_field(n),
        ),
        tiered(
            "registerEventType",
            resolvers::type_registration::register_event_type_field(n),
        ),
        tiered(
            "registerCommandType",
            resolvers::type_registration::register_command_type_field(n),
        ),
        tiered(
            "registerProjection",
            resolvers::type_registration::register_projection_field(n),
        ),
        tiered(
            "rebuildProjection",
            resolvers::type_registration::rebuild_projection_field(n),
        ),
        tiered(
            "discardProjectionRebuild",
            resolvers::type_registration::discard_projection_rebuild_field(n),
        ),
        tiered(
            "retryParkedDelivery",
            resolvers::parked_deliveries::retry_parked_delivery_field(n),
        ),
        tiered(
            "discardParkedDelivery",
            resolvers::parked_deliveries::discard_parked_delivery_field(n),
        ),
        tiered(
            "createExternalEventToken",
            resolvers::event_type_admin_operations::create_external_event_token_field(n),
        ),
        tiered(
            "createDirectCreationToken",
            resolvers::event_type_admin_operations::create_direct_creation_token_field(n),
        ),
        tiered(
            "createEventReadToken",
            resolvers::event_type_admin_operations::create_event_read_token_field(n),
        ),
        tiered(
            "createCommandToken",
            resolvers::command_type_admin_operations::create_command_token_field(n),
        ),
        tiered(
            "revokeToken",
            resolvers::token_revocation::revoke_token_field(n),
        ),
        tiered(
            "submitCommand",
            resolvers::command_submission::submit_command_field(n),
        ),
        tiered(
            "submitCommands",
            resolvers::command_submission::submit_commands_field(n),
        ),
        tiered(
            "approveCommand",
            resolvers::command_approval::approve_command_field(n),
        ),
        tiered(
            "rejectCommand",
            resolvers::command_approval::reject_command_field(n),
        ),
        tiered("forgetSubject", resolvers::subject_erasure::field(n)),
        tiered(
            "grantPrivateFieldAccessForEvent",
            resolvers::private_field_grant_management::grant_private_field_access_for_event_field(
                n,
            ),
        ),
        tiered(
            "grantPrivateFieldAccessForCommand",
            resolvers::private_field_grant_management::grant_private_field_access_for_command_field(
                n,
            ),
        ),
        tiered(
            "revokePrivateFieldAccess",
            resolvers::private_field_grant_management::revoke_private_field_access_field(n),
        ),
    ];
    // A subscription field can't be marked `@inaccessible`, so every one
    // is published (`RootFieldTier::Read`); the unit tests check it.
    let subscribed =
        |name: &str, field: SubscriptionField| reach.admits(root_field_tier(name)).then_some(field);
    let projection_updates = subscribed(
        "projectionUpdates",
        resolvers::projection_subscription::projection_updates_field(n),
    );
    let subscription_fields = [
        subscribed(
            "allEvents",
            resolvers::event_subscription::all_events_field(n),
        ),
        subscribed(
            "eventsByType",
            resolvers::event_subscription::events_by_type_field(n),
        ),
        projection_updates.filter(|_| has_projections),
    ];

    let query = query_fields
        .into_iter()
        .flatten()
        .fold(Object::new("Query"), Object::field);
    let mutation = mutation_fields
        .into_iter()
        .flatten()
        .fold(Object::new("Mutation"), Object::field);
    let subscription = subscription_fields
        .into_iter()
        .flatten()
        .fold(Subscription::new("Subscription"), Subscription::field);
    (query, mutation, subscription)
}

/// The tier [`ROOT_FIELD_TIERS`](crate::root_fields::ROOT_FIELD_TIERS)
/// gives `name`. Every root field [`root_types`] builds is listed there;
/// one that isn't is a bug the unit tests catch, and the first build at
/// startup refuses to go on with.
fn root_field_tier(name: &str) -> RootFieldTier {
    crate::root_fields::tier_of(name).unwrap_or_else(|| {
        panic!("root field {name:?} has no tier in skilj_graphql::root_fields::ROOT_FIELD_TIERS")
    })
}

/// Every type of the schema that doesn't depend on what's registered:
/// all but the root types and `ProjectionQuery`'s generated ones.
fn static_types(n: &Naming) -> Vec<Type> {
    vec![
        gql_types::filter_input(n).into(),
        gql_types::filter_operator_enum(n).into(),
        gql_types::role_object(n).into(),
        gql_types::created_superadmin_object(n).into(),
        gql_types::role_access_mapping_object(n).into(),
        gql_types::capability_grant_object(n).into(),
        gql_types::capability_delegation_object(n).into(),
        gql_types::capability_overview_entry_object(n).into(),
        gql_types::capability_history_object(n).into(),
        gql_types::master_key_object(n).into(),
        gql_types::payload_limits_object(n).into(),
        gql_types::blob_field_object(n).into(),
        gql_types::blob_field_input(n).into(),
        gql_types::blob_reference_object(n).into(),
        gql_types::context_creator_object(n).into(),
        gql_types::bounded_context_object(n).into(),
        gql_types::role_status_enum(n).into(),
        gql_types::access_level_enum(n).into(),
        gql_types::bounded_context_status_enum(n).into(),
        gql_types::missed_occurrence_policy_enum(n).into(),
        gql_types::event_read_start_position_enum(n).into(),
        gql_types::access_token_status_enum(n).into(),
        gql_types::projection_rebuild_status_enum(n).into(),
        gql_types::tag_mapping_object(n).into(),
        gql_types::tag_mapping_input(n).into(),
        gql_types::sensitive_field_object(n).into(),
        gql_types::sensitive_field_input(n).into(),
        gql_types::private_field_kind_enum(n).into(),
        gql_types::private_field_object(n).into(),
        gql_types::private_field_input(n).into(),
        gql_types::private_field_grant_object(n).into(),
        gql_types::command_proposal_status_enum(n).into(),
        gql_types::command_proposal_object(n).into(),
        gql_types::command_proposal_decision_object(n).into(),
        gql_types::command_approval_policy_object(n).into(),
        gql_types::event_type_object(n).into(),
        gql_types::command_type_object(n).into(),
        gql_types::query_item_mapping_object(n).into(),
        gql_types::projection_object(n).into(),
        gql_types::projection_rebuild_object(n).into(),
        gql_types::projection_registration_result_object(n).into(),
        gql_types::external_event_token_object(n).into(),
        gql_types::direct_creation_token_object(n).into(),
        gql_types::event_read_token_object(n).into(),
        gql_types::command_token_object(n).into(),
        gql_types::access_token_union(n).into(),
        gql_types::tag_input(n).into(),
        gql_types::used_tag_object(n).into(),
        gql_types::queried_event_object(n).into(),
        gql_types::queried_command_object(n).into(),
        gql_types::matching_event_object(n).into(),
        gql_types::event_origin_object(n).into(),
        gql_types::event_meta_object(n).into(),
        gql_types::inspected_event_object(n).into(),
        gql_types::inspected_snapshot_object(n).into(),
        gql_types::submit_command_payload_object(n).into(),
        gql_types::submit_command_input(n).into(),
        gql_types::batch_item_error_object(n).into(),
        gql_types::submit_commands_item_object(n).into(),
        gql_types::dry_run_command_payload_object(n).into(),
        gql_types::would_be_event_object(n).into(),
        gql_types::encryption_key_object(n).into(),
        gql_types::encryption_key_status_enum(n).into(),
        gql_types::parked_delivery_object(n).into(),
        gql_types::parked_delivery_kind_enum(n).into(),
    ]
}

/// The SDL of a schema of the root types and static types alone, every
/// root field included and no prefix: what [`admin_only_types`] and
/// [`unreachable_static_types`] walk. Fixed at compile time.
fn static_sdl() -> &'static str {
    static SDL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SDL.get_or_init(|| {
        static_builder(&Naming::default(), false, false, RootFieldReach::All)
            .finish()
            .expect("the static schema is fixed at compile time")
            .sdl()
    })
}

/// The static types no published root field reaches, before the prefix:
/// what a federated schema marks `@inaccessible` with the admin root
/// fields (docs/architecture.md §194). Fixed at compile time, so worked
/// out once, from a schema of the static types alone - the generated
/// projection types are all reached through `projection`, which is
/// published.
fn admin_only_types() -> &'static HashSet<String> {
    static ADMIN_ONLY: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
    ADMIN_ONLY.get_or_init(|| {
        crate::federation::unreachable_from_published(static_sdl(), &Naming::default())
            .expect("async-graphql's own SDL parses")
    })
}

/// The static types none of the root fields `reach` admits reaches,
/// before the prefix: what a schema of that reach leaves out, so
/// introspection doesn't list them (docs/architecture.md §265). Empty for
/// [`RootFieldReach::All`]. Worked out once per reach, like
/// [`admin_only_types`]; scalars are never in it (async-graphql's SDL
/// lists only those a field uses, and projection types use their own).
fn unreachable_static_types(reach: RootFieldReach) -> &'static HashSet<String> {
    static ALL: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
    static ADMIN: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
    static READ: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
    let cell = match reach {
        RootFieldReach::All => return ALL.get_or_init(HashSet::new),
        RootFieldReach::Admin => &ADMIN,
        RootFieldReach::Read => &READ,
    };
    cell.get_or_init(|| {
        crate::federation::unreachable_from(static_sdl(), &Naming::default(), |field| {
            crate::root_fields::tier_of(field).is_some_and(|tier| reach.admits(tier))
        })
        .expect("async-graphql's own SDL parses")
    })
}

/// Whether `ty` is one of skilj's object, input object, enum or union
/// types named in `names` (after the prefix). Scalars are never left out.
fn named_in(ty: &Type, names: &HashSet<String>) -> bool {
    match ty {
        Type::Object(o) => names.contains(o.type_name()),
        Type::InputObject(i) => names.contains(i.type_name()),
        Type::Enum(e) => names.contains(e.type_name()),
        Type::Union(u) => names.contains(u.type_name()),
        _ => false,
    }
}

/// A schema builder with the root types for `reach` and the static types
/// they use - everything [`build`] registers but the generated projection
/// types, which `has_projections` says will follow.
fn static_builder(
    n: &Naming,
    federated: bool,
    has_projections: bool,
    reach: RootFieldReach,
) -> SchemaBuilder {
    let (query, mutation, subscription) = root_types(n, federated, has_projections, reach);
    // docs/architecture.md §265: types only root fields outside the
    // caller's reach use are left out with them.
    let left_out: HashSet<String> = unreachable_static_types(reach)
        .iter()
        .map(|name| n.ty(name))
        .collect();
    // docs/architecture.md §194: types only the admin surface reaches are
    // kept out of the supergraph with it.
    let hidden: HashSet<String> = if federated {
        admin_only_types().iter().map(|name| n.ty(name)).collect()
    } else {
        HashSet::new()
    };

    let mut builder = Schema::build(
        query.type_name(),
        Some(mutation.type_name()),
        Some(subscription.type_name()),
    )
    .register(query)
    .register(mutation)
    .register(subscription);
    for ty in static_types(n) {
        if named_in(&ty, &left_out) {
            continue;
        }
        builder = builder.register(crate::federation::hide_if(ty, &hidden));
    }
    builder
}

/// Builds one schema value from scratch - [`SchemaRegistry::build`]/
/// [`SchemaRegistry::rebuild`]'s shared implementation, not called
/// directly from outside this module. `state` is baked into the
/// schema's own global `.data()` (not per-request - `pool`/
/// `bootstrap_secret`/`identity` never change once built), so every
/// resolver reaches it via `ctx.data::<GraphqlState>()`. The per-request
/// caller `Role` is the one thing that *does* vary per request -
/// `graphql_handler` injects that separately, via
/// `async_graphql::Request::data`, not here.
///
/// `async`, returning `Result`: `ProjectionQuery`'s own per-projection
/// types (`crate::projection_types::build`) need to list every
/// registered projection across every bounded context, a real query this
/// function makes every time it runs - cheap enough to pay again on
/// every rebuild, not worth caching separately from the schema it feeds.
/// `None` (nothing registered anywhere yet) omits the `projection` field
/// and the `ProjectionResult` union entirely, rather than registering an
/// invalid zero-member union.
///
/// `visible` limits the projection types to those bounded contexts'
/// (docs/architecture.md §138) and the root fields to its reach (§265);
/// `None` includes all of them.
async fn build(
    state: GraphqlState,
    visible: Option<&Visibility>,
) -> skilj_core::error::Result<Schema> {
    let federated = state.federation.is_some();
    let n = &state.naming.clone();
    let reach = visible.map_or(RootFieldReach::All, |visible| visible.reach);
    let projection_types = projection_types::build(&state.pool, visible, n, federated).await?;
    let mut builder = static_builder(n, federated, projection_types.is_some(), reach);

    // ProjectionQuery's own per-projection types (§5.1) - data-dependent,
    // unlike everything registered above, which is why schema validation
    // in `finish_schema` below returns `graphql_schema_invalid` instead of
    // panicking (docs/architecture.md §289).
    if let Some((objects, enums, union, admitted)) = projection_types {
        for object in objects {
            builder = builder.register(object);
        }
        for enum_type in enums {
            builder = builder.register(enum_type);
        }
        builder = builder.register(union).data(admitted);
    }

    if federated {
        builder = builder
            .enable_federation()
            .entity_resolver(resolvers::projection_query::entity_resolver);
    }

    // Wraps every resolved field, across all 17 resolver modules, in a
    // `tracing` span - the `tracing`-backed extension, deliberately not
    // `async_graphql::extensions::OpenTelemetry` (which talks to the OTel
    // SDK directly), so this crate stays on the same "emit via `tracing`
    // only" boundary every other library crate here keeps. See
    // docs/architecture.md's tracing section.
    builder = builder.extension(async_graphql::extensions::Tracing);
    // docs/architecture.md §72 - see `crate::limits`.
    builder = builder
        .limit_depth(state.limits.max_depth)
        .limit_complexity(state.limits.max_complexity)
        .extension(crate::limits::ExpensiveFieldBudget::new(
            state.limits.max_expensive_fields,
            &state.naming,
        ));

    finish_schema(builder.data(state))
}

fn finish_schema(
    builder: async_graphql::dynamic::SchemaBuilder,
) -> skilj_core::error::Result<Schema> {
    builder
        .finish()
        .map_err(|err| skilj_core::Error::Configuration {
            code: "graphql_schema_invalid",
            message: format!("GraphQL schema failed validation: {err:?}"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::root_fields::ROOT_FIELD_TIERS;
    use async_graphql::dynamic::{TypeRef, Union};
    use async_graphql::parser::types::{TypeKind, TypeSystemDefinition};

    /// The static schema for `reach`, with a stand-in `ProjectionResult`
    /// when `has_projections`, built as [`build`] builds it.
    fn static_schema(reach: RootFieldReach, federated: bool, has_projections: bool) -> Schema {
        let n = Naming::default();
        let mut builder = static_builder(&n, federated, has_projections, reach);
        if has_projections {
            builder = builder
                .register(Object::new("Stand_In").field(Field::new(
                    "x",
                    TypeRef::named(TypeRef::INT),
                    |_| async_graphql::dynamic::FieldFuture::from_value(None),
                )))
                .register(Union::new("ProjectionResult").possible_type("Stand_In"));
        }
        if federated {
            builder = builder.enable_federation();
        }
        builder
            .finish()
            .unwrap_or_else(|e| panic!("{reach:?}, federated {federated}: {e:?}"))
    }

    /// The fields of `Query`, `Mutation` and `Subscription` in `sdl`.
    fn root_field_names(sdl: &str) -> BTreeSet<String> {
        let document = async_graphql::parser::parse_schema(sdl).unwrap();
        let mut names = BTreeSet::new();
        for definition in &document.definitions {
            if let TypeSystemDefinition::Type(ty) = definition {
                if !["Query", "Mutation", "Subscription"].contains(&ty.node.name.node.as_str()) {
                    continue;
                }
                if let TypeKind::Object(object) = &ty.node.kind {
                    names.extend(
                        object
                            .fields
                            .iter()
                            .map(|f| f.node.name.node.to_string())
                            .filter(|name| !name.starts_with('_')),
                    );
                }
            }
        }
        names
    }

    fn type_names(sdl: &str) -> BTreeSet<String> {
        let document = async_graphql::parser::parse_schema(sdl).unwrap();
        document
            .definitions
            .iter()
            .filter_map(|definition| match definition {
                TypeSystemDefinition::Type(ty) => Some(ty.node.name.node.to_string()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn every_reach_carries_exactly_the_root_fields_the_table_admits() {
        for reach in RootFieldReach::EVERY {
            for has_projections in [false, true] {
                for federated in [false, true] {
                    let schema = static_schema(reach, federated, has_projections);
                    let expected: BTreeSet<String> = ROOT_FIELD_TIERS
                        .iter()
                        .filter(|(_, tier)| reach.admits(*tier))
                        .map(|(name, _)| name.to_string())
                        .filter(|name| {
                            has_projections
                                || !["projection", "projectionUpdates"].contains(&name.as_str())
                        })
                        .collect();
                    assert_eq!(
                        root_field_names(&schema.sdl()),
                        expected,
                        "{reach:?}, projections {has_projections}, federated {federated}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_federated_schema_marks_every_root_field_but_the_read_ones_inaccessible() {
        let sdl = static_schema(RootFieldReach::All, true, true).sdl_with_options(
            async_graphql::SDLExportOptions::new()
                .federation()
                .compose_directive(),
        );
        let document = async_graphql::parser::parse_schema(&sdl).unwrap();
        let mut seen = 0;
        for definition in &document.definitions {
            let TypeSystemDefinition::Type(ty) = definition else {
                continue;
            };
            if !["Query", "Mutation"].contains(&ty.node.name.node.as_str()) {
                continue;
            }
            let TypeKind::Object(object) = &ty.node.kind else {
                continue;
            };
            for field in &object.fields {
                let name = field.node.name.node.as_str();
                let Some(tier) = crate::root_fields::tier_of(name) else {
                    continue;
                };
                seen += 1;
                let inaccessible = field
                    .node
                    .directives
                    .iter()
                    .any(|d| d.node.name.node == "inaccessible");
                assert_eq!(inaccessible, tier != RootFieldTier::Read, "{name}");
            }
        }
        assert!(seen > 50, "only {seen} root fields checked");
        // A subscription field can't be marked, so every one is published.
        for name in ["allEvents", "eventsByType", "projectionUpdates"] {
            assert_eq!(crate::root_fields::tier_of(name), Some(RootFieldTier::Read));
        }
    }

    #[test]
    fn a_reader_schema_leaves_out_what_the_federated_one_hides() {
        assert_eq!(
            unreachable_static_types(RootFieldReach::Read),
            admin_only_types()
        );
        assert!(unreachable_static_types(RootFieldReach::All).is_empty());
        let names: Vec<&str> = ROOT_FIELD_TIERS
            .iter()
            .filter(|(_, tier)| *tier == RootFieldTier::Read)
            .map(|(name, _)| *name)
            .collect();
        for (name, _) in ROOT_FIELD_TIERS {
            assert_eq!(
                crate::federation::is_published_root_field(name),
                names.contains(name),
                "{name}"
            );
        }
    }

    #[test]
    fn types_only_left_out_fields_use_are_left_out() {
        let read = unreachable_static_types(RootFieldReach::Read);
        let admin = unreachable_static_types(RootFieldReach::Admin);
        for superadmin_only in [
            "CapabilityOverviewEntry",
            "CapabilityHistory",
            "MasterKey",
            "CreatedSuperadmin",
        ] {
            assert!(read.contains(superadmin_only), "{superadmin_only}");
            assert!(admin.contains(superadmin_only), "{superadmin_only}");
        }
        // Private-field grants return a Role; grantCapability a grant.
        assert!(!read.contains("Role"));
        assert!(!admin.contains("Role"));
        assert!(!admin.contains("CapabilityGrant"));
        // Admin fields reach types a reader never sees.
        assert!(read.contains("ParkedDelivery"));
        assert!(!admin.contains("ParkedDelivery"));

        for reach in RootFieldReach::EVERY {
            let types = type_names(&static_schema(reach, false, true).sdl());
            for name in unreachable_static_types(reach) {
                assert!(!types.contains(name), "{reach:?} lists {name}");
            }
        }
        let all = type_names(&static_schema(RootFieldReach::All, false, true).sdl());
        assert!(all.contains("CapabilityOverviewEntry") && all.contains("MasterKey"));
    }

    #[test]
    fn a_root_field_missing_from_the_table_is_refused() {
        let missing = std::panic::catch_unwind(|| root_field_tier("noSuchRootField"));
        assert!(missing.is_err());
    }

    #[test]
    fn scoped_clock_cache_evicts_unreferenced_entry_and_recovers_from_poison() {
        let mk_schema = || {
            Arc::new(
                static_builder(&Naming::default(), false, false, RootFieldReach::Read)
                    .finish()
                    .expect("static schema"),
            )
        };
        let mk_vis = |name: &str| Visibility {
            contexts: [name.to_string()].into_iter().collect(),
            capabilities: BTreeSet::new(),
            reach: RootFieldReach::Read,
        };

        let mut cache = ScopedClockCache::new(3);
        let s1 = mk_schema();
        let s2 = mk_schema();
        let s3 = mk_schema();
        cache.insert(mk_vis("a"), 0, s1);
        cache.insert(mk_vis("b"), 0, s2.clone());
        cache.insert(mk_vis("c"), 0, s3);
        assert_eq!(cache.len(), 3);
        // First eviction sweeps all referenced bits and replaces hand ("a").
        cache.insert(mk_vis("d"), 0, mk_schema());
        assert!(cache.get(&mk_vis("a"), 0).is_none());
        // Re-reference only "b" so the next eviction skips "b" and replaces "c".
        let got_b = cache.get(&mk_vis("b"), 0).unwrap();
        assert!(Arc::ptr_eq(&got_b, &s2));
        cache.insert(mk_vis("e"), 0, mk_schema());
        assert!(cache.get(&mk_vis("c"), 0).is_none());
        assert!(cache.get(&mk_vis("b"), 0).is_some());
        assert!(cache.get(&mk_vis("d"), 0).is_some());
        assert!(cache.get(&mk_vis("e"), 0).is_some());
        // Old generation misses.
        assert!(cache.get(&mk_vis("b"), 1).is_none());

        // Poison SchemaRegistry::scoped and verify reads and writes recover.
        let registry = SchemaRegistry::for_test();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = registry.scoped.write().unwrap();
            panic!("poison scoped cache");
        }));
        registry
            .scoped
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(mk_vis("p"), 0, s2.clone());
        assert!(Arc::ptr_eq(
            &registry
                .scoped
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&mk_vis("p"), 0)
                .unwrap(),
            &s2
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn scoped_single_flight_coalesces_same_visibility_runs_distinct_concurrently_and_handles_failure_or_cancel(
    ) {
        use std::sync::atomic::AtomicUsize;

        let mk_vis = |name: &str| Visibility {
            contexts: [name.to_string()].into_iter().collect(),
            capabilities: BTreeSet::new(),
            reach: RootFieldReach::Read,
        };
        let mk_schema = || {
            Arc::new(
                static_builder(&Naming::default(), false, false, RootFieldReach::Read)
                    .finish()
                    .expect("static schema"),
            )
        };

        // 1. 16 concurrent callers for the same (Visibility, generation) run 1
        // build and share the exact Arc<Schema> pointer.
        let registry = Arc::new(SchemaRegistry::for_test());
        let builds = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut handles = Vec::new();
        for _ in 0..16 {
            let reg = registry.clone();
            let builds = builds.clone();
            let entered = entered.clone();
            let release = release.clone();
            let vis = mk_vis("shared");
            handles.push(tokio::spawn(async move {
                reg.scoped_with(vis, |_| {
                    let builds = builds.clone();
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        let n = builds.fetch_add(1, Ordering::AcqRel);
                        if n == 0 {
                            entered.notify_one();
                            release.notified().await;
                        }
                        Ok(mk_schema())
                    }
                })
                .await
                .unwrap()
            }));
        }
        entered.notified().await;
        // Wait until the remaining 15 callers have registered as followers.
        while registry
            .scoped_in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        release.notify_one();
        let mut first = None;
        for h in handles {
            let s = h.await.unwrap();
            match &first {
                None => first = Some(s),
                Some(f) => assert!(Arc::ptr_eq(f, &s), "followers must share leader Arc"),
            }
        }
        assert_eq!(builds.load(Ordering::Acquire), 1);

        // 2. Distinct Visibility keys build concurrently (barrier synchronizes both).
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let reg_a = registry.clone();
        let reg_b = registry.clone();
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (ra, rb) = tokio::time::timeout(std::time::Duration::from_secs(2), async move {
            tokio::join!(
                reg_a.scoped_with(mk_vis("ctx-a"), |_| {
                    let b = b1.clone();
                    async move {
                        b.wait().await;
                        Ok(mk_schema())
                    }
                }),
                reg_b.scoped_with(mk_vis("ctx-b"), |_| {
                    let b = b2.clone();
                    async move {
                        b.wait().await;
                        Ok(mk_schema())
                    }
                }),
            )
        })
        .await
        .expect("distinct Visibility builds must execute concurrently");
        assert!(!Arc::ptr_eq(&ra.unwrap(), &rb.unwrap()));

        // 3. Generation bump invalidates old-generation cache entries.
        registry.generation.fetch_add(1, Ordering::AcqRel);
        let rebuilt = registry
            .scoped_with(mk_vis("shared"), |_| async { Ok(mk_schema()) })
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first.unwrap(), &rebuilt));

        // 4. Errored leader wakes waiters without caching the error; retry succeeds.
        let attempts = Arc::new(AtomicUsize::new(0));
        let err_entered = Arc::new(tokio::sync::Notify::new());
        let err_release = Arc::new(tokio::sync::Notify::new());
        let t1 = {
            let reg = registry.clone();
            let attempts = attempts.clone();
            let entered = err_entered.clone();
            let release = err_release.clone();
            tokio::spawn(async move {
                reg.scoped_with(mk_vis("flaky"), |_| {
                    let attempts = attempts.clone();
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        let n = attempts.fetch_add(1, Ordering::AcqRel);
                        if n == 0 {
                            entered.notify_one();
                            release.notified().await;
                            return Err(skilj_core::Error::Unsupported {
                                what: "injected_schema_failure",
                            });
                        }
                        Ok(mk_schema())
                    }
                })
                .await
            })
        };
        err_entered.notified().await;
        let t2 = {
            let reg = registry.clone();
            let attempts = attempts.clone();
            tokio::spawn(async move {
                reg.scoped_with(mk_vis("flaky"), |_| {
                    let attempts = attempts.clone();
                    async move {
                        attempts.fetch_add(1, Ordering::AcqRel);
                        Ok(mk_schema())
                    }
                })
                .await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        err_release.notify_one();
        assert!(t1.await.unwrap().is_err());
        assert!(t2.await.unwrap().is_ok());
        assert_eq!(attempts.load(Ordering::Acquire), 2);

        // 5. Cancelled leader cleans up `scoped_in_flight` so next caller succeeds.
        let cancel_entered = Arc::new(tokio::sync::Notify::new());
        let cancel_never = Arc::new(tokio::sync::Notify::new());
        let tc = {
            let reg = registry.clone();
            let entered = cancel_entered.clone();
            let never = cancel_never.clone();
            tokio::spawn(async move {
                reg.scoped_with(mk_vis("cancel"), |_| {
                    let entered = entered.clone();
                    let never = never.clone();
                    async move {
                        entered.notify_one();
                        never.notified().await;
                        Ok(mk_schema())
                    }
                })
                .await
            })
        };
        cancel_entered.notified().await;
        tc.abort();
        let _ = tc.await;
        assert!(registry
            .scoped_in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty());
        assert!(registry
            .scoped_with(mk_vis("cancel"), |_| async { Ok(mk_schema()) })
            .await
            .is_ok());
    }

    #[test]
    fn finish_schema_returns_configuration_error() {
        use skilj_core::error::SkiljRejection;

        let builder = Schema::build("Query", None, None).register(Object::new("Query"));
        let err = finish_schema(builder).expect_err("zero-field Query must fail validation");
        assert_eq!(err.code(), "graphql_schema_invalid");
        match err {
            skilj_core::Error::Configuration { code, message } => {
                assert_eq!(code, "graphql_schema_invalid");
                assert!(
                    message.starts_with("GraphQL schema failed validation: "),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected Error::Configuration, got {other:?}"),
        }
    }
}
