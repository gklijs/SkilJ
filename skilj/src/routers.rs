//! `Skilj`'s HTTP surfaces (moved out of `lib.rs`): the REST routes
//! (docs/architecture.md §7), the GraphQL schema (§5) and its federation
//! description (§194), and the agent endpoint (§263), each an
//! `axum::Router` the application merges into its own.

use crate::Skilj;
use std::sync::Arc;

impl Skilj {
    /// `skilj-rest`'s routes, mounted onto a fresh `axum::Router` - see
    /// [docs/architecture.md §7](../../docs/architecture.md#rest-wire-contract). A caller wanting the REST and GraphQL
    /// surfaces combined merges this with `graphql_router()` however
    /// `axum::Router::merge`/`nest` suits their own application.
    pub fn rest_router(&self) -> axum::Router {
        skilj_rest::router(
            self.pool.clone(),
            self.command_dispatcher(),
            self.projection_dispatcher(),
            self.snapshot_dispatcher(),
            self.key_service.clone(),
            self.event_broadcaster.clone(),
            self.event_cache.clone(),
            // issue #25 (docs/architecture.md §53) -
            // `jiff::SignedDuration::from_std` only fails for a duration too
            // large to fit, never a real concern for a checkout lease
            // measured in minutes; the same fallback
            // `skilj-kafka`/`skilj-amqp`/`skilj-nats`'s own retry-backoff
            // conversions already use.
            jiff::SignedDuration::try_from(self.read_cursor_checkout_lease)
                .unwrap_or(jiff::SignedDuration::ZERO),
            self.max_events_per_read,
            self.command_batcher.clone(),
        )
        .merge(skilj_rest::blobs::router(skilj_rest::blobs::BlobRoutes {
            pool: self.pool.clone(),
            store: self.blob_store.clone(),
            max_blob_bytes: self.max_blob_bytes,
            key_service: self.key_service.clone(),
            identity: self
                .identity_provider
                .as_ref()
                .map(|idp| (idp.config.clone(), idp.cache.clone())),
        }))
    }

    /// `skilj-graphql`'s single unified schema, mounted onto a fresh
    /// `axum::Router` - see [docs/architecture.md §5](../../docs/architecture.md#graphql-wire-contract). A caller wanting the
    /// REST and GraphQL surfaces combined merges this with
    /// `rest_router()` however `axum::Router::merge`/`nest` suits their
    /// own application - see `rest_router()`'s own doc comment.
    ///
    /// Covers all 16 of the spec's GraphQL-facing surfaces: the
    /// superadmin admin console, the `AdminAccess`-gated
    /// type-registration/token surfaces, and all five dynamic
    /// per-bounded-context business surfaces (`EventQuery`/`CommandQuery`/
    /// `CommandSubmission`/`ProjectionQuery`/`EventSubscription`) - the
    /// last of which mounts a GraphQL-over-websocket handler on the same
    /// `/graphql` path (see `skilj_graphql::router`'s own doc comment).
    ///
    /// `async`, returning `Result` for symmetry with `skilj_graphql::router`'s
    /// own signature - building this `GraphqlState`/mounting the router
    /// is itself infallible today (the schema behind it was already
    /// built in `.build()`, not here - see `schema_registry`'s own doc
    /// comment), but nothing about `graphql_router`'s own contract
    /// promises that stays true forever.
    pub async fn graphql_router(&self) -> skilj_core::error::Result<axum::Router> {
        skilj_graphql::router(Arc::clone(&self.schema_registry), self.graphql_state()).await
    }
    /// The description a router composes when `/graphql` is a federation
    /// subgraph ([`SkiljBuilder::graphql_federation`](crate::SkiljBuilder::graphql_federation), docs/architecture.md
    /// §194): federation SDL for the published bounded contexts, the same
    /// text `_service { sdl }` answers with. For a deploy pipeline to hand
    /// `rover subgraph publish --schema` or `hive schema:publish`. `None`
    /// when `/graphql` isn't a subgraph.
    pub async fn federation_sdl(&self) -> skilj_core::error::Result<Option<String>> {
        Ok(self
            .schema_registry
            .published_sdl(&self.graphql_state())
            .await?
            .map(|sdl| sdl.to_string()))
    }

    /// The agent endpoint (issue #229, docs/architecture.md §263): the
    /// command types marked `agent_callable` as MCP tools, served over
    /// Streamable HTTP at `POST /v1/mcp` - JSON answers, no SSE, no
    /// sessions. Merging it into the application's router is what turns it
    /// on; nothing is served otherwise.
    ///
    /// Every request is authenticated with `Authorization: Bearer`: a JWT,
    /// verified as `graphql_router()` verifies one (see
    /// [`SkiljBuilder::agent_endpoint_url`](crate::SkiljBuilder::agent_endpoint_url) for the audience it must carry
    /// then), whose Role lists and calls the marked command types it may
    /// submit, authorized exactly as GraphQL's `submitCommand`; or a
    /// `CommandToken`, which lists and calls only its own command type if
    /// that is marked and allows REST triggering, authorized exactly as
    /// `POST /v1/commands/trigger`. A request with an `Origin` header is
    /// refused (`403`): browser clients aren't supported.
    ///
    /// With [`SkiljBuilder::agent_endpoint_url`](crate::SkiljBuilder::agent_endpoint_url) set, it also serves the
    /// OAuth protected-resource metadata (RFC 9728) at
    /// `/.well-known/oauth-protected-resource/v1/mcp`, so OAuth-capable MCP
    /// clients find the identity provider by themselves.
    #[cfg(feature = "mcp")]
    pub fn agent_router(&self) -> axum::Router {
        crate::agent::router(self)
    }

    /// `GraphqlState`'s one real constructor - `graphql_router()`'s own
    /// call site, plus `.build()`'s (to build the initial
    /// `SchemaRegistry` before `Skilj` even exists to call
    /// `graphql_router()` on) and `cross_instance`'s dispatch loop's (to
    /// rebuild it later). Factored out rather than duplicated three
    /// times, unlike `command_dispatcher()`/`projection_dispatcher()`
    /// above, which only ever had the one caller each.
    pub(crate) fn graphql_state(&self) -> skilj_graphql::GraphqlState {
        skilj_graphql::GraphqlState {
            pool: self.pool.clone(),
            parked_delivery_retry_permits: self.parked_delivery_retry_permits.clone(),
            bootstrap: self.bootstrap.clone(),
            identity: self
                .identity_provider
                .as_ref()
                .map(|ip| skilj_graphql::auth::Identity {
                    config: ip.config.clone(),
                    cache: Arc::clone(&ip.cache),
                }),
            dispatcher: self.command_dispatcher(),
            projection_dispatcher: self.projection_dispatcher(),
            snapshot_dispatcher: self.snapshot_dispatcher(),
            projection_query_wait_timeout: self.projection_query_wait_timeout,
            max_events_per_read: self.max_events_per_read,
            limits: self.graphql_limits,
            key_service: self.key_service.clone(),
            event_broadcaster: self.event_broadcaster.clone(),
            revocation_broadcaster: self.revocation_broadcaster.clone(),
            event_cache: self.event_cache.clone(),
            template_cache: self.template_cache.clone(),
            command_batcher: self.command_batcher.clone(),
            naming: self.graphql_naming.clone(),
            federation: self.graphql_federation.clone(),
        }
    }
}
