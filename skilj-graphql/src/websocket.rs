//! GraphQL-over-WebSocket connection lifecycle, live per-operation `Role`
//! verification, and role-revocation push close (docs/architecture.md §135,
//! §136, §272).

use crate::auth;
use crate::error;
use crate::execute_as;
use crate::limits;
use crate::schema;
use crate::GraphqlState;
use skilj_core::db::Pool;
use std::sync::Arc;

/// Who opened a GraphQL websocket connection, stored once in
/// `connection_init` as an identifier only — never a cached `Role`
/// snapshot (docs/architecture.md §272). Every operation re-fetches the
/// live `Role` from Postgres by `role_id`.
#[derive(Clone)]
enum ConnectionCaller {
    Anonymous,
    Role(String),
}

/// The websocket's executor: each operation re-verifies the connection's
/// `Role` against Postgres and runs against the schema its caller is served
/// (docs/architecture.md §138, §272). Choosing per operation also means a
/// subscription started later on a long-lived connection sees the schema as
/// it is by then, and a revoked role is refused immediately.
#[derive(Clone)]
struct CallerExecutor {
    registry: Arc<schema::SchemaRegistry>,
    state: GraphqlState,
    caller: Arc<std::sync::OnceLock<ConnectionCaller>>,
}

impl CallerExecutor {
    async fn resolve_live_caller(
        &self,
    ) -> Result<Option<skilj_core::access_control::Role>, async_graphql::Error> {
        match self.caller.get() {
            None => Err(error::coded(
                "unauthenticated",
                "websocket connection is not initialised",
            )),
            Some(ConnectionCaller::Anonymous) => Ok(None),
            Some(ConnectionCaller::Role(role_id)) => {
                let role = skilj_core::db::get_role(&self.state.pool, role_id)
                    .await
                    .map_err(error::to_graphql_error)?;
                match role {
                    Some(role) if role.status == skilj_core::access_control::RoleStatus::Active => {
                        Ok(Some(role))
                    }
                    _ => Err(error::to_graphql_error(
                        skilj_core::access_control::Error::RoleNotActive,
                    )),
                }
            }
        }
    }
}

impl async_graphql::Executor for CallerExecutor {
    async fn execute(&self, request: async_graphql::Request) -> async_graphql::Response {
        match self.resolve_live_caller().await {
            Ok(caller) => execute_as(&self.registry, &self.state, caller, request).await,
            Err(err) => async_graphql::Response::from_errors(vec![
                err.into_server_error(async_graphql::Pos::default())
            ]),
        }
    }

    fn execute_stream(
        &self,
        request: async_graphql::Request,
        session_data: Option<Arc<async_graphql::Data>>,
    ) -> async_graphql::futures_util::stream::BoxStream<'static, async_graphql::Response> {
        use async_graphql::futures_util::{stream, StreamExt};
        let this = self.clone();
        stream::once(async move {
            let caller = match this.resolve_live_caller().await {
                Ok(caller) => caller,
                Err(err) => {
                    return stream::once(async move {
                        async_graphql::Response::from_errors(vec![
                            err.into_server_error(async_graphql::Pos::default())
                        ])
                    })
                    .boxed();
                }
            };
            match this.registry.for_caller(&this.state, caller.as_ref()).await {
                Ok(schema) => {
                    let request = if caller.is_none() {
                        request.disable_introspection()
                    } else {
                        request
                    }
                    .data(caller);
                    async_graphql::Executor::execute_stream(&*schema, request, session_data)
                }
                Err(e) => stream::once(async move {
                    async_graphql::Response::from_errors(vec![
                        error::to_graphql_error(e).into_server_error(async_graphql::Pos::default())
                    ])
                })
                .boxed(),
            }
        })
        .flatten()
        .boxed()
    }
}

/// Upgrades to a GraphQL-over-websocket connection for `EventSubscription`.
/// Built directly against `async_graphql_axum::{GraphQLProtocol,
/// GraphQLWebSocket}` rather than the higher-level `GraphQLSubscription`
/// service wrapper - that wrapper builds its own `GraphQLWebSocket`
/// internally with no way to reach `on_connection_init`, and the caller
/// identity has to come from there (the graphql-ws protocol's own place
/// for it - there is no per-message header on an already-established
/// websocket). A `connection_init` payload with no recognisable bearer
/// credential resolves to no caller (`Ok(None)`, matching
/// `auth::resolve_role`'s own "missing = fine" case - some subscriptions
/// may need no caller); one that's present but invalid rejects the whole
/// connection before any subscription starts, via `on_connection_init`'s
/// own `Err` path - the same "wrong credential is a hard stop" treatment
/// `graphql_handler` already gives the header case.
pub(crate) async fn graphql_ws_handler(
    axum::extract::State((registry, state)): axum::extract::State<(
        Arc<schema::SchemaRegistry>,
        GraphqlState,
    )>,
    protocol: async_graphql_axum::GraphQLProtocol,
    upgrade: axum::extract::WebSocketUpgrade,
) -> impl axum::response::IntoResponse {
    // The same cap `POST /graphql` bodies get (docs/architecture.md §73):
    // each websocket message is a GraphQL document too, and it arrives
    // before (or without) any credential - axum's own default would
    // otherwise accept 64 MiB per message.
    let max_message = state.limits.max_request_body_bytes;
    upgrade
        .max_message_size(max_message)
        .max_frame_size(max_message)
        .protocols(async_graphql::http::ALL_WEBSOCKET_PROTOCOLS)
        .on_upgrade(move |socket| serve_websocket(socket, registry, protocol, state))
}

/// Close code sent when the connection fails closed due to an internal
/// server error (for example, failing to verify the caller's `Role` against
/// Postgres after broadcast lag or resync) - RFC 6455's "Internal Error".
pub const INTERNAL_ERROR_CLOSE_CODE: u16 = 1011;

/// Close code sent when the connection's authenticated `Role` is revoked
/// (docs/architecture.md §272) - graphql-ws's own "Unauthorized".
pub const ROLE_REVOKED_CLOSE_CODE: u16 = 4401;

/// Close code sent when the connection's credential expires
/// (docs/architecture.md §135) - graphql-ws's own "Forbidden".
pub const CREDENTIAL_EXPIRED_CLOSE_CODE: u16 = 4403;

/// Close code sent when no `connection_init` arrives within
/// `GraphqlLimits::websocket_init_timeout` (docs/architecture.md §136) -
/// graphql-ws's own "Connection initialisation timeout".
pub const INIT_TIMEOUT_CLOSE_CODE: u16 = 4408;

/// Why [`serve_websocket`] closes a connection itself.
enum ServerClose {
    InitTimeout,
    CredentialExpired,
    RoleRevoked,
    InternalError,
}

async fn check_role_active(pool: &Pool, role_id: &str) -> Result<bool, ()> {
    match skilj_core::db::get_role(pool, role_id).await {
        Ok(Some(role)) => Ok(role.status == skilj_core::access_control::RoleStatus::Active),
        Ok(None) => Ok(false),
        Err(err) => {
            tracing::warn!(
                error = %err,
                role_id = %role_id,
                "failed to verify websocket caller role against Postgres"
            );
            Err(())
        }
    }
}

/// One GraphQL websocket connection. On top of what
/// `GraphQLWebSocket::serve` does, this bounds its lifetime:
///
/// - The JWT presented in `connection_init` is only verified then, but
///   the connection - and every operation or subscription started on it
///   later - can outlive it by hours. It is closed with
///   [`CREDENTIAL_EXPIRED_CLOSE_CODE`] once the token's `exp` (plus
///   verification leeway) passes, and with [`ROLE_REVOKED_CLOSE_CODE`] the
///   moment its `Role` is revoked (docs/architecture.md §135, §272); a
///   client reconnects with a fresh token.
/// - A connection that never sends `connection_init` is closed with
///   [`INIT_TIMEOUT_CLOSE_CODE`], and one whose peer has gone away
///   without closing (answering no pings) is dropped, instead of either
///   being held open forever (docs/architecture.md §136).
///
/// `GraphQLWebSocket::serve` owns the socket's sink, so its output goes
/// through a channel and is forwarded here, which leaves this loop able
/// to send pings and close frames itself.
async fn serve_websocket(
    socket: axum::extract::ws::WebSocket,
    registry: Arc<schema::SchemaRegistry>,
    protocol: async_graphql_axum::GraphQLProtocol,
    state: GraphqlState,
) {
    use async_graphql::futures_util::{sink, StreamExt};
    use axum::extract::ws::{CloseFrame, Message};

    let limits = state.limits;
    // Subscribe before `connection_init` runs so a role revocation or
    // cross-instance gap landing during init cannot slip past unnoticed.
    let mut role_revocation_rx = state.revocation_broadcaster.subscribe_roles();
    let mut gap_rx = state.revocation_broadcaster.subscribe_gaps();
    let monitor_pool = state.pool.clone();

    let opened_at = tokio::time::Instant::now();
    // Milliseconds after `opened_at` that the last frame of any kind -
    // pongs included - arrived from the peer.
    let last_received = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (mut ws_sink, ws_stream) = socket.split();
    let ws_stream = ws_stream.inspect({
        let last_received = last_received.clone();
        move |_| {
            last_received.store(
                opened_at.elapsed().as_millis() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    });
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<Message>(16);
    let out_sink = sink::unfold(out_tx, |out_tx, message: Message| async move {
        out_tx.send(message).await.map(|()| out_tx)
    });
    // Sent the moment `connection_init` arrives.
    let (init_received_tx, init_received_rx) = tokio::sync::oneshot::channel::<()>();
    // Sent once `connection_init` authenticates with a JWT; dropped
    // unsent for an anonymous or refused connection, which never expires
    // or has a Role to revoke.
    let (auth_tx, auth_rx) = tokio::sync::oneshot::channel::<(String, std::time::SystemTime)>();

    let executor = CallerExecutor {
        registry,
        state: state.clone(),
        caller: Default::default(),
    };
    let caller = executor.caller.clone();

    let serve = async_graphql_axum::GraphQLWebSocket::new_with_pair(
        out_sink, ws_stream, executor, protocol,
    )
    .on_connection_init(move |payload| {
        let _ = init_received_tx.send(());
        async move {
            let credential = auth::resolve_role_from_connection_init(
                &payload,
                state.identity.as_ref(),
                &state.pool,
            )
            .await?;
            let mut data = async_graphql::Data::default();
            let connection_caller = match credential {
                Some((role, valid_until)) => {
                    let _ = auth_tx.send((role.id.clone(), valid_until));
                    ConnectionCaller::Role(role.id)
                }
                None => ConnectionCaller::Anonymous,
            };
            let _ = caller.set(connection_caller);
            // docs/architecture.md §74 - this connection's own
            // running-subscription count.
            data.insert(limits::ConnectionSubscriptions::default());
            Ok(data)
        }
    })
    .serve();
    let server_close = async move {
        if tokio::time::timeout(limits.websocket_init_timeout, init_received_rx)
            .await
            .is_err()
        {
            return ServerClose::InitTimeout;
        }
        let (role_id, valid_until) = match auth_rx.await {
            Ok(auth) => auth,
            Err(_) => return std::future::pending().await,
        };
        match check_role_active(&monitor_pool, &role_id).await {
            Ok(true) => {}
            Ok(false) => return ServerClose::RoleRevoked,
            Err(()) => return ServerClose::InternalError,
        }
        let remaining = valid_until
            .duration_since(std::time::SystemTime::now())
            .unwrap_or_default();
        let sleep = tokio::time::sleep(remaining);
        tokio::pin!(sleep);
        let mut revocation_open = true;
        let mut gap_open = true;
        loop {
            tokio::select! {
                () = &mut sleep => return ServerClose::CredentialExpired,
                revoked = role_revocation_rx.recv(), if revocation_open => match revoked {
                    Ok(revoked) => {
                        if revoked.role_id == role_id {
                            return ServerClose::RoleRevoked;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        match check_role_active(&monitor_pool, &role_id).await {
                            Ok(true) => {}
                            Ok(false) => return ServerClose::RoleRevoked,
                            Err(()) => return ServerClose::InternalError,
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        revocation_open = false;
                    }
                },
                changed = gap_rx.changed(), if gap_open => match changed {
                    Ok(()) => {
                        match check_role_active(&monitor_pool, &role_id).await {
                            Ok(true) => {}
                            Ok(false) => return ServerClose::RoleRevoked,
                            Err(()) => return ServerClose::InternalError,
                        }
                    }
                    Err(_) => {
                        gap_open = false;
                    }
                },
            }
        }
    };
    tokio::pin!(serve, server_close);
    let schedule = ping_schedule(opened_at, limits.websocket_ping_interval);
    let mut ping = schedule.map(|(first_tick, interval, _)| {
        let mut ping = tokio::time::interval_at(first_tick, interval);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping
    });
    // A peer silent this long is gone. Also bounds each send: a gone
    // peer stops reading, and once the socket's buffers fill a send
    // would otherwise wait out TCP's own retransmission timeout.
    let dead_after = schedule.map(|(_, _, dead_after)| dead_after);

    let mut serving = true;
    loop {
        tokio::select! {
            () = &mut serve, if serving => serving = false,
            message = out_rx.recv() => match message {
                Some(message) => {
                    if !send_bounded(&mut ws_sink, message, dead_after).await {
                        return;
                    }
                }
                // `serve` finished and everything it sent is forwarded.
                None => return,
            },
            () = next_ping(&mut ping) => {
                let dead_after = dead_after.unwrap_or_default();
                let silent_for = opened_at.elapsed().saturating_sub(std::time::Duration::from_millis(
                    last_received.load(std::sync::atomic::Ordering::Relaxed),
                ));
                if silent_for >= dead_after {
                    // Nothing to say goodbye to: the peer isn't reading.
                    return;
                }
                if !send_bounded(&mut ws_sink, Message::Ping(Default::default()), Some(dead_after)).await {
                    return;
                }
            }
            reason = &mut server_close => {
                let (code, reason) = match reason {
                    ServerClose::InitTimeout => {
                        (INIT_TIMEOUT_CLOSE_CODE, "connection initialisation timeout")
                    }
                    ServerClose::CredentialExpired => {
                        (CREDENTIAL_EXPIRED_CLOSE_CODE, "credential expired")
                    }
                    ServerClose::RoleRevoked => {
                        (ROLE_REVOKED_CLOSE_CODE, "role revoked")
                    }
                    ServerClose::InternalError => {
                        (INTERNAL_ERROR_CLOSE_CODE, "internal error")
                    }
                };
                let close = Message::Close(Some(CloseFrame {
                    code,
                    reason: reason.into(),
                }));
                send_bounded(&mut ws_sink, close, dead_after).await;
                return;
            }
        }
    }
}

/// Pairs the first ping deadline, interval, and dead-peer timeout so direct
/// `GraphqlState` callers passing zero or overflowing intervals disable both
/// ping frames and the dead-peer timeout together instead of panicking or
/// dropping live connections on the first tick.
fn ping_schedule(
    opened_at: tokio::time::Instant,
    interval: Option<std::time::Duration>,
) -> Option<(
    tokio::time::Instant,
    std::time::Duration,
    std::time::Duration,
)> {
    let interval = interval.filter(|interval| !interval.is_zero())?;
    let first_tick = opened_at.checked_add(interval)?;
    let dead_after = interval.checked_mul(2)?;
    Some((first_tick, interval, dead_after))
}

/// Sends `message`, giving up after `limit`. `false` when the socket is
/// closed or the send timed out.
async fn send_bounded(
    sink: &mut async_graphql::futures_util::stream::SplitSink<
        axum::extract::ws::WebSocket,
        axum::extract::ws::Message,
    >,
    message: axum::extract::ws::Message,
    limit: Option<std::time::Duration>,
) -> bool {
    use async_graphql::futures_util::SinkExt;
    match limit {
        Some(limit) => matches!(
            tokio::time::timeout(limit, sink.send(message)).await,
            Ok(Ok(()))
        ),
        None => sink.send(message).await.is_ok(),
    }
}

/// The next ping tick, or never when pings are off.
async fn next_ping(ping: &mut Option<tokio::time::Interval>) {
    match ping {
        Some(ping) => {
            ping.tick().await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_graphql::futures_util::StreamExt;
    use async_graphql::{Executor, Value};
    use skilj_core::access_control::RevocationBroadcaster;
    use skilj_core::event_cache::EventCache;
    use skilj_core::event_store::EventBroadcaster;
    use skilj_core::plugin::{CommandDispatcher, ProjectionDispatcher, SnapshotDispatcher};
    use std::time::Duration;

    struct NoCommands;
    impl CommandDispatcher for NoCommands {
        fn dispatch(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &[skilj_core::event_store::Event],
        ) -> Option<skilj_core::error::Result<skilj_core::shared::CommandDecision>> {
            None
        }
        fn required_role(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            None
        }
        fn snapshot_name(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            None
        }
        fn dispatch_from_snapshot(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
            _: &[skilj_core::event_store::Event],
            _: &skilj_core::plugin::DecisionContext,
        ) -> Option<skilj_core::error::Result<skilj_core::shared::CommandDecision>> {
            None
        }
    }

    struct NoProjections;
    impl ProjectionDispatcher for NoProjections {
        fn keys(
            &self,
            _: &str,
            _: &str,
            _: &skilj_core::event_store::Event,
        ) -> Option<Vec<String>> {
            None
        }
        fn project(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &skilj_core::event_store::Event,
            _: &str,
        ) -> Option<skilj_core::error::Result<String>> {
            None
        }
        fn default_state(&self, _: &str, _: &str) -> Option<String> {
            None
        }
        fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            None
        }
        fn requires_capability(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            None
        }
    }

    struct NoSnapshots;
    impl SnapshotDispatcher for NoSnapshots {
        fn snapshot_names(&self, _: &str) -> Vec<&'static str> {
            Vec::new()
        }
        fn tag_key(&self, _: &str, _: &str) -> Option<&'static str> {
            None
        }
        fn owner_tag_key(&self, _: &str, _: &str) -> Option<Option<&'static str>> {
            None
        }
        fn version(&self, _: &str, _: &str) -> Option<u64> {
            None
        }
        fn fold(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &skilj_core::event_store::Event,
        ) -> Option<skilj_core::error::Result<String>> {
            None
        }
        fn default_state(&self, _: &str, _: &str) -> Option<String> {
            None
        }
    }

    fn uninitialized_executor() -> CallerExecutor {
        let pool = skilj_core::db::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .expect("lazy pool parses");
        let state = GraphqlState {
            pool,
            parked_delivery_retry_permits: Arc::new(tokio::sync::Semaphore::new(1)),
            bootstrap: skilj_core::bootstrap::BootstrapGate::new(None),
            identity: None,
            dispatcher: Arc::new(NoCommands),
            projection_dispatcher: Arc::new(NoProjections),
            snapshot_dispatcher: Arc::new(NoSnapshots),
            projection_query_wait_timeout: Duration::from_secs(1),
            max_events_per_read: 100,
            limits: Default::default(),
            key_service: None,
            event_broadcaster: EventBroadcaster::new(4),
            revocation_broadcaster: RevocationBroadcaster::new(),
            event_cache: EventCache::new(4),
            template_cache: skilj_core::template_cache::TemplateCache::new(),
            command_batcher: skilj_core::command_batcher::CommandBatcher::new(),
            naming: Default::default(),
            federation: None,
        };
        CallerExecutor {
            registry: Arc::new(schema::SchemaRegistry::for_test()),
            state,
            caller: Default::default(),
        }
    }

    #[test]
    fn uninitialized_caller_executor_fails_closed_with_unauthenticated() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let executor = uninitialized_executor();
            let resp = executor
                .execute(async_graphql::Request::new("{ __typename }"))
                .await;
            assert_eq!(resp.errors.len(), 1);
            assert_eq!(
                resp.errors[0]
                    .extensions
                    .as_ref()
                    .and_then(|e| e.get("code")),
                Some(&Value::from("unauthenticated"))
            );

            let mut stream =
                executor.execute_stream(async_graphql::Request::new("{ __typename }"), None);
            let stream_resp = stream.next().await.expect("one error response");
            assert_eq!(stream_resp.errors.len(), 1);
            assert_eq!(
                stream_resp.errors[0]
                    .extensions
                    .as_ref()
                    .and_then(|e| e.get("code")),
                Some(&Value::from("unauthenticated"))
            );
            assert!(stream.next().await.is_none());
        });
    }

    #[test]
    fn ping_schedule_disables_zero_and_overflow_and_pairs_valid_intervals() {
        let opened_at = tokio::time::Instant::now();
        let one_day = Duration::from_secs(86_400);
        let one_day_plus_one = Duration::from_secs(86_401);
        let thirty_secs = Duration::from_secs(30);

        assert_eq!(ping_schedule(opened_at, None), None);
        assert_eq!(ping_schedule(opened_at, Some(Duration::ZERO)), None);
        assert_eq!(ping_schedule(opened_at, Some(Duration::MAX)), None);
        assert_eq!(
            ping_schedule(opened_at, Some(Duration::from_secs(u64::MAX / 2 + 1))),
            None
        );

        assert_eq!(
            ping_schedule(opened_at, Some(thirty_secs)),
            Some((opened_at + thirty_secs, thirty_secs, thirty_secs * 2))
        );
        assert_eq!(
            ping_schedule(opened_at, Some(one_day)),
            Some((opened_at + one_day, one_day, one_day * 2))
        );
        assert_eq!(
            ping_schedule(opened_at, Some(one_day_plus_one)),
            Some((
                opened_at + one_day_plus_one,
                one_day_plus_one,
                one_day_plus_one * 2
            ))
        );
    }
}
