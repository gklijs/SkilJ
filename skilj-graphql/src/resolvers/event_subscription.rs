//! `surface EventSubscription` - `allEvents`, `eventsByType`. `ReadAccess`-
//! gated like `ProjectionQuery` (`require_read_mapping`, not
//! `require_admin_mapping` - see the surface's own `GrantScopedToBoundedContext`
//! guarantee). The last surface out of [§8](../../../docs/architecture.md#open-for-a-future-pass)/[§9](../../../docs/architecture.md#next-steps)'s backlog - see
//! `docs/architecture.md`'s own write-up of this pass, and
//! `skilj_core::event_store::EventBroadcaster`'s own doc comment, for why
//! a single-process, in-memory broadcast is the architecturally correct
//! delivery mechanism here, not a simplification (`specs/skilj.allium`'s
//! own Excludes list rules out multi-instance deployment entirely).
//!
//! Both fields share one shape: resolve the caller/access mapping/target
//! `EventType`(s) up front; `state.event_broadcaster.subscribe()` next -
//! see the comment at that exact call site (drift audit finding #4,
//! 2026-08-20) for why it comes *before* the `bounded_context_events`
//! snapshot read just after it, not the reverse; build the initial
//! `Subscription` value from that snapshot via
//! `event_store::create_all_events_subscription`/`create_event_type_subscription`
//! (the pure rule, unchanged); then hand back a
//! `crate::stream_gen::try_stream_fn` stream that pulls from the
//! already-subscribed receiver for as long as
//! the connection lives, re-running `deliver_to_subscriptions` (also
//! unchanged) per delivered event against a *freshly refetched*
//! `access_mapping` - never the snapshot captured at subscribe time (see
//! below). `filters` is real wire-shape (matching
//! `CreateEventTypeSubscription`'s own signature faithfully) and real
//! behaviour now that `matches_filters`/`valid_filters` are real -
//! `create_event_type_subscription`'s own `valid_filters` call rejects an
//! invalid filter the normal way, via `to_graphql_error`.
//!
//! **Ending the stream, never silently continuing** - both cases below
//! yield exactly one final `Err` then return, the "stop polling the
//! instant an `Err` is yielded" mechanism `async_graphql::dynamic`'s own
//! `Subscription::collect_streams` already provides (confirmed against
//! the installed crate source, not improvised):
//! - `RecvError::Lagged` - `DeliveryIsAtMostOnce`'s own guarantee ("no
//!   duplicates, no gaps... a transport-level disconnect is... the only
//!   signal" one was missed): falling behind ends the stream rather than
//!   silently skipping ahead.
//! - `RevocationClosesTheConnection`, via two independent paths (drift
//!   audit finding #4, 2026-08-20 - the first of these used to be the
//!   only one, which meant a revoked subscription in an otherwise-quiet
//!   bounded context stayed open indefinitely; see
//!   `revocation_closes_connection`'s own doc comment): a live-refetched
//!   `access_mapping` no longer active on the next delivered event -
//!   checked fresh against the database, never against the mapping
//!   snapshot captured at subscribe time - and, independently of any
//!   event ever arriving at all, a matching notification from
//!   `state.revocation_broadcaster`, published the instant
//!   `resolvers::access_management` actually revokes the mapping.

use super::{
    distinct_names, not_found, parse_filters, require_read_mapping, resolve_read_data_keys,
};
use crate::error::to_graphql_error;
use crate::naming::Naming;
use crate::GraphqlState;
use async_graphql::dynamic::{
    FieldValue, InputValue, SubscriptionField, SubscriptionFieldFuture, TypeRef,
};
use skilj_core::event_store::{self, Subscription};
use tokio::sync::broadcast::error::RecvError;

fn subscription_lagged_error(skipped: u64) -> async_graphql::Error {
    crate::error::coded(
        "subscription_lagged",
        format!(
            "this subscription fell {skipped} event(s) behind and cannot resume without a gap - \
         DeliveryIsAtMostOnce forbids silently skipping ahead, so the subscription is closed; \
         resubscribe with fromSequence set to the last sequence received to get the missed \
         events first"
        ),
    )
}

/// `EventBroadcaster::signal_gap`: events from another instance may have
/// been missed (docs/architecture.md §83) - the same outcome as lagging,
/// so the same code.
fn subscription_gap_error() -> async_graphql::Error {
    crate::error::coded(
        "subscription_lagged",
        "this instance may have missed events committed by another instance \
         (its cross-instance connection dropped) and cannot resume without a gap - \
         resubscribe with fromSequence set to the last sequence received to get the missed \
         events first",
    )
}

/// `RevocationClosesTheConnection`'s push half (drift audit finding #4,
/// see project memory `skilj-drift-audit-2026-08-20`) - both subscription
/// loops below `tokio::select!` against `state.revocation_broadcaster`
/// alongside their own `EventBroadcaster` receiver, and route whatever
/// they get from it through here. Doesn't replace the pre-existing
/// per-delivered-event re-check just below each call site - that one
/// still does real, separate work (a fresh `access_mapping` for
/// decrypt-on-read, e.g. a `can_read_sensitive` flip that isn't a
/// revocation at all) - this only adds the orthogonal "nothing has to
/// arrive for a revocation to close the connection" path that check
/// alone couldn't cover.
///
/// `Ok(true)`: close now, this notification named our own
/// `(role_id, bounded_context)`. `Ok(false)`: not ours, or nothing to act
/// on yet - keep looping. `Err`: a real I/O failure while re-checking a
/// lagged receiver, ready to `yield_error` as-is.
pub(crate) async fn revocation_closes_connection(
    pool: &skilj_core::db::Pool,
    role_id: &str,
    bounded_context_name: &str,
    revoked: Result<skilj_core::access_control::RevokedMapping, RecvError>,
) -> Result<bool, async_graphql::Error> {
    match revoked {
        Ok(revoked) => {
            Ok(revoked.role_id == role_id && revoked.bounded_context == bounded_context_name)
        }
        Err(RecvError::Lagged(_)) => {
            // May have missed a notification meant for us - a lagged
            // broadcast receiver gives no way to tell which ones, so the
            // only safe response is a direct, authoritative re-check
            // against the database rather than assuming either way.
            let still_active =
                skilj_core::db::get_active_role_access_mapping(pool, role_id, bounded_context_name)
                    .await
                    .map_err(to_graphql_error)?
                    .is_some();
            Ok(!still_active)
        }
        // No more revocation notifications will ever arrive on this
        // receiver - not fatal on its own, the per-delivered-event
        // re-check below still catches a revocation whenever the next
        // matching event happens to arrive, the same guarantee this
        // connection had before this push mechanism existed at all.
        Err(RecvError::Closed) => Ok(false),
    }
}

/// `allEvents(boundedContext: String!, eventTypes: [String!], fromSequence: Int): QueriedEvent!`
pub fn all_events_field(n: &Naming) -> SubscriptionField {
    SubscriptionField::new(n.root("allEvents"), TypeRef::named_nn(n.ty("QueriedEvent")), |ctx| {
        SubscriptionFieldFuture::new(async move {
            let state = ctx.data::<GraphqlState>()?.clone();
            let bounded_context_name = ctx.args.try_get("boundedContext")?.string()?.to_string();
            // Subscribed before `require_read_mapping` (mirroring
            // `websocket.rs` and drift audit finding #7's ordering for
            // `event_broadcaster`): a revocation committed after the access
            // check reads `Active` must already have a live receiver so a
            // quiet subscription cannot miss it and hang indefinitely.
            let mut revocation_rx = state.revocation_broadcaster.subscribe();
            let access_mapping =
                require_read_mapping(&ctx, &state.pool, &bounded_context_name).await?;

            let mut event_types = Vec::new();
            if let Some(list) = ctx.args.get("eventTypes").filter(|v| !v.is_null()) {
                for name in distinct_names(&list)? {
                    let et =
                        skilj_core::db::get_event_type(&state.pool, &bounded_context_name, &name)
                            .await
                            .map_err(to_graphql_error)?
                            .ok_or_else(|| not_found("EventType", &name))?;
                    event_types.push(et);
                }
            }
            let from_sequence = ctx
                .args
                .get("fromSequence")
                .filter(|v| !v.is_null())
                .map(|v| v.i64())
                .transpose()?;
            let epoch = ctx
                .args
                .get("epoch")
                .filter(|v| !v.is_null())
                .map(|v| v.string().map(str::to_string))
                .transpose()?;

            // Subscribed *before* the snapshot read just below, not after
            // (drift audit finding #7, 2026-08-20 - see project memory
            // `skilj-drift-audit-2026-08-20`) - this receiver's own doc
            // comment on `EventBroadcaster::subscribe` says it plainly:
            // "each see every event published after they were created".
            // An event committed in the gap between this call and the
            // snapshot read is now guaranteed to be either already in
            // that snapshot (and so already reflected in
            // `bounded_context_events`) or delivered live through `rx`
            // instead - not both: `deliver_to_subscriptions`'s own
            // `s.starting_sequence() < event.sequence` filter already
            // excludes anything at or below `from_sequence`, and
            // `from_sequence` here is computed as the snapshot's own
            // highest sequence, so an event the snapshot already
            // includes can never also be delivered live as a duplicate.
            // Subscribing *after* the snapshot, the old order, left a
            // real gap the other way: an event landing in that same
            // window postdated the snapshot (so `from_sequence` didn't
            // cover it) but predated this receiver's own creation (so
            // the broadcaster's fan-out, which only reaches receivers
            // that already existed at publish time, never delivered it
            // either) - silently missed, on both sides at once.
            let mut rx = state.event_broadcaster.subscribe();
            let mut gap_rx = state.event_broadcaster.subscribe_gaps();

            // The rule's default starting point is the bounded context's
            // latest sequence - one `MAX(sequence)`, resolved here and
            // passed as an explicit `from_sequence`, rather than loading
            // every event just to take their maximum (the pure function's
            // only use for its history argument).
            let (from_sequence, resume_span, delivered_up_to) = resolve_start(
                &state,
                &bounded_context_name,
                None,
                from_sequence,
                epoch.as_deref(),
            )
            .await?;

            let initial = event_store::create_all_events_subscription(
                &access_mapping,
                event_types,
                Some(from_sequence),
                &[],
                jiff::Timestamp::now(),
            )
            .map_err(to_graphql_error)?;

            let role_id = access_mapping.role.id.clone();
            let bounded_context_name = bounded_context_name.clone();

            // Released when this stream is dropped - see
            // `crate::limits::acquire_subscription_slot`.
            let slot = crate::limits::acquire_subscription_slot(
                &ctx,
                state.limits.max_subscriptions_per_connection,
            )?;
            Ok(crate::stream_gen::try_stream_fn(move |yielder| async move {
                let _slot = slot;
                let mut current = Subscription::AllEventsSubscription(Box::new(initial));
                // docs/architecture.md §84: the committed span between
                // `fromSequence` and the latest sequence at subscribe
                // time, delivered first, in order; live events at or
                // below `delivered_up_to` are then skipped as duplicates.
                let mut processed_up_to = delivered_up_to;
                let mut resume_after = from_sequence;
                while resume_after < resume_span {
                    let page = match resume_page(&state, &bounded_context_name, resume_after, resume_span).await {
                        Ok(page) if page.is_empty() => break,
                        Ok(page) => page,
                        Err(err) => {
                            yielder.yield_error(err).await;
                            return Ok(());
                        }
                    };
                    resume_after = page.last().expect("nonempty resume page").sequence;
                match deliver_batch(&state, &role_id, &bounded_context_name, &mut current, &page).await {
                    Ok(delivered) => {
                        for (sequence, rendered) in delivered {
                            yielder
                                .yield_ok(FieldValue::owned_any((sequence, rendered)))
                                .await;
                        }
                    }
                    Err(err) => {
                        yielder.yield_error(err).await;
                        return Ok(());
                    }
                }
                }
                loop {
                  let event = tokio::select! {
                    revoked = revocation_rx.recv() => {
                        match revocation_closes_connection(&state.pool, &role_id, &bounded_context_name, revoked).await {
                            Ok(true) => {
                                yielder
                                    .yield_error(to_graphql_error(
                                        skilj_core::access_control::Error::GrantNotActive,
                                    ))
                                    .await;
                                return Ok(());
                            }
                            Ok(false) => continue,
                            Err(err) => {
                                yielder.yield_error(err).await;
                                return Ok(());
                            }
                        }
                    }
                    Ok(()) = gap_rx.changed() => {
                        yielder.yield_error(subscription_gap_error()).await;
                        return Ok(());
                    }
                    event = rx.recv() => event,
                  };
                    match event {
                        Ok(event) => {
                            if event.bounded_context.name != bounded_context_name {
                                continue;
                            }
                            // docs/architecture.md §90: in sequence order,
                            // each once - anything skipped over is loaded,
                            // anything already processed dropped.
                            let ordered = match in_sequence_order(&state, &bounded_context_name, &mut processed_up_to, event).await {
                                Ok(ordered) => ordered,
                                Err(err) => {
                                    yielder.yield_error(err).await;
                                    return Ok(());
                                }
                            };
                            match deliver_batch(&state, &role_id, &bounded_context_name, &mut current, &ordered).await {
                                Ok(delivered) => {
                                    for (sequence, rendered) in delivered {
                                        yielder
                                            .yield_ok(FieldValue::owned_any((sequence, rendered)))
                                            .await;
                                    }
                                }
                                Err(err) => {
                                    yielder.yield_error(err).await;
                                    return Ok(());
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            yielder.yield_error(subscription_lagged_error(n)).await;
                            return Ok(());
                        }
                        Err(RecvError::Closed) => return Ok(()),
                    }
                }
            }))
        })
    })
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "eventTypes",
        TypeRef::named_nn_list(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "fromSequence",
        TypeRef::named(TypeRef::INT),
    ))
    // docs/architecture.md §176: the database epoch `fromSequence` was
    // read in (the `epoch` query).
    .argument(InputValue::new("epoch", TypeRef::named(TypeRef::STRING)))
}

/// `eventsByType(boundedContext: String!, eventType: String!, filters: [FilterInput!], fromSequence: Int): QueriedEvent!`
pub fn events_by_type_field(n: &Naming) -> SubscriptionField {
    SubscriptionField::new(n.root("eventsByType"), TypeRef::named_nn(n.ty("QueriedEvent")), |ctx| {
        SubscriptionFieldFuture::new(async move {
            let state = ctx.data::<GraphqlState>()?.clone();
            let bounded_context_name = ctx.args.try_get("boundedContext")?.string()?.to_string();
            // Subscribed before `require_read_mapping` (mirroring
            // `websocket.rs` and drift audit finding #7's ordering for
            // `event_broadcaster`): a revocation committed after the access
            // check reads `Active` must already have a live receiver so a
            // quiet subscription cannot miss it and hang indefinitely.
            let mut revocation_rx = state.revocation_broadcaster.subscribe();
            let access_mapping =
                require_read_mapping(&ctx, &state.pool, &bounded_context_name).await?;
            let event_type_name = ctx.args.try_get("eventType")?.string()?.to_string();
            let event_type = skilj_core::db::get_event_type(
                &state.pool,
                &bounded_context_name,
                &event_type_name,
            )
            .await
            .map_err(to_graphql_error)?
            .ok_or_else(|| not_found("EventType", &event_type_name))?;

            let filters = match ctx.args.get("filters").filter(|v| !v.is_null()) {
                Some(value) => parse_filters(&value)?,
                None => Vec::new(),
            };

            let from_sequence = ctx
                .args
                .get("fromSequence")
                .filter(|v| !v.is_null())
                .map(|v| v.i64())
                .transpose()?;
            let epoch = ctx
                .args
                .get("epoch")
                .filter(|v| !v.is_null())
                .map(|v| v.string().map(str::to_string))
                .transpose()?;

            // Subscribed before the snapshot read just below - see
            // `all_events_field`'s own identical comment for why (drift
            // audit finding #7).
            let mut rx = state.event_broadcaster.subscribe();
            let mut gap_rx = state.event_broadcaster.subscribe_gaps();

            // See `all_events_field`'s identical step.
            let (from_sequence, resume_span, delivered_up_to) = resolve_start(
                &state,
                &bounded_context_name,
                Some(&event_type_name),
                from_sequence,
                epoch.as_deref(),
            )
            .await?;

            let initial = event_store::create_event_type_subscription(
                &access_mapping,
                &event_type,
                filters,
                Some(from_sequence),
                &[],
                jiff::Timestamp::now(),
            )
            .map_err(to_graphql_error)?;

            let role_id = access_mapping.role.id.clone();
            let bounded_context_name = bounded_context_name.clone();

            // Released when this stream is dropped - see
            // `crate::limits::acquire_subscription_slot`.
            let slot = crate::limits::acquire_subscription_slot(
                &ctx,
                state.limits.max_subscriptions_per_connection,
            )?;
            Ok(crate::stream_gen::try_stream_fn(move |yielder| async move {
                let _slot = slot;
                let mut current = Subscription::EventTypeSubscription(Box::new(initial));
                // docs/architecture.md §84: the committed span between
                // `fromSequence` and the latest sequence at subscribe
                // time, delivered first, in order; live events at or
                // below `delivered_up_to` are then skipped as duplicates.
                let mut processed_up_to = delivered_up_to;
                let mut resume_after = from_sequence;
                while resume_after < resume_span {
                    let page = match resume_page(&state, &bounded_context_name, resume_after, resume_span).await {
                        Ok(page) if page.is_empty() => break,
                        Ok(page) => page,
                        Err(err) => {
                            yielder.yield_error(err).await;
                            return Ok(());
                        }
                    };
                    resume_after = page.last().expect("nonempty resume page").sequence;
                match deliver_batch(&state, &role_id, &bounded_context_name, &mut current, &page).await {
                    Ok(delivered) => {
                        for (sequence, rendered) in delivered {
                            yielder
                                .yield_ok(FieldValue::owned_any((sequence, rendered)))
                                .await;
                        }
                    }
                    Err(err) => {
                        yielder.yield_error(err).await;
                        return Ok(());
                    }
                }
                }
                loop {
                  let event = tokio::select! {
                    revoked = revocation_rx.recv() => {
                        match revocation_closes_connection(&state.pool, &role_id, &bounded_context_name, revoked).await {
                            Ok(true) => {
                                yielder
                                    .yield_error(to_graphql_error(
                                        skilj_core::access_control::Error::GrantNotActive,
                                    ))
                                    .await;
                                return Ok(());
                            }
                            Ok(false) => continue,
                            Err(err) => {
                                yielder.yield_error(err).await;
                                return Ok(());
                            }
                        }
                    }
                    Ok(()) = gap_rx.changed() => {
                        yielder.yield_error(subscription_gap_error()).await;
                        return Ok(());
                    }
                    event = rx.recv() => event,
                  };
                    match event {
                        Ok(event) => {
                            if event.bounded_context.name != bounded_context_name {
                                continue;
                            }
                            // docs/architecture.md §90: in sequence order,
                            // each once - anything skipped over is loaded,
                            // anything already processed dropped.
                            let ordered = match in_sequence_order(&state, &bounded_context_name, &mut processed_up_to, event).await {
                                Ok(ordered) => ordered,
                                Err(err) => {
                                    yielder.yield_error(err).await;
                                    return Ok(());
                                }
                            };
                            match deliver_batch(&state, &role_id, &bounded_context_name, &mut current, &ordered).await {
                                Ok(delivered) => {
                                    for (sequence, rendered) in delivered {
                                        yielder
                                            .yield_ok(FieldValue::owned_any((sequence, rendered)))
                                            .await;
                                    }
                                }
                                Err(err) => {
                                    yielder.yield_error(err).await;
                                    return Ok(());
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            yielder.yield_error(subscription_lagged_error(n)).await;
                            return Ok(());
                        }
                        Err(RecvError::Closed) => return Ok(()),
                    }
                }
            }))
        })
    })
    .argument(InputValue::new(
        "boundedContext",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "eventType",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "filters",
        TypeRef::named_nn_list(n.ty("FilterInput")),
    ))
    .argument(InputValue::new(
        "fromSequence",
        TypeRef::named(TypeRef::INT),
    ))
    // docs/architecture.md §176: the database epoch `fromSequence` was
    // read in (the `epoch` query).
    .argument(InputValue::new("epoch", TypeRef::named(TypeRef::STRING)))
}

/// Where a subscription starts, and what it replays first (docs/
/// architecture.md §84): `(from_sequence, resume_span, delivered_up_to)`.
/// Without `fromSequence` it starts at the latest committed sequence and
/// replays nothing. With one below the latest, the committed events in
/// between (all of the bounded context's, or `event_type`'s only) are
/// the resume span - delivered before any live event, so a caller that
/// read up to `fromSequence` (or last received it before a disconnect)
/// misses nothing committed before this subscription existed. The span
/// is loaded lazily in pages of at most `max_events_per_read` events.
/// One above the latest is refused with
/// `from_sequence_not_committed` (§148), and an `epoch` other than the
/// database's current one with `epoch_changed` (§176): after a failover
/// the log may end before `fromSequence`, or reuse it for other events,
/// so it isn't refused by its value alone. Must run after the broadcaster
/// subscription: anything committed after the latest sequence read here
/// arrives live, and anything at or below it is skipped when it does.
async fn resolve_start(
    state: &GraphqlState,
    bounded_context: &str,
    _event_type: Option<&str>,
    from_sequence: Option<i64>,
    epoch: Option<&str>,
) -> async_graphql::Result<(i64, i64, i64)> {
    let (latest, current_epoch) =
        skilj_core::db::latest_sequence_and_epoch(&state.pool, bounded_context)
            .await
            .map_err(to_graphql_error)?;
    skilj_core::db::require_epoch(epoch, &current_epoch).map_err(to_graphql_error)?;
    let latest = latest.unwrap_or(-1);
    // A sequence past the latest committed one can't be one the caller
    // read - most likely another bounded context's, or one from before
    // this bounded context was deleted and recreated. Started from it,
    // the subscription would drop every live event up to it as already
    // processed: silently empty until the bounded context caught up
    // (docs/architecture.md §148, §88's reasoning for `waitForSequence`).
    if let Some(from) = from_sequence.filter(|from| *from > latest) {
        return Err(crate::error::coded(
            "from_sequence_not_committed",
            format!(
                "fromSequence {from} is past the latest committed sequence {latest} of \
             {bounded_context:?} - pass a sequence already read, or omit it to start from now"
            ),
        ));
    }
    let start = from_sequence.unwrap_or(latest);
    Ok((start, latest, latest))
}

/// Load one bounded page up to the subscribe-time watermark. Delivery filters
/// event types and rechecks access for each page. No entire resume span is kept.
async fn resume_page(
    state: &GraphqlState,
    bounded_context: &str,
    after: i64,
    through: i64,
) -> async_graphql::Result<Vec<skilj_core::event_store::Event>> {
    let limit = i64::try_from(state.max_events_per_read.max(1)).unwrap_or(i64::MAX);
    let mut page = skilj_core::db::list_events_for_bounded_context_from_limited(
        &state.pool,
        bounded_context,
        after,
        limit,
    )
    .await
    .map_err(to_graphql_error)?;
    page.retain(|event| event.sequence <= through);
    Ok(page)
}

/// The live feed's ordering (docs/architecture.md §90). Events reach the
/// broadcaster in the order their commits *published*, not the order they
/// committed: two concurrent local commits publish in either order, and
/// another instance's event arrives later, via its `NOTIFY`, than one this
/// instance committed after it. Commits happen in sequence order within a
/// bounded context (the sequence row's lock is held to commit), so when
/// `event` is visible every lower sequence is committed too: anything
/// between `processed_up_to` and `event` is loaded from Postgres and
/// returned first, and an event at or below `processed_up_to` (a late
/// arrival already loaded, or one the resume span covered) is dropped.
/// `processed_up_to` counts every event of the bounded context, delivered
/// to this subscription or not. A jump over more than
/// `max_events_per_read` events ends the stream like a lag, rather than
/// loading an unbounded range.
async fn in_sequence_order(
    state: &GraphqlState,
    bounded_context: &str,
    processed_up_to: &mut i64,
    event: skilj_core::event_store::Event,
) -> async_graphql::Result<Vec<skilj_core::event_store::Event>> {
    if event.sequence <= *processed_up_to {
        return Ok(Vec::new());
    }
    let missing = event.sequence - *processed_up_to - 1;
    let mut ordered = Vec::new();
    if missing > 0 {
        if u64::try_from(missing).unwrap_or(u64::MAX) > state.max_events_per_read.max(1) as u64 {
            return Err(subscription_lagged_error(missing.unsigned_abs()));
        }
        let loaded = skilj_core::db::list_events_for_bounded_context_from_limited(
            &state.pool,
            bounded_context,
            *processed_up_to,
            missing,
        )
        .await
        .map_err(to_graphql_error)?;
        ordered.extend(loaded.into_iter().filter(|e| e.sequence < event.sequence));
    }
    *processed_up_to = event.sequence;
    ordered.push(event);
    Ok(ordered)
}

/// Committed events, in order, delivered to one subscription: the grant
/// re-checked live (never the subscribe-time snapshot -
/// `RevocationClosesTheConnection`), decrypt-on-read keys resolved
/// against it, private-field grants read fresh, then
/// `deliver_to_subscriptions` for each. Returns each `(sequence, rendered
/// payload)` to push; an `Err` ends the stream with it. Shared by the
/// resume span and the live feed of both event subscriptions.
///
/// The grant, the private-field grants and the data keys are read once
/// per call, not once per event (docs/architecture.md §154): a resume
/// span is up to `max_events_per_read` events, and a live batch
/// (`in_sequence_order`) can be too, and each read used to cost several
/// queries per event. A batch is assembled and delivered in one step, so
/// reading them at its start is as fresh as reading them per event was.
async fn deliver_batch(
    state: &GraphqlState,
    role_id: &str,
    bounded_context_name: &str,
    current: &mut Subscription,
    events: &[skilj_core::event_store::Event],
) -> async_graphql::Result<Vec<(i64, String)>> {
    // Everything below reads the database; events this subscription
    // can't select (another type, a failed filter) need none of it
    // (docs/architecture.md §85).
    let selected: Vec<_> = events
        .iter()
        .filter(|event| event_store::subscription_selects(current, event))
        .collect();
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let fresh_mapping =
        skilj_core::db::get_active_role_access_mapping(&state.pool, role_id, bounded_context_name)
            .await
            .map_err(to_graphql_error)?
            .ok_or_else(|| to_graphql_error(skilj_core::access_control::Error::GrantNotActive))?;

    let mut data_keys = std::collections::HashMap::new();
    for event in &selected {
        resolve_read_data_keys(
            &state.pool,
            bounded_context_name,
            &event.event_type.sensitive_fields,
            &event.payload,
            &fresh_mapping,
            state.key_service.as_ref(),
            &mut data_keys,
        )
        .await?;
    }

    let reader = fresh_mapping.role.clone();
    current.set_access_mapping(fresh_mapping);
    let private_field_grants = skilj_core::db::list_active_private_field_grants_for_grantee(
        &state.pool,
        bounded_context_name,
        &reader,
    )
    .await
    .map_err(to_graphql_error)?;
    Ok(selected
        .into_iter()
        .flat_map(|event| {
            event_store::deliver_to_subscriptions(
                event,
                std::slice::from_ref(current),
                |sk, sv| {
                    data_keys
                        .get(&(sk.to_string(), sv.to_string()))
                        .cloned()
                        .flatten()
                },
                &private_field_grants,
            )
        })
        .map(|delivered| (delivered.event.sequence, delivered.rendered_payload))
        .collect())
}
