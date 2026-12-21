//! The in-memory per-bounded-context event cache the "Payload schema
//! shape" note's sibling passages describe throughout specs/skilj.allium
//! (search the spec for "in-memory event cache") - drift audit finding
//! #8 (project memory `skilj-drift-audit-2026-08-18`), closed here.
//! Named by `FetchEvents`/`ConsumeEvents`/`AcknowledgeEvents`,
//! `ProcessCommand`'s own DCB `matching_events` pre-check, and
//! `QueryEvents`/`CountEvents`/`InspectEvent` (`EventQuery`) as what
//! serves them - see each rule's own doc comment at its call site for
//! why those four groups, and only those four, are wired to this.
//!
//! **Postgres remains the source of truth throughout; this is purely a
//! read-path optimisation and never a limit on what is readable** - the
//! spec's own framing, taken literally: every read this cache can't
//! prove it fully covers falls back to an unmodified Postgres query
//! (`db::list_events_for_bounded_context`/`_from`, `db::list_events`,
//! `db::get_event_by_sequence` - all untouched by this module), and
//! every read it *can* answer returns exactly the same events a fresh
//! Postgres query would.
//!
//! **Design, in one pass**: one `ContextShard` per bounded context
//! (sharded under an outer read-mostly map so concurrent work on distinct
//! contexts never contends on one global lock), each holding a
//! [`VecDeque<Event>`] window ascending by `sequence`, capped at a
//! configured `capacity` (defaulting to 1000). Warmed once per bounded
//! context at startup ([`EventCache::warm`]) by fetching the most recent
//! `capacity` events; appended to as events commit
//! ([`EventCache::append`] / `EventCache::append_batch`, acquiring each
//! context's write lock once per batch).
//!
//! **Linearizable per-context single-flight coalescing**: concurrent
//! `freshen()` / `warm()` calls for the same bounded context coordinate
//! through two slots (`active` via `run_lock`, plus one `pending`
//! `watch::Receiver<Option<()>>` slot). Before calling
//! `db::events_table_identity`, a batch leader promotes itself from
//! `pending` to active while holding `run_lock`. Every caller whose
//! `freshen_state` check runs *before* Flight 1's promotion shares Flight 1
//! (`1` `events_table_identity` + `1` `refill`). Every caller whose
//! `freshen_state` check runs *after* Flight 1's promotion while Flight 1
//! holds `run_lock` joins the single `pending` Flight 2, whose leader waits
//! on `run_lock` and cannot promote until Flight 1 finishes. Absent a
//! racing re-registration/blind-tag erasure, table drop-and-recreate, or
//! `> capacity` new commits during Flight 1, Flight 2 performs `0` extra
//! `refill`s and `1` shared `events_table_identity` query (+ delta only if
//! a write raced). Thus across callers whose `freshen_state` checks run
//! before Flight 1's promotion or while Flight 1 holds `run_lock`, work is
//! bounded to `1` `refill` and `1..=2` `events_table_identity` queries
//! (preserving `@guarantee LatestEventsAlwaysAvailable`). An unpolled
//! future whose first `freshen_state` check occurs after Flight 1 and any
//! pending follow-up have already released `run_lock` starts a fresh
//! identity check, while still performing `0` extra `refill`s on a warm
//! window.
//!
//! **Coverage, not correctness, is what a request can fail**: once
//! freshened, a window only ever holds events it has proven are
//! complete back to `front().sequence`. A request needing anything older
//! returns `None` - a coverage miss, not a wrong answer - and its caller
//! falls back to Postgres for the *whole* request.
//!
//! **Declarations are served current**: every event leaves a window with
//! its bounded context's current registrations, reloaded whenever
//! `freshen`'s stamp of them changes - see `Registrations`
//! (docs/architecture.md §180).

use crate::db::Pool;
use crate::event_store::{Command, CommandType, Event, EventOrigin, EventType};
use crate::shared::Tag;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use tokio::sync::{watch, OwnedMutexGuard};

/// One bounded context's own recent-events window.
struct ContextWindow {
    /// Ascending by `sequence`, length capped at `EventCache::capacity`.
    events: VecDeque<Event>,
    /// The `events` table these came from (`db::events_table_identity`),
    /// or `None` for a window only `append` has touched.
    table: Option<crate::db::TableIdentity>,
    /// The bounded context's registrations as of `stamp`, or `None` until
    /// the next `freshen` loads them (docs/architecture.md §180).
    registrations: Option<Registrations>,
}

/// The current `EventType`s and `CommandType`s of one bounded context.
struct Registrations {
    stamp: crate::db::RegistrationsStamp,
    event_types: HashMap<String, EventType>,
    command_types: HashMap<String, CommandType>,
}

impl Registrations {
    fn current(&self, event: &Event) -> Event {
        let origin = match &event.origin {
            EventOrigin::CommandTriggered { command }
                if command
                    .command_type
                    .bounded_context
                    .same_as(&event.bounded_context) =>
            {
                match self.command_types.get(&command.command_type.name) {
                    Some(ct) => EventOrigin::CommandTriggered {
                        command: Box::new(Command {
                            id: command.id.clone(),
                            bounded_context: command.bounded_context.clone(),
                            command_type: ct.clone(),
                            payload: command.payload.clone(),
                            metadata: command.metadata.clone(),
                            encryption_keys: command.encryption_keys.clone(),
                            consistency_tags: command.consistency_tags.clone(),
                            consistency_query: command.consistency_query.clone(),
                            consistency_boundary: command.consistency_boundary,
                        }),
                    },
                    None => event.origin.clone(),
                }
            }
            origin => origin.clone(),
        };
        Event {
            bounded_context: event.bounded_context.clone(),
            event_type: self
                .event_types
                .get(&event.event_type.name)
                .unwrap_or(&event.event_type)
                .clone(),
            payload: event.payload.clone(),
            metadata: event.metadata.clone(),
            sequence: event.sequence,
            tags: event.tags.clone(),
            encryption_keys: event.encryption_keys.clone(),
            origin,
        }
    }
}

impl ContextWindow {
    fn serve(&self, event: &Event) -> Event {
        match &self.registrations {
            Some(r) => r.current(event),
            None => event.clone(),
        }
    }

    fn select(
        &self,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
        keep: impl Fn(&Event) -> bool,
    ) -> Vec<Event> {
        let from = self
            .events
            .partition_point(|e| e.sequence <= after_sequence);
        self.events
            .range(from..)
            .take_while(|e| up_to.is_none_or(|end| e.sequence <= end))
            .filter(|e| keep(e))
            .take(limit)
            .map(|e| self.serve(e))
            .collect()
    }

    fn highest_known_sequence(&self) -> Option<i64> {
        self.events.back().map(|e| e.sequence)
    }

    fn covers_from(&self) -> Option<i64> {
        self.events.front().map(|e| e.sequence)
    }

    fn push_from_database(&mut self, event: Event, capacity: usize) {
        if self
            .highest_known_sequence()
            .is_some_and(|highest| event.sequence <= highest)
        {
            return;
        }
        self.push_unchecked(event, capacity);
    }

    fn append_committed(&mut self, event: Event, capacity: usize) {
        match self.highest_known_sequence() {
            Some(highest) if event.sequence != highest + 1 => {}
            _ => self.push_unchecked(event, capacity),
        }
    }

    fn push_unchecked(&mut self, event: Event, capacity: usize) {
        self.events.push_back(event);
        while self.events.len() > capacity {
            self.events.pop_front();
        }
    }
}

#[derive(Default)]
struct FreshenState {
    /// Waiters for the next refresh batch that has not yet called
    /// `events_table_identity`.
    pending: Option<(u64, watch::Receiver<Option<()>>)>,
    next_batch_id: u64,
    #[cfg(test)]
    registered_waiters: usize,
}

#[cfg(test)]
#[derive(Default)]
struct ShardTestHooks {
    waiter_notify: tokio::sync::Notify,
    pause_before_refill: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    failures_remaining: std::sync::atomic::AtomicUsize,
}

struct ContextShard {
    window: RwLock<Option<ContextWindow>>,
    /// Acquired only by designated batch leaders, never by followers.
    run_lock: Arc<tokio::sync::Mutex<()>>,
    /// Poison-recovered, never held across `.await`.
    freshen_state: Mutex<FreshenState>,
    #[cfg(test)]
    hooks: ShardTestHooks,
}

impl Default for ContextShard {
    fn default() -> Self {
        Self {
            window: RwLock::new(None),
            run_lock: Arc::new(tokio::sync::Mutex::new(())),
            freshen_state: Mutex::new(FreshenState::default()),
            #[cfg(test)]
            hooks: ShardTestHooks::default(),
        }
    }
}

enum FreshenTicket {
    Leader(FreshenLeaderGuard),
    Follower(watch::Receiver<Option<()>>),
}

struct FreshenLeaderGuard {
    shard: Arc<ContextShard>,
    run_guard: Option<OwnedMutexGuard<()>>,
    batch_id: u64,
    promoted: bool,
    tx: Option<watch::Sender<Option<()>>>,
}

impl FreshenLeaderGuard {
    fn promote(&mut self) {
        let mut state = self
            .shard
            .freshen_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state
            .pending
            .as_ref()
            .is_some_and(|(id, _)| *id == self.batch_id)
        {
            state.pending = None;
        }
        self.promoted = true;
    }

    fn finish_ok(mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(()));
        }
        // Explicitly release `run_guard` only after signalling `tx`.
        drop(self.run_guard.take());
    }
}

impl Drop for FreshenLeaderGuard {
    fn drop(&mut self) {
        if !self.promoted {
            let mut state = self
                .shard
                .freshen_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if state
                .pending
                .as_ref()
                .is_some_and(|(id, _)| *id == self.batch_id)
            {
                state.pending = None;
            }
        }
        // Drop sender before releasing `run_guard`, never caching errors.
        drop(self.tx.take());
        drop(self.run_guard.take());
    }
}

/// See this module's own doc comment for the full design. `Clone` is cheap.
#[derive(Clone)]
pub struct EventCache {
    capacity: usize,
    shards: Arc<RwLock<HashMap<String, Arc<ContextShard>>>>,
}

impl EventCache {
    fn is_disabled(&self) -> bool {
        self.capacity == 0
    }

    /// Creates a cache keeping up to `capacity` recent events per bounded
    /// context (`0` disables the cache so every read falls back to Postgres).
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            shards: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn shard_for(&self, bounded_context: &str) -> Arc<ContextShard> {
        {
            let shards = self.shards.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(shard) = shards.get(bounded_context) {
                return shard.clone();
            }
        }
        let mut shards = self.shards.write().unwrap_or_else(PoisonError::into_inner);
        shards
            .entry(bounded_context.to_string())
            .or_default()
            .clone()
    }

    fn existing_shard(&self, bounded_context: &str) -> Option<Arc<ContextShard>> {
        let shards = self.shards.read().unwrap_or_else(PoisonError::into_inner);
        shards.get(bounded_context).cloned()
    }

    /// Seeds `bounded_context`'s own window from Postgres - the most recent
    /// `capacity` events, in ascending order.
    pub async fn warm(&self, pool: &Pool, bounded_context: &str) -> crate::error::Result<()> {
        if self.is_disabled() {
            return Ok(());
        }
        let shard = self.shard_for(bounded_context);
        self.run_coalesced(&shard, pool, bounded_context, true)
            .await
    }

    async fn refresh_registrations(
        &self,
        shard: &ContextShard,
        pool: &Pool,
        bounded_context: &str,
        stamp: crate::db::RegistrationsStamp,
    ) -> crate::error::Result<()> {
        let current = {
            let window = shard.window.read().unwrap_or_else(PoisonError::into_inner);
            match window.as_ref() {
                Some(w) => w.registrations.as_ref().is_some_and(|r| r.stamp == stamp),
                None => true,
            }
        };
        if current {
            return Ok(());
        }
        let event_types =
            crate::db::list_event_types_for_bounded_context(pool, bounded_context).await?;
        let command_types =
            crate::db::list_command_types_for_bounded_context(pool, bounded_context).await?;
        let mut window = shard.window.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(window) = window.as_mut() {
            window.registrations = Some(Registrations {
                stamp,
                event_types: event_types
                    .into_iter()
                    .map(|et| (et.name.clone(), et))
                    .collect(),
                command_types: command_types
                    .into_iter()
                    .map(|ct| (ct.name.clone(), ct))
                    .collect(),
            });
        }
        Ok(())
    }

    async fn refill(
        &self,
        shard: &ContextShard,
        pool: &Pool,
        bounded_context: &str,
        table: crate::db::TableIdentity,
    ) -> crate::error::Result<()> {
        let recent =
            crate::db::list_recent_events_for_bounded_context(pool, bounded_context, self.capacity)
                .await?;
        let mut window = shard.window.write().unwrap_or_else(PoisonError::into_inner);
        *window = Some(ContextWindow {
            events: recent.into(),
            table: Some(table),
            registrations: None,
        });
        Ok(())
    }

    /// The post-commit hook for one event this process committed.
    pub async fn append(&self, event: &Event) {
        self.append_batch(std::slice::from_ref(&event)).await;
    }

    /// Post-commit hook for a batch of events, acquiring each bounded
    /// context's shard write lock once per batch rather than once per event.
    pub(crate) async fn append_batch(&self, events: &[&Event]) {
        if self.is_disabled() {
            return;
        }
        let Some(first) = events.first() else {
            return;
        };
        let first_bc = first.bounded_context.name.as_str();
        if events.iter().all(|e| e.bounded_context.name == first_bc) {
            let shard = self.shard_for(first_bc);
            let mut slot = shard.window.write().unwrap_or_else(PoisonError::into_inner);
            let window = slot.get_or_insert_with(|| ContextWindow {
                events: VecDeque::new(),
                table: None,
                registrations: None,
            });
            for event in events {
                window.append_committed((*event).clone(), self.capacity);
            }
            return;
        }

        let mut grouped: HashMap<&str, Vec<&Event>> = HashMap::new();
        for event in events {
            grouped
                .entry(event.bounded_context.name.as_str())
                .or_default()
                .push(*event);
        }
        for (bc, bc_events) in grouped {
            let shard = self.shard_for(bc);
            let mut slot = shard.window.write().unwrap_or_else(PoisonError::into_inner);
            let window = slot.get_or_insert_with(|| ContextWindow {
                events: VecDeque::new(),
                table: None,
                registrations: None,
            });
            for event in bc_events {
                window.append_committed(event.clone(), self.capacity);
            }
        }
    }

    async fn run_coalesced(
        &self,
        shard: &Arc<ContextShard>,
        pool: &Pool,
        bounded_context: &str,
        force_refill: bool,
    ) -> crate::error::Result<()> {
        let mut retried = false;
        loop {
            let ticket = {
                let mut state = shard
                    .freshen_state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                #[cfg(test)]
                {
                    state.registered_waiters = state.registered_waiters.saturating_add(1);
                    shard.hooks.waiter_notify.notify_waiters();
                }
                if let Some((_, rx)) = &state.pending {
                    FreshenTicket::Follower(rx.clone())
                } else {
                    let batch_id = state.next_batch_id;
                    state.next_batch_id = state.next_batch_id.wrapping_add(1);
                    let (tx, rx) = watch::channel(None);
                    state.pending = Some((batch_id, rx));
                    FreshenTicket::Leader(FreshenLeaderGuard {
                        shard: shard.clone(),
                        run_guard: None,
                        batch_id,
                        promoted: false,
                        tx: Some(tx),
                    })
                }
            };

            match ticket {
                FreshenTicket::Leader(mut guard) => {
                    let run_guard = shard.run_lock.clone().lock_owned().await;
                    guard.run_guard = Some(run_guard);
                    // Linearizability cutoff: clear `pending` strictly before
                    // reading `events_table_identity` so callers checking
                    // `freshen_state` after this point form the single pending
                    // follow-up batch rather than reusing an older snapshot.
                    guard.promote();
                    let result = self
                        .freshen_once(shard, pool, bounded_context, force_refill)
                        .await;
                    if result.is_ok() {
                        guard.finish_ok();
                    }
                    return result;
                }
                FreshenTicket::Follower(mut rx) => {
                    if rx.borrow().is_some() {
                        return Ok(());
                    }
                    match rx.changed().await {
                        Ok(()) if rx.borrow().is_some() => return Ok(()),
                        Err(_) if rx.borrow().is_some() => return Ok(()),
                        Ok(()) | Err(_) => {
                            if retried {
                                return self
                                    .freshen_once(shard, pool, bounded_context, force_refill)
                                    .await;
                            }
                            retried = true;
                        }
                    }
                }
            }
        }
    }

    async fn freshen(
        &self,
        pool: &Pool,
        bounded_context: &str,
    ) -> crate::error::Result<Arc<ContextShard>> {
        let shard = self.shard_for(bounded_context);
        self.run_coalesced(&shard, pool, bounded_context, false)
            .await?;
        Ok(shard)
    }

    async fn freshen_once(
        &self,
        shard: &ContextShard,
        pool: &Pool,
        bounded_context: &str,
        force_refill: bool,
    ) -> crate::error::Result<()> {
        #[cfg(test)]
        {
            let mut remaining = shard
                .hooks
                .failures_remaining
                .load(std::sync::atomic::Ordering::Acquire);
            while let Some(next) = remaining.checked_sub(1) {
                match shard.hooks.failures_remaining.compare_exchange_weak(
                    remaining,
                    next,
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Err(crate::error::Error::Unsupported {
                            what: "injected_freshen_failure",
                        });
                    }
                    Err(actual) => remaining = actual,
                }
            }
        }
        let state = crate::db::events_table_identity(pool, bounded_context).await?;
        #[cfg(test)]
        {
            let hook = shard
                .hooks
                .pause_before_refill
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some((entered, release)) = hook {
                entered.notify_one();
                release.notified().await;
            }
        }
        if force_refill {
            self.refill(shard, pool, bounded_context, state.table)
                .await?;
            return self
                .refresh_registrations(shard, pool, bounded_context, state.registrations)
                .await;
        }
        let stale = {
            let window = shard.window.read().unwrap_or_else(PoisonError::into_inner);
            window
                .as_ref()
                .and_then(|w| w.registrations.as_ref())
                .is_some_and(|r| r.stamp != state.registrations)
        };
        if stale {
            self.refill(shard, pool, bounded_context, state.table)
                .await?;
        } else {
            self.freshen_events(shard, pool, bounded_context, state.table, state.latest)
                .await?;
        }
        self.refresh_registrations(shard, pool, bounded_context, state.registrations)
            .await
    }

    async fn freshen_events(
        &self,
        shard: &ContextShard,
        pool: &Pool,
        bounded_context: &str,
        table: crate::db::TableIdentity,
        latest: Option<i64>,
    ) -> crate::error::Result<()> {
        let (known, known_table) = {
            let window = shard.window.read().unwrap_or_else(PoisonError::into_inner);
            match window.as_ref() {
                Some(w) => (w.highest_known_sequence(), w.table.clone()),
                None => (None, None),
            }
        };
        if known_table.as_ref().is_some_and(|t| *t != table)
            || (known_table.is_none() && known.is_some())
        {
            return self.refill(shard, pool, bounded_context, table).await;
        }
        if known == latest {
            return Ok(());
        }
        let behind_by = latest.map(|l| l - known.unwrap_or(-1)).unwrap_or(0);
        if known.is_none() || behind_by > i64::try_from(self.capacity).unwrap_or(i64::MAX) {
            return self.refill(shard, pool, bounded_context, table).await;
        }
        let delta = crate::db::list_events_for_bounded_context_from(
            pool,
            bounded_context,
            known.unwrap_or(-1),
        )
        .await?;
        let mut slot = shard.window.write().unwrap_or_else(PoisonError::into_inner);
        let window = slot.get_or_insert_with(|| ContextWindow {
            events: VecDeque::new(),
            table: Some(table),
            registrations: None,
        });
        for event in delta {
            window.push_from_database(event, self.capacity);
        }
        Ok(())
    }

    /// Reads events after `after_sequence` when covered by the in-memory window.
    pub async fn try_events_after(
        &self,
        pool: &Pool,
        bounded_context: &str,
        after_sequence: i64,
    ) -> crate::error::Result<Option<Vec<Event>>> {
        Ok(self
            .try_events_where(pool, bounded_context, after_sequence, |_| true)
            .await?
            .map(|(events, _)| events))
    }

    async fn try_events_where(
        &self,
        pool: &Pool,
        bounded_context: &str,
        after_sequence: i64,
        keep: impl Fn(&Event) -> bool,
    ) -> crate::error::Result<Option<(Vec<Event>, i64)>> {
        self.try_events_bounded(
            pool,
            bounded_context,
            after_sequence,
            None,
            usize::MAX,
            keep,
        )
        .await
    }

    /// Bounded event read returning `None` on coverage miss.
    pub(crate) async fn try_events_bounded(
        &self,
        pool: &Pool,
        bounded_context: &str,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
        keep: impl Fn(&Event) -> bool,
    ) -> crate::error::Result<Option<(Vec<Event>, i64)>> {
        if self.is_disabled() {
            return Ok(None);
        }
        let shard = self.freshen(pool, bounded_context).await?;
        let slot = shard.window.read().unwrap_or_else(PoisonError::into_inner);
        let Some(window) = slot.as_ref() else {
            return Ok(Some((Vec::new(), -1)));
        };
        match window.covers_from() {
            None => Ok(Some((Vec::new(), -1))),
            Some(covers_from) if after_sequence >= covers_from - 1 => Ok(Some((
                window.select(after_sequence, up_to, limit, keep),
                window.highest_known_sequence().unwrap_or(-1),
            ))),
            Some(_) => Ok(None),
        }
    }

    fn has_evicted_past(&self, bounded_context: &str, after_sequence: i64) -> bool {
        let Some(shard) = self.existing_shard(bounded_context) else {
            return false;
        };
        let slot = shard.window.read().unwrap_or_else(PoisonError::into_inner);
        slot.as_ref().is_some_and(|w| {
            w.table.is_some()
                && w.covers_from()
                    .is_some_and(|front| front - 1 > after_sequence)
        })
    }

    /// Reads events matching any of `tags` after `after_sequence` when covered.
    pub async fn try_events_matching_tags(
        &self,
        pool: &Pool,
        bounded_context: &str,
        tags: &[Tag],
        after_sequence: i64,
    ) -> crate::error::Result<Option<(Vec<Event>, i64)>> {
        if self.has_evicted_past(bounded_context, after_sequence) {
            return Ok(None);
        }
        self.try_events_where(pool, bounded_context, after_sequence, |e| {
            tags.iter().any(|t| e.tags.contains(t))
        })
        .await
    }

    /// Reads events matching any item of `query` after `after_sequence` when covered.
    pub async fn try_events_matching_query(
        &self,
        pool: &Pool,
        bounded_context: &str,
        query: &[crate::shared::QueryItem],
        after_sequence: i64,
    ) -> crate::error::Result<Option<(Vec<Event>, i64)>> {
        if self.has_evicted_past(bounded_context, after_sequence) {
            return Ok(None);
        }
        self.try_events_where(pool, bounded_context, after_sequence, |e| {
            crate::event_store::query_matches(query, e)
        })
        .await
    }

    /// Looks up a single event by `sequence` when present in the window.
    pub async fn try_event_by_sequence(
        &self,
        pool: &Pool,
        bounded_context: &str,
        sequence: i64,
    ) -> crate::error::Result<Option<Event>> {
        if self.is_disabled() {
            return Ok(None);
        }
        let shard = self.freshen(pool, bounded_context).await?;
        let slot = shard.window.read().unwrap_or_else(PoisonError::into_inner);
        let Some(window) = slot.as_ref() else {
            return Ok(None);
        };
        Ok(window
            .events
            .binary_search_by_key(&sequence, |e| e.sequence)
            .ok()
            .and_then(|i| window.events.get(i).map(|e| window.serve(e))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::ContextCreator;
    use crate::event_store::{BoundedContext, BoundedContextStatus};
    use crate::shared::Metadata;

    /// The shard map and windows stay on `std::sync::RwLock`, never held
    /// across `.await` (docs/architecture.md §278). On
    /// `tokio::sync::RwLock` every lookup parks and wakes, and cold
    /// concurrent warm-up lost its speedup over sequential warm-up
    /// (`tests/startup_warm_up_concurrency.rs`: 253ms concurrent against
    /// 277ms sequential, now 72-84ms against 373-382ms). That test's
    /// timing margin cannot tell the two locks apart on a fast local
    /// Postgres, so the choice is pinned here.
    #[test]
    fn shard_locks_are_synchronous() {
        let cache = EventCache::new(1);
        let shards: &std::sync::RwLock<HashMap<String, Arc<ContextShard>>> = &cache.shards;
        let shard = cache.shard_for("bc");
        let window: &std::sync::RwLock<Option<ContextWindow>> = &shard.window;
        assert!(shards.read().unwrap().contains_key("bc"));
        assert!(window.read().unwrap().is_none());
    }

    fn test_event(bc_name: &str, sequence: i64) -> Event {
        let bc = BoundedContext {
            name: bc_name.to_string(),
            status: BoundedContextStatus::Active,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        Event {
            bounded_context: bc.clone(),
            event_type: EventType {
                bounded_context: bc,
                name: "Ev".to_string(),
                schema: "{}".to_string(),
                schema_version: 1,
                tag_mappings: Vec::new(),
                owner_tag_key: None,
                sensitive_fields: Vec::new(),
                private_fields: Vec::new(),
                blob_fields: Vec::new(),
                external_creation_allowed: true,
                direct_creation_allowed: true,
                system_triggered_allowed: false,
                system_triggered_schedule: None,
                missed_occurrence_policy: None,
                schedule_position: None,
                last_fired_at: None,
                event_read_allowed: true,
            },
            payload: format!(r#"{{"seq":{sequence}}}"#),
            metadata: Metadata {
                r#type: "Ev".to_string(),
                version: 1,
                client_id: "c".to_string(),
                created_at: jiff::Timestamp::UNIX_EPOCH,
                correlation_id: None,
                causation_id: None,
            },
            sequence,
            tags: Vec::new(),
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        }
    }

    #[tokio::test]
    async fn append_batch_updates_context_window_contiguously_and_groups_mixed_contexts() {
        let disabled = EventCache::new(0);
        let e1 = test_event("a", 1);
        disabled.append_batch(&[&e1]).await;
        assert!(disabled.existing_shard("a").is_none());

        let cache = EventCache::new(3);
        let a1 = test_event("a", 1);
        let a2 = test_event("a", 2);
        let a4_gap = test_event("a", 4);
        let a3 = test_event("a", 3);
        cache.append_batch(&[&a1, &a2, &a4_gap, &a3]).await;
        {
            let shard = cache.shard_for("a");
            let w = shard.window.read().unwrap_or_else(PoisonError::into_inner);
            let seqs: Vec<i64> = w
                .as_ref()
                .unwrap()
                .events
                .iter()
                .map(|e| e.sequence)
                .collect();
            // Gap seq 4 is dropped; contiguous seq 3 appends cleanly.
            assert_eq!(seqs, vec![1, 2, 3]);
        }

        // Mixed-context batch groups per context and enforces capacity.
        let a4 = test_event("a", 4);
        let b1 = test_event("b", 1);
        let b2 = test_event("b", 2);
        cache.append_batch(&[&a4, &b1, &b2]).await;
        {
            let a_shard = cache.shard_for("a");
            let a_seqs: Vec<i64> = a_shard
                .window
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .unwrap()
                .events
                .iter()
                .map(|e| e.sequence)
                .collect();
            assert_eq!(a_seqs, vec![2, 3, 4]);

            let b_shard = cache.shard_for("b");
            let b_seqs: Vec<i64> = b_shard
                .window
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .unwrap()
                .events
                .iter()
                .map(|e| e.sequence)
                .collect();
            assert_eq!(b_seqs, vec![1, 2]);
        }
    }

    #[derive(Clone, Default)]
    struct QueryLog(Arc<Mutex<Vec<String>>>);

    impl QueryLog {
        fn reset(&self) {
            self.0.lock().unwrap().clear();
            tracing::callsite::rebuild_interest_cache();
        }

        fn snapshot(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    #[derive(Default)]
    struct SqlFields {
        summary: String,
        statement: String,
    }

    impl tracing::field::Visit for SqlFields {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            match field.name() {
                "summary" => self.summary = value.to_string(),
                "db.statement" => self.statement = value.trim().to_string(),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.record_str(field, &format!("{value:?}"));
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for QueryLog {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() != "sqlx::query" {
                return;
            }
            let mut f = SqlFields::default();
            event.record(&mut f);
            let sql = if f.statement.is_empty() {
                f.summary
            } else {
                f.statement
            };
            self.0.lock().unwrap().push(sql.replace('\n', " "));
        }
    }

    async fn insert_raw_event(pool: &Pool, bc: &BoundedContext, et: &EventType, seq: i64) {
        let schema = crate::db::schema_ident(&bc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.events \
             (event_type_name, sequence, payload, metadata_type, metadata_version, \
              metadata_client_id, metadata_created_at, tags, origin_kind) \
             VALUES ($1, $2, $3, $4, 1, 'c', $5, '[]'::jsonb, 'directly_created')"
        )))
        .bind(&et.name)
        .bind(seq)
        .bind(format!(r#"{{"n":{seq}}}"#))
        .bind(&et.name)
        .bind(jiff_sqlx::Timestamp::from(jiff::Timestamp::UNIX_EPOCH))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.sequence SET next_value = GREATEST(next_value, $1)"
        )))
        .bind(seq)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn wait_for_registered(shard: &ContextShard, target: usize) {
        loop {
            let notified = shard.hooks.waiter_notify.notified();
            {
                let state = shard
                    .freshen_state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if state.registered_waiters >= target {
                    return;
                }
            }
            notified.await;
        }
    }

    #[test]
    fn concurrent_freshen_coalesces_per_context_and_stays_linearizable() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::Layer as _;

        let log = QueryLog::default();
        let subscriber = tracing_subscriber::registry().with(
            log.clone()
                .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
        );
        let dispatch = tracing::Dispatch::new(subscriber);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        tracing::dispatcher::with_default(&dispatch, || {
            rt.block_on(async {
                let Some(url) = skilj_test_support::database_url("skilj_event_cache_sf_test").await
                else {
                    eprintln!("skipping: no test database");
                    return;
                };
                let pool = match crate::db::connect_with(
                    &url,
                    crate::db::PgPoolOptions::new().max_connections(8),
                )
                .await
                {
                    Ok(pool) => pool,
                    Err(e) => {
                        eprintln!("skipping: connecting to the test database failed: {e}");
                        return;
                    }
                };
                crate::db::migrate(&pool)
                    .await
                    .expect("a migration failing is the code under test failing, never a skip");

                let suffix = crate::shared::generate_token_id();
                let bc_a = BoundedContext {
                    name: format!("eca_{suffix}"),
                    status: BoundedContextStatus::Active,
                    created_at: jiff::Timestamp::UNIX_EPOCH,
                    created_by: ContextCreator::SystemCreator,
                    template: None,
                };
                crate::db::insert_bounded_context(&pool, &bc_a)
                    .await
                    .unwrap();
                let et_a = EventType {
                    bounded_context: bc_a.clone(),
                    name: "Ev".to_string(),
                    schema: r#"{"type":"object"}"#.to_string(),
                    schema_version: 1,
                    tag_mappings: Vec::new(),
                    owner_tag_key: None,
                    sensitive_fields: Vec::new(),
                    private_fields: Vec::new(),
                    blob_fields: Vec::new(),
                    external_creation_allowed: true,
                    direct_creation_allowed: true,
                    system_triggered_allowed: false,
                    system_triggered_schedule: None,
                    missed_occurrence_policy: None,
                    schedule_position: None,
                    last_fired_at: None,
                    event_read_allowed: true,
                };
                crate::db::upsert_event_type(&pool, &et_a).await.unwrap();
                for seq in 0..10 {
                    insert_raw_event(&pool, &bc_a, &et_a, seq).await;
                }

                let count_queries = |queries: &[String]| {
                    let identity = queries
                        .iter()
                        .filter(|q| q.contains("::regclass::oid::bigint"))
                        .count();
                    let refills = queries
                        .iter()
                        .filter(|q| q.contains("ORDER BY sequence DESC LIMIT"))
                        .count();
                    (identity, refills)
                };

                // (a) Pre-cutoff deterministic coalescing: hold `run_lock` until all
                // 8 callers have registered in `pending`, then release -> exact 1
                // identity query and exact 1 refill.
                let cache = EventCache::new(64);
                let shard_a = cache.shard_for(&bc_a.name);
                let held = shard_a.run_lock.clone().lock_owned().await;
                log.reset();
                let mut handles = Vec::new();
                for _ in 0..8 {
                    let c = cache.clone();
                    let p = pool.clone();
                    let name = bc_a.name.clone();
                    handles.push(tokio::spawn(async move {
                        c.try_events_after(&p, &name, -1).await.unwrap().unwrap()
                    }));
                }
                wait_for_registered(&shard_a, 8).await;
                drop(held);
                for h in handles {
                    assert_eq!(h.await.unwrap().len(), 10);
                }
                let (id_q, refill_q) = count_queries(&log.snapshot());
                assert_eq!(id_q, 1, "pre-cutoff coalescing must run 1 identity query");
                assert_eq!(refill_q, 1, "pre-cutoff coalescing must run 1 refill");

                // Uncoordinated cold burst: exact 1 refill, 1..=8 identity queries
                // (1..=2 for callers overlapping Flight 1 before run_lock release).
                let cache_burst = EventCache::new(64);
                log.reset();
                let r = tokio::join!(
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                    cache_burst.try_events_after(&pool, &bc_a.name, -1),
                );
                for res in [r.0, r.1, r.2, r.3, r.4, r.5, r.6, r.7] {
                    assert_eq!(res.unwrap().unwrap().len(), 10);
                }
                let (id_q, refill_q) = count_queries(&log.snapshot());
                assert_eq!(refill_q, 1, "cold burst must run exactly 1 refill");
                assert!((1..=8).contains(&id_q), "identity queries={id_q}");

                // (b) Post-cutoff mid-flight coalescing + racing write seq=10
                // linearizability: Flight 1 pauses right after identity (past
                // promotion cutoff), seq=10 commits, 8 mid-flight callers register
                // in the single pending Flight 2, Flight 1 resumes -> 1 refill total,
                // 2 identity queries total, and all 8 mid-flight callers see seq=10.
                let cache_lin = EventCache::new(64);
                let shard_lin = cache_lin.shard_for(&bc_a.name);
                let entered = Arc::new(tokio::sync::Notify::new());
                let release = Arc::new(tokio::sync::Notify::new());
                *shard_lin
                    .hooks
                    .pause_before_refill
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) =
                    Some((entered.clone(), release.clone()));
                log.reset();
                let f1 = {
                    let c = cache_lin.clone();
                    let p = pool.clone();
                    let name = bc_a.name.clone();
                    tokio::spawn(async move {
                        c.try_events_after(&p, &name, -1).await.unwrap().unwrap()
                    })
                };
                entered.notified().await;
                insert_raw_event(&pool, &bc_a, &et_a, 10).await;

                let mut mid_handles = Vec::new();
                for _ in 0..8 {
                    let c = cache_lin.clone();
                    let p = pool.clone();
                    let name = bc_a.name.clone();
                    mid_handles.push(tokio::spawn(async move {
                        c.try_events_after(&p, &name, -1).await.unwrap().unwrap()
                    }));
                }
                // Wait for Flight 1 (1) + all 8 mid-flight callers (9 total).
                wait_for_registered(&shard_lin, 9).await;
                release.notify_one();
                let _ = f1.await.unwrap();
                for h in mid_handles {
                    let evs = h.await.unwrap();
                    assert_eq!(
                        evs.last().map(|e| e.sequence),
                        Some(10),
                        "every post-cutoff mid-flight caller must observe seq=10"
                    );
                }
                let (id_q, refill_q) = count_queries(&log.snapshot());
                assert_eq!(
                    refill_q, 1,
                    "post-cutoff Flight 2 must perform 0 extra refills"
                );
                assert_eq!(
                    id_q, 2,
                    "Flight 1 + coalesced Flight 2 must run exactly 2 identity queries"
                );

                // (c) Error recovery: injected leader failure wakes waiters without
                // caching the error so a single retry succeeds, and a persistent
                // error returns cleanly without looping.
                let cache_err = EventCache::new(64);
                let shard_err = cache_err.shard_for(&bc_a.name);
                shard_err
                    .hooks
                    .failures_remaining
                    .store(1, std::sync::atomic::Ordering::Release);
                let (e1, e2) = tokio::join!(
                    cache_err.try_events_after(&pool, &bc_a.name, -1),
                    cache_err.try_events_after(&pool, &bc_a.name, -1),
                );
                assert!(e1.is_err() || e2.is_err());
                assert!(e1.is_ok() || e2.is_ok());
                assert_eq!(
                    cache_err
                        .try_events_after(&pool, &bc_a.name, -1)
                        .await
                        .unwrap()
                        .unwrap()
                        .len(),
                    11
                );

                // Persistent error surfaces without infinite retry loops.
                shard_err
                    .hooks
                    .failures_remaining
                    .store(4, std::sync::atomic::Ordering::Release);
                let p_err = cache_err
                    .try_events_after(&pool, &bc_a.name, -1)
                    .await
                    .unwrap_err();
                assert!(matches!(
                    p_err,
                    crate::error::Error::Unsupported {
                        what: "injected_freshen_failure"
                    }
                ));
                shard_err
                    .hooks
                    .failures_remaining
                    .store(0, std::sync::atomic::Ordering::Release);

                // Cancelled leader: dropping a leader future while holding run_lock
                // clears pending / closes tx cleanly so subsequent callers succeed.
                let cache_cancel = EventCache::new(64);
                let shard_cancel = cache_cancel.shard_for(&bc_a.name);
                let entered_c = Arc::new(tokio::sync::Notify::new());
                let release_c = Arc::new(tokio::sync::Notify::new());
                *shard_cancel
                    .hooks
                    .pause_before_refill
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) =
                    Some((entered_c.clone(), release_c.clone()));
                let f_cancel = {
                    let c = cache_cancel.clone();
                    let p = pool.clone();
                    let name = bc_a.name.clone();
                    tokio::spawn(async move { c.try_events_after(&p, &name, -1).await })
                };
                entered_c.notified().await;
                f_cancel.abort();
                let _ = f_cancel.await;
                assert_eq!(
                    cache_cancel
                        .try_events_after(&pool, &bc_a.name, -1)
                        .await
                        .unwrap()
                        .unwrap()
                        .len(),
                    11
                );

                // (d) Cross-context isolation: a paused freshen on context A never
                // blocks append / try_events_after on context B.
                let bc_b = BoundedContext {
                    name: format!("ecb_{suffix}"),
                    status: BoundedContextStatus::Active,
                    created_at: jiff::Timestamp::UNIX_EPOCH,
                    created_by: ContextCreator::SystemCreator,
                    template: None,
                };
                crate::db::insert_bounded_context(&pool, &bc_b)
                    .await
                    .unwrap();
                let entered_iso = Arc::new(tokio::sync::Notify::new());
                let release_iso = Arc::new(tokio::sync::Notify::new());
                let shard_iso = cache_lin.shard_for(&bc_a.name);
                *shard_iso
                    .hooks
                    .pause_before_refill
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) =
                    Some((entered_iso.clone(), release_iso.clone()));
                let slow_a = {
                    let c = cache_lin.clone();
                    let p = pool.clone();
                    let name = bc_a.name.clone();
                    tokio::spawn(async move { c.try_events_after(&p, &name, -1).await })
                };
                entered_iso.notified().await;
                let b_ev = test_event(&bc_b.name, 1);
                cache_lin.append(&b_ev).await;
                let b_read = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    cache_lin.try_events_after(&pool, &bc_b.name, -1),
                )
                .await
                .expect("context B must not block behind context A's freshen")
                .unwrap()
                .unwrap();
                assert!(b_read.is_empty());
                release_iso.notify_one();
                slow_a.await.unwrap().unwrap();

                pool.close().await;
            })
        });
    }
}
