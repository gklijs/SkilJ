//! Bounded second-chance clock cache backed by `std::sync::RwLock`.
//!
//! Used by `skilj-core`'s hot in-process caches (`COMPILED_SCHEMA_CACHE`,
//! `token_contexts`, and `BlindIndex`'s derived HMAC key cache) so cache hits
//! take only a shared read lock (setting the entry's `referenced` flag with
//! a relaxed atomic store) and eviction replaces unreferenced slots instead
//! of clearing the entire map at capacity.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::sync::RwLockWriteGuard;
use std::sync::{PoisonError, RwLock};

struct ClockEntry<K, V> {
    key: K,
    value: V,
    referenced: AtomicBool,
}

pub(crate) struct ClockState<K, V> {
    index: HashMap<K, usize>,
    slots: Vec<Option<ClockEntry<K, V>>>,
    free: Vec<usize>,
    hand: usize,
}

impl<K, V> ClockState<K, V> {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            slots: Vec::new(),
            free: Vec::new(),
            hand: 0,
        }
    }
}

/// A bounded map with read-lock-only cache hits and second-chance clock
/// eviction. Every lock acquisition recovers from poison so a panic in an
/// unrelated thread cannot disable the cache.
pub(crate) struct ClockCache<K, V> {
    capacity: usize,
    state: RwLock<ClockState<K, V>>,
}

impl<K, V> ClockCache<K, V> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: RwLock::new(ClockState::new()),
        }
    }

    pub(crate) fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q> + Eq + Hash,
        Q: Hash + Eq + ?Sized,
        V: Clone,
    {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let &idx = state.index.get(key)?;
        let entry = state.slots.get(idx)?.as_ref()?;
        entry.referenced.store(true, Ordering::Relaxed);
        Some(entry.value.clone())
    }

    pub(crate) fn insert(&self, key: K, value: V)
    where
        K: Clone + Eq + Hash,
    {
        if self.capacity == 0 {
            return;
        }
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(&idx) = state.index.get(&key) {
            if let Some(Some(entry)) = state.slots.get_mut(idx) {
                entry.value = value;
                entry.referenced.store(true, Ordering::Relaxed);
                return;
            }
            // Invariant repair: stale index pointing at an empty slot.
            state.index.remove(&key);
        }

        if let Some(idx) = state.free.pop() {
            if let Some(slot) = state.slots.get_mut(idx) {
                *slot = Some(ClockEntry {
                    key: key.clone(),
                    value,
                    referenced: AtomicBool::new(true),
                });
                state.index.insert(key, idx);
                return;
            }
        }

        if state.slots.len() < self.capacity {
            let idx = state.slots.len();
            state.slots.push(Some(ClockEntry {
                key: key.clone(),
                value,
                referenced: AtomicBool::new(true),
            }));
            state.index.insert(key, idx);
            return;
        }

        // All slots up to `capacity` are allocated and `free` is empty: run a
        // bounded second-chance sweep clearing `referenced` until an
        // unreferenced slot is found and evicted.
        let len = state.slots.len();
        if len == 0 {
            return;
        }
        let mut idx = if state.hand >= len { 0 } else { state.hand };
        let mut victim = idx;
        for _ in 0..=len {
            let next = idx.saturating_add(1);
            let wrapped_next = if next >= len { 0 } else { next };
            match state.slots.get(idx).and_then(Option::as_ref) {
                Some(entry) if entry.referenced.load(Ordering::Relaxed) => {
                    entry.referenced.store(false, Ordering::Relaxed);
                    idx = wrapped_next;
                }
                None | Some(_) => {
                    victim = idx;
                    state.hand = wrapped_next;
                    break;
                }
            }
        }

        if let Some(slot) = state.slots.get_mut(victim) {
            if let Some(old) = slot.replace(ClockEntry {
                key: key.clone(),
                value,
                referenced: AtomicBool::new(true),
            }) {
                state.index.remove(&old.key);
            }
            state.index.insert(key, victim);
        }
    }

    pub(crate) fn remove<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q> + Eq + Hash,
        Q: Hash + Eq + ?Sized,
    {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let idx = state.index.remove(key)?;
        let slot = state.slots.get_mut(idx)?;
        let removed = slot.take()?;
        state.free.push(idx);
        Some(removed.value)
    }

    #[cfg(test)]
    pub(crate) fn clear(&self) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.index.clear();
        state.slots.clear();
        state.free.clear();
        state.hand = 0;
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        state.index.len()
    }

    #[cfg(test)]
    pub(crate) fn write_raw(&self) -> RwLockWriteGuard<'_, ClockState<K, V>> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_cache_second_chance_eviction_and_poison_recovery() {
        let zero: ClockCache<String, i32> = ClockCache::new(0);
        zero.insert("a".to_string(), 1);
        assert_eq!(zero.get("a"), None);
        assert_eq!(zero.len(), 0);

        let cache = ClockCache::new(3);
        cache.insert("a".to_string(), 1);
        cache.insert("b".to_string(), 2);
        cache.insert("c".to_string(), 3);
        assert_eq!(cache.len(), 3);

        // First insert clears referenced bits for a, b, c (all start referenced)
        // and evicts the hand position ("a").
        cache.insert("d".to_string(), 4);
        assert_eq!(cache.get("a"), None);
        assert_eq!(cache.get("b"), Some(2));
        // Only "b" is re-referenced; "c" remains unreferenced after the sweep.
        // Next insert must skip "b" (clearing its bit) and evict "c".
        cache.insert("e".to_string(), 5);
        assert_eq!(cache.get("c"), None);
        assert_eq!(cache.get("b"), Some(2));
        assert_eq!(cache.get("d"), Some(4));
        assert_eq!(cache.get("e"), Some(5));

        // Removing frees a slot that the next insert reuses without evicting.
        assert_eq!(cache.remove("d"), Some(4));
        assert_eq!(cache.len(), 2);
        cache.insert("f".to_string(), 6);
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.get("b"), Some(2));
        assert_eq!(cache.get("e"), Some(5));
        assert_eq!(cache.get("f"), Some(6));

        // Poison the RwLock and verify both get() and insert() recover.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = cache.write_raw();
            panic!("poison clock cache");
        }));
        assert_eq!(cache.get("b"), Some(2));
        cache.insert("g".to_string(), 7);
        assert_eq!(cache.get("g"), Some(7));
        assert_eq!(cache.len(), 3);

        cache.clear();
        assert_eq!(cache.len(), 0);
    }
}
