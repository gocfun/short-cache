#![doc = include_str!("../README.md")]

mod redis_sync;
#[cfg(test)]
mod tests;

pub use redis_sync::{InvalidationChannel, RedisInvalidations};

use lru::LruCache;
use redis_sync::{Invalidation, EVENT_CAPACITY};
use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::broadcast, time::Instant};

pub struct ShortCache<V> {
    ttl: Duration,
    state: Mutex<State<V>>,
    _invalidations: Option<RedisInvalidations>,
}

struct State<V> {
    entries: LruCache<String, Slot<V>>,
    incoming: Option<broadcast::Receiver<Invalidation>>,
}

struct Slot<V> {
    loader: Arc<tokio::sync::Mutex<()>>,
    value: Option<(Instant, Arc<V>)>,
}

impl<V> Default for Slot<V> {
    fn default() -> Self {
        Self {
            loader: Arc::new(tokio::sync::Mutex::new(())),
            value: None,
        }
    }
}

impl<V> ShortCache<V> {
    pub fn new(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            ttl,
            state: Mutex::new(State {
                entries: LruCache::new(capacity),
                incoming: None,
            }),
            _invalidations: None,
        }
    }

    /// Caches with different value types can share one listener. Use distinct
    /// key prefixes for each dataset on the same channel.
    pub fn synchronized(
        capacity: NonZeroUsize,
        ttl: Duration,
        invalidations: &RedisInvalidations,
    ) -> Self {
        let mut cache = Self::new(capacity, ttl);
        cache
            .state
            .get_mut()
            .expect("cache state poisoned")
            .incoming = Some(invalidations.subscribe());
        cache._invalidations = Some(invalidations.clone());
        cache
    }

    pub fn invalidate(&self, key: &str) {
        self.state
            .lock()
            .expect("cache state poisoned")
            .entries
            .pop(key);
    }

    pub fn clear(&self) {
        self.state
            .lock()
            .expect("cache state poisoned")
            .entries
            .clear();
    }

    /// Expired keys load on the next read. Concurrent misses for a retained key
    /// share one successful load. Errors can be retried, and an invalidated load
    /// cannot refill the cache.
    pub async fn get_or_try_load<E, F, Fut>(&self, key: &str, load: F) -> Result<Arc<V>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
    {
        loop {
            let loader = {
                let mut state = self.state.lock().expect("cache state poisoned");
                state.apply_invalidations();
                let slot = state.entries.get_or_insert_mut_ref(key, Slot::default);
                if let Some(value) = slot.fresh(self.ttl) {
                    return Ok(value);
                }
                slot.loader.clone()
            };
            let _in_flight = loader.lock().await;
            {
                let mut state = self.state.lock().expect("cache state poisoned");
                state.apply_invalidations();
                let Some(slot) = state.current_slot(key, &loader) else {
                    continue;
                };
                if let Some(value) = slot.fresh(self.ttl) {
                    return Ok(value);
                }
            }

            let value = Arc::new(load().await?);
            let mut state = self.state.lock().expect("cache state poisoned");
            state.apply_invalidations();
            if let Some(slot) = state.current_slot(key, &loader) {
                slot.value = Some((Instant::now(), value.clone()));
            }
            return Ok(value);
        }
    }
}

impl<V> Slot<V> {
    fn fresh(&self, ttl: Duration) -> Option<Arc<V>> {
        self.value
            .as_ref()
            .filter(|(loaded_at, _)| loaded_at.elapsed() < ttl)
            .map(|(_, value)| value.clone())
    }
}

impl<V> State<V> {
    fn current_slot(
        &mut self,
        key: &str,
        loader: &Arc<tokio::sync::Mutex<()>>,
    ) -> Option<&mut Slot<V>> {
        self.entries
            .get_mut(key)
            .filter(|slot| Arc::ptr_eq(&slot.loader, loader))
    }

    fn apply_invalidations(&mut self) {
        let Some(incoming) = &mut self.incoming else {
            return;
        };
        for _ in 0..EVENT_CAPACITY {
            match incoming.try_recv() {
                Ok(Invalidation::Key(key)) => {
                    self.entries.pop(key.as_ref());
                }
                Ok(Invalidation::Reset) | Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    self.entries.clear();
                }
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => {
                    return;
                }
            }
        }
        // Bound work under the cache mutex even if producers keep publishing.
        // Clearing covers invalidations skipped by resubscribing.
        self.entries.clear();
        *incoming = incoming.resubscribe();
    }
}
