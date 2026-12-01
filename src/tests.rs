use super::{Invalidation, ShortCache};
use lru::LruCache;
use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{broadcast, Notify},
    time,
};

fn cache(capacity: usize, ttl: Duration) -> ShortCache<String> {
    ShortCache::new(NonZeroUsize::new(capacity).unwrap(), ttl)
}

#[tokio::test(start_paused = true)]
async fn expired_entry_refreshes_only_on_the_next_read() {
    let cache = cache(2, Duration::from_secs(30));
    let loads = Arc::new(AtomicUsize::new(0));

    for expected in ["first", "first"] {
        let loads = loads.clone();
        let value = cache
            .get_or_try_load("key", || async move {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ()>(expected.to_owned())
            })
            .await
            .unwrap();
        assert_eq!(&*value, expected);
    }
    assert_eq!(loads.load(Ordering::SeqCst), 1);

    time::advance(Duration::from_secs(31)).await;
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    let value = cache
        .get_or_try_load("key", || async {
            loads.fetch_add(1, Ordering::SeqCst);
            Ok::<_, ()>("refreshed".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(&*value, "refreshed");
    assert_eq!(loads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn evicts_least_recently_used_entry() {
    let cache = cache(2, Duration::from_secs(60));
    for key in ["a", "b"] {
        cache
            .get_or_try_load(key, || async { Ok::<_, ()>(key.to_owned()) })
            .await
            .unwrap();
    }
    cache
        .get_or_try_load("a", || async { Ok::<_, ()>("unexpected".to_owned()) })
        .await
        .unwrap();
    cache
        .get_or_try_load("c", || async { Ok::<_, ()>("c".to_owned()) })
        .await
        .unwrap();

    let loads = Arc::new(AtomicUsize::new(0));
    let count = loads.clone();
    let a = cache
        .get_or_try_load("a", || async move {
            count.fetch_add(1, Ordering::SeqCst);
            Ok::<_, ()>("a".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(&*a, "a");
    assert_eq!(loads.load(Ordering::SeqCst), 0);

    let count = loads.clone();
    let b = cache
        .get_or_try_load("b", || async move {
            count.fetch_add(1, Ordering::SeqCst);
            Ok::<_, ()>("b".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(&*b, "b");
    assert_eq!(loads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn concurrent_misses_share_one_loader() {
    let cache = Arc::new(cache(4, Duration::from_secs(60)));
    let loads = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let first = {
        let cache = cache.clone();
        let loads = loads.clone();
        let started = started.clone();
        let release = release.clone();
        tokio::spawn(async move {
            cache
                .get_or_try_load("shared", || async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    started.notify_one();
                    release.notified().await;
                    Ok::<_, ()>("value".to_owned())
                })
                .await
                .unwrap()
        })
    };
    started.notified().await;
    let second = {
        let cache = cache.clone();
        let loads = loads.clone();
        tokio::spawn(async move {
            cache
                .get_or_try_load("shared", || async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, ()>("other".to_owned())
                })
                .await
                .unwrap()
        })
    };
    tokio::task::yield_now().await;
    release.notify_one();

    assert_eq!(&*first.await.unwrap(), "value");
    assert_eq!(&*second.await.unwrap(), "value");
    assert_eq!(loads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn invalidation_during_load_prevents_refill() {
    let cache = Arc::new(cache(4, Duration::from_secs(60)));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let task = {
        let cache = cache.clone();
        let started = started.clone();
        let release = release.clone();
        tokio::spawn(async move {
            cache
                .get_or_try_load("key", || async move {
                    started.notify_one();
                    release.notified().await;
                    Ok::<_, ()>("old".to_owned())
                })
                .await
                .unwrap()
        })
    };
    started.notified().await;
    cache.invalidate("key");
    release.notify_one();
    assert_eq!(&*task.await.unwrap(), "old");

    let loads = Arc::new(AtomicUsize::new(0));
    let count = loads.clone();
    let refreshed = cache
        .get_or_try_load("key", || async move {
            count.fetch_add(1, Ordering::SeqCst);
            Ok::<_, ()>("new".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(&*refreshed, "new");
    assert_eq!(loads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn loader_errors_are_not_cached() {
    let cache = cache(2, Duration::from_secs(60));
    assert_eq!(
        cache
            .get_or_try_load("key", || async { Err::<String, _>("offline") })
            .await,
        Err("offline")
    );
    let recovered = cache
        .get_or_try_load("key", || async { Ok::<_, &str>("available".to_owned()) })
        .await
        .unwrap();
    assert_eq!(&*recovered, "available");
}

#[test]
fn reset_and_broadcast_lag_clear_cached_entries() {
    let (sender, receiver) = broadcast::channel(300);
    let cache = cache(4, Duration::from_secs(60));
    cache.state.lock().unwrap().incoming = Some(receiver);
    let mut entries = LruCache::new(NonZeroUsize::new(4).unwrap());
    entries.put("key".to_owned(), super::Slot::default());
    cache.state.lock().unwrap().entries = entries;

    assert!(sender.send(Invalidation::Reset).is_ok());
    cache.state.lock().unwrap().apply_invalidations();
    assert!(cache.state.lock().unwrap().entries.is_empty());

    let mut entries = LruCache::new(NonZeroUsize::new(4).unwrap());
    entries.put("key".to_owned(), super::Slot::default());
    cache.state.lock().unwrap().entries = entries;
    for index in 0..300 {
        let _ = sender.send(Invalidation::Key(Arc::from(index.to_string())));
    }
    cache.state.lock().unwrap().apply_invalidations();
    assert!(cache.state.lock().unwrap().entries.is_empty());
}

#[tokio::test]
async fn invalidate_removes_only_the_requested_key() {
    let cache = cache(4, Duration::from_secs(60));
    for key in ["keep", "remove"] {
        cache
            .get_or_try_load(key, || async { Ok::<_, ()>(key.to_owned()) })
            .await
            .unwrap();
    }
    cache.invalidate("remove");

    let kept = cache
        .get_or_try_load("keep", || async { Ok::<_, ()>("new".to_owned()) })
        .await
        .unwrap();
    assert_eq!(&*kept, "keep");
    let removed = cache
        .get_or_try_load("remove", || async { Ok::<_, ()>("new".to_owned()) })
        .await
        .unwrap();
    assert_eq!(&*removed, "new");
}
