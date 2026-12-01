use gocfun_short_cache::{InvalidationChannel, RedisInvalidations, ShortCache};
use redis::ConnectionAddr;
use std::{net::ToSocketAddrs, num::NonZeroUsize, time::Duration};
use tokio::time::{sleep, timeout};

#[tokio::test]
#[ignore = "requires SHORT_CACHE_TEST_REDIS_URL pointing to an isolated loopback Redis"]
async fn redis_invalidation_reaches_independent_listeners() {
    let url = std::env::var("SHORT_CACHE_TEST_REDIS_URL")
        .expect("set SHORT_CACHE_TEST_REDIS_URL to a disposable loopback Redis");
    let client = redis::Client::open(url).unwrap();
    match &client.get_connection_info().addr {
        ConnectionAddr::Tcp(host, port) => {
            let addresses: Vec<_> = (host.as_str(), *port).to_socket_addrs().unwrap().collect();
            assert!(
                !addresses.is_empty() && addresses.iter().all(|address| address.ip().is_loopback()),
                "the Redis integration test only accepts loopback addresses"
            );
        }
        ConnectionAddr::TcpTls { host, port, .. } => {
            let addresses: Vec<_> = (host.as_str(), *port).to_socket_addrs().unwrap().collect();
            assert!(
                !addresses.is_empty() && addresses.iter().all(|address| address.ip().is_loopback()),
                "the Redis integration test only accepts loopback addresses"
            );
        }
        ConnectionAddr::Unix(_) => {}
    }
    let deployment = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let channel = InvalidationChannel::new(&deployment, client.get_connection_info().redis.db);
    let invalidations_a = RedisInvalidations::listen(client.clone(), channel.clone());
    let invalidations_b = RedisInvalidations::listen(client.clone(), channel.clone());
    let first = ShortCache::synchronized(
        NonZeroUsize::new(4).unwrap(),
        Duration::from_secs(60),
        &invalidations_a,
    );
    let second = ShortCache::synchronized(
        NonZeroUsize::new(4).unwrap(),
        Duration::from_secs(60),
        &invalidations_b,
    );
    let mut publisher = client.get_multiplexed_async_connection().await.unwrap();
    let subscriptions = timeout(Duration::from_secs(5), async {
        while !invalidations_a.is_connected() || !invalidations_b.is_connected() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        subscriptions.is_ok(),
        "both listeners should subscribe before publishing"
    );

    for cache in [&first, &second] {
        let value = cache
            .get_or_try_load("test:key", || async { Ok::<_, ()>("stale".to_owned()) })
            .await
            .unwrap();
        assert_eq!(&*value, "stale");
        let cached = cache
            .get_or_try_load("test:key", || async {
                Ok::<_, ()>("unexpected".to_owned())
            })
            .await
            .unwrap();
        assert_eq!(&*cached, "stale");
        let other = cache
            .get_or_try_load("other:key", || async {
                Ok::<_, ()>("preserved".to_owned())
            })
            .await
            .unwrap();
        assert_eq!(&*other, "preserved");
    }

    let subscribers = channel.publish(&mut publisher, "test:key").await.unwrap();
    assert_eq!(subscribers, 2);

    timeout(Duration::from_secs(2), async {
        loop {
            let first_value = first
                .get_or_try_load("test:key", || async { Ok::<_, ()>("refreshed".to_owned()) })
                .await
                .unwrap();
            let second_value = second
                .get_or_try_load("test:key", || async { Ok::<_, ()>("refreshed".to_owned()) })
                .await
                .unwrap();
            if &*first_value == "refreshed" && &*second_value == "refreshed" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both listeners should invalidate their local value");

    for cache in [&first, &second] {
        let other = cache
            .get_or_try_load("other:key", || async {
                Ok::<_, ()>("unexpected".to_owned())
            })
            .await
            .unwrap();
        assert_eq!(&*other, "preserved");
    }
}
