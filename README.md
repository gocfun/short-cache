# GocFun Short Cache

[![CI](https://github.com/gocfun/short-cache/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gocfun/short-cache/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/short_cache)](https://crates.io/crates/short_cache)
[![docs.rs](https://docs.rs/short_cache/badge.svg)](https://docs.rs/short_cache)

A bounded Tokio cache for short-lived data that can be loaded again from its
source. Each process keeps its own values in memory. Capacity counts entries,
and the least recently used entry is evicted when the cache fills.

## Installation

```sh
cargo add short_cache
```

Version 0.1.0 was published as [`gocfun_short_cache`](https://crates.io/crates/gocfun_short_cache/0.1.0).
To migrate, replace the dependency and change your Rust imports to `short_cache`.

## Local cache

Create a cache for one value type and load a value on demand.

```rust
use short_cache::ShortCache;
use std::{num::NonZeroUsize, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cache = ShortCache::new(NonZeroUsize::new(128).unwrap(), Duration::from_secs(30));
    let value = cache
        .get_or_try_load("catalog:featured", || async {
            Ok::<_, std::io::Error>(vec!["featured item"])
        })
        .await
        .unwrap();

    assert_eq!(value.as_slice(), &["featured item"]);
    cache.invalidate("catalog:featured");
}
```

The TTL starts after a successful load. The first read after expiry reloads
the value. Concurrent misses share a successful load while the key stays in
the cache. A loader error is returned to its caller and later reads can retry.

## Redis invalidation

Use a shared channel name for every publisher and subscriber in one deployment.
The channel includes the Redis database number because Redis Pub/Sub spans
logical databases. Use distinct key prefixes for datasets sharing a channel.
Keys sent over Pub/Sub must be 1 to 512 bytes long.

```rust,no_run
use short_cache::{InvalidationChannel, RedisInvalidations, ShortCache};
use std::{num::NonZeroUsize, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> redis::RedisResult<()> {
    let client = redis::Client::open("redis://127.0.0.1/")?;
    let channel = InvalidationChannel::new("catalog-prod", client.get_connection_info().redis.db);
    let listener = RedisInvalidations::listen(client.clone(), channel.clone());
    let _cache = ShortCache::<Vec<String>>::synchronized(
        NonZeroUsize::new(128).unwrap(),
        Duration::from_secs(30),
        &listener,
    );

    let mut publisher = client.get_multiplexed_async_connection().await?;
    // Publish after the source of truth has committed the update.
    channel.publish(&mut publisher, "catalog:featured").await?;
    Ok(())
}
```

Redis carries keys to invalidate. Values are loaded from the source by each
process. Pub/Sub is best effort. A dropped message or failed publish can leave
an entry stale until its TTL expires. A subscriber that reconnects clears its
cache before serving the next read. An in-flight load invalidated before it
completes may return its result to the original caller. The cache discards that
result for subsequent reads.
