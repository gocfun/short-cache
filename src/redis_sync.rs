use futures_util::StreamExt;
use redis::{aio::ConnectionLike, Client, RedisResult};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::broadcast, task::JoinHandle, time};

pub(crate) const EVENT_CAPACITY: usize = 256;
const MAX_KEY_BYTES: usize = 512;
const IO_TIMEOUT: Duration = Duration::from_secs(3);
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
pub struct InvalidationChannel(String);

impl InvalidationChannel {
    /// Scope Pub/Sub to your deployment and DB. Redis channel names are shared
    /// across logical database numbers.
    pub fn new(deployment: &str, redis_db: i64) -> Self {
        Self(format!("{deployment}:short-cache:v1:{redis_db}"))
    }

    /// Publish only after committing the update to the source of truth.
    pub async fn publish<C: ConnectionLike + Send>(
        &self,
        connection: &mut C,
        key: &str,
    ) -> RedisResult<usize> {
        if key.is_empty() || key.len() > MAX_KEY_BYTES {
            return Err(redis::RedisError::from((
                redis::ErrorKind::ClientError,
                "invalid short-cache key length",
            )));
        }
        redis::cmd("PUBLISH")
            .arg(&self.0)
            .arg(key)
            .query_async(connection)
            .await
    }
}

#[derive(Clone)]
pub struct RedisInvalidations(Arc<Listener>);

struct Listener {
    sender: broadcast::Sender<Invalidation>,
    connected: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

#[derive(Clone)]
pub(crate) enum Invalidation {
    Key(Arc<str>),
    Reset,
}

impl RedisInvalidations {
    /// Start inside a Tokio runtime. Each node can reuse this connection across
    /// all its synchronized caches. Dropping the last handle stops the listener.
    pub fn listen(client: Client, channel: InvalidationChannel) -> Self {
        let (sender, _) = broadcast::channel(EVENT_CAPACITY);
        let connected = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(run_listener(
            client,
            channel,
            sender.clone(),
            connected.clone(),
        ));
        Self(Arc::new(Listener {
            sender,
            connected,
            task,
        }))
    }

    /// Indicates whether the listener has subscribed and queued the initial reset.
    pub fn is_connected(&self) -> bool {
        self.0.connected.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<Invalidation> {
        self.0.sender.subscribe()
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run_listener(
    client: Client,
    channel: InvalidationChannel,
    sender: broadcast::Sender<Invalidation>,
    connected: Arc<AtomicBool>,
) {
    loop {
        let subscribed = time::timeout(IO_TIMEOUT, async {
            let mut connection = client.get_async_pubsub().await?;
            connection.subscribe(&channel.0).await?;
            Ok::<_, redis::RedisError>(connection)
        })
        .await;
        if let Ok(Ok(mut connection)) = subscribed {
            let _ = sender.send(Invalidation::Reset);
            connected.store(true, Ordering::Release);
            let mut messages = connection.on_message();
            while let Some(message) = messages.next().await {
                let value = message.get_payload_bytes();
                if !value.is_empty() && value.len() <= MAX_KEY_BYTES {
                    if let Ok(key) = std::str::from_utf8(value) {
                        let _ = sender.send(Invalidation::Key(Arc::from(key)));
                    }
                }
            }
            connected.store(false, Ordering::Release);
            let _ = sender.send(Invalidation::Reset);
            tracing::debug!("Short cache Redis subscription disconnected");
        }
        time::sleep(RECONNECT_DELAY).await;
    }
}
