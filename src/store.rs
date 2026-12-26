//! One tiny durable-storage trait. Everything CoAgent needs to survive a restart
//! (document state, leases/overlays/patch log, agent context) is saved through it.
//!
//! Built in: [`MemoryKv`] (tests), [`FileKv`] (single server, zero setup),
//! [`RedisKv`] (feature `redis`, production). Implement [`KvStore`] to use anything else.

use crate::adapters::{AdapterError, ContextAdapter, ContextEvent};
use crate::protocol::{ActorId, RoomId, Scope};
use async_trait::async_trait;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

#[async_trait]
pub trait KvStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<String>, AdapterError>;
    async fn set(&self, key: &str, value: String) -> Result<(), AdapterError>;
}

fn storage<E: std::fmt::Display>(e: E) -> AdapterError {
    AdapterError::Storage(e.to_string())
}

#[derive(Default)]
pub struct MemoryKv(RwLock<HashMap<String, String>>);

#[async_trait]
impl KvStore for MemoryKv {
    async fn get(&self, key: &str) -> Result<Option<String>, AdapterError> {
        Ok(self.0.read().await.get(key).cloned())
    }
    async fn set(&self, key: &str, value: String) -> Result<(), AdapterError> {
        self.0.write().await.insert(key.to_string(), value);
        Ok(())
    }
}

/// One file per key under a directory. Writes are atomic (temp file + rename).
pub struct FileKv {
    dir: PathBuf,
}

impl FileKv {
    pub fn new(dir: impl Into<PathBuf>) -> std::io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }
    fn path(&self, key: &str) -> PathBuf {
        let safe: String = key
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '~' })
            .collect();
        self.dir.join(format!("{safe}.json"))
    }
}

#[async_trait]
impl KvStore for FileKv {
    async fn get(&self, key: &str) -> Result<Option<String>, AdapterError> {
        match tokio::fs::read_to_string(self.path(key)).await {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(storage(e)),
        }
    }
    async fn set(&self, key: &str, value: String) -> Result<(), AdapterError> {
        let path = self.path(key);
        let tmp = path.with_extension("tmp");
        tokio::fs::write(&tmp, value).await.map_err(storage)?;
        tokio::fs::rename(&tmp, &path).await.map_err(storage)
    }
}

#[cfg(feature = "redis")]
pub struct RedisKv {
    conn: redis::aio::ConnectionManager,
    prefix: String,
}

#[cfg(feature = "redis")]
impl RedisKv {
    /// `url` like `redis://127.0.0.1:6379`. Auto-reconnects.
    pub async fn connect(url: &str) -> Result<Self, AdapterError> {
        let client = redis::Client::open(url).map_err(storage)?;
        let conn = redis::aio::ConnectionManager::new(client).await.map_err(storage)?;
        Ok(Self { conn, prefix: "coagent:".into() })
    }
}

#[cfg(feature = "redis")]
#[async_trait]
impl KvStore for RedisKv {
    async fn get(&self, key: &str) -> Result<Option<String>, AdapterError> {
        let mut c = self.conn.clone();
        redis::AsyncCommands::get(&mut c, format!("{}{key}", self.prefix))
            .await
            .map_err(storage)
    }
    async fn set(&self, key: &str, value: String) -> Result<(), AdapterError> {
        let mut c = self.conn.clone();
        redis::AsyncCommands::set(&mut c, format!("{}{key}", self.prefix), value)
            .await
            .map_err(storage)
    }
}

/// Built-in context memory: remembers what happened in a room and hands agents
/// the recent history for the scope they're about to work on. Swap it for
/// Supermemory / Mem0 / your RAG by implementing [`ContextAdapter`].
pub struct KvContextAdapter {
    kv: Arc<dyn KvStore>,
    write_lock: Mutex<()>,
}

const MAX_EVENTS: usize = 200;

impl KvContextAdapter {
    pub fn new(kv: Arc<dyn KvStore>) -> Self {
        Self { kv, write_lock: Mutex::new(()) }
    }
    async fn load(&self, room_id: &str) -> Vec<ContextEvent> {
        match self.kv.get(&format!("ctx:{room_id}")).await {
            Ok(Some(s)) => serde_json::from_str(&s).unwrap_or_default(),
            _ => Vec::new(),
        }
    }
}

#[async_trait]
impl ContextAdapter for KvContextAdapter {
    async fn on_event(&self, event: ContextEvent) -> Result<(), AdapterError> {
        let _guard = self.write_lock.lock().await;
        let mut events = self.load(&event.room_id).await;
        let key = format!("ctx:{}", event.room_id);
        events.push(event);
        if events.len() > MAX_EVENTS {
            events.drain(..events.len() - MAX_EVENTS);
        }
        self.kv.set(&key, serde_json::to_string(&events).map_err(storage)?).await
    }

    async fn get_context(
        &self,
        room_id: &RoomId,
        _actor_id: &ActorId,
        scope: &Scope,
        _intent: &str,
    ) -> Result<Option<String>, AdapterError> {
        let events = self.load(room_id).await;
        let lines: Vec<String> = events
            .iter()
            .filter(|e| e.scope.overlaps(scope))
            .rev()
            .take(8)
            .map(|e| format!("- {} {} on {}: {}", e.actor_id, e.kind, e.scope, e.summary))
            .collect();
        Ok(if lines.is_empty() { None } else { Some(lines.join("\n")) })
    }
}
