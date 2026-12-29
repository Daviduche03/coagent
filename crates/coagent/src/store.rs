//! One tiny durable-storage trait. Everything CoAgent needs to survive a restart
//! (document state, leases/overlays/patch log, agent context) is saved through it.
//!
//! Built in: [`MemoryKv`] (tests), [`FileKv`] (single server, zero setup),
//! [`RedisKv`] (feature `redis`, production). Implement [`KvStore`] to use anything else.

use crate::adapters::{
    AdapterError, ContextAdapter, ContextEvent, RoomMetadata, RoomRegistryAdapter,
};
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

    /// Delete `key` if present.
    async fn delete(&self, key: &str) -> Result<(), AdapterError>;

    /// List keys starting with `prefix`.
    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, AdapterError>;

    /// Compare-and-set: set `key` to `value` only if its current value equals
    /// `expected` (`None` means "key must not exist"). Returns whether the set happened.
    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: String,
    ) -> Result<bool, AdapterError>;
}

pub(crate) fn storage<E: std::fmt::Display>(e: E) -> AdapterError {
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
    async fn delete(&self, key: &str) -> Result<(), AdapterError> {
        self.0.write().await.remove(key);
        Ok(())
    }
    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, AdapterError> {
        let map = self.0.read().await;
        let mut keys: Vec<String> = map
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        keys.sort();
        Ok(keys)
    }
    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: String,
    ) -> Result<bool, AdapterError> {
        let mut map = self.0.write().await;
        let matches = match (expected, map.get(key).map(|s| s.as_str())) {
            (None, None) => true,
            (Some(e), Some(c)) => e == c,
            _ => false,
        };
        if matches {
            map.insert(key.to_string(), value);
        }
        Ok(matches)
    }
}

/// One file per key under a directory. Writes are atomic (temp file + rename).
pub struct FileKv {
    dir: PathBuf,
    cas_lock: Mutex<()>,
}

impl FileKv {
    pub fn new(dir: impl Into<PathBuf>) -> std::io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            cas_lock: Mutex::new(()),
        })
    }
    fn sanitize(key: &str) -> String {
        key.chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '~' })
            .collect()
    }
    fn path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{}.json", Self::sanitize(key)))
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
        // Unique tmp name per write: concurrent writers of the same key
        // (e.g. several agents in one room) must not share a tmp path —
        // one rename would ENOENT the others.
        static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("key");
        let tmp = path.with_file_name(format!("{stem}.{}.{n}.tmp", std::process::id()));
        tokio::fs::write(&tmp, &value).await.map_err(storage)?;
        let renamed = tokio::fs::rename(&tmp, &path).await;
        if renamed.is_err() {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
        renamed.map_err(storage)
    }
    async fn delete(&self, key: &str) -> Result<(), AdapterError> {
        match tokio::fs::remove_file(self.path(key)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(storage(e)),
        }
    }
    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, AdapterError> {
        let safe_prefix = Self::sanitize(prefix);
        let mut read_dir = tokio::fs::read_dir(&self.dir).await.map_err(storage)?;
        let mut keys = Vec::new();
        while let Some(entry) = read_dir.next_entry().await.map_err(storage)? {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(stem) = name.strip_suffix(".json") {
                if stem.starts_with(&safe_prefix) {
                    // '~' was the sanitized form of ':' (and any other
                    // non-alphanumeric char); map it back so typical keys
                    // like "doc:{room}" round-trip. Lossy for literal '~'.
                    keys.push(stem.replace('~', ":"));
                }
            }
        }
        keys.sort();
        Ok(keys)
    }
    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: String,
    ) -> Result<bool, AdapterError> {
        let _guard = self.cas_lock.lock().await;
        let current = self.get(key).await?;
        let matches = match (expected, current.as_deref()) {
            (None, None) => true,
            (Some(e), Some(c)) => e == c,
            _ => false,
        };
        if matches {
            self.set(key, value).await?;
        }
        Ok(matches)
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
    async fn delete(&self, key: &str) -> Result<(), AdapterError> {
        let mut c = self.conn.clone();
        redis::AsyncCommands::del(&mut c, format!("{}{key}", self.prefix))
            .await
            .map_err(storage)
    }
    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, AdapterError> {
        let mut c = self.conn.clone();
        let pattern = format!("{}{prefix}*", self.prefix);
        let mut cursor: u64 = 0;
        let mut keys = Vec::new();
        loop {
            let (next_cursor, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1000usize)
                .query_async(&mut c)
                .await
                .map_err(storage)?;
            cursor = next_cursor;
            for k in batch {
                if let Some(stripped) = k.strip_prefix(self.prefix.as_str()) {
                    keys.push(stripped.to_string());
                }
            }
            if cursor == 0 {
                break;
            }
        }
        Ok(keys)
    }
    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: String,
    ) -> Result<bool, AdapterError> {
        let mut c = self.conn.clone();
        let full_key = format!("{}{key}", self.prefix);
        match expected {
            None => redis::AsyncCommands::set_nx(&mut c, full_key, value)
                .await
                .map_err(storage),
            Some(exp) => {
                let script = redis::Script::new(
                    "if redis.call('get', KEYS[1]) == ARGV[1] then \
                     return redis.call('set', KEYS[1], ARGV[2]) and 1 or 0 \
                     else return 0 end",
                );
                let ok: bool = script
                    .key(full_key)
                    .arg(exp)
                    .arg(value)
                    .invoke_async(&mut c)
                    .await
                    .map_err(storage)?;
                Ok(ok)
            }
        }
    }
}

/// [`RoomRegistryAdapter`] backed by any [`KvStore`].
///
/// Keys:
/// - `meta:{room_id}` -> JSON [`RoomMetadata`]
/// - `meta-byref:{external_ref}` -> `room_id` string (only when `external_ref` is `Some`)
/// - `meta-index` -> JSON `Vec<String>` of room_ids (updated via CAS retry loop)
pub struct KvRoomRegistry {
    kv: Arc<dyn KvStore>,
}

impl KvRoomRegistry {
    pub fn new(kv: Arc<dyn KvStore>) -> Self {
        Self { kv }
    }

    async fn add_to_index(&self, room_id: &str) -> Result<(), AdapterError> {
        // CAS retry loop (max 5); contention beyond that is an error, not a silent overwrite.
        for _ in 0..5 {
            let current = self.kv.get("meta-index").await?;
            let mut ids: Vec<String> = match &current {
                Some(s) => serde_json::from_str(s).unwrap_or_default(),
                None => Vec::new(),
            };
            if ids.iter().any(|id| id == room_id) {
                return Ok(());
            }
            ids.push(room_id.to_string());
            let raw = serde_json::to_string(&ids).map_err(storage)?;
            if self
                .kv
                .compare_and_set("meta-index", current.as_deref(), raw)
                .await?
            {
                return Ok(());
            }
        }
        Err(AdapterError::Storage(
            "meta-index update contention after 5 CAS attempts".into(),
        ))
    }
}

#[async_trait]
impl RoomRegistryAdapter for KvRoomRegistry {
    async fn register(&self, meta: &RoomMetadata) -> Result<(), AdapterError> {
        // If an existing registration pointed at a different external_ref,
        // drop the stale reverse-index entry (best-effort).
        if let Ok(Some(prev)) = self.get(&meta.room_id).await {
            if let Some(old_ref) = &prev.external_ref {
                if meta.external_ref.as_deref() != Some(old_ref.as_str()) {
                    let _ = self.kv.delete(&format!("meta-byref:{old_ref}")).await;
                }
            }
        }
        let raw = serde_json::to_string(meta).map_err(storage)?;
        self.kv.set(&format!("meta:{}", meta.room_id), raw).await?;
        if let Some(external_ref) = &meta.external_ref {
            self.kv
                .set(
                    &format!("meta-byref:{external_ref}"),
                    meta.room_id.clone(),
                )
                .await?;
        }
        self.add_to_index(&meta.room_id).await
    }

    async fn get(&self, room_id: &RoomId) -> Result<Option<RoomMetadata>, AdapterError> {
        match self.kv.get(&format!("meta:{room_id}")).await? {
            Some(s) => Ok(serde_json::from_str(&s).ok()),
            None => Ok(None),
        }
    }

    async fn find_by_external_ref(
        &self,
        external_ref: &str,
    ) -> Result<Option<RoomId>, AdapterError> {
        self.kv.get(&format!("meta-byref:{external_ref}")).await
    }

    async fn list(&self) -> Result<Vec<RoomMetadata>, AdapterError> {
        let Some(raw) = self.kv.get("meta-index").await? else {
            return Ok(Vec::new());
        };
        let ids: Vec<String> = serde_json::from_str(&raw).unwrap_or_default();
        let mut out = Vec::new();
        for id in &ids {
            if let Some(meta) = self.get(id).await? {
                out.push(meta);
            }
        }
        Ok(out)
    }
}

#[cfg(feature = "postgres")]
pub use crate::postgres::PostgresKv;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_delete_list_cas() {
        let kv = MemoryKv::default();
        kv.set("doc:a", "1".into()).await.unwrap();
        kv.set("doc:b", "2".into()).await.unwrap();
        kv.set("room:a", "3".into()).await.unwrap();

        assert_eq!(kv.list_keys("doc:").await.unwrap(), vec!["doc:a", "doc:b"]);

        // CAS: create-only, matching, and mismatching.
        assert!(!kv.compare_and_set("doc:a", None, "x".into()).await.unwrap());
        assert!(kv.compare_and_set("doc:a", Some("1"), "x".into()).await.unwrap());
        assert_eq!(kv.get("doc:a").await.unwrap().as_deref(), Some("x"));
        assert!(!kv.compare_and_set("doc:a", Some("1"), "y".into()).await.unwrap());
        assert!(kv.compare_and_set("doc:c", None, "z".into()).await.unwrap());

        kv.delete("doc:a").await.unwrap();
        assert_eq!(kv.get("doc:a").await.unwrap(), None);
        assert_eq!(kv.list_keys("doc:").await.unwrap(), vec!["doc:b", "doc:c"]);
    }

    #[tokio::test]
    async fn kv_room_registry_roundtrip() {
        let kv: Arc<dyn KvStore> = Arc::new(MemoryKv::default());
        let reg = KvRoomRegistry::new(kv.clone());
        let meta = RoomMetadata {
            room_id: "room-1".into(),
            external_ref: Some("project:123".into()),
            tenant_id: Some("tenant-1".into()),
            created_at_ms: 100,
            updated_at_ms: 200,
            schema_version: 1,
        };
        reg.register(&meta).await.unwrap();

        let got = reg.get(&"room-1".to_string()).await.unwrap().unwrap();
        assert_eq!(got.room_id, "room-1");
        assert_eq!(got.external_ref.as_deref(), Some("project:123"));
        assert_eq!(got.tenant_id.as_deref(), Some("tenant-1"));

        assert_eq!(
            reg.find_by_external_ref("project:123").await.unwrap(),
            Some("room-1".to_string())
        );
        assert_eq!(reg.find_by_external_ref("nope").await.unwrap(), None);
        assert_eq!(reg.get(&"missing".to_string()).await.unwrap(), None);

        let list = reg.list().await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].room_id, "room-1");

        // Re-register same room: index must not duplicate.
        reg.register(&meta).await.unwrap();
        assert_eq!(reg.list().await.unwrap().len(), 1);
    }
}
