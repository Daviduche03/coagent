//! Built-in CRDT [`StateAdapter`] for CoAgent.
//!
//! Uses a causal **LWW-Element-Map CRDT** with Lamport logical clocks,
//! deterministic `(clock, actor_id)` tie-breaking, tombstones for deletes,
//! scope-level version tracking (preventing unrelated edits from causing CAS
//! retries), replica merging, and per-patch undo journaling.

use async_trait::async_trait;
use crate::adapters::{AdapterError, ApplyResult, StateAdapter};
use crate::store::KvStore;
use crate::protocol::{ActorId, PatchId, PatchOp, RoomId, Scope, Version};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// A single Last-Write-Wins CRDT register with tombstone support.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LwwRegister {
    pub value: Value,
    pub clock: u64,
    pub actor_id: ActorId,
    pub tombstone: bool,
}

impl LwwRegister {
    /// Deterministic causal ordering: higher `(clock, actor_id)` wins.
    /// Commutative, associative, and idempotent.
    pub fn dominates(&self, other: &LwwRegister) -> bool {
        (self.clock, &self.actor_id) >= (other.clock, &other.actor_id)
    }
}

/// Current persisted schema version for [`CrdtDocument`].
pub const SCHEMA_VERSION: u32 = 1;

/// Maximum number of ops accepted in a single patch.
pub const MAX_OPS_PER_PATCH: usize = 1000;

/// Maximum serialized size (bytes) of a single op value.
pub const MAX_VALUE_BYTES: usize = 1_048_576;

/// Maximum number of undo-journal entries retained per document.
pub const MAX_UNDO_JOURNAL: usize = 200;

/// Snapshot of a CRDT room document, suitable for peer-to-peer or multi-node merge.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrdtDocument {
    /// Persisted schema version (informational; written as `SCHEMA_VERSION`).
    #[serde(default)]
    pub schema_version: u32,
    pub room_version: Version,
    pub lamport_clock: u64,
    pub scope_versions: HashMap<String, Version>,
    pub registers: HashMap<String, LwwRegister>,
    /// Per-patch undo journal storing prior register states for clean per-actor rollback.
    /// Persisted (not skipped) so `revert` survives a restart. Capped at
    /// [`MAX_UNDO_JOURNAL`] entries — when exceeded, arbitrary entries are
    /// dropped (HashMap has no insertion order).
    #[serde(default)]
    pub undo_journal: HashMap<PatchId, Vec<(String, Option<LwwRegister>)>>,
}

impl Default for CrdtDocument {
    fn default() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            room_version: 0,
            lamport_clock: 0,
            scope_versions: HashMap::new(),
            registers: HashMap::new(),
            undo_journal: HashMap::new(),
        }
    }
}

impl CrdtDocument {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn scope_version(&self, scope: &Scope) -> Version {
        let key = scope.as_str();
        if key.is_empty() {
            return self.room_version;
        }
        *self.scope_versions.get(key).unwrap_or(&0)
    }

    fn bump_scope_and_ancestors(&mut self, scope: &Scope) -> Version {
        self.room_version += 1;
        let s = scope.as_str();
        if s.is_empty() {
            return self.room_version;
        }

        // Bump the target scope and all ancestor prefixes so coarse-scope
        // readers detect descendant mutations, while unrelated sibling scopes
        // keep their existing version untouched.
        let mut current = String::new();
        let mut target_ver = self.room_version;
        for (i, segment) in s.split('/').enumerate() {
            if i > 0 {
                current.push('/');
            }
            current.push_str(segment);
            let entry = self.scope_versions.entry(current.clone()).or_insert(0);
            *entry += 1;
            target_ver = *entry;
        }
        target_ver
    }

    /// Merge another CRDT replica into `self` (commutative, associative, idempotent).
    pub fn merge_replica(&mut self, remote: &CrdtDocument) {
        self.lamport_clock = self.lamport_clock.max(remote.lamport_clock);
        self.room_version = self.room_version.max(remote.room_version);

        for (scope, &ver) in &remote.scope_versions {
            let entry = self.scope_versions.entry(scope.clone()).or_insert(0);
            *entry = (*entry).max(ver);
        }

        for (path, remote_reg) in &remote.registers {
            match self.registers.get(path) {
                Some(local_reg) if local_reg.dominates(remote_reg) => {}
                _ => {
                    self.registers.insert(path.clone(), remote_reg.clone());
                }
            }
        }
    }

    /// Materialize the live CRDT registers (excluding tombstones) into a nested JSON object.
    pub fn to_json_snapshot(&self) -> Value {
        let mut root = Value::Object(Map::new());
        let mut keys: Vec<&String> = self.registers.keys().collect();
        keys.sort();

        for path in keys {
            let reg = &self.registers[path];
            if reg.tombstone {
                continue;
            }
            insert_nested(&mut root, path, reg.value.clone());
        }
        root
    }

    pub fn apply_ops(
        &mut self,
        patch_id: &PatchId,
        actor_id: &ActorId,
        scope: &Scope,
        expected_scope_version: Version,
        enforce_cas: bool,
        incoming_clock: u64,
        ops: &[PatchOp],
    ) -> Result<ApplyResult, AdapterError> {
        if ops.len() > MAX_OPS_PER_PATCH {
            return Err(AdapterError::InvalidInput(format!(
                "patch has {} ops, max is {MAX_OPS_PER_PATCH}",
                ops.len()
            )));
        }
        for op in ops {
            let value = match op {
                PatchOp::Set { value, .. } | PatchOp::Append { value, .. } => Some(value),
                PatchOp::Delete { .. } => None,
            };
            if let Some(value) = value {
                let len = serde_json::to_vec(value)
                    .map(|v| v.len())
                    .unwrap_or(usize::MAX);
                if len > MAX_VALUE_BYTES {
                    return Err(AdapterError::InvalidInput(format!(
                        "op value serialized size {len} bytes exceeds max {MAX_VALUE_BYTES}"
                    )));
                }
            }
        }
        let current_scope_ver = self.scope_version(scope);
        if enforce_cas && expected_scope_version != current_scope_ver {
            return Err(AdapterError::StaleVersion {
                scope: scope.to_string(),
                expected: expected_scope_version,
                actual: current_scope_ver,
            });
        }

        self.lamport_clock = self.lamport_clock.max(incoming_clock) + 1;
        let write_clock = self.lamport_clock;
        let mut journal_entries = Vec::with_capacity(ops.len());

        for op in ops {
            match op {
                PatchOp::Set { path, value } => {
                    let prev = self.registers.get(path).cloned();
                    let next = LwwRegister {
                        value: value.clone(),
                        clock: write_clock,
                        actor_id: actor_id.clone(),
                        tombstone: false,
                    };
                    let should_apply = prev.as_ref().is_none_or(|p| next.dominates(p));
                    if should_apply {
                        journal_entries.push((path.clone(), prev));
                        self.registers.insert(path.clone(), next);
                    }
                }
                PatchOp::Delete { path } => {
                    let prev = self.registers.get(path).cloned();
                    let next = LwwRegister {
                        value: Value::Null,
                        clock: write_clock,
                        actor_id: actor_id.clone(),
                        tombstone: true,
                    };
                    journal_entries.push((path.clone(), prev));
                    self.registers.insert(path.clone(), next);
                }
                PatchOp::Append { path, value } => {
                    let prev = self.registers.get(path).cloned();
                    let merged_val = match prev.as_ref().filter(|p| !p.tombstone) {
                        Some(existing) => match (&existing.value, value) {
                            (Value::String(a), Value::String(b)) => {
                                Value::String(format!("{a}{b}"))
                            }
                            (Value::Array(arr), item) => {
                                let mut next_arr = arr.clone();
                                next_arr.push(item.clone());
                                Value::Array(next_arr)
                            }
                            _ => value.clone(),
                        },
                        None => value.clone(),
                    };
                    let next = LwwRegister {
                        value: merged_val,
                        clock: write_clock,
                        actor_id: actor_id.clone(),
                        tombstone: false,
                    };
                    journal_entries.push((path.clone(), prev));
                    self.registers.insert(path.clone(), next);
                }
            }
        }

        self.undo_journal.insert(patch_id.clone(), journal_entries);
        // Cap journal growth. HashMap has no insertion order, so excess
        // entries are dropped arbitrarily (documented tradeoff; newest
        // patch's entry may be dropped only in the >200 churn case).
        while self.undo_journal.len() > MAX_UNDO_JOURNAL {
            if let Some(oldest) = self.undo_journal.keys().next().cloned() {
                // Never drop the just-inserted entry if avoidable.
                if oldest == *patch_id && self.undo_journal.len() > 1 {
                    if let Some(other) = self
                        .undo_journal
                        .keys()
                        .find(|k| *k != patch_id)
                        .cloned()
                    {
                        self.undo_journal.remove(&other);
                        continue;
                    }
                }
                self.undo_journal.remove(&oldest);
            } else {
                break;
            }
        }
        let new_scope_version = self.bump_scope_and_ancestors(scope);

        Ok(ApplyResult {
            new_room_version: self.room_version,
            new_scope_version,
            snapshot: self.to_json_snapshot(),
        })
    }

    pub fn revert(&mut self, patch_id: &PatchId) -> Result<ApplyResult, AdapterError> {
        let entries = self
            .undo_journal
            .remove(patch_id)
            .ok_or_else(|| AdapterError::NotFound(format!("patch '{patch_id}'")))?;

        self.lamport_clock += 1;
        let revert_clock = self.lamport_clock;

        for (path, prev_opt) in entries.into_iter().rev() {
            match prev_opt {
                Some(mut prev_reg) => {
                    prev_reg.clock = revert_clock;
                    self.registers.insert(path, prev_reg);
                }
                None => {
                    self.registers.insert(
                        path,
                        LwwRegister {
                            value: Value::Null,
                            clock: revert_clock,
                            actor_id: "system:revert".to_string(),
                            tombstone: true,
                        },
                    );
                }
            }
        }

        self.room_version += 1;
        Ok(ApplyResult {
            new_room_version: self.room_version,
            new_scope_version: self.room_version,
            snapshot: self.to_json_snapshot(),
        })
    }
}

fn insert_nested(root: &mut Value, path: &str, value: Value) {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if segments.is_empty() {
        return;
    }

    let mut current = root;
    for seg in &segments[..segments.len() - 1] {
        if !current.is_object() {
            *current = Value::Object(Map::new());
        }
        let map = current.as_object_mut().unwrap();
        current = map
            .entry((*seg).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
    }

    if !current.is_object() {
        *current = Value::Object(Map::new());
    }
    if let Some(map) = current.as_object_mut() {
        map.insert(segments[segments.len() - 1].to_string(), value);
    }
}

/// Thread-safe, in-memory CRDT [`StateAdapter`] managing multiple rooms.
#[derive(Default, Clone)]
pub struct CrdtStateAdapter {
    rooms: Arc<RwLock<HashMap<RoomId, CrdtDocument>>>,
    store: Option<Arc<dyn KvStore>>,
}

impl CrdtStateAdapter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Persist every committed write to `store` and reload rooms from it after a restart.
    pub fn with_store(store: Arc<dyn KvStore>) -> Self {
        Self { rooms: Default::default(), store: Some(store) }
    }

    /// Load a room from the store the first time it is touched.
    async fn hydrate(&self, room_id: &str) {
        let Some(store) = &self.store else { return };
        if self.rooms.read().await.contains_key(room_id) {
            return;
        }
        if let Ok(Some(raw)) = store.get(&format!("doc:{room_id}")).await {
            if let Ok(doc) = serde_json::from_str::<CrdtDocument>(&raw) {
                self.rooms.write().await.entry(room_id.to_string()).or_insert(doc);
            }
        }
    }

    async fn persist(&self, room_id: &str, doc: &CrdtDocument) -> Result<(), AdapterError> {
        if let Some(store) = &self.store {
            let raw = serde_json::to_string(doc).map_err(|e| AdapterError::Storage(e.to_string()))?;
            store.set(&format!("doc:{room_id}"), raw).await?;
        }
        Ok(())
    }

    /// Seed initial state into a room (handy for demos and tests).
    pub async fn seed_room(&self, room_id: &str, ops: Vec<PatchOp>) {
        self.hydrate(room_id).await;
        let mut rooms = self.rooms.write().await;
        let doc = rooms.entry(room_id.to_string()).or_default();
        if doc.room_version > 0 {
            return; // already has (possibly restored) data, never overwrite
        }
        let _ = doc.apply_ops(
            &"seed".to_string(),
            &"system".to_string(),
            &Scope::new(""),
            0,
            false,
            0,
            &ops,
        );
        let doc = doc.clone();
        drop(rooms);
        let _ = self.persist(room_id, &doc).await;
    }

    /// Export a room's CRDT document for syncing to another node/replica.
    pub async fn export_document(&self, room_id: &str) -> Option<CrdtDocument> {
        self.rooms.read().await.get(room_id).cloned()
    }

    /// Merge a remote CRDT replica into a room.
    pub async fn merge_document(&self, room_id: &str, remote: &CrdtDocument) -> Value {
        let mut rooms = self.rooms.write().await;
        let doc = rooms.entry(room_id.to_string()).or_default();
        doc.merge_replica(remote);
        doc.to_json_snapshot()
    }
}

#[async_trait]
impl StateAdapter for CrdtStateAdapter {
    async fn get_room_version(&self, room_id: &RoomId) -> Result<Version, AdapterError> {
        self.hydrate(room_id).await;
        let rooms = self.rooms.read().await;
        Ok(rooms.get(room_id).map_or(0, |d| d.room_version))
    }

    async fn get_scope_version(
        &self,
        room_id: &RoomId,
        scope: &Scope,
    ) -> Result<Version, AdapterError> {
        self.hydrate(room_id).await;
        let rooms = self.rooms.read().await;
        Ok(rooms.get(room_id).map_or(0, |d| d.scope_version(scope)))
    }

    async fn get_scope_versions(
        &self,
        room_id: &RoomId,
    ) -> Result<HashMap<String, Version>, AdapterError> {
        self.hydrate(room_id).await;
        let rooms = self.rooms.read().await;
        Ok(rooms
            .get(room_id)
            .map_or_else(Default::default, |d| d.scope_versions.clone()))
    }

    async fn get_snapshot(&self, room_id: &RoomId) -> Result<Value, AdapterError> {
        self.hydrate(room_id).await;
        let rooms = self.rooms.read().await;
        Ok(rooms
            .get(room_id)
            .map_or_else(|| Value::Object(Map::new()), |d| d.to_json_snapshot()))
    }

    async fn apply_patch(
        &self,
        room_id: &RoomId,
        patch_id: &PatchId,
        actor_id: &ActorId,
        scope: &Scope,
        expected_scope_version: Version,
        enforce_cas: bool,
        clock: u64,
        ops: &[PatchOp],
    ) -> Result<ApplyResult, AdapterError> {
        self.hydrate(room_id).await;
        let mut rooms = self.rooms.write().await;
        let doc = rooms.entry(room_id.clone()).or_default();
        let res = doc.apply_ops(
            patch_id,
            actor_id,
            scope,
            expected_scope_version,
            enforce_cas,
            clock,
            ops,
        )?;
        self.persist(room_id, doc).await?;
        Ok(res)
    }

    async fn revert_patch(
        &self,
        room_id: &RoomId,
        patch_id: &PatchId,
    ) -> Result<ApplyResult, AdapterError> {
        self.hydrate(room_id).await;
        let mut rooms = self.rooms.write().await;
        let doc = rooms
            .get_mut(room_id)
            .ok_or_else(|| AdapterError::NotFound(format!("room '{room_id}'")))?;
        let res = doc.revert(patch_id)?;
        self.persist(room_id, doc).await?;
        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn crdt_merge_is_commutative_and_idempotent() {
        let mut doc_a = CrdtDocument::new();
        let mut doc_b = CrdtDocument::new();

        doc_a
            .apply_ops(
                &"p1".into(),
                &"agent-1".into(),
                &Scope::new("canvas/header"),
                0,
                false,
                5,
                &[PatchOp::Set {
                    path: "canvas/header/bg".into(),
                    value: json!("#111111"),
                }],
            )
            .unwrap();

        doc_b
            .apply_ops(
                &"p2".into(),
                &"agent-2".into(),
                &Scope::new("canvas/footer"),
                0,
                false,
                5,
                &[
                    PatchOp::Set {
                        path: "canvas/header/bg".into(),
                        value: json!("#ffffff"),
                    },
                    PatchOp::Set {
                        path: "canvas/footer/text".into(),
                        value: json!("Copyright"),
                    },
                ],
            )
            .unwrap();

        let mut ab = doc_a.clone();
        ab.merge_replica(&doc_b);

        let mut ba = doc_b.clone();
        ba.merge_replica(&doc_a);

        assert_eq!(ab.to_json_snapshot(), ba.to_json_snapshot());
        // Idempotence
        let snap_before = ab.to_json_snapshot();
        ab.merge_replica(&doc_b);
        assert_eq!(snap_before, ab.to_json_snapshot());
    }

    #[test]
    fn scope_level_cas_isolates_siblings_and_supports_undo() {
        let mut doc = CrdtDocument::new();
        doc.apply_ops(
            &"p1".into(),
            &"human-1".into(),
            &Scope::new("canvas/navbar"),
            0,
            true,
            0,
            &[PatchOp::Set {
                path: "canvas/navbar/title".into(),
                value: json!("Acme"),
            }],
        )
        .unwrap();

        // Sibling scope "canvas/footer" is still at version 0 -> no false CAS rejection!
        doc.apply_ops(
            &"p2".into(),
            &"agent-1".into(),
            &Scope::new("canvas/footer"),
            0,
            true,
            0,
            &[PatchOp::Set {
                path: "canvas/footer/copy".into(),
                value: json!("2026"),
            }],
        )
        .unwrap();

        // Stale write on "canvas/navbar" (expected 0, actual 1) must fail.
        let stale = doc.apply_ops(
            &"p3".into(),
            &"agent-2".into(),
            &Scope::new("canvas/navbar"),
            0,
            true,
            0,
            &[PatchOp::Set {
                path: "canvas/navbar/title".into(),
                value: json!("Clobbered"),
            }],
        );
        assert!(matches!(stale, Err(AdapterError::StaleVersion { .. })));

        // Revert agent-1's patch cleanly without touching human-1's navbar edit.
        let res = doc.revert(&"p2".into()).unwrap();
        assert_eq!(res.snapshot["canvas"]["navbar"]["title"], json!("Acme"));
        assert!(res.snapshot["canvas"]["footer"].get("copy").is_none());
    }
}
