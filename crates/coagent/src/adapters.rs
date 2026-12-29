//! Pluggable adapter traits for CoAgent.
//!
//! CoAgent intentionally does NOT force you into a proprietary database,
//! memory store, or auth provider. Implement these tiny traits to connect
//! your existing stack:
//! - [`StateAdapter`]: Bring Your Own Data (Postgres, Supabase, CRDT, Yjs, etc.)
//! - [`ContextAdapter`]: Bring Your Own Context / Memory (Supermemory, Mem0, Zep, etc.)
//! - [`AuthAdapter`]: Bring Your Own Auth / RBAC

use async_trait::async_trait;
use crate::protocol::{ActorId, ActorKind, PatchId, PatchOp, RoomId, Scope, Version};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("stale version for scope '{scope}': expected {expected}, actual {actual}")]
    StaleVersion {
        scope: String,
        expected: Version,
        actual: Version,
    },
    #[error("not found: {0}")]
    NotFound(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplyResult {
    pub new_room_version: Version,
    pub new_scope_version: Version,
    pub snapshot: Value,
}

/// Bring-Your-Own-Data adapter.
///
/// The host application keeps owning its database and schema. Implementations
/// should enforce atomic compare-and-swap (CAS) on `expected_scope_version`
/// when `enforce_cas` is `true` so external writes cannot silently split-brain.
#[async_trait]
pub trait StateAdapter: Send + Sync {
    /// Current global room version.
    async fn get_room_version(&self, room_id: &RoomId) -> Result<Version, AdapterError>;

    /// Current version of a specific hierarchical scope (defaults to room version if flat).
    async fn get_scope_version(
        &self,
        room_id: &RoomId,
        scope: &Scope,
    ) -> Result<Version, AdapterError>;

    /// Full JSON snapshot of the room state for sync/rendering.
    async fn get_snapshot(&self, room_id: &RoomId) -> Result<Value, AdapterError>;

    /// All known scope versions for a room (empty map if the adapter is flat).
    async fn get_scope_versions(
        &self,
        room_id: &RoomId,
    ) -> Result<std::collections::HashMap<String, Version>, AdapterError>;

    /// Atomically apply a set of patch ops, verifying `expected_scope_version` when `enforce_cas` is true.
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
    ) -> Result<ApplyResult, AdapterError>;

    /// Revert a previously committed patch by its `patch_id` (for per-actor undo).
    async fn revert_patch(
        &self,
        room_id: &RoomId,
        patch_id: &PatchId,
    ) -> Result<ApplyResult, AdapterError>;
}

/// Notable coordination event emitted to a pluggable memory/context backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextEvent {
    pub room_id: RoomId,
    pub actor_id: ActorId,
    pub scope: Scope,
    pub kind: String,
    pub summary: String,
    pub timestamp_ms: u64,
}

/// Bring-Your-Own-Context / Memory adapter (e.g., Supermemory, Mem0, Zep, custom RAG).
#[async_trait]
pub trait ContextAdapter: Send + Sync {
    async fn on_event(&self, event: ContextEvent) -> Result<(), AdapterError>;

    async fn get_context(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        scope: &Scope,
        intent: &str,
    ) -> Result<Option<String>, AdapterError>;
}

/// Default no-op context adapter when the host app doesn't plug in external memory.
#[derive(Debug, Default, Clone)]
pub struct NoopContextAdapter;

#[async_trait]
impl ContextAdapter for NoopContextAdapter {
    async fn on_event(&self, _event: ContextEvent) -> Result<(), AdapterError> {
        Ok(())
    }

    async fn get_context(
        &self,
        _room_id: &RoomId,
        _actor_id: &ActorId,
        _scope: &Scope,
        _intent: &str,
    ) -> Result<Option<String>, AdapterError> {
        Ok(None)
    }
}

/// Bring-Your-Own-Auth adapter.
#[async_trait]
pub trait AuthAdapter: Send + Sync {
    async fn verify(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        kind: ActorKind,
        token: Option<&str>,
    ) -> Result<(), AdapterError>;
}

/// Default open auth adapter for local development & demos.
#[derive(Debug, Default, Clone)]
pub struct AllowAllAuthAdapter;

#[async_trait]
impl AuthAdapter for AllowAllAuthAdapter {
    async fn verify(
        &self,
        _room_id: &RoomId,
        _actor_id: &ActorId,
        _kind: ActorKind,
        _token: Option<&str>,
    ) -> Result<(), AdapterError> {
        Ok(())
    }
}

/// Metadata persisted in a room registry for every durable room.
///
/// `external_ref` is an opaque host-chosen pointer (e.g. `"project:123"`) —
/// CoAgent never interprets it, it only stores/indexes it for host lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomMetadata {
    pub room_id: RoomId,
    pub external_ref: Option<String>,
    pub tenant_id: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub schema_version: u32,
}

/// Host-implementable registry of durable rooms.
#[async_trait]
pub trait RoomRegistryAdapter: Send + Sync {
    async fn register(&self, meta: &RoomMetadata) -> Result<(), AdapterError>;
    async fn get(&self, room_id: &RoomId) -> Result<Option<RoomMetadata>, AdapterError>;
    async fn find_by_external_ref(
        &self,
        external_ref: &str,
    ) -> Result<Option<RoomId>, AdapterError>;
    async fn list(&self) -> Result<Vec<RoomMetadata>, AdapterError>;
}

/// Static shared-secret auth: succeeds only if `token == Some(secret)` (non-empty secret).
#[derive(Debug, Clone)]
pub struct TokenAuthAdapter {
    secret: String,
}

impl TokenAuthAdapter {
    pub fn new(secret: impl Into<String>) -> Self {
        Self { secret: secret.into() }
    }
}

#[async_trait]
impl AuthAdapter for TokenAuthAdapter {
    async fn verify(
        &self,
        _room_id: &RoomId,
        _actor_id: &ActorId,
        _kind: ActorKind,
        token: Option<&str>,
    ) -> Result<(), AdapterError> {
        if !self.secret.is_empty() && token == Some(self.secret.as_str()) {
            Ok(())
        } else {
            Err(AdapterError::Unauthorized("invalid token".into()))
        }
    }
}
