//! Wire protocol: scopes, patches, leases, overlays, agent streams, WebSocket messages.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

// ───── scope ─────

/// A normalized hierarchical scope path (e.g., `"canvas/hero/navbar"` or `"create:pricing-grid"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Scope(String);

impl Scope {
    pub fn new(raw: impl Into<String>) -> Self {
        let s = raw.into();
        let trimmed = s.trim().trim_matches('/');
        Self(trimmed.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns `true` if `self` and `other` overlap hierarchically
    /// (equal, or one is a path-prefix ancestor of the other).
    pub fn overlaps(&self, other: &Scope) -> bool {
        if self.0.is_empty() || other.0.is_empty() {
            return true;
        }
        if self.0 == other.0 {
            return true;
        }
        is_prefix(&self.0, &other.0) || is_prefix(&other.0, &self.0)
    }

    /// Returns `true` if `self` is an ancestor of (or equal to) `other`.
    pub fn contains(&self, other: &Scope) -> bool {
        if self.0.is_empty() {
            return true;
        }
        self.0 == other.0 || is_prefix(&self.0, &other.0)
    }
}

fn is_prefix(parent: &str, child: &str) -> bool {
    child
        .strip_prefix(parent)
        .is_some_and(|rest| rest.starts_with('/'))
}

impl From<&str> for Scope {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for Scope {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hierarchical_overlap_works() {
        let page = Scope::new("canvas/page-1");
        let btn = Scope::new("canvas/page-1/hero/cta-button");
        let sibling = Scope::new("canvas/page-10/hero");

        assert!(page.overlaps(&btn));
        assert!(btn.overlaps(&page));
        assert!(page.contains(&btn));
        assert!(!btn.contains(&page));
        // Must not false-match partial segment names ("page-1" vs "page-10").
        assert!(!page.overlaps(&sibling));
    }
}

// ───── types ─────

pub type RoomId = String;
pub type ActorId = String;
pub type PatchId = String;
pub type LeaseId = String;
pub type OverlayId = String;
pub type Version = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
    Human,
    Agent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    Normal = 1,
    High = 2,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cursor {
    pub x: f64,
    pub y: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Participant {
    pub actor_id: ActorId,
    pub name: String,
    pub kind: ActorKind,
    pub priority: Priority,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub focus: Option<Scope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    pub paused: bool,
    pub actions_used: u32,
    pub max_actions: u32,
}

/// A time-bounded claim on a hierarchical scope with declared intent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    pub lease_id: LeaseId,
    pub actor_id: ActorId,
    pub scope: Scope,
    pub intent: String,
    pub expires_at_ms: u64,
}

/// Atomic patch operation compatible with both CRDTs and JSON/KV state adapters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PatchOp {
    /// Set or merge a value at a key/path within the room state.
    Set { path: String, value: Value },
    /// Delete a key/path (tombstoned in CRDT adapters).
    Delete { path: String },
    /// Append an item or text chunk to a list/text field.
    Append { path: String, value: Value },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Apply directly to live state if no human conflict or stale version blocks it.
    Direct,
    /// Stage into a live Shadow Overlay for human review / one-click accept.
    Shadow,
}

/// A versioned mutation proposal from either a human or an agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchProposal {
    pub patch_id: PatchId,
    pub actor_id: ActorId,
    pub scope: Scope,
    pub intent: String,
    /// The scope version the actor reasoned over (used for optimistic CAS).
    pub base_version: Version,
    pub mode: WriteMode,
    pub ops: Vec<PatchOp>,
    /// Optional Lamport/HLC timestamp for CRDT causal ordering.
    #[serde(default)]
    pub clock: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverlayStatus {
    Pending,
    NeedsRebase,
    Accepted,
    Rejected,
}

/// A staged, non-disruptive agent edit visible as a ghost preview to humans.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowOverlay {
    pub overlay_id: OverlayId,
    pub patch: PatchProposal,
    pub status: OverlayStatus,
    pub reason: String,
    pub created_at_ms: u64,
}

/// Attribution record for committed patches (supports audit + per-actor undo).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommittedPatch {
    pub patch_id: PatchId,
    pub actor_id: ActorId,
    pub actor_kind: ActorKind,
    pub scope: Scope,
    pub intent: String,
    pub new_version: Version,
    pub ops: Vec<PatchOp>,
    pub committed_at_ms: u64,
    pub reverted: bool,
}

/// Result of submitting a patch proposal to the gatekeeper.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PatchOutcome {
    Committed {
        patch_id: PatchId,
        new_version: Version,
    },
    StagedOverlay {
        overlay: ShadowOverlay,
    },
    RejectedStale {
        patch_id: PatchId,
        expected_version: Version,
        current_version: Version,
        scope: Scope,
    },
    RejectedConflict {
        patch_id: PatchId,
        reason: String,
    },
    PausedGuardrail {
        patch_id: PatchId,
        reason: String,
    },
}

// ───── stream ─────

pub type StreamId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamKind {
    /// Live LLM token / text output.
    Tokens,
    /// High-level step/tool progress (e.g., "Analyzing layout contrast...").
    Status,
    /// Incremental live preview operations before final patch commit.
    PatchPreview,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamStatus {
    Streaming,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentStream {
    pub stream_id: StreamId,
    pub actor_id: ActorId,
    pub scope: Scope,
    pub intent: String,
    pub kind: StreamKind,
    pub status: StreamStatus,
    pub content: String,
    pub preview_ops: Vec<PatchOp>,
    pub seq: u64,
    pub started_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamChunkPayload {
    pub stream_id: StreamId,
    pub seq: u64,
    #[serde(default)]
    pub text_delta: String,
    #[serde(default)]
    pub preview_ops: Vec<PatchOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamEndPayload {
    pub stream_id: StreamId,
    pub status: StreamStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub patch_id: Option<PatchId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

// ───── messages ─────

/// Messages sent from a client (human browser or AI agent) to the server.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    JoinRoom {
        room_id: RoomId,
        actor_id: ActorId,
        name: String,
        kind: ActorKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        color: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        #[serde(default)]
        max_actions: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        external_ref: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
    },
    LeaveRoom,
    UpdateFocus {
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<Scope>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cursor: Option<Cursor>,
        #[serde(skip_serializing_if = "Option::is_none")]
        status: Option<String>,
    },
    ClaimLease {
        scope: Scope,
        intent: String,
        #[serde(default = "default_lease_ttl_ms")]
        ttl_ms: u64,
    },
    ReleaseLease {
        lease_id: LeaseId,
    },
    ProposePatch {
        #[serde(skip_serializing_if = "Option::is_none")]
        patch_id: Option<PatchId>,
        scope: Scope,
        intent: String,
        base_version: Version,
        #[serde(default = "default_write_mode")]
        mode: WriteMode,
        ops: Vec<PatchOp>,
    },
    ReviewOverlay {
        overlay_id: OverlayId,
        accept: bool,
    },
    RevertActorPatch {
        patch_id: PatchId,
    },
    ResumeAgent {
        target_actor_id: ActorId,
    },
    /// Start an ephemeral live agent stream (tokens, status, or preview ops).
    StreamStart {
        #[serde(skip_serializing_if = "Option::is_none")]
        stream_id: Option<StreamId>,
        scope: Scope,
        intent: String,
        kind: StreamKind,
    },
    /// Push an incremental chunk to an active stream.
    StreamChunk(StreamChunkPayload),
    /// End an active stream.
    StreamEnd(StreamEndPayload),
    /// Interrupt/redirect an active agent stream (typically triggered by a human).
    CancelStream {
        stream_id: StreamId,
        reason: String,
    },
    /// Ask the pluggable ContextAdapter for memory/context relevant to a scope.
    RequestContext {
        scope: Scope,
        #[serde(default)]
        intent: String,
    },
    /// Request a full room state sync (useful on reconnect or stale retry).
    RequestSync,
    Ping,
}

fn default_lease_ttl_ms() -> u64 {
    30_000
}

fn default_write_mode() -> WriteMode {
    WriteMode::Direct
}

/// Complete snapshot sent upon joining or requesting a sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomSnapshot {
    pub room_id: RoomId,
    pub version: Version,
    #[serde(default)]
    pub scope_versions: std::collections::HashMap<String, Version>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    pub state: Value,
    pub participants: Vec<Participant>,
    pub leases: Vec<Lease>,
    pub overlays: Vec<ShadowOverlay>,
    pub active_streams: Vec<AgentStream>,
    pub recent_patches: Vec<CommittedPatch>,
}

/// Messages broadcast from the server to clients in a room.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    RoomSnapshot(RoomSnapshot),
    ContextResult {
        scope: Scope,
        context: Option<String>,
    },
    ParticipantJoined {
        participant: Participant,
    },
    ParticipantLeft {
        actor_id: ActorId,
    },
    PresenceUpdated {
        actor_id: ActorId,
        #[serde(skip_serializing_if = "Option::is_none")]
        focus: Option<Scope>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cursor: Option<Cursor>,
        #[serde(skip_serializing_if = "Option::is_none")]
        status: Option<String>,
    },
    LeaseGranted {
        lease: Lease,
    },
    LeaseDenied {
        scope: Scope,
        reason: String,
        held_by: ActorId,
        holder_intent: String,
    },
    LeaseReleased {
        lease_id: LeaseId,
        actor_id: ActorId,
    },
    PatchResult(PatchOutcome),
    StateUpdated {
        patch: CommittedPatch,
        state: Value,
        scope_version: Version,
    },
    OverlayUpdated {
        overlay: ShadowOverlay,
    },
    AgentPaused {
        actor_id: ActorId,
        reason: String,
    },
    AgentResumed {
        actor_id: ActorId,
    },
    StreamStarted {
        stream: AgentStream,
    },
    StreamChunked {
        actor_id: ActorId,
        chunk: StreamChunkPayload,
    },
    StreamEnded {
        actor_id: ActorId,
        end: StreamEndPayload,
    },
    StreamCancelled {
        stream_id: StreamId,
        cancelled_by: ActorId,
        reason: String,
    },
    Error {
        code: String,
        message: String,
    },
    Pong,
}
