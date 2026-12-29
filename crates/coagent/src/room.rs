//! Per-room ephemeral coordination state: presence, leases, shadow overlays,
//! active agent streams, and loop/budget guardrails.

use crate::protocol::{
    ActorId, ActorKind, AgentStream, CommittedPatch, Lease, LeaseId, OverlayId, OverlayStatus,
    Participant, RoomId, Scope, ShadowOverlay, StreamId, StreamStatus,
};
use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Recent edit record used to detect agent ping-pong loops on overlapping scopes.
#[derive(Debug, Clone)]
pub struct ScopeEditSample {
    pub actor_id: ActorId,
    pub actor_kind: ActorKind,
    pub scope: Scope,
    pub timestamp_ms: u64,
}

/// Per-participant loop/budget guardrail state, persisted across restarts so a
/// restart cannot reset an agent's action budget or un-pause it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ParticipantBudget {
    pub actions_used: u32,
    pub paused: bool,
    pub max_actions: u32,
}

/// The part of a room that must survive a server restart (presence is per-connection, so it is not saved).
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct DurableRoom {
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default)]
    pub budgets: HashMap<String, ParticipantBudget>,
    pub leases: Vec<Lease>,
    pub overlays: Vec<ShadowOverlay>,
    pub streams: Vec<AgentStream>,
    pub recent_patches: Vec<CommittedPatch>,
}

#[derive(Debug)]
pub struct RoomState {
    pub room_id: RoomId,
    pub participants: HashMap<ActorId, Participant>,
    pub leases: HashMap<LeaseId, Lease>,
    pub overlays: HashMap<OverlayId, ShadowOverlay>,
    pub streams: HashMap<StreamId, AgentStream>,
    pub recent_patches: VecDeque<CommittedPatch>,
    pub edit_window: VecDeque<ScopeEditSample>,
    pub budgets: HashMap<String, ParticipantBudget>,
}

impl RoomState {
    pub fn new(room_id: RoomId) -> Self {
        Self {
            room_id,
            participants: HashMap::new(),
            leases: HashMap::new(),
            overlays: HashMap::new(),
            streams: HashMap::new(),
            recent_patches: VecDeque::with_capacity(64),
            edit_window: VecDeque::with_capacity(32),
            budgets: HashMap::new(),
        }
    }

    pub fn to_durable(&self) -> DurableRoom {
        // Sync budgets from live participants (their counters are the source
        // of truth while connected); budgets for absent participants are kept.
        let mut budgets = self.budgets.clone();
        for (actor_id, p) in &self.participants {
            budgets.insert(
                actor_id.clone(),
                ParticipantBudget {
                    actions_used: p.actions_used,
                    paused: p.paused,
                    max_actions: p.max_actions,
                },
            );
        }

        // Overlays: keep every live one (Pending/NeedsRebase), plus only the
        // latest 100 terminal (Accepted/Rejected) by creation time.
        let mut overlays: Vec<ShadowOverlay> = Vec::new();
        let mut terminal_overlays: Vec<ShadowOverlay> = Vec::new();
        for overlay in self.overlays.values() {
            match overlay.status {
                OverlayStatus::Pending | OverlayStatus::NeedsRebase => overlays.push(overlay.clone()),
                OverlayStatus::Accepted | OverlayStatus::Rejected => {
                    terminal_overlays.push(overlay.clone())
                }
            }
        }
        terminal_overlays.sort_by_key(|o| o.created_at_ms);
        let terminal_start = terminal_overlays.len().saturating_sub(100);
        overlays.extend(terminal_overlays.into_iter().skip(terminal_start));

        // Streams: keep every live one (Streaming), plus only the latest 100
        // finished ones by start time.
        let mut streams: Vec<AgentStream> = Vec::new();
        let mut finished_streams: Vec<AgentStream> = Vec::new();
        for stream in self.streams.values() {
            match stream.status {
                StreamStatus::Streaming => streams.push(stream.clone()),
                _ => finished_streams.push(stream.clone()),
            }
        }
        finished_streams.sort_by_key(|s| s.started_at_ms);
        let finished_start = finished_streams.len().saturating_sub(100);
        streams.extend(finished_streams.into_iter().skip(finished_start));

        DurableRoom {
            schema_version: 1,
            budgets,
            leases: self.leases.values().cloned().collect(),
            overlays,
            streams,
            recent_patches: self.recent_patches.iter().cloned().collect(),
        }
    }

    pub fn from_durable(room_id: RoomId, d: DurableRoom) -> Self {
        let mut room = Self::new(room_id);
        room.leases = d.leases.into_iter().map(|l| (l.lease_id.clone(), l)).collect();
        room.overlays = d.overlays.into_iter().map(|o| (o.overlay_id.clone(), o)).collect();
        // Streams that were live when the server died can never finish.
        room.streams = d
            .streams
            .into_iter()
            .map(|mut s| {
                if s.status == StreamStatus::Streaming {
                    s.status = StreamStatus::Failed;
                }
                (s.stream_id.clone(), s)
            })
            .collect();
        room.recent_patches = d.recent_patches.into();
        room.budgets = d.budgets;
        room
    }

    /// Remove any leases whose TTL has expired and return the expired leases.
    pub fn prune_expired_leases(&mut self, now: u64) -> Vec<Lease> {
        let mut expired = Vec::new();
        self.leases.retain(|_, lease| {
            if lease.expires_at_ms <= now {
                expired.push(lease.clone());
                false
            } else {
                true
            }
        });
        expired
    }

    /// Returns any active lease held by a *different* actor whose scope overlaps `scope`.
    pub fn find_conflicting_lease(&self, actor_id: &str, scope: &Scope) -> Option<&Lease> {
        self.leases
            .values()
            .find(|lease| lease.actor_id != actor_id && lease.scope.overlaps(scope))
    }

    /// Returns the `actor_id` of a connected human currently focused on an overlapping scope.
    pub fn active_human_on_scope(&self, scope: &Scope) -> Option<&Participant> {
        self.participants.values().find(|p| {
            p.kind == ActorKind::Human
                && p.focus
                    .as_ref()
                    .is_some_and(|human_scope| human_scope.overlaps(scope))
        })
    }

    /// Mark any pending shadow overlays overlapping `mutated_scope` as `NeedsRebase`.
    pub fn mark_overlapping_overlays_stale(&mut self, mutated_scope: &Scope) -> Vec<ShadowOverlay> {
        let mut updated = Vec::new();
        for overlay in self.overlays.values_mut() {
            if overlay.status == OverlayStatus::Pending && overlay.patch.scope.overlaps(mutated_scope)
            {
                overlay.status = OverlayStatus::NeedsRebase;
                updated.push(overlay.clone());
            }
        }
        updated
    }

    /// Record an agent edit and return `true` if rapid ping-pong contention is detected
    /// (>= 4 alternating agent writes on overlapping scopes within 10 seconds).
    pub fn record_and_check_ping_pong(
        &mut self,
        actor_id: &str,
        actor_kind: ActorKind,
        scope: &Scope,
        now: u64,
    ) -> bool {
        if actor_kind != ActorKind::Agent {
            return false;
        }
        // Evict samples older than 10 seconds.
        while let Some(front) = self.edit_window.front() {
            if now.saturating_sub(front.timestamp_ms) > 10_000 {
                self.edit_window.pop_front();
            } else {
                break;
            }
        }

        let overlapping: Vec<&ScopeEditSample> = self
            .edit_window
            .iter()
            .filter(|s| s.actor_kind == ActorKind::Agent && s.scope.overlaps(scope))
            .collect();

        // Check if at least 2 distinct agents have been bouncing edits >= 3 times already.
        let mut distinct_other = false;
        for sample in &overlapping {
            if sample.actor_id != actor_id {
                distinct_other = true;
                break;
            }
        }

        let overlapping_count = overlapping.len();

        self.edit_window.push_back(ScopeEditSample {
            actor_id: actor_id.to_string(),
            actor_kind,
            scope: scope.clone(),
            timestamp_ms: now,
        });

        distinct_other && overlapping_count >= 3
    }

    pub fn push_committed_patch(&mut self, patch: CommittedPatch) {
        if self.recent_patches.len() >= 50 {
            self.recent_patches.pop_front();
        }
        self.recent_patches.push_back(patch);
    }

    /// Release all leases and end active streams owned by a disconnecting actor.
    pub fn cleanup_actor(&mut self, actor_id: &str) -> (Vec<Lease>, Vec<StreamId>) {
        self.participants.remove(actor_id);

        let mut released_leases = Vec::new();
        self.leases.retain(|_, lease| {
            if lease.actor_id == actor_id {
                released_leases.push(lease.clone());
                false
            } else {
                true
            }
        });

        let mut ended_streams = Vec::new();
        for stream in self.streams.values_mut() {
            if stream.actor_id == actor_id && stream.status == StreamStatus::Streaming {
                stream.status = StreamStatus::Cancelled;
                ended_streams.push(stream.stream_id.clone());
            }
        }

        (released_leases, ended_streams)
    }
}
