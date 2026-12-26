//! Transport-agnostic [`CoordinationEngine`] orchestrating rooms, leases,
//! CRDT/BYO-state CAS writes, human priority, shadow overlays, and live agent streams.

use crate::room::{now_ms, DurableRoom, RoomState};
use crate::store::{KvContextAdapter, KvStore};
use crate::adapters::{
    AdapterError, AllowAllAuthAdapter, AuthAdapter, ContextAdapter, ContextEvent,
    NoopContextAdapter, StateAdapter,
};
use crate::crdt::CrdtStateAdapter;
use crate::protocol::{
    ActorId, ActorKind, AgentStream, ClientMessage, CommittedPatch, Lease, OverlayStatus,
    Participant, PatchOutcome, PatchProposal, Priority, RoomId, RoomSnapshot, Scope,
    ServerMessage, ShadowOverlay, StreamEndPayload, StreamStatus, WriteMode,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;

/// Outgoing messages produced by handling a single [`ClientMessage`].
#[derive(Debug, Default)]
pub struct EngineDispatch {
    /// Messages sent only back to the caller who sent the command.
    pub direct: Vec<ServerMessage>,
    /// Messages broadcast to every participant in the room.
    pub broadcast: Vec<ServerMessage>,
}

impl EngineDispatch {
    fn direct(msg: ServerMessage) -> Self {
        Self {
            direct: vec![msg],
            broadcast: Vec::new(),
        }
    }

    fn broadcast(msg: ServerMessage) -> Self {
        Self {
            direct: Vec::new(),
            broadcast: vec![msg],
        }
    }
}

/// Core CoAgent coordination engine parameterized by pluggable adapters.
pub struct CoordinationEngine<
    S: StateAdapter = CrdtStateAdapter,
    C: ContextAdapter = NoopContextAdapter,
    A: AuthAdapter = AllowAllAuthAdapter,
> {
    pub state: Arc<S>,
    pub context: Arc<C>,
    pub auth: Arc<A>,
    rooms: Arc<RwLock<HashMap<RoomId, RoomState>>>,
    kv: Option<Arc<dyn KvStore>>,
}

impl CoordinationEngine<CrdtStateAdapter, NoopContextAdapter, AllowAllAuthAdapter> {
    /// Create a zero-config engine backed by the built-in CRDT state adapter.
    pub fn with_crdt_defaults() -> Self {
        Self::new(
            Arc::new(CrdtStateAdapter::new()),
            Arc::new(NoopContextAdapter),
            Arc::new(AllowAllAuthAdapter),
        )
    }
}

impl CoordinationEngine<CrdtStateAdapter, KvContextAdapter, AllowAllAuthAdapter> {
    /// Fully durable engine: document, coordination state and context memory all live in `kv`
    /// (a [`FileKv`](crate::store::FileKv), [`RedisKv`](crate::store::RedisKv), or your own).
    pub fn with_store(kv: Arc<dyn KvStore>) -> Self {
        Self::new(
            Arc::new(CrdtStateAdapter::with_store(kv.clone())),
            Arc::new(KvContextAdapter::new(kv.clone())),
            Arc::new(AllowAllAuthAdapter),
        )
        .with_kv(kv)
    }
}

impl<S: StateAdapter, C: ContextAdapter, A: AuthAdapter> CoordinationEngine<S, C, A> {
    pub fn new(state: Arc<S>, context: Arc<C>, auth: Arc<A>) -> Self {
        Self {
            state,
            context,
            auth,
            rooms: Arc::new(RwLock::new(HashMap::new())),
            kv: None,
        }
    }

    /// Persist leases, overlays, streams and the patch log so they survive restarts.
    pub fn with_kv(mut self, kv: Arc<dyn KvStore>) -> Self {
        self.kv = Some(kv);
        self
    }

    /// Load a room's durable coordination state the first time it is touched.
    async fn ensure_loaded(&self, room_id: &RoomId) {
        let Some(kv) = &self.kv else { return };
        if self.rooms.read().await.contains_key(room_id) {
            return;
        }
        let durable = match kv.get(&format!("room:{room_id}")).await {
            Ok(Some(raw)) => serde_json::from_str::<DurableRoom>(&raw).ok(),
            _ => None,
        };
        if let Some(d) = durable {
            self.rooms
                .write()
                .await
                .entry(room_id.clone())
                .or_insert_with(|| RoomState::from_durable(room_id.clone(), d));
        }
    }

    async fn persist_room(&self, room_id: &RoomId) {
        let Some(kv) = &self.kv else { return };
        let raw = {
            let rooms = self.rooms.read().await;
            let Some(room) = rooms.get(room_id) else { return };
            serde_json::to_string(&room.to_durable())
        };
        if let Ok(raw) = raw {
            if let Err(e) = kv.set(&format!("room:{room_id}"), raw).await {
                tracing::warn!("failed to persist room {room_id}: {e}");
            }
        }
    }

    /// Handle an incoming [`ClientMessage`] for a given `(room_id, actor_id)`.
    pub async fn handle_message(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        msg: ClientMessage,
    ) -> EngineDispatch {
        self.ensure_loaded(room_id).await;
        // High-frequency or presence-only messages don't change durable state.
        let durable = !matches!(
            msg,
            ClientMessage::Ping
                | ClientMessage::JoinRoom { .. }
                | ClientMessage::UpdateFocus { .. }
                | ClientMessage::StreamChunk(_)
                | ClientMessage::RequestSync
                | ClientMessage::RequestContext { .. }
        );
        let out = self.handle_message_inner(room_id, actor_id, msg).await;
        if durable {
            self.persist_room(room_id).await;
        }
        out
    }

    async fn handle_message_inner(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        msg: ClientMessage,
    ) -> EngineDispatch {
        match msg {
            ClientMessage::RequestContext { scope, intent } => {
                let context = self
                    .context
                    .get_context(room_id, actor_id, &scope, &intent)
                    .await
                    .unwrap_or(None);
                EngineDispatch::direct(ServerMessage::ContextResult { scope, context })
            }

            ClientMessage::Ping => EngineDispatch::direct(ServerMessage::Pong),

            ClientMessage::JoinRoom {
                room_id: req_room,
                actor_id: req_actor,
                name,
                kind,
                color,
                token,
                max_actions,
            } => {
                if let Err(err) = self
                    .auth
                    .verify(&req_room, &req_actor, kind, token.as_deref())
                    .await
                {
                    return EngineDispatch::direct(ServerMessage::Error {
                        code: "unauthorized".into(),
                        message: err.to_string(),
                    });
                }

                let priority = match kind {
                    ActorKind::Human => Priority::High,
                    ActorKind::Agent => Priority::Normal,
                };
                let participant = Participant {
                    actor_id: req_actor.clone(),
                    name,
                    kind,
                    priority,
                    color,
                    focus: None,
                    cursor: None,
                    status: None,
                    paused: false,
                    actions_used: 0,
                    max_actions: max_actions.unwrap_or(if kind == ActorKind::Agent { 50 } else { u32::MAX }),
                };

                let snapshot = {
                    let mut rooms = self.rooms.write().await;
                    let room = rooms
                        .entry(req_room.clone())
                        .or_insert_with(|| RoomState::new(req_room.clone()));
                    room.prune_expired_leases(now_ms());
                    room.participants.insert(req_actor.clone(), participant.clone());
                    self.build_snapshot_locked(&req_room, room).await
                };

                match snapshot {
                    Ok(snap) => EngineDispatch {
                        direct: vec![ServerMessage::RoomSnapshot(snap)],
                        broadcast: vec![ServerMessage::ParticipantJoined { participant }],
                    },
                    Err(err) => EngineDispatch::direct(ServerMessage::Error {
                        code: "state_error".into(),
                        message: err.to_string(),
                    }),
                }
            }

            ClientMessage::LeaveRoom => self.handle_disconnect(room_id, actor_id).await,

            ClientMessage::RequestSync => {
                let mut rooms = self.rooms.write().await;
                let room = rooms
                    .entry(room_id.clone())
                    .or_insert_with(|| RoomState::new(room_id.clone()));
                room.prune_expired_leases(now_ms());
                match self.build_snapshot_locked(room_id, room).await {
                    Ok(snap) => EngineDispatch::direct(ServerMessage::RoomSnapshot(snap)),
                    Err(err) => EngineDispatch::direct(ServerMessage::Error {
                        code: "state_error".into(),
                        message: err.to_string(),
                    }),
                }
            }

            ClientMessage::UpdateFocus {
                scope,
                cursor,
                status,
            } => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    if let Some(p) = room.participants.get_mut(actor_id) {
                        if scope.is_some() {
                            p.focus = scope.clone();
                        }
                        if cursor.is_some() {
                            p.cursor = cursor.clone();
                        }
                        if status.is_some() {
                            p.status = status.clone();
                        }
                    }
                }
                EngineDispatch::broadcast(ServerMessage::PresenceUpdated {
                    actor_id: actor_id.clone(),
                    focus: scope,
                    cursor,
                    status,
                })
            }

            ClientMessage::ClaimLease {
                scope,
                intent,
                ttl_ms,
            } => {
                let now = now_ms();
                let mut rooms = self.rooms.write().await;
                let room = rooms
                    .entry(room_id.clone())
                    .or_insert_with(|| RoomState::new(room_id.clone()));
                let expired = room.prune_expired_leases(now);

                let mut dispatch = EngineDispatch::default();
                for e in expired {
                    dispatch.broadcast.push(ServerMessage::LeaseReleased {
                        lease_id: e.lease_id,
                        actor_id: e.actor_id,
                    });
                }

                let is_human = room
                    .participants
                    .get(actor_id)
                    .is_some_and(|p| p.kind == ActorKind::Human);

                // Agents cannot claim a scope a human is actively focused on.
                if !is_human {
                    if let Some(human) = room.active_human_on_scope(&scope) {
                        dispatch.direct.push(ServerMessage::LeaseDenied {
                            scope,
                            reason: "human_active_on_scope".into(),
                            held_by: human.actor_id.clone(),
                            holder_intent: "Active human editing".into(),
                        });
                        return dispatch;
                    }
                }

                if let Some(conflict) = room.find_conflicting_lease(actor_id, &scope) {
                    if !is_human {
                        dispatch.direct.push(ServerMessage::LeaseDenied {
                            scope,
                            reason: "scope_already_claimed".into(),
                            held_by: conflict.actor_id.clone(),
                            holder_intent: conflict.intent.clone(),
                        });
                        return dispatch;
                    }
                }

                let lease = Lease {
                    lease_id: format!("lease_{}", Uuid::new_v4().simple()),
                    actor_id: actor_id.clone(),
                    scope: scope.clone(),
                    intent: intent.clone(),
                    expires_at_ms: now + ttl_ms.clamp(1_000, 300_000),
                };
                room.leases.insert(lease.lease_id.clone(), lease.clone());
                dispatch
                    .broadcast
                    .push(ServerMessage::LeaseGranted { lease });
                dispatch
            }

            ClientMessage::ReleaseLease { lease_id } => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    if let Some(lease) = room.leases.remove(&lease_id) {
                        return EngineDispatch::broadcast(ServerMessage::LeaseReleased {
                            lease_id: lease.lease_id,
                            actor_id: lease.actor_id,
                        });
                    }
                }
                EngineDispatch::default()
            }

            ClientMessage::ProposePatch {
                patch_id,
                scope,
                intent,
                base_version,
                mode,
                ops,
            } => {
                self.handle_propose_patch(
                    room_id,
                    actor_id,
                    patch_id.unwrap_or_else(|| format!("patch_{}", Uuid::new_v4().simple())),
                    scope,
                    intent,
                    base_version,
                    mode,
                    ops,
                )
                .await
            }

            ClientMessage::ReviewOverlay { overlay_id, accept } => {
                self.handle_review_overlay(room_id, actor_id, overlay_id, accept)
                    .await
            }

            ClientMessage::RevertActorPatch { patch_id } => {
                self.handle_revert_patch(room_id, actor_id, patch_id).await
            }

            ClientMessage::ResumeAgent { target_actor_id } => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    if let Some(p) = room.participants.get_mut(&target_actor_id) {
                        p.paused = false;
                        p.actions_used = 0;
                        return EngineDispatch::broadcast(ServerMessage::AgentResumed {
                            actor_id: target_actor_id,
                        });
                    }
                }
                EngineDispatch::default()
            }

            ClientMessage::StreamStart {
                stream_id,
                scope,
                intent,
                kind,
            } => {
                let stream = AgentStream {
                    stream_id: stream_id
                        .unwrap_or_else(|| format!("stream_{}", Uuid::new_v4().simple())),
                    actor_id: actor_id.clone(),
                    scope,
                    intent,
                    kind,
                    status: StreamStatus::Streaming,
                    content: String::new(),
                    preview_ops: Vec::new(),
                    seq: 0,
                    started_at_ms: now_ms(),
                };
                let mut rooms = self.rooms.write().await;
                let room = rooms
                    .entry(room_id.clone())
                    .or_insert_with(|| RoomState::new(room_id.clone()));
                room.streams.insert(stream.stream_id.clone(), stream.clone());
                EngineDispatch::broadcast(ServerMessage::StreamStarted { stream })
            }

            ClientMessage::StreamChunk(chunk) => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    if let Some(stream) = room.streams.get_mut(&chunk.stream_id) {
                        if stream.status != StreamStatus::Streaming {
                            return EngineDispatch::direct(ServerMessage::Error {
                                code: "stream_closed".into(),
                                message: format!("Stream '{}' is not active", chunk.stream_id),
                            });
                        }
                        stream.seq = chunk.seq;
                        if !chunk.text_delta.is_empty() {
                            stream.content.push_str(&chunk.text_delta);
                        }
                        if !chunk.preview_ops.is_empty() {
                            stream.preview_ops = chunk.preview_ops.clone();
                        }
                    }
                }
                EngineDispatch::broadcast(ServerMessage::StreamChunked {
                    actor_id: actor_id.clone(),
                    chunk,
                })
            }

            ClientMessage::StreamEnd(end) => {
                let mut dispatch = EngineDispatch::default();
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    let mut scope = None;
                    if let Some(stream) = room.streams.get_mut(&end.stream_id) {
                        stream.status = end.status;
                        scope = Some(stream.scope.clone());
                    }
                    // A finished stream releases this actor's leases on its scope.
                    if let Some(scope) = scope {
                        let ids: Vec<String> = room
                            .leases
                            .values()
                            .filter(|l| &l.actor_id == actor_id && l.scope == scope)
                            .map(|l| l.lease_id.clone())
                            .collect();
                        for id in ids {
                            room.leases.remove(&id);
                            dispatch.broadcast.push(ServerMessage::LeaseReleased {
                                lease_id: id,
                                actor_id: actor_id.clone(),
                            });
                        }
                    }
                }
                dispatch.broadcast.push(ServerMessage::StreamEnded {
                    actor_id: actor_id.clone(),
                    end,
                });
                dispatch
            }

            ClientMessage::CancelStream { stream_id, reason } => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    if let Some(stream) = room.streams.get_mut(&stream_id) {
                        stream.status = StreamStatus::Cancelled;
                    }
                }
                EngineDispatch::broadcast(ServerMessage::StreamCancelled {
                    stream_id,
                    cancelled_by: actor_id.clone(),
                    reason,
                })
            }
        }
    }

    /// Clean up leases, presence, and active streams when a participant disconnects.
    pub async fn handle_disconnect(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
    ) -> EngineDispatch {
        let out = self.handle_disconnect_inner(room_id, actor_id).await;
        self.persist_room(room_id).await;
        out
    }

    async fn handle_disconnect_inner(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
    ) -> EngineDispatch {
        let mut dispatch = EngineDispatch::default();
        let mut rooms = self.rooms.write().await;
        if let Some(room) = rooms.get_mut(room_id) {
            let (released_leases, ended_streams) = room.cleanup_actor(actor_id);
            for lease in released_leases {
                dispatch.broadcast.push(ServerMessage::LeaseReleased {
                    lease_id: lease.lease_id,
                    actor_id: lease.actor_id,
                });
            }
            for stream_id in ended_streams {
                dispatch.broadcast.push(ServerMessage::StreamEnded {
                    actor_id: actor_id.clone(),
                    end: StreamEndPayload {
                        stream_id,
                        status: StreamStatus::Cancelled,
                        patch_id: None,
                        summary: Some("Actor disconnected".into()),
                    },
                });
            }
            dispatch.broadcast.push(ServerMessage::ParticipantLeft {
                actor_id: actor_id.clone(),
            });
        }
        dispatch
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_propose_patch(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        patch_id: String,
        scope: Scope,
        intent: String,
        base_version: u64,
        mode: WriteMode,
        ops: Vec<crate::protocol::PatchOp>,
    ) -> EngineDispatch {
        let now = now_ms();
        let mut dispatch = EngineDispatch::default();

        let (actor_kind, stage_reason, guardrail_pause) = {
            let mut rooms = self.rooms.write().await;
            let room = rooms
                .entry(room_id.clone())
                .or_insert_with(|| RoomState::new(room_id.clone()));
            room.prune_expired_leases(now);

            let participant = room.participants.get_mut(actor_id);
            let (kind, paused, over_budget) = match participant {
                Some(p) => {
                    let over = p.kind == ActorKind::Agent && p.actions_used >= p.max_actions;
                    if !over && !p.paused {
                        p.actions_used = p.actions_used.saturating_add(1);
                    }
                    (p.kind, p.paused, over)
                }
                None => (ActorKind::Agent, false, false),
            };

            if paused {
                return EngineDispatch::direct(ServerMessage::PatchResult(
                    PatchOutcome::PausedGuardrail {
                        patch_id,
                        reason: "Agent is paused pending human review".into(),
                    },
                ));
            }

            if over_budget {
                if let Some(p) = room.participants.get_mut(actor_id) {
                    p.paused = true;
                }
                let reason = "Action budget exceeded".to_string();
                dispatch.direct.push(ServerMessage::PatchResult(
                    PatchOutcome::PausedGuardrail {
                        patch_id,
                        reason: reason.clone(),
                    },
                ));
                dispatch.broadcast.push(ServerMessage::AgentPaused {
                    actor_id: actor_id.clone(),
                    reason,
                });
                return dispatch;
            }

            // Check if another actor holds an overlapping lease (humans override agents).
            if kind == ActorKind::Agent {
                if let Some(conflict) = room.find_conflicting_lease(actor_id, &scope) {
                    return EngineDispatch::direct(ServerMessage::PatchResult(
                        PatchOutcome::RejectedConflict {
                            patch_id,
                            reason: format!(
                                "Scope '{}' is leased by '{}' ({})",
                                conflict.scope, conflict.actor_id, conflict.intent
                            ),
                        },
                    ));
                }
            }

            // Check ping-pong edit loop guardrail for agents.
            let ping_pong = room.record_and_check_ping_pong(actor_id, kind, &scope, now);
            if ping_pong {
                if let Some(p) = room.participants.get_mut(actor_id) {
                    p.paused = true;
                }
                (kind, None, Some("Ping-pong edit loop detected on overlapping scope".to_string()))
            } else if kind == ActorKind::Agent && mode == WriteMode::Shadow {
                (kind, Some("shadow_mode_requested".to_string()), None)
            } else if kind == ActorKind::Agent && room.active_human_on_scope(&scope).is_some() {
                (kind, Some("human_active_on_scope".to_string()), None)
            } else {
                (kind, None, None)
            }
        };

        if let Some(reason) = guardrail_pause {
            dispatch.direct.push(ServerMessage::PatchResult(
                PatchOutcome::PausedGuardrail {
                    patch_id,
                    reason: reason.clone(),
                },
            ));
            dispatch.broadcast.push(ServerMessage::AgentPaused {
                actor_id: actor_id.clone(),
                reason,
            });
            return dispatch;
        }

        // Stage into a non-disruptive Shadow Overlay if requested or if a human is active here.
        if let Some(reason) = stage_reason {
            let overlay = ShadowOverlay {
                overlay_id: format!("ovl_{}", Uuid::new_v4().simple()),
                patch: PatchProposal {
                    patch_id,
                    actor_id: actor_id.clone(),
                    scope: scope.clone(),
                    intent: intent.clone(),
                    base_version,
                    mode: WriteMode::Shadow,
                    ops,
                    clock: now,
                },
                status: OverlayStatus::Pending,
                reason,
                created_at_ms: now,
            };
            let mut rooms = self.rooms.write().await;
            if let Some(room) = rooms.get_mut(room_id) {
                room.overlays
                    .insert(overlay.overlay_id.clone(), overlay.clone());
            }
            dispatch.direct.push(ServerMessage::PatchResult(
                PatchOutcome::StagedOverlay {
                    overlay: overlay.clone(),
                },
            ));
            dispatch
                .broadcast
                .push(ServerMessage::OverlayUpdated { overlay });
            return dispatch;
        }

        // Enforce strict scope-level CAS for agents; humans take priority and always commit.
        let enforce_cas = actor_kind == ActorKind::Agent;
        match self
            .state
            .apply_patch(
                room_id,
                &patch_id,
                actor_id,
                &scope,
                base_version,
                enforce_cas,
                now,
                &ops,
            )
            .await
        {
            Ok(applied) => {
                let committed = CommittedPatch {
                    patch_id: patch_id.clone(),
                    actor_id: actor_id.clone(),
                    actor_kind,
                    scope: scope.clone(),
                    intent: intent.clone(),
                    new_version: applied.new_scope_version,
                    ops,
                    committed_at_ms: now,
                    reverted: false,
                };

                let stale_overlays = {
                    let mut rooms = self.rooms.write().await;
                    let room = rooms
                        .entry(room_id.clone())
                        .or_insert_with(|| RoomState::new(room_id.clone()));
                    room.push_committed_patch(committed.clone());
                    room.mark_overlapping_overlays_stale(&scope)
                };

                // Emit event to pluggable ContextAdapter (non-fatal if it fails).
                let _ = self
                    .context
                    .on_event(ContextEvent {
                        room_id: room_id.clone(),
                        actor_id: actor_id.clone(),
                        scope: scope.clone(),
                        kind: "patch_committed".into(),
                        summary: intent,
                        timestamp_ms: now,
                    })
                    .await;

                dispatch.direct.push(ServerMessage::PatchResult(
                    PatchOutcome::Committed {
                        patch_id,
                        new_version: applied.new_scope_version,
                    },
                ));
                dispatch.broadcast.push(ServerMessage::StateUpdated {
                    patch: committed,
                    state: applied.snapshot,
                });
                for ovl in stale_overlays {
                    dispatch
                        .broadcast
                        .push(ServerMessage::OverlayUpdated { overlay: ovl });
                }
                dispatch
            }
            Err(AdapterError::StaleVersion {
                expected, actual, ..
            }) => EngineDispatch::direct(ServerMessage::PatchResult(PatchOutcome::RejectedStale {
                patch_id,
                expected_version: expected,
                current_version: actual,
                scope,
            })),
            Err(err) => EngineDispatch::direct(ServerMessage::Error {
                code: "apply_failed".into(),
                message: err.to_string(),
            }),
        }
    }

    async fn handle_review_overlay(
        &self,
        room_id: &RoomId,
        reviewer_id: &ActorId,
        overlay_id: String,
        accept: bool,
    ) -> EngineDispatch {
        let now = now_ms();
        let overlay = {
            let mut rooms = self.rooms.write().await;
            let Some(room) = rooms.get_mut(room_id) else {
                return EngineDispatch::direct(ServerMessage::Error {
                    code: "room_not_found".into(),
                    message: format!("Room '{room_id}' not found"),
                });
            };
            let Some(ovl) = room.overlays.get_mut(&overlay_id) else {
                return EngineDispatch::direct(ServerMessage::Error {
                    code: "overlay_not_found".into(),
                    message: format!("Overlay '{overlay_id}' not found"),
                });
            };
            if !accept {
                ovl.status = OverlayStatus::Rejected;
                let rejected = ovl.clone();
                return EngineDispatch::broadcast(ServerMessage::OverlayUpdated {
                    overlay: rejected,
                });
            }
            ovl.status = OverlayStatus::Accepted;
            ovl.clone()
        };

        // Human explicitly accepted the overlay -> apply without CAS rejection.
        match self
            .state
            .apply_patch(
                room_id,
                &overlay.patch.patch_id,
                &overlay.patch.actor_id,
                &overlay.patch.scope,
                overlay.patch.base_version,
                false,
                now,
                &overlay.patch.ops,
            )
            .await
        {
            Ok(applied) => {
                let committed = CommittedPatch {
                    patch_id: overlay.patch.patch_id.clone(),
                    actor_id: overlay.patch.actor_id.clone(),
                    actor_kind: ActorKind::Agent,
                    scope: overlay.patch.scope.clone(),
                    intent: format!("{} (approved by {})", overlay.patch.intent, reviewer_id),
                    new_version: applied.new_scope_version,
                    ops: overlay.patch.ops.clone(),
                    committed_at_ms: now,
                    reverted: false,
                };
                {
                    let mut rooms = self.rooms.write().await;
                    if let Some(room) = rooms.get_mut(room_id) {
                        room.push_committed_patch(committed.clone());
                    }
                }
                let _ = self
                    .context
                    .on_event(ContextEvent {
                        room_id: room_id.clone(),
                        actor_id: reviewer_id.clone(),
                        scope: overlay.patch.scope.clone(),
                        kind: "overlay_accepted".into(),
                        summary: overlay.patch.intent.clone(),
                        timestamp_ms: now,
                    })
                    .await;

                EngineDispatch {
                    direct: Vec::new(),
                    broadcast: vec![
                        ServerMessage::OverlayUpdated { overlay },
                        ServerMessage::StateUpdated {
                            patch: committed,
                            state: applied.snapshot,
                        },
                    ],
                }
            }
            Err(err) => EngineDispatch::direct(ServerMessage::Error {
                code: "overlay_apply_failed".into(),
                message: err.to_string(),
            }),
        }
    }

    async fn handle_revert_patch(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        patch_id: String,
    ) -> EngineDispatch {
        let now = now_ms();
        match self.state.revert_patch(room_id, &patch_id).await {
            Ok(applied) => {
                let mut rooms = self.rooms.write().await;
                if let Some(room) = rooms.get_mut(room_id) {
                    for p in &mut room.recent_patches {
                        if p.patch_id == patch_id {
                            p.reverted = true;
                        }
                    }
                }
                let revert_record = CommittedPatch {
                    patch_id: format!("revert_{patch_id}"),
                    actor_id: actor_id.clone(),
                    actor_kind: ActorKind::Human,
                    scope: Scope::new(""),
                    intent: format!("Reverted patch {patch_id}"),
                    new_version: applied.new_room_version,
                    ops: Vec::new(),
                    committed_at_ms: now,
                    reverted: false,
                };
                EngineDispatch::broadcast(ServerMessage::StateUpdated {
                    patch: revert_record,
                    state: applied.snapshot,
                })
            }
            Err(err) => EngineDispatch::direct(ServerMessage::Error {
                code: "revert_failed".into(),
                message: err.to_string(),
            }),
        }
    }

    async fn build_snapshot_locked(
        &self,
        room_id: &RoomId,
        room: &RoomState,
    ) -> Result<RoomSnapshot, AdapterError> {
        let version = self.state.get_room_version(room_id).await?;
        let state = self.state.get_snapshot(room_id).await?;
        Ok(RoomSnapshot {
            room_id: room_id.clone(),
            version,
            state,
            participants: room.participants.values().cloned().collect(),
            leases: room.leases.values().cloned().collect(),
            overlays: room.overlays.values().cloned().collect(),
            active_streams: room
                .streams
                .values()
                .filter(|s| s.status == StreamStatus::Streaming)
                .cloned()
                .collect(),
            recent_patches: room.recent_patches.iter().cloned().collect(),
        })
    }
}

#[cfg(test)]
mod chaos_tests {
    use super::*;
    use crate::adapters::StateAdapter;
    use crate::protocol::{
        ActorKind, ClientMessage, OverlayStatus, PatchOp, PatchOutcome, Scope, ServerMessage,
        StreamChunkPayload, StreamKind, WriteMode,
    };
    use serde_json::json;

    #[tokio::test]
    async fn human_priority_routes_agent_edit_to_shadow_overlay_and_accept_commits() {
        let engine = CoordinationEngine::with_crdt_defaults();
        let room = "figma:design-1".to_string();

        // Human and Agent join.
        engine
            .handle_message(
                &room,
                &"human-1".into(),
                ClientMessage::JoinRoom {
                    room_id: room.clone(),
                    actor_id: "human-1".into(),
                    name: "Ada".into(),
                    kind: ActorKind::Human,
                    color: Some("#3b82f6".into()),
                    token: None,
                    max_actions: None,
                },
            )
            .await;

        engine
            .handle_message(
                &room,
                &"agent-1".into(),
                ClientMessage::JoinRoom {
                    room_id: room.clone(),
                    actor_id: "agent-1".into(),
                    name: "LayoutBot".into(),
                    kind: ActorKind::Agent,
                    color: Some("#a855f7".into()),
                    token: None,
                    max_actions: Some(20),
                },
            )
            .await;

        // Human focuses on canvas/navbar.
        engine
            .handle_message(
                &room,
                &"human-1".into(),
                ClientMessage::UpdateFocus {
                    scope: Some(Scope::new("canvas/navbar")),
                    cursor: None,
                    status: Some("Editing navbar".into()),
                },
            )
            .await;

        // Agent tries to directly edit canvas/navbar/logo (descendant of human focus).
        let res = engine
            .handle_message(
                &room,
                &"agent-1".into(),
                ClientMessage::ProposePatch {
                    patch_id: Some("p-agent-1".into()),
                    scope: Scope::new("canvas/navbar/logo"),
                    intent: "Resize logo".into(),
                    base_version: 0,
                    mode: WriteMode::Direct,
                    ops: vec![PatchOp::Set {
                        path: "canvas/navbar/logo/size".into(),
                        value: json!(32),
                    }],
                },
            )
            .await;

        // Must be routed to Shadow Overlay instead of clobbering the human!
        let overlay_id = match &res.direct[0] {
            ServerMessage::PatchResult(PatchOutcome::StagedOverlay { overlay }) => {
                assert_eq!(overlay.status, OverlayStatus::Pending);
                assert_eq!(overlay.reason, "human_active_on_scope");
                overlay.overlay_id.clone()
            }
            other => panic!("expected StagedOverlay, got {other:?}"),
        };

        // Live state should still NOT have the agent's edit yet.
        let snap = engine.state.get_snapshot(&room).await.unwrap();
        assert!(snap.get("canvas").is_none());

        // Human approves the overlay -> commits cleanly!
        let review = engine
            .handle_message(
                &room,
                &"human-1".into(),
                ClientMessage::ReviewOverlay {
                    overlay_id,
                    accept: true,
                },
            )
            .await;
        assert!(review
            .broadcast
            .iter()
            .any(|m| matches!(m, ServerMessage::StateUpdated { .. })));

        let snap_after = engine.state.get_snapshot(&room).await.unwrap();
        assert_eq!(snap_after["canvas"]["navbar"]["logo"]["size"], json!(32));
    }

    #[tokio::test]
    async fn duplicate_create_prevented_by_lease_and_streaming_interrupt_works() {
        let engine = CoordinationEngine::with_crdt_defaults();
        let room = "figma:design-2".to_string();

        for (id, kind) in [
            ("human-1", ActorKind::Human),
            ("agent-a", ActorKind::Agent),
            ("agent-b", ActorKind::Agent),
        ] {
            engine
                .handle_message(
                    &room,
                    &id.into(),
                    ClientMessage::JoinRoom {
                        room_id: room.clone(),
                        actor_id: id.into(),
                        name: id.into(),
                        kind,
                        color: None,
                        token: None,
                        max_actions: None,
                    },
                )
                .await;
        }

        // Agent A claims create:pricing.
        let r1 = engine
            .handle_message(
                &room,
                &"agent-a".into(),
                ClientMessage::ClaimLease {
                    scope: Scope::new("create:pricing"),
                    intent: "Create pricing table".into(),
                    ttl_ms: 15_000,
                },
            )
            .await;
        assert!(matches!(r1.broadcast[0], ServerMessage::LeaseGranted { .. }));

        // Agent B tries to claim the same scope -> denied before wasting tokens!
        let r2 = engine
            .handle_message(
                &room,
                &"agent-b".into(),
                ClientMessage::ClaimLease {
                    scope: Scope::new("create:pricing"),
                    intent: "Also create pricing table".into(),
                    ttl_ms: 15_000,
                },
            )
            .await;
        assert!(matches!(r2.direct[0], ServerMessage::LeaseDenied { .. }));

        // Agent A starts streaming tokens, then Human cancels mid-stream.
        let start = engine
            .handle_message(
                &room,
                &"agent-a".into(),
                ClientMessage::StreamStart {
                    stream_id: Some("s1".into()),
                    scope: Scope::new("create:pricing"),
                    intent: "Streaming pricing copy".into(),
                    kind: StreamKind::Tokens,
                },
            )
            .await;
        assert!(matches!(start.broadcast[0], ServerMessage::StreamStarted { .. }));

        engine
            .handle_message(
                &room,
                &"agent-a".into(),
                ClientMessage::StreamChunk(StreamChunkPayload {
                    stream_id: "s1".into(),
                    seq: 1,
                    text_delta: "Starter tier: $19/mo".into(),
                    preview_ops: vec![],
                }),
            )
            .await;

        let cancel = engine
            .handle_message(
                &room,
                &"human-1".into(),
                ClientMessage::CancelStream {
                    stream_id: "s1".into(),
                    reason: "Make it $29/mo instead".into(),
                },
            )
            .await;
        assert!(matches!(
            cancel.broadcast[0],
            ServerMessage::StreamCancelled { .. }
        ));
    }

    #[tokio::test]
    async fn ping_pong_loop_pauses_runaway_agent() {
        let engine = CoordinationEngine::with_crdt_defaults();
        let room = "figma:loop-test".to_string();

        for id in ["agent-a", "agent-b"] {
            engine
                .handle_message(
                    &room,
                    &id.into(),
                    ClientMessage::JoinRoom {
                        room_id: room.clone(),
                        actor_id: id.into(),
                        name: id.into(),
                        kind: ActorKind::Agent,
                        color: None,
                        token: None,
                        max_actions: Some(20),
                    },
                )
                .await;
        }

        // Agents alternate writing to canvas/theme rapidly.
        let mut paused_hit = false;
        for step in 0..5u64 {
            let actor = if step % 2 == 0 { "agent-a" } else { "agent-b" };
            let res = engine
                .handle_message(
                    &room,
                    &actor.into(),
                    ClientMessage::ProposePatch {
                        patch_id: None,
                        scope: Scope::new("canvas/theme"),
                        intent: format!("Flip theme step {step}"),
                        base_version: step,
                        mode: WriteMode::Direct,
                        ops: vec![PatchOp::Set {
                            path: "canvas/theme/mode".into(),
                            value: json!(if step % 2 == 0 { "dark" } else { "light" }),
                        }],
                    },
                )
                .await;
            if matches!(
                res.direct.first(),
                Some(ServerMessage::PatchResult(PatchOutcome::PausedGuardrail { .. }))
            ) {
                paused_hit = true;
                break;
            }
        }
        assert!(paused_hit, "ping-pong loop guardrail should have triggered");
    }
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use crate::protocol::*;
    use crate::store::{FileKv, KvStore};
    use serde_json::json;

    fn join(id: &str, kind: ActorKind) -> ClientMessage {
        ClientMessage::JoinRoom {
            room_id: "r".into(), actor_id: id.into(), name: id.into(), kind,
            color: None, token: None, max_actions: None,
        }
    }

    #[tokio::test]
    async fn state_leases_overlays_and_context_survive_restart() {
        let dir = std::env::temp_dir().join(format!("coagent-test-{}", uuid::Uuid::new_v4()));
        let room: RoomId = "r".into();
        let (agent, human): (ActorId, ActorId) = ("bot".into(), "ann".into());
        {
            let kv: Arc<dyn KvStore> = Arc::new(FileKv::new(&dir).unwrap());
            let e = CoordinationEngine::with_store(kv);
            e.handle_message(&room, &agent, join("bot", ActorKind::Agent)).await;
            e.handle_message(&room, &human, join("ann", ActorKind::Human)).await;
            e.handle_message(&room, &agent, ClientMessage::ClaimLease {
                scope: Scope::new("nodes/a"), intent: "edit a".into(), ttl_ms: 120_000 }).await;
            e.handle_message(&room, &agent, ClientMessage::ProposePatch {
                patch_id: None, scope: Scope::new("nodes/a"), intent: "set a".into(), base_version: 0,
                mode: WriteMode::Direct,
                ops: vec![PatchOp::Set { path: "nodes/a/text".into(), value: json!("hello") }] }).await;
            // human focuses b, then the agent edit on b is staged as an overlay
            e.handle_message(&room, &human, ClientMessage::UpdateFocus {
                scope: Some(Scope::new("nodes/b")), cursor: None, status: None }).await;
            e.handle_message(&room, &agent, ClientMessage::ProposePatch {
                patch_id: None, scope: Scope::new("nodes/b"), intent: "set b".into(), base_version: 0,
                mode: WriteMode::Direct,
                ops: vec![PatchOp::Set { path: "nodes/b/text".into(), value: json!("x") }] }).await;
        } // engine dropped == server "crashed"

        let kv: Arc<dyn KvStore> = Arc::new(FileKv::new(&dir).unwrap());
        let e = CoordinationEngine::with_store(kv);
        let d = e.handle_message(&room, &human, join("ann", ActorKind::Human)).await;
        let snap = d.direct.iter().chain(d.broadcast.iter()).find_map(|m| match m {
            ServerMessage::RoomSnapshot(s) => Some(s.clone()), _ => None }).expect("snapshot");
        assert_eq!(snap.state["nodes"]["a"]["text"], "hello", "document survived");
        assert_eq!(snap.leases.len(), 1, "lease survived");
        assert_eq!(snap.overlays.len(), 1, "pending overlay survived");
        assert_eq!(snap.recent_patches.len(), 1, "patch log survived");
        let d = e.handle_message(&room, &human, ClientMessage::RequestContext {
            scope: Scope::new("nodes/a"), intent: "".into() }).await;
        assert!(matches!(&d.direct[0], ServerMessage::ContextResult { context: Some(c), .. } if c.contains("set a")),
            "context memory survived");
        let _ = std::fs::remove_dir_all(dir);
    }
}
