export type ActorKind = "human" | "agent";
export type Priority = "normal" | "high";
export type WriteMode = "direct" | "shadow";
export type OverlayStatus = "pending" | "needs_rebase" | "accepted" | "rejected";
export type StreamKind = "tokens" | "status" | "patch_preview";
export type StreamStatus = "streaming" | "completed" | "cancelled" | "failed";

export interface Cursor {
  x: number;
  y: number;
  label?: string;
}

export interface Participant {
  actor_id: string;
  name: string;
  kind: ActorKind;
  priority: Priority;
  color?: string;
  focus?: string;
  cursor?: Cursor;
  status?: string;
  paused: boolean;
  actions_used: number;
  max_actions: number;
}

export interface Lease {
  lease_id: string;
  actor_id: string;
  scope: string;
  intent: string;
  expires_at_ms: number;
}

export type PatchOp =
  | { op: "set"; path: string; value: unknown }
  | { op: "delete"; path: string }
  | { op: "append"; path: string; value: unknown };

export interface PatchProposal {
  patch_id: string;
  actor_id: string;
  scope: string;
  intent: string;
  base_version: number;
  mode: WriteMode;
  ops: PatchOp[];
  clock: number;
}

export interface ShadowOverlay {
  overlay_id: string;
  patch: PatchProposal;
  status: OverlayStatus;
  reason: string;
  created_at_ms: number;
}

export interface CommittedPatch {
  patch_id: string;
  actor_id: string;
  actor_kind: ActorKind;
  scope: string;
  intent: string;
  new_version: number;
  ops: PatchOp[];
  committed_at_ms: number;
  reverted: boolean;
}

export interface AgentStream {
  stream_id: string;
  actor_id: string;
  scope: string;
  intent: string;
  kind: StreamKind;
  status: StreamStatus;
  content: string;
  preview_ops: PatchOp[];
  seq: number;
  started_at_ms: number;
}

export interface RoomSnapshot {
  room_id: string;
  version: number;
  state: Record<string, unknown>;
  participants: Participant[];
  leases: Lease[];
  overlays: ShadowOverlay[];
  active_streams: AgentStream[];
  recent_patches: CommittedPatch[];
  scope_versions?: Record<string, number>;
  external_ref?: string;
  tenant_id?: string;
}

export type ConnectionStatus = "connecting" | "connected" | "disconnected";

export interface CoAgentRoomState {
  status: ConnectionStatus;
  roomId: string;
  version: number;
  scopeVersions: Record<string, number>;
  externalRef?: string;
  tenantId?: string;
  state: Record<string, unknown>;
  participants: Participant[];
  leases: Lease[];
  overlays: ShadowOverlay[];
  streams: AgentStream[];
  recentPatches: CommittedPatch[];
  lastError: string | null;
}


export interface CoAgentTransport {
  connect(handlers: {
    onOpen: () => void;
    onMessage: (rawJson: string) => void;
    onClose: () => void;
    onError: (err?: unknown) => void;
  }): void;
  send(rawJson: string): void;
  close(): void;
}

export interface CoAgentClientOptions {
  url?: string;
  transport?: CoAgentTransport;
  roomId: string;
  actorId: string;
  name: string;
  kind?: ActorKind;
  color?: string;
  token?: string;
  maxActions?: number;
  externalRef?: string;
  tenantId?: string;
}

type Listener = () => void;

export class CoAgentClient {
  private ws: WebSocket | null = null;
  private activeTransport: CoAgentTransport | null = null;
  private transportOpen = false;
  private contextWaiters = new Map<string, Array<(c: string | null) => void>>();
  private listeners = new Set<Listener>();
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;
  private snapshot: CoAgentRoomState;

  constructor(private readonly opts: CoAgentClientOptions) {
    this.snapshot = {
      status: "disconnected",
      roomId: opts.roomId,
      version: 0,
      scopeVersions: {},
      externalRef: opts.externalRef,
      tenantId: opts.tenantId,
      state: {},
      participants: [],
      leases: [],
      overlays: [],
      streams: [],
      recentPatches: [],
      lastError: null,
    };
  }

  getSnapshot = (): CoAgentRoomState => this.snapshot;

  getScopeVersion(scope: string): number {
    return this.snapshot.scopeVersions[scope] ?? 0;
  }

  subscribe = (listener: Listener): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  private emit(partial: Partial<CoAgentRoomState>) {
    this.snapshot = { ...this.snapshot, ...partial };
    for (const listener of this.listeners) {
      listener();
    }
  }

  connect() {
    this.closed = false;
    this.emit({ status: "connecting", lastError: null });

    const onOpen = () => {
      this.transportOpen = true;
      this.emit({ status: "connected" });
      this.send({
        type: "join_room",
        room_id: this.opts.roomId,
        actor_id: this.opts.actorId,
        name: this.opts.name,
        kind: this.opts.kind ?? "human",
        color: this.opts.color,
        token: this.opts.token,
        max_actions: this.opts.maxActions,
        external_ref: this.opts.externalRef,
        tenant_id: this.opts.tenantId,
      });
    };

    const onMessage = (rawJson: string) => {
      try {
        const msg = JSON.parse(rawJson);
        this.handleServerMessage(msg);
      } catch {
        // Ignore malformed frames
      }
    };

    const onClose = () => {
      this.transportOpen = false;
      this.emit({ status: "disconnected" });
      if (!this.closed) {
        this.reconnectTimer = setTimeout(() => this.connect(), 1500);
      }
    };

    const onError = () => {
      this.emit({ lastError: "Connection error" });
    };

    if (this.opts.transport) {
      this.activeTransport = this.opts.transport;
      this.activeTransport.connect({ onOpen, onMessage, onClose, onError });
      return;
    }

    if (typeof WebSocket === "undefined" || !this.opts.url) return;

    const ws = new WebSocket(this.opts.url);
    this.ws = ws;
    ws.onopen = onOpen;
    ws.onmessage = (ev) => onMessage(String(ev.data));
    ws.onclose = onClose;
    ws.onerror = onError;
  }

  disconnect() {
    this.closed = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.activeTransport) {
      try {
        this.send({ type: "leave_room" });
      } catch {
        // ignore
      }
      this.transportOpen = false;
      this.activeTransport.close();
      this.activeTransport = null;
    }
    if (this.ws) {
      try {
        this.send({ type: "leave_room" });
      } catch {
        // ignore
      }
      this.transportOpen = false;
      this.ws.close();
      this.ws = null;
    }
    this.emit({ status: "disconnected" });
  }

  send(payload: Record<string, unknown>) {
    const raw = JSON.stringify(payload);
    if (this.activeTransport && this.transportOpen) {
      this.activeTransport.send(raw);
      return;
    }
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(raw);
    }
  }

  updateFocus(params: { scope?: string; cursor?: Cursor; status?: string }) {
    this.send({ type: "update_focus", ...params });
  }

  claimLease(scope: string, intent: string, ttlMs = 30_000) {
    this.send({ type: "claim_lease", scope, intent, ttl_ms: ttlMs });
  }

  releaseLease(leaseId: string) {
    this.send({ type: "release_lease", lease_id: leaseId });
  }

  proposePatch(params: {
    scope: string;
    intent: string;
    ops: PatchOp[];
    baseVersion?: number;
    mode?: WriteMode;
  }) {
    this.send({
      type: "propose_patch",
      scope: params.scope,
      intent: params.intent,
      base_version: params.baseVersion ?? this.getScopeVersion(params.scope),
      mode: params.mode ?? "direct",
      ops: params.ops,
    });
  }

  reviewOverlay(overlayId: string, accept: boolean) {
    this.send({ type: "review_overlay", overlay_id: overlayId, accept });
  }

  revertPatch(patchId: string) {
    this.send({ type: "revert_actor_patch", patch_id: patchId });
  }

  resumeAgent(targetActorId: string) {
    this.send({ type: "resume_agent", target_actor_id: targetActorId });
  }

  startStream(params: {
    streamId?: string;
    scope: string;
    intent: string;
    kind: StreamKind;
  }) {
    this.send({
      type: "stream_start",
      stream_id: params.streamId,
      scope: params.scope,
      intent: params.intent,
      kind: params.kind,
    });
  }

  /** Ask the server's ContextAdapter (memory / RAG) for context relevant to a scope. */
  requestContext(scope: string, intent = ""): Promise<string | null> {
    return new Promise((resolve) => {
      const waiters = this.contextWaiters.get(scope) ?? [];
      waiters.push(resolve);
      this.contextWaiters.set(scope, waiters);
      this.send({ type: "request_context", scope, intent });
      setTimeout(() => resolve(null), 5000);
    });
  }

  pushStreamChunk(params: {
    streamId: string;
    seq: number;
    textDelta?: string;
    previewOps?: PatchOp[];
  }) {
    this.send({
      type: "stream_chunk",
      stream_id: params.streamId,
      seq: params.seq,
      text_delta: params.textDelta ?? "",
      preview_ops: params.previewOps ?? [],
    });
  }

  endStream(params: {
    streamId: string;
    status: "completed" | "cancelled" | "failed";
    patchId?: string;
    summary?: string;
  }) {
    this.send({
      type: "stream_end",
      stream_id: params.streamId,
      status: params.status,
      patch_id: params.patchId,
      summary: params.summary,
    });
  }

  cancelStream(streamId: string, reason = "Interrupted by human") {
    this.send({ type: "cancel_stream", stream_id: streamId, reason });
  }

  private handleServerMessage(msg: Record<string, unknown>) {
    switch (msg.type) {
      case "room_snapshot": {
        const partial: Partial<CoAgentRoomState> = {
          roomId: String(msg.room_id),
          version: Number(msg.version ?? 0),
          state: (msg.state as Record<string, unknown>) ?? {},
          participants: (msg.participants as Participant[]) ?? [],
          leases: (msg.leases as Lease[]) ?? [],
          overlays: (msg.overlays as ShadowOverlay[]) ?? [],
          streams: (msg.active_streams as AgentStream[]) ?? [],
          recentPatches: (msg.recent_patches as CoAgentRoomState["recentPatches"]) ?? [],
        };
        if (
          msg.scope_versions !== null &&
          typeof msg.scope_versions === "object" &&
          !Array.isArray(msg.scope_versions)
        ) {
          const merged: Record<string, number> = { ...this.snapshot.scopeVersions };
          for (const [scope, ver] of Object.entries(
            msg.scope_versions as Record<string, unknown>
          )) {
            if (typeof ver === "number") merged[scope] = ver;
          }
          partial.scopeVersions = merged;
        }
        if (typeof msg.external_ref === "string") partial.externalRef = msg.external_ref;
        if (typeof msg.tenant_id === "string") partial.tenantId = msg.tenant_id;
        this.emit(partial);
        break;
      }
      case "participant_joined": {
        const incoming = msg.participant as Participant;
        const others = this.snapshot.participants.filter(
          (p) => p.actor_id !== incoming.actor_id
        );
        this.emit({ participants: [...others, incoming] });
        break;
      }
      case "participant_left": {
        const actorId = String(msg.actor_id);
        this.emit({
          participants: this.snapshot.participants.filter((p) => p.actor_id !== actorId),
        });
        break;
      }
      case "presence_updated": {
        const actorId = String(msg.actor_id);
        this.emit({
          participants: this.snapshot.participants.map((p) =>
            p.actor_id === actorId
              ? {
                  ...p,
                  focus: msg.focus !== undefined ? (msg.focus as string) : p.focus,
                  cursor: msg.cursor !== undefined ? (msg.cursor as Cursor) : p.cursor,
                  status: msg.status !== undefined ? (msg.status as string) : p.status,
                }
              : p
          ),
        });
        break;
      }
      case "lease_granted": {
        const lease = msg.lease as Lease;
        const rest = this.snapshot.leases.filter((l) => l.lease_id !== lease.lease_id);
        this.emit({ leases: [...rest, lease] });
        break;
      }
      case "lease_released": {
        const leaseId = String(msg.lease_id);
        this.emit({
          leases: this.snapshot.leases.filter((l) => l.lease_id !== leaseId),
        });
        break;
      }
      case "state_updated": {
        const patch = msg.patch as CoAgentRoomState["recentPatches"][number];
        const nextPatches = patch
          ? [...this.snapshot.recentPatches, patch].slice(-40)
          : this.snapshot.recentPatches;
        const partial: Partial<CoAgentRoomState> = {
          state: (msg.state as Record<string, unknown>) ?? this.snapshot.state,
          recentPatches: nextPatches,
        };
        // patch.new_version is a per-scope version, not the room version:
        // never overwrite the room version with it.
        if (typeof msg.room_version === "number") partial.version = msg.room_version;
        if (
          typeof msg.scope_version === "number" &&
          patch &&
          typeof patch.scope === "string"
        ) {
          partial.scopeVersions = {
            ...this.snapshot.scopeVersions,
            [patch.scope]: msg.scope_version,
          };
        }
        this.emit(partial);
        break;
      }
      case "overlay_updated": {
        const overlay = msg.overlay as ShadowOverlay;
        const rest = this.snapshot.overlays.filter(
          (o) => o.overlay_id !== overlay.overlay_id
        );
        this.emit({ overlays: [overlay, ...rest] });
        break;
      }
      case "agent_paused": {
        const actorId = String(msg.actor_id);
        this.emit({
          participants: this.snapshot.participants.map((p) =>
            p.actor_id === actorId
              ? { ...p, paused: true, status: `Paused: ${String(msg.reason)}` }
              : p
          ),
        });
        break;
      }
      case "agent_resumed": {
        const actorId = String(msg.actor_id);
        this.emit({
          participants: this.snapshot.participants.map((p) =>
            p.actor_id === actorId ? { ...p, paused: false, status: "Resumed" } : p
          ),
        });
        break;
      }
      case "stream_started": {
        const stream = msg.stream as AgentStream;
        const rest = this.snapshot.streams.filter((s) => s.stream_id !== stream.stream_id);
        this.emit({ streams: [stream, ...rest] });
        break;
      }
      case "context_result": {
        const scope = msg.scope as string;
        const waiters = this.contextWaiters.get(scope) ?? [];
        this.contextWaiters.delete(scope);
        for (const w of waiters) w((msg.context as string | null) ?? null);
        break;
      }
      case "stream_chunked": {
        const chunk = msg.chunk as {
          stream_id: string;
          seq: number;
          text_delta?: string;
          preview_ops?: PatchOp[];
        };
        this.emit({
          streams: this.snapshot.streams.map((s) =>
            s.stream_id === chunk.stream_id && chunk.seq > s.seq
              ? {
                  ...s,
                  seq: chunk.seq,
                  content: s.content + (chunk.text_delta ?? ""),
                  preview_ops:
                    chunk.preview_ops && chunk.preview_ops.length > 0
                      ? chunk.preview_ops
                      : s.preview_ops,
                }
              : s
          ),
        });
        break;
      }
      case "stream_ended": {
        const end = msg.end as { stream_id: string; status: AgentStream["status"] };
        this.emit({
          streams: this.snapshot.streams.map((s) =>
            s.stream_id === end.stream_id ? { ...s, status: end.status } : s
          ),
        });
        break;
      }
      case "stream_cancelled": {
        const streamId = String(msg.stream_id);
        this.emit({
          streams: this.snapshot.streams.map((s) =>
            s.stream_id === streamId ? { ...s, status: "cancelled" } : s
          ),
        });
        break;
      }
      case "error": {
        this.emit({ lastError: `${String(msg.code)}: ${String(msg.message)}` });
        break;
      }
      default:
        break;
    }
  }
}
