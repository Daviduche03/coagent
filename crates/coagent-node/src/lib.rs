//! `@coagent/native`: the `coagent` Rust engine embedded directly in Node.js
//! via napi-rs — no Axum HTTP/WebSocket server, no child process, no port.
//!
//! JS API:
//! - `CoagentEngine.create(config?) → Promise<CoagentEngine>`
//! - `engine.connect(connId, onMessage)` where
//!   `onMessage: (err: Error | null, payload: string) => void` receives each
//!   outgoing `ServerMessage` as a JSON string (the same wire format as the
//!   WebSocket server in `crates/coagent/src/server.rs`).
//! - `engine.handleMessage(connId, rawJson)` feeds one inbound
//!   `ClientMessage` JSON string for a previously connected `connId`.
//! - `engine.disconnect(connId)`, `engine.health()`, `engine.shutdown()`.

use async_trait::async_trait;
use coagent::adapters::{
    AdapterError, AllowAllAuthAdapter, AuthAdapter, ContextAdapter, ContextEvent, TokenAuthAdapter,
};
use coagent::crdt::CrdtStateAdapter;
use coagent::engine::CoordinationEngine;
use coagent::protocol::{ActorId, ActorKind, ClientMessage, RoomId, Scope, ServerMessage};
use coagent::store::{FileKv, KvContextAdapter, KvStore};
#[cfg(feature = "postgres")]
use coagent::store::PostgresKv;
#[cfg(feature = "redis")]
use coagent::store::RedisKv;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use napi::{Error, Result, Status};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, oneshot, Mutex, RwLock};
use tracing::warn;
use uuid::Uuid;

#[cfg(feature = "redis")]
use futures_util::StreamExt;
#[cfg(feature = "redis")]
use serde::{Deserialize, Serialize};

/// Configuration for [`CoagentEngine::create`]. Every field falls back to the
/// same environment variable the standalone server uses (`POSTGRES_URL` /
/// `DATABASE_URL`, `REDIS_URL`, `COAGENT_DATA_DIR`, `COAGENT_TOKEN`,
/// `COAGENT_MAX_AGENT_ACTIONS`) when left unset.
#[napi(object)]
pub struct CoagentConfig {
    pub postgres_url: Option<String>,
    pub redis_url: Option<String>,
    pub data_dir: Option<String>,
    pub token: Option<String>,
    pub max_agent_actions: Option<u32>,
}

#[napi(object)]
pub struct CoagentHealth {
    pub status: String,
    pub engine: String,
    pub storage: String,
}

// ───── JS adapter bridge (ContextAdapter + AuthAdapter callbacks) ─────

type PendingMap =
    Mutex<HashMap<String, oneshot::Sender<std::result::Result<Option<String>, String>>>>;

#[derive(Default)]
struct JsAdapterBridge {
    pending: PendingMap,
    context_tsfn: RwLock<Option<ThreadsafeFunction<String>>>,
    auth_tsfn: RwLock<Option<ThreadsafeFunction<String>>>,
}

impl JsAdapterBridge {
    async fn invoke(
        &self,
        tsfn: &ThreadsafeFunction<String>,
        kind: &str,
        payload: serde_json::Value,
    ) -> std::result::Result<Option<String>, String> {
        let req_id = Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(req_id.clone(), tx);

        let envelope = serde_json::json!({
            "reqId": req_id,
            "kind": kind,
            "payload": payload,
        })
        .to_string();

        if tsfn.call(Ok(envelope), ThreadsafeFunctionCallMode::NonBlocking) != Status::Ok {
            self.pending.lock().await.remove(&req_id);
            return Err("JS adapter callback unavailable".into());
        }

        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("JS adapter call cancelled".into()),
            Err(_) => {
                self.pending.lock().await.remove(&req_id);
                Err(format!("JS adapter call '{kind}' timed out"))
            }
        }
    }

    async fn resolve(&self, req_id: &str, ok: bool, payload: Option<String>) {
        if let Some(tx) = self.pending.lock().await.remove(req_id) {
            let res = if ok {
                Ok(payload)
            } else {
                Err(payload.unwrap_or_else(|| "adapter error".into()))
            };
            let _ = tx.send(res);
        }
    }

    async fn clear(&self) {
        *self.context_tsfn.write().await = None;
        *self.auth_tsfn.write().await = None;
        self.pending.lock().await.clear();
    }
}

struct DynamicContextAdapter {
    fallback: Arc<KvContextAdapter>,
    bridge: Arc<JsAdapterBridge>,
}

#[async_trait]
impl ContextAdapter for DynamicContextAdapter {
    async fn on_event(&self, event: ContextEvent) -> std::result::Result<(), AdapterError> {
        let tsfn = self.bridge.context_tsfn.read().await.clone();
        if let Some(tsfn) = tsfn {
            let payload =
                serde_json::to_value(&event).map_err(|e| AdapterError::Storage(e.to_string()))?;
            self.bridge
                .invoke(&tsfn, "context.onEvent", payload)
                .await
                .map(|_| ())
                .map_err(AdapterError::Storage)
        } else {
            self.fallback.on_event(event).await
        }
    }

    async fn get_context(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        scope: &Scope,
        intent: &str,
    ) -> std::result::Result<Option<String>, AdapterError> {
        let tsfn = self.bridge.context_tsfn.read().await.clone();
        if let Some(tsfn) = tsfn {
            let payload = serde_json::json!({
                "roomId": room_id,
                "actorId": actor_id,
                "scope": scope.as_str(),
                "intent": intent,
            });
            self.bridge
                .invoke(&tsfn, "context.getContext", payload)
                .await
                .map_err(AdapterError::Storage)
        } else {
            self.fallback
                .get_context(room_id, actor_id, scope, intent)
                .await
        }
    }
}

struct DynamicAuthAdapter {
    fallback: Arc<dyn AuthAdapter>,
    bridge: Arc<JsAdapterBridge>,
}

#[async_trait]
impl AuthAdapter for DynamicAuthAdapter {
    async fn verify(
        &self,
        room_id: &RoomId,
        actor_id: &ActorId,
        kind: ActorKind,
        token: Option<&str>,
    ) -> std::result::Result<(), AdapterError> {
        let tsfn = self.bridge.auth_tsfn.read().await.clone();
        if let Some(tsfn) = tsfn {
            let payload = serde_json::json!({
                "roomId": room_id,
                "actorId": actor_id,
                "kind": match kind {
                    ActorKind::Human => "human",
                    ActorKind::Agent => "agent",
                },
                "token": token,
            });
            self.bridge
                .invoke(&tsfn, "auth.verify", payload)
                .await
                .map(|_| ())
                .map_err(AdapterError::Unauthorized)
        } else {
            self.fallback.verify(room_id, actor_id, kind, token).await
        }
    }
}

// ───── engine plumbing ─────

type NativeEngine =
    CoordinationEngine<CrdtStateAdapter, DynamicContextAdapter, DynamicAuthAdapter>;

/// Redis bus connection type, or a unit placeholder in builds without the
/// `redis` feature so the [`Inner`] struct shape stays uniform.
#[cfg(feature = "redis")]
type BusConn = redis::aio::ConnectionManager;
#[cfg(not(feature = "redis"))]
type BusConn = ();

/// One registered JS client connection.
struct ConnState {
    tsfn: ThreadsafeFunction<String>,
    /// `(room_id, actor_id)` bound by `join_room`, cleared on leave/disconnect.
    joined: Option<(RoomId, ActorId)>,
    /// Forwards room broadcasts to `tsfn`; aborted on leave/disconnect/rejoin.
    listener: Option<tokio::task::JoinHandle<()>>,
}

#[allow(dead_code)] // instance_id/bus_conn are only read in `redis` builds
struct Inner {
    engine: Arc<NativeEngine>,
    adapters: Arc<JsAdapterBridge>,
    storage_kind: String,
    connections: Mutex<HashMap<String, ConnState>>,
    channels: RwLock<HashMap<RoomId, broadcast::Sender<ServerMessage>>>,
    /// Unique id for this engine instance; used to tag/skip Redis bus echoes.
    instance_id: String,
    bus_conn: Option<BusConn>,
    bus_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    shutdown: AtomicBool,
}

impl Inner {
    async fn get_or_create_channel(
        &self,
        room_id: &RoomId,
    ) -> broadcast::Sender<ServerMessage> {
        {
            let map = self.channels.read().await;
            if let Some(tx) = map.get(room_id) {
                return tx.clone();
            }
        }
        let mut map = self.channels.write().await;
        map.entry(room_id.clone())
            .or_insert_with(|| {
                let (tx, _) = broadcast::channel(256);
                tx
            })
            .clone()
    }

    async fn get_channel_if_exists(
        &self,
        room_id: &RoomId,
    ) -> Option<broadcast::Sender<ServerMessage>> {
        self.channels.read().await.get(room_id).cloned()
    }

    /// Broadcast `msg` to this instance's clients in `room_id`, and (when a
    /// Redis bus is configured) publish it on `coagent:bus:{room_id}` so
    /// other instances forward it to their local clients. Mirrors
    /// `WsHub::emit` in `crates/coagent/src/server.rs`.
    async fn emit(
        &self,
        room_id: &RoomId,
        tx: &broadcast::Sender<ServerMessage>,
        msg: ServerMessage,
    ) {
        #[cfg(not(feature = "redis"))]
        let _ = room_id;
        #[cfg(feature = "redis")]
        let payload = self.bus_conn.as_ref().map(|_| {
            serde_json::to_string(&BusEnvelope {
                origin: self.instance_id.clone(),
                room_id: room_id.clone(),
                msg: msg.clone(),
            })
        });
        let _ = tx.send(msg);
        #[cfg(feature = "redis")]
        if let (Some(conn), Some(Ok(payload))) = (self.bus_conn.clone(), payload) {
            let mut conn = conn;
            let channel = format!("coagent:bus:{room_id}");
            if let Err(err) =
                redis::AsyncCommands::publish::<_, _, ()>(&mut conn, channel, payload).await
            {
                warn!("failed to publish room broadcast to Redis bus: {err}");
            }
        }
    }

    fn ensure_open(&self) -> Result<()> {
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(Error::new(
                Status::GenericFailure,
                "coagent engine has been shut down",
            ));
        }
        Ok(())
    }
}

/// Envelope published on the Redis bus (`coagent:bus:{room_id}`), identical
/// in shape to the one in `crates/coagent/src/server.rs` so instances interoperate.
#[cfg(feature = "redis")]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BusEnvelope {
    origin: String,
    room_id: RoomId,
    msg: ServerMessage,
}

// ───── storage selection (Postgres > Redis > files, as in the server) ─────

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.is_empty())
}

/// Storage: Postgres > Redis > files. Errors are clean strings that never
/// echo a connection URL (it may carry credentials) — the caller turns them
/// into JS `Error`s.
async fn connect_storage(
    postgres_url: Option<String>,
    redis_url: Option<&str>,
    data_dir: &str,
) -> std::result::Result<(Arc<dyn KvStore>, &'static str), String> {
    if let Some(url) = postgres_url {
        #[cfg(feature = "postgres")]
        {
            return match PostgresKv::connect(&url).await {
                Ok(kv) => {
                    let kv: Arc<dyn KvStore> = Arc::new(kv);
                    Ok((kv, "postgres"))
                }
                Err(_) => Err("cannot connect to Postgres (check postgresUrl)".into()),
            };
        }
        #[cfg(not(feature = "postgres"))]
        {
            let _ = &url;
            return Err(
                "postgresUrl is set but this build was compiled without the `postgres` \
                 feature; rebuild with --features postgres"
                    .into(),
            );
        }
    }
    if let Some(url) = redis_url {
        #[cfg(feature = "redis")]
        {
            return match RedisKv::connect(url).await {
                Ok(kv) => {
                    let kv: Arc<dyn KvStore> = Arc::new(kv);
                    Ok((kv, "redis"))
                }
                Err(_) => Err("cannot connect to Redis (check redisUrl)".into()),
            };
        }
        #[cfg(not(feature = "redis"))]
        {
            let _ = url;
            return Err(
                "redisUrl is set but this build was compiled without the `redis` \
                 feature; rebuild with --features redis"
                    .into(),
            );
        }
    }
    match FileKv::new(data_dir) {
        Ok(kv) => {
            let kv: Arc<dyn KvStore> = Arc::new(kv);
            Ok((kv, "file"))
        }
        Err(e) => Err(format!("cannot create data dir {data_dir}: {e}")),
    }
}

#[cfg(feature = "redis")]
async fn connect_bus(
    redis_url: &str,
) -> std::result::Result<(redis::aio::ConnectionManager, redis::aio::PubSub), String> {
    let client =
        redis::Client::open(redis_url).map_err(|_| "invalid Redis URL".to_string())?;
    let conn = redis::aio::ConnectionManager::new(client.clone())
        .await
        .map_err(|_| "cannot connect to Redis bus".to_string())?;
    let mut pubsub = client
        .get_async_pubsub()
        .await
        .map_err(|_| "cannot open Redis bus subscription".to_string())?;
    pubsub
        .psubscribe("coagent:bus:*")
        .await
        .map_err(|_| "cannot subscribe to Redis bus".to_string())?;
    Ok((conn, pubsub))
}

fn js_error(message: String) -> Error {
    Error::new(Status::GenericFailure, message)
}

/// Send a direct (single-recipient) message to one JS connection.
fn send_direct(tsfn: &ThreadsafeFunction<String>, msg: &ServerMessage) {
    if let Ok(text) = serde_json::to_string(msg) {
        let _ = tsfn.call(Ok(text), ThreadsafeFunctionCallMode::NonBlocking);
    }
}

/// Forward one room broadcast channel to a JS connection until aborted.
fn spawn_listener(
    tsfn: ThreadsafeFunction<String>,
    mut rx: broadcast::Receiver<ServerMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => match serde_json::to_string(&msg) {
                    Ok(text) => {
                        if tsfn.call(Ok(text), ThreadsafeFunctionCallMode::NonBlocking)
                            != Status::Ok
                        {
                            break;
                        }
                    }
                    Err(err) => warn!("failed to serialize ServerMessage: {err}"),
                },
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    })
}

// ───── the JS-facing engine ─────

/// In-process `coagent` engine. Transport is direct function calls from
/// Node: `connect` registers a recipient callback, `handleMessage` feeds it
/// protocol JSON, and every outgoing `ServerMessage` is delivered to the
/// callback as a JSON string.
#[napi]
pub struct CoagentEngine {
    inner: Arc<Inner>,
}

#[napi]
impl CoagentEngine {
    /// Connect storage (Postgres > Redis > files), build the engine, and
    /// optionally join the Redis pub/sub bus
    /// (`coagent:bus:*`) when `redisUrl` is set. Storage connection failures
    /// reject with a clean JS `Error` (never a panic, never the URL).
    #[napi(factory)]
    pub async fn create(config: Option<CoagentConfig>) -> Result<Self> {
        let cfg = config.unwrap_or(CoagentConfig {
            postgres_url: None,
            redis_url: None,
            data_dir: None,
            token: None,
            max_agent_actions: None,
        });

        let postgres_url = non_empty(cfg.postgres_url)
            .or_else(|| non_empty_env("POSTGRES_URL"))
            .or_else(|| non_empty_env("DATABASE_URL"));
        let redis_url = non_empty(cfg.redis_url).or_else(|| non_empty_env("REDIS_URL"));
        let data_dir = non_empty(cfg.data_dir)
            .or_else(|| non_empty_env("COAGENT_DATA_DIR"))
            .unwrap_or_else(|| ".coagent-data".into());
        let token = non_empty(cfg.token).or_else(|| non_empty_env("COAGENT_TOKEN"));
        let ceiling: u32 = cfg.max_agent_actions.unwrap_or_else(|| {
            non_empty_env("COAGENT_MAX_AGENT_ACTIONS")
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        });

        let (kv, storage_kind) = connect_storage(postgres_url, redis_url.as_deref(), &data_dir)
            .await
            .map_err(js_error)?;

        let adapters = Arc::new(JsAdapterBridge::default());
        let fallback_auth: Arc<dyn AuthAdapter> = match token {
            Some(secret) => Arc::new(TokenAuthAdapter::new(secret)),
            None => Arc::new(AllowAllAuthAdapter),
        };
        let engine = CoordinationEngine::new(
            Arc::new(CrdtStateAdapter::with_store(kv.clone())),
            Arc::new(DynamicContextAdapter {
                fallback: Arc::new(KvContextAdapter::new(kv.clone())),
                bridge: adapters.clone(),
            }),
            Arc::new(DynamicAuthAdapter {
                fallback: fallback_auth,
                bridge: adapters.clone(),
            }),
        )
        .with_kv(kv.clone());
        let engine = if ceiling > 0 {
            engine.with_agent_action_ceiling(ceiling)
        } else {
            engine
        };
        let engine = Arc::new(engine);

        // Optional Redis pub/sub bus. Like the standalone server, a bus that
        // cannot connect degrades to single-instance delivery with a warning
        // rather than failing engine creation (storage already succeeded —
        // when Redis *is* the storage, `connect_storage` above has already
        // rejected cleanly if it was unreachable).
        #[cfg(feature = "redis")]
        let (bus_conn, bus_pubsub) = match redis_url.as_deref() {
            Some(url) => match connect_bus(url).await {
                Ok((conn, pubsub)) => (Some(conn), Some(pubsub)),
                Err(err) => {
                    warn!("Redis bus unavailable ({err}); continuing single-instance");
                    (None, None)
                }
            },
            None => (None, None),
        };
        #[cfg(not(feature = "redis"))]
        let bus_conn: Option<BusConn> = {
            if redis_url.is_some() {
                let _ = &redis_url;
                warn!("redisUrl set but this build has no `redis` feature; no Redis bus");
            }
            None
        };

        let inner = Arc::new(Inner {
            engine,
            adapters,
            storage_kind: storage_kind.to_string(),
            connections: Mutex::new(HashMap::new()),
            channels: RwLock::new(HashMap::new()),
            instance_id: Uuid::new_v4().to_string(),
            bus_conn,
            bus_task: Mutex::new(None),
            shutdown: AtomicBool::new(false),
        });

        #[cfg(feature = "redis")]
        if let Some(mut pubsub) = bus_pubsub {
            let subscriber_inner = inner.clone();
            let origin = inner.instance_id.clone();
            let handle = tokio::spawn(async move {
                let mut stream = pubsub.on_message();
                while let Some(message) = stream.next().await {
                    let payload: String = match message.get_payload() {
                        Ok(p) => p,
                        Err(_) => continue,
                    };
                    let envelope: BusEnvelope = match serde_json::from_str(&payload) {
                        Ok(e) => e,
                        Err(_) => continue,
                    };
                    if envelope.origin == origin {
                        continue; // our own broadcast, already delivered locally
                    }
                    let tx = subscriber_inner
                        .get_or_create_channel(&envelope.room_id)
                        .await;
                    let _ = tx.send(envelope.msg);
                }
                warn!("Redis bus subscription ended; cross-instance broadcasts stopped");
            });
            *inner.bus_task.lock().await = Some(handle);
        }

        Ok(Self { inner })
    }

    /// Register a client connection. `onMessage` is invoked as
    /// `onMessage(err, payload)` (err is `null` on success) with each
    /// outgoing `ServerMessage` serialized to a JSON string.
    /// Re-registering an existing `connId` cleans up its previous binding.
    #[napi(ts_args_type = "connId: string, onMessage: (err: Error | null, payload: string) => void")]
    pub async fn connect(
        &self,
        conn_id: String,
        on_message: ThreadsafeFunction<String>,
    ) -> Result<()> {
        self.inner.ensure_open()?;
        let old = {
            let mut map = self.inner.connections.lock().await;
            map.insert(
                conn_id,
                ConnState {
                    tsfn: on_message,
                    joined: None,
                    listener: None,
                },
            )
        };
        if let Some(old_conn) = old {
            if let Some(handle) = old_conn.listener {
                handle.abort();
            }
            if let Some((rid, aid)) = old_conn.joined {
                let dispatch = self.inner.engine.handle_disconnect(&rid, &aid).await;
                if let Some(tx) = self.inner.get_channel_if_exists(&rid).await {
                    for b in dispatch.broadcast {
                        self.inner.emit(&rid, &tx, b).await;
                    }
                }
            }
        }
        Ok(())
    }

    /// Feed one inbound protocol message (a `ClientMessage` as a JSON
    /// string) for a connection registered with [`Self::connect`]. Mirrors
    /// `handle_socket` in `crates/coagent/src/server.rs`: bad JSON yields an
    /// `invalid_json` error to that connection only, `join_room` binds the
    /// connection to `(room_id, actor_id)` and subscribes it to the room,
    /// `ping` before join yields `pong`, anything else before join yields
    /// `not_joined`, and engine output is split into direct (caller only)
    /// and broadcast (whole room, plus the Redis bus when enabled).
    #[napi]
    pub async fn handle_message(&self, conn_id: String, raw_json: String) -> Result<()> {
        self.inner.ensure_open()?;

        let (tsfn, joined) = {
            let map = self.inner.connections.lock().await;
            match map.get(&conn_id) {
                Some(conn) => (conn.tsfn.clone(), conn.joined.clone()),
                None => {
                    return Err(Error::new(
                        Status::GenericFailure,
                        format!("unknown connection: {conn_id} (call connect first)"),
                    ))
                }
            }
        };

        let client_msg: ClientMessage = match serde_json::from_str(&raw_json) {
            Ok(m) => m,
            Err(err) => {
                send_direct(
                    &tsfn,
                    &ServerMessage::Error {
                        code: "invalid_json".into(),
                        message: err.to_string(),
                    },
                );
                return Ok(());
            }
        };

        // JoinRoom binds this connection to (room_id, actor_id).
        if let ClientMessage::JoinRoom {
            room_id: ref req_room,
            actor_id: ref req_actor,
            ..
        } = client_msg
        {
            let rid = req_room.clone();
            let aid = req_actor.clone();
            let tx = self.inner.get_or_create_channel(&rid).await;
            let rx = tx.subscribe();
            let handle = spawn_listener(tsfn.clone(), rx);
            {
                let mut map = self.inner.connections.lock().await;
                match map.get_mut(&conn_id) {
                    Some(conn) => {
                        if let Some(old) = conn.listener.replace(handle) {
                            old.abort();
                        }
                        conn.joined = Some((rid.clone(), aid.clone()));
                    }
                    None => {
                        handle.abort();
                        return Err(Error::new(
                            Status::GenericFailure,
                            format!("unknown connection: {conn_id} (call connect first)"),
                        ));
                    }
                }
            }
            let dispatch = self.inner.engine.handle_message(&rid, &aid, client_msg).await;
            for d in &dispatch.direct {
                send_direct(&tsfn, d);
            }
            for b in dispatch.broadcast {
                self.inner.emit(&rid, &tx, b).await;
            }
            return Ok(());
        }

        let Some((rid, aid)) = joined else {
            if matches!(client_msg, ClientMessage::Ping) {
                send_direct(&tsfn, &ServerMessage::Pong);
            } else {
                send_direct(
                    &tsfn,
                    &ServerMessage::Error {
                        code: "not_joined".into(),
                        message: "Send join_room before other commands".into(),
                    },
                );
            }
            return Ok(());
        };

        let is_leave = matches!(client_msg, ClientMessage::LeaveRoom);
        let bcast_tx = self.inner.get_channel_if_exists(&rid).await;
        let dispatch = self.inner.engine.handle_message(&rid, &aid, client_msg).await;
        for d in &dispatch.direct {
            send_direct(&tsfn, d);
        }
        if let Some(tx) = &bcast_tx {
            for b in dispatch.broadcast {
                self.inner.emit(&rid, tx, b).await;
            }
        }

        if is_leave {
            let mut map = self.inner.connections.lock().await;
            if let Some(conn) = map.get_mut(&conn_id) {
                conn.joined = None;
                if let Some(handle) = conn.listener.take() {
                    handle.abort();
                }
            }
        }
        Ok(())
    }

    /// Unregister a connection: abort its broadcast listener and, when it
    /// had joined a room, run engine disconnect cleanup (leases, streams,
    /// presence) and broadcast the resulting cleanup messages to the room.
    /// Unknown `connId`s are a no-op.
    #[napi]
    pub async fn disconnect(&self, conn_id: String) -> Result<()> {
        let removed = self.inner.connections.lock().await.remove(&conn_id);
        let Some(conn) = removed else {
            return Ok(());
        };
        if let Some(handle) = conn.listener {
            handle.abort();
        }
        if let Some((rid, aid)) = conn.joined {
            let dispatch = self.inner.engine.handle_disconnect(&rid, &aid).await;
            if let Some(tx) = self.inner.get_channel_if_exists(&rid).await {
                for b in dispatch.broadcast {
                    self.inner.emit(&rid, &tx, b).await;
                }
            }
        }
        Ok(())
    }

    #[napi]
    pub fn health(&self) -> CoagentHealth {
        CoagentHealth {
            status: "ok".into(),
            engine: "coagent-native".into(),
            storage: self.inner.storage_kind.clone(),
        }
    }

    /// Plug in a JS `ContextAdapter` handler (e.g. Supermemory, Mem0, custom RAG).
    /// Each call receives a JSON envelope `{ reqId, kind: "context.onEvent" | "context.getContext", payload }`
    /// and must finish by calling `resolveAdapterCall(reqId, ok, resultOrError)`.
    #[napi(ts_args_type = "handler: (err: Error | null, requestJson: string) => void")]
    pub async fn set_context_adapter(&self, handler: ThreadsafeFunction<String>) -> Result<()> {
        self.inner.ensure_open()?;
        *self.inner.adapters.context_tsfn.write().await = Some(handler);
        Ok(())
    }

    /// Plug in a JS `AuthAdapter` handler for `join_room` verification (JWT, RBAC, etc.).
    /// Each call receives `{ reqId, kind: "auth.verify", payload: { roomId, actorId, kind, token } }`
    /// and must finish by calling `resolveAdapterCall(reqId, ok, errorMessage)`.
    #[napi(ts_args_type = "handler: (err: Error | null, requestJson: string) => void")]
    pub async fn set_auth_adapter(&self, handler: ThreadsafeFunction<String>) -> Result<()> {
        self.inner.ensure_open()?;
        *self.inner.adapters.auth_tsfn.write().await = Some(handler);
        Ok(())
    }

    /// Complete a pending JS adapter invocation initiated by `setContextAdapter` or `setAuthAdapter`.
    #[napi]
    pub async fn resolve_adapter_call(
        &self,
        req_id: String,
        ok: bool,
        payload: Option<String>,
    ) -> Result<()> {
        self.inner.adapters.resolve(&req_id, ok, payload).await;
        Ok(())
    }

    /// Disconnect every active connection (with the usual per-room cleanup
    /// broadcasts), abort all background tasks, and refuse further
    /// `connect`/`handleMessage` calls. Idempotent; safe to call more than
    /// once.
    #[napi]
    pub async fn shutdown(&self) -> Result<()> {
        if self.inner.shutdown.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let drained: Vec<ConnState> = {
            let mut map = self.inner.connections.lock().await;
            map.drain().map(|(_, conn)| conn).collect()
        };
        // Cleanup broadcasts first, while the other listeners are still up.
        for conn in &drained {
            if let Some((rid, aid)) = &conn.joined {
                let dispatch = self.inner.engine.handle_disconnect(rid, aid).await;
                if let Some(tx) = self.inner.get_channel_if_exists(rid).await {
                    for b in dispatch.broadcast {
                        self.inner.emit(rid, &tx, b).await;
                    }
                }
            }
        }
        for conn in drained {
            if let Some(handle) = conn.listener {
                handle.abort();
            }
        }
        if let Some(handle) = self.inner.bus_task.lock().await.take() {
            handle.abort();
        }
        self.inner.adapters.clear().await;
        self.inner.channels.write().await.clear();
        Ok(())
    }
}
