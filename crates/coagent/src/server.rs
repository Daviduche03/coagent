//! Embeddable Axum WebSocket layer for CoAgent.
//!
//! Mount into any existing Axum router in one line:
//! ```ignore
//! let app = Router::new().nest("/coagent", crate::server::router(engine));
//! ```

use crate::adapters::{AuthAdapter, ContextAdapter, StateAdapter};
use crate::engine::CoordinationEngine;
use crate::protocol::{ActorId, ClientMessage, RoomId, ServerMessage};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
#[cfg(feature = "redis")]
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, RwLock};
use tracing::{debug, warn};

/// Envelope published on the Redis bus (`coagent:bus:{room_id}`) so every
/// instance can forward another instance's room broadcasts to its own
/// locally-connected clients. `origin` lets an instance skip its own echoes.
#[cfg(feature = "redis")]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BusEnvelope {
    origin: String,
    room_id: RoomId,
    msg: ServerMessage,
}

/// Shared WebSocket state wrapping any [`CoordinationEngine`].
pub struct WsHub<S: StateAdapter, C: ContextAdapter, A: AuthAdapter> {
    pub engine: Arc<CoordinationEngine<S, C, A>>,
    channels: RwLock<HashMap<RoomId, broadcast::Sender<ServerMessage>>>,
    /// Unique id for this server instance; used to tag/skip Redis bus echoes.
    pub instance_id: String,
    /// Redis connection used as a cross-instance broadcast bus, when enabled.
    #[cfg(feature = "redis")]
    bus_conn: Option<redis::aio::ConnectionManager>,
}

impl<S: StateAdapter, C: ContextAdapter, A: AuthAdapter> WsHub<S, C, A> {
    pub fn new(engine: Arc<CoordinationEngine<S, C, A>>) -> Arc<Self> {
        Self::with_bus_conn(engine, None)
    }

    fn with_bus_conn(
        engine: Arc<CoordinationEngine<S, C, A>>,
        #[cfg(feature = "redis")] bus_conn: Option<redis::aio::ConnectionManager>,
        #[cfg(not(feature = "redis"))] _bus_conn: Option<()>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            channels: RwLock::new(HashMap::new()),
            instance_id: uuid::Uuid::new_v4().to_string(),
            #[cfg(feature = "redis")]
            bus_conn,
        })
    }

    /// Broadcast `msg` to this instance's clients in `room_id`, and (when a
    /// Redis bus is configured) publish it so other instances forward it to
    /// their locally-connected clients in the same room.
    pub async fn emit(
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

    async fn get_or_create_channel(&self, room_id: &RoomId) -> broadcast::Sender<ServerMessage> {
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
}

/// Returns an embeddable Axum [`Router`] exposing `/ws` and `/health`.
pub fn router<S, C, A>(engine: Arc<CoordinationEngine<S, C, A>>) -> Router
where
    S: StateAdapter + 'static,
    C: ContextAdapter + 'static,
    A: AuthAdapter + 'static,
{
    let hub = WsHub::new(engine);
    Router::new()
        .route("/ws", get(ws_upgrade_handler::<S, C, A>))
        .route("/health", get(health_handler))
        .with_state(hub)
}

/// Like [`router`], but additionally connects `WsHub` room broadcasts to a
/// Redis pub/sub bus (`coagent:bus:*`): broadcasts from any instance are
/// published to Redis and forwarded to every other instance's local clients.
///
/// This shares *broadcasts* only — leases, presence and streams are still
/// per-instance state (see README), so multi-instance deployments still
/// need sticky routing / a single instance per room until leases are shared.
///
/// Returns `Err` (with no URL echoed) if Redis cannot be reached, or if this
/// build lacks the `redis` feature.
#[cfg(feature = "redis")]
pub async fn router_with_redis_bus<S, C, A>(
    engine: Arc<CoordinationEngine<S, C, A>>,
    redis_url: &str,
) -> Result<Router, String>
where
    S: StateAdapter + 'static,
    C: ContextAdapter + 'static,
    A: AuthAdapter + 'static,
{
    let client = redis::Client::open(redis_url).map_err(|_| "invalid Redis URL".to_string())?;
    let bus_conn = redis::aio::ConnectionManager::new(client.clone())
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

    let hub = WsHub::with_bus_conn(engine, Some(bus_conn));
    let origin = hub.instance_id.clone();
    let subscriber_hub = hub.clone();
    tokio::spawn(async move {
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
            let tx = subscriber_hub
                .get_or_create_channel(&envelope.room_id)
                .await;
            let _ = tx.send(envelope.msg);
        }
        warn!("Redis bus subscription ended; cross-instance broadcasts stopped");
    });

    Ok(Router::new()
        .route("/ws", get(ws_upgrade_handler::<S, C, A>))
        .route("/health", get(health_handler))
        .with_state(hub))
}

/// Stub for builds without the `redis` feature: bus connection unavailable.
#[cfg(not(feature = "redis"))]
pub async fn router_with_redis_bus<S, C, A>(
    _engine: Arc<CoordinationEngine<S, C, A>>,
    _redis_url: &str,
) -> Result<Router, String>
where
    S: StateAdapter + 'static,
    C: ContextAdapter + 'static,
    A: AuthAdapter + 'static,
{
    Err("redis feature not enabled; rebuild with --features redis to use the Redis bus".into())
}

async fn health_handler() -> impl IntoResponse {
    Json(json!({ "status": "ok", "engine": "coagent" }))
}

async fn ws_upgrade_handler<S, C, A>(
    ws: WebSocketUpgrade,
    State(hub): State<Arc<WsHub<S, C, A>>>,
) -> impl IntoResponse
where
    S: StateAdapter + 'static,
    C: ContextAdapter + 'static,
    A: AuthAdapter + 'static,
{
    ws.on_upgrade(move |socket| handle_socket(socket, hub))
}

async fn handle_socket<S, C, A>(socket: WebSocket, hub: Arc<WsHub<S, C, A>>)
where
    S: StateAdapter + 'static,
    C: ContextAdapter + 'static,
    A: AuthAdapter + 'static,
{
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (direct_tx, mut direct_rx) = mpsc::channel::<ServerMessage>(128);

    // Writer task forwards both direct messages and room broadcasts to the client socket.
    let mut active_room: Option<(RoomId, ActorId, broadcast::Sender<ServerMessage>)> = None;
    let (sub_switch_tx, mut sub_switch_rx) = mpsc::channel::<broadcast::Receiver<ServerMessage>>(4);

    let writer_task = tokio::spawn(async move {
        let mut room_rx: Option<broadcast::Receiver<ServerMessage>> = None;

        loop {
            tokio::select! {
                Some(new_rx) = sub_switch_rx.recv() => {
                    room_rx = Some(new_rx);
                }
                Some(msg) = direct_rx.recv() => {
                    if send_json(&mut ws_sink, &msg).await.is_err() {
                        break;
                    }
                }
                Ok(bcast) = async {
                    match &mut room_rx {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if send_json(&mut ws_sink, &bcast).await.is_err() {
                        break;
                    }
                }
                else => break,
            }
        }
    });

    while let Some(Ok(frame)) = ws_stream.next().await {
        match frame {
            Message::Text(text) => {
                let parsed: Result<ClientMessage, _> = serde_json::from_str(&text);
                let client_msg = match parsed {
                    Ok(m) => m,
                    Err(err) => {
                        let _ = direct_tx
                            .send(ServerMessage::Error {
                                code: "invalid_json".into(),
                                message: err.to_string(),
                            })
                            .await;
                        continue;
                    }
                };

                // Handle JoinRoom specially to bind this socket to (room_id, actor_id).
                if let ClientMessage::JoinRoom {
                    ref room_id,
                    ref actor_id,
                    ..
                } = client_msg
                {
                    let rid = room_id.clone();
                    let aid = actor_id.clone();
                    let tx = hub.get_or_create_channel(&rid).await;
                    let rx = tx.subscribe();
                    let _ = sub_switch_tx.send(rx).await;

                    let dispatch = hub.engine.handle_message(&rid, &aid, client_msg).await;
                    for d in dispatch.direct {
                        let _ = direct_tx.send(d).await;
                    }
                    for b in dispatch.broadcast {
                        hub.emit(&rid, &tx, b).await;
                    }
                    active_room = Some((rid, aid, tx));
                    continue;
                }

                let Some((ref rid, ref aid, ref bcast_tx)) = active_room else {
                    if matches!(client_msg, ClientMessage::Ping) {
                        let _ = direct_tx.send(ServerMessage::Pong).await;
                    } else {
                        let _ = direct_tx
                            .send(ServerMessage::Error {
                                code: "not_joined".into(),
                                message: "Send join_room before other commands".into(),
                            })
                            .await;
                    }
                    continue;
                };

                let is_leave = matches!(client_msg, ClientMessage::LeaveRoom);
                let dispatch = hub.engine.handle_message(rid, aid, client_msg).await;
                for d in dispatch.direct {
                    let _ = direct_tx.send(d).await;
                }
                for b in dispatch.broadcast {
                    hub.emit(rid, bcast_tx, b).await;
                }

                if is_leave {
                    active_room = None;
                }
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => {}
        }
    }

    // Automatic cleanup on disconnect so dead agents never hold leases or hanging streams.
    if let Some((rid, aid, bcast_tx)) = active_room {
        debug!(room_id = %rid, actor_id = %aid, "participant disconnected; cleaning up");
        let dispatch = hub.engine.handle_disconnect(&rid, &aid).await;
        for b in dispatch.broadcast {
            hub.emit(&rid, &bcast_tx, b).await;
        }
    }

    writer_task.abort();
}

async fn send_json(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    msg: &ServerMessage,
) -> Result<(), ()> {
    match serde_json::to_string(msg) {
        Ok(text) => sink.send(Message::Text(text.into())).await.map_err(|_| ()),
        Err(err) => {
            warn!("failed to serialize ServerMessage: {err}");
            Err(())
        }
    }
}
