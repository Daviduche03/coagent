//! Embeddable Axum WebSocket layer for CoAgent.
//!
//! Mount into any existing Axum router in one line:
//! ```ignore
//! let app = Router::new().nest("/coagent", crate::server::router(engine));
//! ```

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use crate::adapters::{AuthAdapter, ContextAdapter, StateAdapter};
use crate::engine::CoordinationEngine;
use crate::protocol::{ActorId, ClientMessage, RoomId, ServerMessage};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, RwLock};
use tracing::{debug, warn};

/// Shared WebSocket state wrapping any [`CoordinationEngine`].
pub struct WsHub<S: StateAdapter, C: ContextAdapter, A: AuthAdapter> {
    pub engine: Arc<CoordinationEngine<S, C, A>>,
    channels: RwLock<HashMap<RoomId, broadcast::Sender<ServerMessage>>>,
}

impl<S: StateAdapter, C: ContextAdapter, A: AuthAdapter> WsHub<S, C, A> {
    pub fn new(engine: Arc<CoordinationEngine<S, C, A>>) -> Arc<Self> {
        Arc::new(Self {
            engine,
            channels: RwLock::new(HashMap::new()),
        })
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
    let (sub_switch_tx, mut sub_switch_rx) =
        mpsc::channel::<broadcast::Receiver<ServerMessage>>(4);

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
                        let _ = tx.send(b);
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
                    let _ = bcast_tx.send(b);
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
            let _ = bcast_tx.send(b);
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
