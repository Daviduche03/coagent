//! Standalone dev server embedding `coagent-ws` with pre-seeded demo rooms.

use coagent::store::{FileKv, KvStore, RedisKv};
use coagent::CoordinationEngine;
use coagent::protocol::PatchOp;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "coagent=debug,info".into()),
        )
        .init();

    // Storage: REDIS_URL -> Redis, otherwise files in COAGENT_DATA_DIR (default ./.coagent-data).
    // Either way, state survives restarts.
    let kv: Arc<dyn KvStore> = match std::env::var("REDIS_URL") {
        Ok(url) => {
            info!("storage: Redis ({url})");
            Arc::new(RedisKv::connect(&url).await.expect("cannot connect to Redis"))
        }
        Err(_) => {
            let dir = std::env::var("COAGENT_DATA_DIR").unwrap_or_else(|_| ".coagent-data".into());
            info!("storage: files in {dir}");
            Arc::new(FileKv::new(dir).expect("cannot create data dir"))
        }
    };
    let engine = Arc::new(CoordinationEngine::with_store(kv));

    // Pre-seed Demo 1: Figma-style Collaborative Canvas
    engine
        .state
        .seed_room(
            "design-canvas",
            vec![
                PatchOp::Set {
                    path: "nodes/navbar".into(),
                    value: json!({
                        "id": "navbar",
                        "label": "Top Navigation Bar",
                        "x": 40, "y": 28, "w": 680, "h": 64,
                        "bg": "#111827", "color": "#f9fafb",
                        "text": "CoAgent Studio  ·  Features  ·  Pricing  ·  Docs"
                    }),
                },
                PatchOp::Set {
                    path: "nodes/hero".into(),
                    value: json!({
                        "id": "hero",
                        "label": "Hero Section",
                        "x": 40, "y": 116, "w": 420, "h": 190,
                        "bg": "#1e293b", "color": "#f8fafc",
                        "text": "Multiplayer for Humans & AI Agents"
                    }),
                },
                PatchOp::Set {
                    path: "nodes/cta".into(),
                    value: json!({
                        "id": "cta",
                        "label": "Primary CTA Card",
                        "x": 484, "y": 116, "w": 236, "h": 190,
                        "bg": "#312e81", "color": "#eef2ff",
                        "text": "Start Free  →"
                    }),
                },
                PatchOp::Set {
                    path: "nodes/pricing".into(),
                    value: json!({
                        "id": "pricing",
                        "label": "Pricing Grid",
                        "x": 40, "y": 330, "w": 680, "h": 140,
                        "bg": "#0f172a", "color": "#cbd5e1",
                        "text": "Starter $0  |  Team $29/mo  |  Enterprise Custom"
                    }),
                },
            ],
        )
        .await;

    // Pre-seed Demo 2: Collaborative AI Spec / Doc Editor
    engine
        .state
        .seed_room(
            "doc-editor",
            vec![
                PatchOp::Set {
                    path: "sections/overview".into(),
                    value: json!({
                        "id": "overview",
                        "title": "1. Executive Overview",
                        "body": "CoAgent provides real-time multiplayer coordination so humans and multiple autonomous agents can collaborate on live documents without overwriting each other."
                    }),
                },
                PatchOp::Set {
                    path: "sections/architecture".into(),
                    value: json!({
                        "id": "architecture",
                        "title": "2. Architecture & CRDT Sync",
                        "body": "Each room pairs a pluggable CRDT state adapter with hierarchical scope leases, optimistic CAS writes, and live shadow overlays."
                    }),
                },
                PatchOp::Set {
                    path: "sections/security".into(),
                    value: json!({
                        "id": "security",
                        "title": "3. Guardrails & Budgets",
                        "body": "Humans always hold priority on their focused scope. Runaway agent loops are automatically paused for review."
                    }),
                },
            ],
        )
        .await;

    let app = coagent::server::router(engine).layer(
        CorsLayer::new()
            .allow_origin(Any)
            .allow_methods(Any)
            .allow_headers(Any),
    );

    let port: u16 = std::env::var("COAGENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8787);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    info!("CoAgent WebSocket server listening on ws://{addr}/ws");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
