//! Standalone dev server embedding `coagent-ws`.
//!
//! Storage priority: Postgres (`POSTGRES_URL`/`DATABASE_URL`, needs the
//! `postgres` feature) > Redis (`REDIS_URL`) > files (`COAGENT_DATA_DIR`,
//! default `./.coagent-data`). Only the storage *kind* is logged — never a
//! connection URL, which may carry credentials.
//!
//! Auth: `COAGENT_TOKEN` set => shared-secret token auth; unset => allow-all
//! (development only). `COAGENT_MAX_AGENT_ACTIONS` (>0) caps agent actions.

use coagent::adapters::{AllowAllAuthAdapter, AuthAdapter, TokenAuthAdapter};
use coagent::crdt::CrdtStateAdapter;
use coagent::engine::CoordinationEngine;
#[cfg(feature = "postgres")]
use coagent::store::PostgresKv;
#[cfg(feature = "redis")]
use coagent::store::RedisKv;
use coagent::store::{FileKv, KvContextAdapter, KvStore};
use std::net::SocketAddr;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tracing::{info, warn};

/// Build the durable engine: CRDT document + context memory + room registry
/// all backed by `kv`, with the given auth adapter and agent action ceiling
/// (0 = engine default; `COAGENT_MAX_AGENT_ACTIONS` semantics).
fn make_engine<A: AuthAdapter + Send + Sync + 'static>(
    kv: Arc<dyn KvStore>,
    auth: A,
    ceiling: u32,
) -> Arc<CoordinationEngine<CrdtStateAdapter, KvContextAdapter, A>> {
    let engine = CoordinationEngine::new(
        Arc::new(CrdtStateAdapter::with_store(kv.clone())),
        Arc::new(KvContextAdapter::new(kv.clone())),
        Arc::new(auth),
    )
    .with_kv(kv);
    let engine = if ceiling > 0 {
        engine.with_agent_action_ceiling(ceiling)
    } else {
        engine
    };
    Arc::new(engine)
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// Storage: Postgres > Redis > files. Panics with a clear message (never
/// echoing the URL) when a database URL is set but the matching cargo
/// feature is not compiled in, rather than silently falling back to files.
async fn connect_storage(
    postgres_url: Option<String>,
    redis_url: Option<&str>,
) -> Arc<dyn KvStore> {
    if let Some(url) = postgres_url {
        #[cfg(feature = "postgres")]
        {
            info!("storage: Postgres");
            return match PostgresKv::connect(&url).await {
                Ok(kv) => Arc::new(kv),
                Err(_) => panic!("cannot connect to Postgres (check POSTGRES_URL/DATABASE_URL)"),
            };
        }
        #[cfg(not(feature = "postgres"))]
        {
            let _ = &url;
            panic!(
                "POSTGRES_URL/DATABASE_URL is set but this binary was built \
                 without the `postgres` feature; rebuild with --features postgres"
            );
        }
    }
    if let Some(url) = redis_url {
        #[cfg(feature = "redis")]
        {
            info!("storage: Redis");
            return match RedisKv::connect(url).await {
                Ok(kv) => Arc::new(kv),
                Err(_) => panic!("cannot connect to Redis (check REDIS_URL)"),
            };
        }
        #[cfg(not(feature = "redis"))]
        {
            let _ = url;
            panic!(
                "REDIS_URL is set but this binary was built without the \
                 `redis` feature; rebuild with --features redis"
            );
        }
    }
    let dir = std::env::var("COAGENT_DATA_DIR").unwrap_or_else(|_| ".coagent-data".into());
    info!("storage: files in {dir}");
    Arc::new(FileKv::new(dir).expect("cannot create data dir"))
}

/// Build the engine and pick the router: with `REDIS_URL` set,
/// try the Redis broadcast bus and fall back to the single-instance router.
async fn prepare<A: AuthAdapter + Send + Sync + 'static>(
    kv: Arc<dyn KvStore>,
    auth: A,
    ceiling: u32,
    redis_url: Option<String>,
) -> axum::Router {
    let engine = make_engine(kv, auth, ceiling);
    match redis_url {
        Some(url) => match coagent::server::router_with_redis_bus(engine.clone(), &url).await {
            Ok(router) => router,
            Err(_) => {
                warn!("Redis bus unavailable; falling back to single-instance router");
                coagent::server::router(engine)
            }
        },
        None => coagent::server::router(engine),
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "coagent=debug,info".into()),
        )
        .init();

    let postgres_url = non_empty_env("POSTGRES_URL").or_else(|| non_empty_env("DATABASE_URL"));
    let redis_url = non_empty_env("REDIS_URL");
    let kv = connect_storage(postgres_url, redis_url.as_deref()).await;

    let ceiling: u32 = match std::env::var("COAGENT_MAX_AGENT_ACTIONS") {
        Ok(v) => match v.trim().parse() {
            Ok(n) => n,
            Err(_) => {
                warn!("COAGENT_MAX_AGENT_ACTIONS is not a number; ignoring it");
                0
            }
        },
        Err(_) => 0,
    };

    let app = match non_empty_env("COAGENT_TOKEN") {
        Some(token) => prepare(kv, TokenAuthAdapter::new(token), ceiling, redis_url).await,
        None => {
            warn!("COAGENT_TOKEN not set: allow-all auth (development only)");
            prepare(kv, AllowAllAuthAdapter, ceiling, redis_url).await
        }
    }
    .layer(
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
