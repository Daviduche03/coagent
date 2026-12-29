//! Relational Postgres [`KvStore`] backend (`PostgresKv`).
//!
//! Stores documents, room coordination state, leases, overlays, patch ledgers,
//! and context memory in normalized SQL tables instead of opaque JSON blobs.

use crate::adapters::AdapterError;
use crate::store::{storage, KvStore};
use async_trait::async_trait;
use std::collections::HashMap;

#[derive(Clone)]
pub struct PostgresKv {
    pool: sqlx::PgPool,
}

fn pg_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn pg_str(v: &serde_json::Value, k: &str) -> String {
    v.get(k)
        .and_then(|x| x.as_str())
        .unwrap_or_default()
        .to_string()
}

fn pg_opt_str(v: &serde_json::Value, k: &str) -> Option<String> {
    v.get(k).and_then(|x| x.as_str()).map(str::to_string)
}

fn pg_i64(v: &serde_json::Value, k: &str) -> i64 {
    v.get(k)
        .and_then(|x| x.as_i64().or_else(|| x.as_u64().map(|n| n as i64)))
        .unwrap_or(0)
}

fn pg_bool(v: &serde_json::Value, k: &str) -> bool {
    v.get(k).and_then(|x| x.as_bool()).unwrap_or(false)
}

fn pg_arr(v: &serde_json::Value, k: &str) -> Vec<serde_json::Value> {
    v.get(k)
        .and_then(|x| x.as_array())
        .cloned()
        .unwrap_or_default()
}

/// Relational schema for the Postgres store. One row per room in
/// `coagent_rooms` (the room↔host link: `external_ref` + optional
/// `tenant_id`, uniquely indexed so hosts can join/query their own
/// entities against it), normalized child tables per room for the
/// document registers, scope versions, undo journal, leases, overlays,
/// streams, budgets, patch ledger and context events. Unknown key
/// families are rejected — there is no generic blob table.
const PG_SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS coagent_rooms \
     (room_id TEXT PRIMARY KEY, tenant_id TEXT, external_ref TEXT, \
      meta_registered BOOLEAN NOT NULL DEFAULT FALSE, \
      created_at_ms BIGINT NOT NULL DEFAULT 0, \
      updated_at_ms BIGINT NOT NULL DEFAULT 0, \
      schema_version INTEGER NOT NULL DEFAULT 1)",
    "CREATE UNIQUE INDEX IF NOT EXISTS coagent_rooms_external_ref_uniq \
     ON coagent_rooms ((COALESCE(tenant_id, '')), external_ref) \
     WHERE external_ref IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS coagent_doc_state \
     (room_id TEXT PRIMARY KEY REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      schema_version INTEGER NOT NULL DEFAULT 1, \
      room_version BIGINT NOT NULL DEFAULT 0, \
      lamport_clock BIGINT NOT NULL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS coagent_registers \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      path TEXT NOT NULL, value JSONB NOT NULL, clock BIGINT NOT NULL DEFAULT 0, \
      actor_id TEXT NOT NULL DEFAULT '', tombstone BOOLEAN NOT NULL DEFAULT FALSE, \
      PRIMARY KEY (room_id, path))",
    "CREATE TABLE IF NOT EXISTS coagent_scope_versions \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      scope TEXT NOT NULL, version BIGINT NOT NULL DEFAULT 0, \
      PRIMARY KEY (room_id, scope))",
    "CREATE TABLE IF NOT EXISTS coagent_undo_journal \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      patch_id TEXT NOT NULL, seq INTEGER NOT NULL, path TEXT NOT NULL, \
      prev_present BOOLEAN NOT NULL DEFAULT FALSE, prev_value JSONB NOT NULL DEFAULT 'null', \
      PRIMARY KEY (room_id, patch_id, seq))",
    "CREATE TABLE IF NOT EXISTS coagent_room_state \
     (room_id TEXT PRIMARY KEY REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      schema_version INTEGER NOT NULL DEFAULT 1)",
    "CREATE TABLE IF NOT EXISTS coagent_leases \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      lease_id TEXT NOT NULL, actor_id TEXT NOT NULL DEFAULT '', scope TEXT NOT NULL DEFAULT '', \
      intent TEXT NOT NULL DEFAULT '', expires_at_ms BIGINT NOT NULL DEFAULT 0, \
      PRIMARY KEY (room_id, lease_id))",
    "CREATE TABLE IF NOT EXISTS coagent_overlays \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      overlay_id TEXT NOT NULL, status TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '', \
      actor_id TEXT NOT NULL DEFAULT '', scope TEXT NOT NULL DEFAULT '', patch_id TEXT NOT NULL DEFAULT '', \
      created_at_ms BIGINT NOT NULL DEFAULT 0, overlay JSONB NOT NULL, \
      PRIMARY KEY (room_id, overlay_id))",
    "CREATE TABLE IF NOT EXISTS coagent_streams \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      stream_id TEXT NOT NULL, actor_id TEXT NOT NULL DEFAULT '', scope TEXT NOT NULL DEFAULT '', \
      status TEXT NOT NULL DEFAULT '', started_at_ms BIGINT NOT NULL DEFAULT 0, \
      stream JSONB NOT NULL, PRIMARY KEY (room_id, stream_id))",
    "CREATE TABLE IF NOT EXISTS coagent_budgets \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      actor_id TEXT NOT NULL, actions_used INTEGER NOT NULL DEFAULT 0, \
      paused BOOLEAN NOT NULL DEFAULT FALSE, max_actions INTEGER NOT NULL DEFAULT 0, \
      PRIMARY KEY (room_id, actor_id))",
    "CREATE TABLE IF NOT EXISTS coagent_patches \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      patch_id TEXT NOT NULL, actor_id TEXT NOT NULL DEFAULT '', actor_kind TEXT NOT NULL DEFAULT '', \
      scope TEXT NOT NULL DEFAULT '', intent TEXT NOT NULL DEFAULT '', \
      new_version BIGINT NOT NULL DEFAULT 0, ops JSONB NOT NULL DEFAULT '[]', \
      committed_at_ms BIGINT NOT NULL DEFAULT 0, reverted BOOLEAN NOT NULL DEFAULT FALSE, \
      PRIMARY KEY (room_id, patch_id))",
    "CREATE TABLE IF NOT EXISTS coagent_context_events \
     (room_id TEXT NOT NULL REFERENCES coagent_rooms(room_id) ON DELETE CASCADE, \
      ordinal INTEGER NOT NULL, actor_id TEXT NOT NULL DEFAULT '', scope TEXT NOT NULL DEFAULT '', \
      kind TEXT NOT NULL DEFAULT '', summary TEXT NOT NULL DEFAULT '', \
      created_at_ms BIGINT NOT NULL DEFAULT 0, \
      PRIMARY KEY (room_id, ordinal))",
];

impl PostgresKv {
    pub async fn connect(url: &str) -> Result<Self, AdapterError> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect(url)
            .await
            .map_err(storage)?;
        for stmt in PG_SCHEMA {
            sqlx::query(stmt).execute(&pool).await.map_err(storage)?;
        }
        Ok(Self { pool })
    }

    async fn ensure_room(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        room_id: &str,
    ) -> Result<(), AdapterError> {
        let now = pg_now_ms();
        sqlx::query(
            "INSERT INTO coagent_rooms (room_id, created_at_ms, updated_at_ms) \
             VALUES ($1, $2, $2) ON CONFLICT (room_id) DO NOTHING",
        )
        .bind(room_id)
        .bind(now)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn set_doc(&self, room_id: &str, v: &serde_json::Value) -> Result<(), AdapterError> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        Self::ensure_room(&mut tx, room_id).await?;
        sqlx::query(
            "INSERT INTO coagent_doc_state (room_id, schema_version, room_version, lamport_clock) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (room_id) DO UPDATE SET \
             schema_version = EXCLUDED.schema_version, room_version = EXCLUDED.room_version, \
             lamport_clock = EXCLUDED.lamport_clock",
        )
        .bind(room_id)
        .bind(pg_i64(v, "schema_version") as i32)
        .bind(pg_i64(v, "room_version"))
        .bind(pg_i64(v, "lamport_clock"))
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        for table in ["coagent_registers", "coagent_scope_versions", "coagent_undo_journal"] {
            sqlx::query(&format!(
                "DELETE FROM {table} WHERE room_id = $1"
            ))
            .bind(room_id)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        if let Some(regs) = v.get("registers").and_then(|x| x.as_object()) {
            for (path, reg) in regs {
                sqlx::query(
                    "INSERT INTO coagent_registers (room_id, path, value, clock, actor_id, tombstone) \
                     VALUES ($1, $2, $3, $4, $5, $6)",
                )
                .bind(room_id)
                .bind(path)
                .bind(sqlx::types::Json(
                    reg.get("value").cloned().unwrap_or(serde_json::Value::Null),
                ))
                .bind(pg_i64(reg, "clock"))
                .bind(pg_str(reg, "actor_id"))
                .bind(pg_bool(reg, "tombstone"))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            }
        }
        if let Some(scopes) = v.get("scope_versions").and_then(|x| x.as_object()) {
            for (scope, ver) in scopes {
                sqlx::query(
                    "INSERT INTO coagent_scope_versions (room_id, scope, version) VALUES ($1, $2, $3)",
                )
                .bind(room_id)
                .bind(scope)
                .bind(ver.as_i64().or_else(|| ver.as_u64().map(|n| n as i64)).unwrap_or(0))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            }
        }
        if let Some(journal) = v.get("undo_journal").and_then(|x| x.as_object()) {
            for (patch_id, entries) in journal {
                for (seq, entry) in pg_arr_slice(entries).iter().enumerate() {
                    let path = entry.get(0).and_then(|x| x.as_str()).unwrap_or_default();
                    let prev = entry.get(1).cloned().unwrap_or(serde_json::Value::Null);
                    let present = !prev.is_null();
                    sqlx::query(
                        "INSERT INTO coagent_undo_journal \
                         (room_id, patch_id, seq, path, prev_present, prev_value) \
                         VALUES ($1, $2, $3, $4, $5, $6)",
                    )
                    .bind(room_id)
                    .bind(patch_id)
                    .bind(seq as i32)
                    .bind(path)
                    .bind(present)
                    .bind(sqlx::types::Json(prev))
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
                }
            }
        }
        tx.commit().await.map_err(storage)?;
        Ok(())
    }

    async fn set_room_state(
        &self,
        room_id: &str,
        v: &serde_json::Value,
    ) -> Result<(), AdapterError> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        Self::ensure_room(&mut tx, room_id).await?;
        sqlx::query(
            "INSERT INTO coagent_room_state (room_id, schema_version) VALUES ($1, $2) \
             ON CONFLICT (room_id) DO UPDATE SET schema_version = EXCLUDED.schema_version",
        )
        .bind(room_id)
        .bind(pg_i64(v, "schema_version") as i32)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        for table in [
            "coagent_leases",
            "coagent_overlays",
            "coagent_streams",
            "coagent_budgets",
            "coagent_patches",
        ] {
            sqlx::query(&format!("DELETE FROM {table} WHERE room_id = $1"))
                .bind(room_id)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
        }
        for lease in pg_arr(v, "leases") {
            sqlx::query(
                "INSERT INTO coagent_leases (room_id, lease_id, actor_id, scope, intent, expires_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(room_id)
            .bind(pg_str(&lease, "lease_id"))
            .bind(pg_str(&lease, "actor_id"))
            .bind(pg_str(&lease, "scope"))
            .bind(pg_str(&lease, "intent"))
            .bind(pg_i64(&lease, "expires_at_ms"))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        for overlay in pg_arr(v, "overlays") {
            let patch = overlay
                .get("patch")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            sqlx::query(
                "INSERT INTO coagent_overlays \
                 (room_id, overlay_id, status, reason, actor_id, scope, patch_id, created_at_ms, overlay) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            )
            .bind(room_id)
            .bind(pg_str(&overlay, "overlay_id"))
            .bind(pg_str(&overlay, "status"))
            .bind(pg_str(&overlay, "reason"))
            .bind(pg_str(&patch, "actor_id"))
            .bind(pg_str(&patch, "scope"))
            .bind(pg_str(&patch, "patch_id"))
            .bind(pg_i64(&overlay, "created_at_ms"))
            .bind(sqlx::types::Json(overlay.clone()))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        for stream in pg_arr(v, "streams") {
            sqlx::query(
                "INSERT INTO coagent_streams \
                 (room_id, stream_id, actor_id, scope, status, started_at_ms, stream) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(room_id)
            .bind(pg_str(&stream, "stream_id"))
            .bind(pg_str(&stream, "actor_id"))
            .bind(pg_str(&stream, "scope"))
            .bind(pg_str(&stream, "status"))
            .bind(pg_i64(&stream, "started_at_ms"))
            .bind(sqlx::types::Json(stream.clone()))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        if let Some(budgets) = v.get("budgets").and_then(|x| x.as_object()) {
            for (actor_id, budget) in budgets {
                sqlx::query(
                    "INSERT INTO coagent_budgets (room_id, actor_id, actions_used, paused, max_actions) \
                     VALUES ($1, $2, $3, $4, $5)",
                )
                .bind(room_id)
                .bind(actor_id)
                .bind(pg_i64(budget, "actions_used") as i32)
                .bind(pg_bool(budget, "paused"))
                .bind(pg_i64(budget, "max_actions") as i32)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            }
        }
        for patch in pg_arr(v, "recent_patches") {
            sqlx::query(
                "INSERT INTO coagent_patches \
                 (room_id, patch_id, actor_id, actor_kind, scope, intent, new_version, ops, committed_at_ms, reverted) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(room_id)
            .bind(pg_str(&patch, "patch_id"))
            .bind(pg_str(&patch, "actor_id"))
            .bind(pg_str(&patch, "actor_kind"))
            .bind(pg_str(&patch, "scope"))
            .bind(pg_str(&patch, "intent"))
            .bind(pg_i64(&patch, "new_version"))
            .bind(sqlx::types::Json(
                patch.get("ops").cloned().unwrap_or(serde_json::Value::Null),
            ))
            .bind(pg_i64(&patch, "committed_at_ms"))
            .bind(pg_bool(&patch, "reverted"))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        tx.commit().await.map_err(storage)?;
        Ok(())
    }

    async fn set_ctx(&self, room_id: &str, v: &serde_json::Value) -> Result<(), AdapterError> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        Self::ensure_room(&mut tx, room_id).await?;
        sqlx::query("DELETE FROM coagent_context_events WHERE room_id = $1")
            .bind(room_id)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        for (ordinal, event) in pg_arr_slice(v).iter().enumerate() {
            sqlx::query(
                "INSERT INTO coagent_context_events \
                 (room_id, ordinal, actor_id, scope, kind, summary, created_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(room_id)
            .bind(ordinal as i32)
            .bind(pg_str(event, "actor_id"))
            .bind(pg_str(event, "scope"))
            .bind(pg_str(event, "kind"))
            .bind(pg_str(event, "summary"))
            .bind(pg_i64(event, "timestamp_ms"))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        tx.commit().await.map_err(storage)?;
        Ok(())
    }

    async fn set_meta(&self, room_id: &str, v: &serde_json::Value) -> Result<(), AdapterError> {
        sqlx::query(
            "INSERT INTO coagent_rooms \
             (room_id, tenant_id, external_ref, meta_registered, created_at_ms, updated_at_ms, schema_version) \
             VALUES ($1, $2, $3, TRUE, $4, $5, $6) \
             ON CONFLICT (room_id) DO UPDATE SET tenant_id = EXCLUDED.tenant_id, \
             external_ref = EXCLUDED.external_ref, meta_registered = TRUE, \
             created_at_ms = EXCLUDED.created_at_ms, updated_at_ms = EXCLUDED.updated_at_ms, \
             schema_version = EXCLUDED.schema_version",
        )
        .bind(room_id)
        .bind(pg_opt_str(v, "tenant_id"))
        .bind(pg_opt_str(v, "external_ref"))
        .bind(pg_i64(v, "created_at_ms"))
        .bind(pg_i64(v, "updated_at_ms"))
        .bind(pg_i64(v, "schema_version") as i32)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn get_doc(&self, room_id: &str) -> Result<Option<String>, AdapterError> {
        let row: Option<(i32, i64, i64)> = sqlx::query_as(
            "SELECT schema_version, room_version, lamport_clock FROM coagent_doc_state WHERE room_id = $1",
        )
        .bind(room_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let Some((schema_version, room_version, lamport_clock)) = row else {
            return Ok(None);
        };
        let regs: Vec<(String, sqlx::types::Json<serde_json::Value>, i64, String, bool)> =
            sqlx::query_as(
                "SELECT path, value, clock, actor_id, tombstone FROM coagent_registers \
                 WHERE room_id = $1 ORDER BY path",
            )
            .bind(room_id)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        let mut registers = serde_json::Map::new();
        for (path, value, clock, actor_id, tombstone) in regs {
            registers.insert(
                path,
                serde_json::json!({
                    "value": value.0,
                    "clock": clock.max(0) as u64,
                    "actor_id": actor_id,
                    "tombstone": tombstone,
                }),
            );
        }
        let scopes: Vec<(String, i64)> = sqlx::query_as(
            "SELECT scope, version FROM coagent_scope_versions WHERE room_id = $1 ORDER BY scope",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let mut scope_versions = serde_json::Map::new();
        for (scope, version) in scopes {
            scope_versions.insert(scope, serde_json::json!(version.max(0) as u64));
        }
        let undo_rows: Vec<(String, i32, String, bool, sqlx::types::Json<serde_json::Value>)> =
            sqlx::query_as(
                "SELECT patch_id, seq, path, prev_present, prev_value FROM coagent_undo_journal \
                 WHERE room_id = $1 ORDER BY patch_id, seq",
            )
            .bind(room_id)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        let mut journal: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
        for (patch_id, _, path, present, prev) in undo_rows {
            let prev_val = if present { prev.0 } else { serde_json::Value::Null };
            journal
                .entry(patch_id)
                .or_default()
                .push(serde_json::json!([path, prev_val]));
        }
        let mut undo_journal = serde_json::Map::new();
        for (patch_id, entries) in journal {
            undo_journal.insert(patch_id, serde_json::Value::Array(entries));
        }
        let doc = serde_json::json!({
            "schema_version": schema_version.max(0) as u32,
            "room_version": room_version.max(0) as u64,
            "lamport_clock": lamport_clock.max(0) as u64,
            "scope_versions": scope_versions,
            "registers": registers,
            "undo_journal": undo_journal,
        });
        Ok(Some(doc.to_string()))
    }

    async fn get_room_state(&self, room_id: &str) -> Result<Option<String>, AdapterError> {
        let row: Option<(i32,)> = sqlx::query_as(
            "SELECT schema_version FROM coagent_room_state WHERE room_id = $1",
        )
        .bind(room_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let Some((schema_version,)) = row else {
            return Ok(None);
        };
        let leases: Vec<(String, String, String, String, i64)> = sqlx::query_as(
            "SELECT lease_id, actor_id, scope, intent, expires_at_ms FROM coagent_leases \
             WHERE room_id = $1 ORDER BY lease_id",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let leases: Vec<serde_json::Value> = leases
            .into_iter()
            .map(|(lease_id, actor_id, scope, intent, expires)| {
                serde_json::json!({
                    "lease_id": lease_id, "actor_id": actor_id, "scope": scope,
                    "intent": intent, "expires_at_ms": expires.max(0) as u64,
                })
            })
            .collect();
        let overlays: Vec<(sqlx::types::Json<serde_json::Value>,)> = sqlx::query_as(
            "SELECT overlay FROM coagent_overlays WHERE room_id = $1 ORDER BY created_at_ms, overlay_id",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let streams: Vec<(sqlx::types::Json<serde_json::Value>,)> = sqlx::query_as(
            "SELECT stream FROM coagent_streams WHERE room_id = $1 ORDER BY started_at_ms, stream_id",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let budgets: Vec<(String, i32, bool, i32)> = sqlx::query_as(
            "SELECT actor_id, actions_used, paused, max_actions FROM coagent_budgets WHERE room_id = $1",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let mut budget_map = serde_json::Map::new();
        for (actor_id, actions_used, paused, max_actions) in budgets {
            budget_map.insert(
                actor_id,
                serde_json::json!({
                    "actions_used": actions_used.max(0) as u32,
                    "paused": paused,
                    "max_actions": max_actions.max(0) as u32,
                }),
            );
        }
        let patches: Vec<(
            String,
            String,
            String,
            String,
            String,
            i64,
            sqlx::types::Json<serde_json::Value>,
            i64,
            bool,
        )> = sqlx::query_as(
            "SELECT patch_id, actor_id, actor_kind, scope, intent, new_version, ops, committed_at_ms, reverted \
             FROM coagent_patches WHERE room_id = $1 ORDER BY committed_at_ms, patch_id",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        let recent_patches: Vec<serde_json::Value> = patches
            .into_iter()
            .map(
                |(patch_id, actor_id, actor_kind, scope, intent, new_version, ops, committed, reverted)| {
                    serde_json::json!({
                        "patch_id": patch_id, "actor_id": actor_id, "actor_kind": actor_kind,
                        "scope": scope, "intent": intent,
                        "new_version": new_version.max(0) as u64,
                        "ops": ops.0, "committed_at_ms": committed.max(0) as u64,
                        "reverted": reverted,
                    })
                },
            )
            .collect();
        let state = serde_json::json!({
            "schema_version": schema_version.max(0) as u32,
            "budgets": budget_map,
            "leases": leases,
            "overlays": overlays.into_iter().map(|(o,)| o.0).collect::<Vec<_>>(),
            "streams": streams.into_iter().map(|(s,)| s.0).collect::<Vec<_>>(),
            "recent_patches": recent_patches,
        });
        Ok(Some(state.to_string()))
    }

    async fn get_ctx(&self, room_id: &str) -> Result<Option<String>, AdapterError> {
        let rows: Vec<(i32, String, String, String, String, i64)> = sqlx::query_as(
            "SELECT ordinal, actor_id, scope, kind, summary, created_at_ms \
             FROM coagent_context_events WHERE room_id = $1 ORDER BY ordinal",
        )
        .bind(room_id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let events: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|(_, actor_id, scope, kind, summary, created)| {
                serde_json::json!({
                    "room_id": room_id, "actor_id": actor_id, "scope": scope,
                    "kind": kind, "summary": summary,
                    "timestamp_ms": created.max(0) as u64,
                })
            })
            .collect();
        Ok(Some(serde_json::Value::Array(events).to_string()))
    }

    async fn get_meta(&self, room_id: &str) -> Result<Option<String>, AdapterError> {
        let row: Option<(Option<String>, Option<String>, bool, i64, i64, i32)> = sqlx::query_as(
            "SELECT tenant_id, external_ref, meta_registered, created_at_ms, updated_at_ms, schema_version \
             FROM coagent_rooms WHERE room_id = $1",
        )
        .bind(room_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let Some((tenant_id, external_ref, registered, created, updated, schema)) = row else {
            return Ok(None);
        };
        if !registered {
            return Ok(None);
        }
        let meta = serde_json::json!({
            "room_id": room_id,
            "external_ref": external_ref,
            "tenant_id": tenant_id,
            "created_at_ms": created.max(0) as u64,
            "updated_at_ms": updated.max(0) as u64,
            "schema_version": schema.max(0) as u32,
        });
        Ok(Some(meta.to_string()))
    }

    async fn get_leases_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        room_id: &str,
    ) -> Result<Option<String>, AdapterError> {
        let rows: Vec<(String, String, String, String, i64)> = sqlx::query_as(
            "SELECT lease_id, actor_id, scope, intent, expires_at_ms FROM coagent_leases \
             WHERE room_id = $1 ORDER BY lease_id",
        )
        .bind(room_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(storage)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let leases: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|(lease_id, actor_id, scope, intent, expires)| {
                serde_json::json!({
                    "lease_id": lease_id,
                    "actor_id": actor_id,
                    "scope": scope,
                    "intent": intent,
                    "expires_at_ms": expires.max(0) as u64,
                })
            })
            .collect();
        Ok(Some(serde_json::to_string(&leases).map_err(storage)?))
    }

    async fn set_leases_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        room_id: &str,
        v: &serde_json::Value,
    ) -> Result<(), AdapterError> {
        Self::ensure_room(tx, room_id).await?;
        sqlx::query("DELETE FROM coagent_leases WHERE room_id = $1")
            .bind(room_id)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        for lease in pg_arr_slice(v) {
            sqlx::query(
                "INSERT INTO coagent_leases (room_id, lease_id, actor_id, scope, intent, expires_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(room_id)
            .bind(pg_str(&lease, "lease_id"))
            .bind(pg_str(&lease, "actor_id"))
            .bind(pg_str(&lease, "scope"))
            .bind(pg_str(&lease, "intent"))
            .bind(pg_i64(&lease, "expires_at_ms"))
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        }
        Ok(())
    }
}

fn pg_arr_slice(v: &serde_json::Value) -> Vec<serde_json::Value> {
    if let Some(arr) = v.as_array() {
        arr.clone()
    } else {
        Vec::new()
    }
}

#[async_trait]
impl KvStore for PostgresKv {
    async fn get(&self, key: &str) -> Result<Option<String>, AdapterError> {
        if key == "meta-index" {
            let rows: Vec<(String,)> = sqlx::query_as(
                "SELECT room_id FROM coagent_rooms WHERE meta_registered \
                 ORDER BY created_at_ms, room_id",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
            let ids: Vec<String> = rows.into_iter().map(|(id,)| id).collect();
            return Ok(Some(
                serde_json::to_string(&ids).map_err(storage)?,
            ));
        }
        if let Some(room_id) = key.strip_prefix("meta-byref:") {
            let row: Option<(String,)> = sqlx::query_as(
                "SELECT room_id FROM coagent_rooms WHERE external_ref = $1 LIMIT 1",
            )
            .bind(room_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
            return Ok(row.map(|(id,)| id));
        }
        if let Some(room_id) = key.strip_prefix("meta:") {
            return self.get_meta(room_id).await;
        }
        if let Some(room_id) = key.strip_prefix("doc:") {
            return self.get_doc(room_id).await;
        }
        if let Some(room_id) = key.strip_prefix("room:") {
            return self.get_room_state(room_id).await;
        }
        if let Some(room_id) = key.strip_prefix("leases:") {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let out = Self::get_leases_tx(&mut tx, room_id).await?;
            tx.commit().await.map_err(storage)?;
            return Ok(out);
        }
        if let Some(room_id) = key.strip_prefix("ctx:") {
            return self.get_ctx(room_id).await;
        }
        Err(AdapterError::InvalidInput(format!(
            "unknown key family for PostgresKv: {key} (expected doc:/room:/leases:/ctx:/meta:/meta-byref:/meta-index)"
        )))
    }

    async fn set(&self, key: &str, value: String) -> Result<(), AdapterError> {
        if key == "meta-index" {
            // Derived from coagent_rooms; nothing to store.
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("meta-byref:") {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            Self::ensure_room(&mut tx, &value).await?;
            sqlx::query("UPDATE coagent_rooms SET external_ref = $1 WHERE room_id = $2")
                .bind(room_id)
                .bind(&value)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
            return Ok(());
        }
        let parsed: serde_json::Value = serde_json::from_str(&value).map_err(|e| {
            AdapterError::InvalidInput(format!("malformed JSON for key {key}: {e}"))
        })?;
        if let Some(room_id) = key.strip_prefix("meta:") {
            return self.set_meta(room_id, &parsed).await;
        }
        if let Some(room_id) = key.strip_prefix("doc:") {
            return self.set_doc(room_id, &parsed).await;
        }
        if let Some(room_id) = key.strip_prefix("room:") {
            return self.set_room_state(room_id, &parsed).await;
        }
        if let Some(room_id) = key.strip_prefix("leases:") {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            Self::set_leases_tx(&mut tx, room_id, &parsed).await?;
            tx.commit().await.map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("ctx:") {
            return self.set_ctx(room_id, &parsed).await;
        }
        Err(AdapterError::InvalidInput(format!(
            "unknown key family for PostgresKv: {key} (expected doc:/room:/leases:/ctx:/meta:/meta-byref:/meta-index)"
        )))
    }

    async fn delete(&self, key: &str) -> Result<(), AdapterError> {
        if key == "meta-index" {
            return Ok(());
        }
        if let Some(external_ref) = key.strip_prefix("meta-byref:") {
            sqlx::query("UPDATE coagent_rooms SET external_ref = NULL WHERE external_ref = $1")
                .bind(external_ref)
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("meta:") {
            sqlx::query("DELETE FROM coagent_rooms WHERE room_id = $1")
                .bind(room_id)
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("doc:") {
            sqlx::query("DELETE FROM coagent_doc_state WHERE room_id = $1")
                .bind(room_id)
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("leases:") {
            sqlx::query("DELETE FROM coagent_leases WHERE room_id = $1")
                .bind(room_id)
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("room:") {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            for table in [
                "coagent_leases",
                "coagent_overlays",
                "coagent_streams",
                "coagent_budgets",
                "coagent_patches",
                "coagent_room_state",
            ] {
                sqlx::query(&format!("DELETE FROM {table} WHERE room_id = $1"))
                    .bind(room_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
            }
            tx.commit().await.map_err(storage)?;
            return Ok(());
        }
        if let Some(room_id) = key.strip_prefix("ctx:") {
            sqlx::query("DELETE FROM coagent_context_events WHERE room_id = $1")
                .bind(room_id)
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            return Ok(());
        }
        Err(AdapterError::InvalidInput(format!(
            "unknown key family for PostgresKv: {key} (expected doc:/room:/leases:/ctx:/meta:/meta-byref:/meta-index)"
        )))
    }

    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, AdapterError> {
        let mut keys = std::collections::BTreeSet::new();
        let doc_rooms: Vec<(String,)> =
            sqlx::query_as("SELECT room_id FROM coagent_doc_state")
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
        for (id,) in doc_rooms {
            keys.insert(format!("doc:{id}"));
        }
        let room_rooms: Vec<(String,)> =
            sqlx::query_as("SELECT room_id FROM coagent_room_state")
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
        for (id,) in room_rooms {
            keys.insert(format!("room:{id}"));
        }
        let lease_rooms: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT room_id FROM coagent_leases")
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
        for (id,) in lease_rooms {
            keys.insert(format!("leases:{id}"));
        }
        let ctx_rooms: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT room_id FROM coagent_context_events")
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
        for (id,) in ctx_rooms {
            keys.insert(format!("ctx:{id}"));
        }
        let metas: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT room_id, external_ref FROM coagent_rooms WHERE meta_registered",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        for (id, external_ref) in metas {
            keys.insert(format!("meta:{id}"));
            if let Some(r) = external_ref {
                keys.insert(format!("meta-byref:{r}"));
            }
        }
        keys.insert("meta-index".to_string());
        Ok(keys
            .into_iter()
            .filter(|k| k.starts_with(prefix))
            .collect())
    }

    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: String,
    ) -> Result<bool, AdapterError> {
        if key == "meta-index" {
            let current = self.get(key).await?;
            let matches = match (expected, current.as_deref()) {
                (None, None) => true,
                (None, Some(c)) => c == "[]",
                (Some(e), Some(c)) => e == c,
                _ => false,
            };
            if matches {
                self.set(key, value).await?;
            }
            return Ok(matches);
        }
        if let Some(room_id) = key.strip_prefix("leases:") {
            let parsed: serde_json::Value = serde_json::from_str(&value).map_err(|e| {
                AdapterError::InvalidInput(format!("malformed JSON for key {key}: {e}"))
            })?;
            let mut tx = self.pool.begin().await.map_err(storage)?;
            // Serialize concurrent lease CAS across instances on this room.
            sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                .bind(format!("coagent:leases:{room_id}"))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            let current = Self::get_leases_tx(&mut tx, room_id).await?;
            let matches = match (expected, current.as_deref()) {
                (None, None) => true,
                (None, Some(c)) => c == "[]",
                (Some(e), Some(c)) => e == c,
                _ => false,
            };
            if matches {
                Self::set_leases_tx(&mut tx, room_id, &parsed).await?;
            }
            tx.commit().await.map_err(storage)?;
            return Ok(matches);
        }
        Err(AdapterError::Storage(format!(
            "compare_and_set not supported for key {key} in PostgresKv (only meta-index and leases:*)"
        )))
    }
}

#[cfg(all(test, feature = "postgres"))]
mod postgres_live_tests {
    use super::*;
    use serde_json::json;

    /// Live-DB test: set COAGENT_TEST_POSTGRES_URL to a disposable database
    /// URL to run it (skipped otherwise). Exercises the relational mapping
    /// and the room→external_ref link end to end through the KvStore API.
    #[tokio::test]
    async fn postgres_relational_roundtrip() {
        let Ok(url) = std::env::var("COAGENT_TEST_POSTGRES_URL") else {
            return;
        };
        let kv = PostgresKv::connect(&url).await.unwrap();
        let room_id = format!("itest-{}", uuid::Uuid::new_v4());
        let reg = KvRoomRegistry::new(Arc::new(kv.clone()));

        reg.register(&RoomMetadata {
            room_id: room_id.clone(),
            external_ref: Some("project:itest-1".into()),
            tenant_id: Some("acme".into()),
            created_at_ms: 1000,
            updated_at_ms: 2000,
            schema_version: 1,
        })
        .await
        .unwrap();
        assert_eq!(
            reg.find_by_external_ref("project:itest-1").await.unwrap(),
            Some(room_id.clone())
        );
        let meta = reg.get(&room_id).await.unwrap().unwrap();
        assert_eq!(meta.external_ref.as_deref(), Some("project:itest-1"));
        assert_eq!(meta.tenant_id.as_deref(), Some("acme"));
        assert!(reg.list().await.unwrap().iter().any(|m| m.room_id == room_id));

        // Document blob -> registers/scope_versions/undo rows -> reconstructed.
        let doc = json!({
            "schema_version": 1, "room_version": 3, "lamport_clock": 7,
            "scope_versions": {"canvas/hero": 2},
            "registers": {
                "canvas/hero/text": {"value": "Hello", "clock": 5, "actor_id": "agent-1", "tombstone": false},
                "canvas/old": {"value": null, "clock": 6, "actor_id": "agent-2", "tombstone": true},
            },
            "undo_journal": {
                "patch-1": [["canvas/hero/text", null]],
            },
        });
        kv.set(&format!("doc:{room_id}"), doc.to_string()).await.unwrap();
        let back: serde_json::Value = serde_json::from_str(
            &kv.get(&format!("doc:{room_id}")).await.unwrap().unwrap(),
        )
        .unwrap();
        assert_eq!(back["room_version"], json!(3));
        assert_eq!(back["registers"]["canvas/hero/text"]["value"], json!("Hello"));
        assert_eq!(back["registers"]["canvas/hero/text"]["actor_id"], json!("agent-1"));
        assert_eq!(back["scope_versions"]["canvas/hero"], json!(2));
        assert_eq!(back["undo_journal"]["patch-1"][0][0], json!("canvas/hero/text"));

        // Room-state blob -> leases/patches/budgets rows -> reconstructed.
        let room = json!({
            "schema_version": 1,
            "budgets": {"agent-1": {"actions_used": 3, "paused": true, "max_actions": 50}},
            "leases": [{"lease_id": "lease-1", "actor_id": "agent-1", "scope": "canvas/hero",
                        "intent": "edit hero", "expires_at_ms": 9999}],
            "overlays": [],
            "streams": [],
            "recent_patches": [{"patch_id": "patch-1", "actor_id": "agent-1", "actor_kind": "agent",
                                 "scope": "canvas/hero", "intent": "hello", "new_version": 2,
                                 "ops": [{"op": "set", "path": "canvas/hero/text", "value": "Hello"}],
                                 "committed_at_ms": 1234, "reverted": false}],
        });
        kv.set(&format!("room:{room_id}"), room.to_string()).await.unwrap();
        let back: serde_json::Value = serde_json::from_str(
            &kv.get(&format!("room:{room_id}")).await.unwrap().unwrap(),
        )
        .unwrap();
        assert_eq!(back["leases"][0]["lease_id"], json!("lease-1"));
        assert_eq!(back["recent_patches"][0]["intent"], json!("hello"));
        assert_eq!(back["budgets"]["agent-1"]["actions_used"], json!(3));

        // Context blob -> events rows -> reconstructed.
        let ctx = json!([{
            "room_id": room_id, "actor_id": "agent-1", "scope": "canvas/hero",
            "kind": "patch_committed", "summary": "hello", "timestamp_ms": 42,
        }]);
        kv.set(&format!("ctx:{room_id}"), ctx.to_string()).await.unwrap();
        let back: serde_json::Value = serde_json::from_str(
            &kv.get(&format!("ctx:{room_id}")).await.unwrap().unwrap(),
        )
        .unwrap();
        assert_eq!(back[0]["summary"], json!("hello"));

        // The rows really are relational (not blobs): count them directly.
        for (table, expected) in [
            ("coagent_registers", 2_i64),
            ("coagent_scope_versions", 1),
            ("coagent_undo_journal", 1),
            ("coagent_leases", 1),
            ("coagent_patches", 1),
            ("coagent_budgets", 1),
            ("coagent_context_events", 1),
        ] {
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {table} WHERE room_id = $1"
            ))
            .bind(&room_id)
            .fetch_one(&kv.pool)
            .await
            .unwrap();
            assert_eq!(count, expected, "table {table}");
        }
        let linked: Option<String> = sqlx::query_scalar(
            "SELECT room_id FROM coagent_rooms \
             WHERE tenant_id = 'acme' AND external_ref = 'project:itest-1'",
        )
        .fetch_optional(&kv.pool)
        .await
        .unwrap();
        assert_eq!(linked.as_deref(), Some(room_id.as_str()));

        // No generic blob table, and unknown keys fail loudly.
        let kv_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'coagent_kv'",
        )
        .fetch_one(&kv.pool)
        .await
        .unwrap();
        assert_eq!(kv_tables, 0);
        assert!(kv.get("bogus:x").await.is_err());
        assert!(kv.set("bogus:x", "1".into()).await.is_err());
        assert!(kv.set("doc:x", "not json".into()).await.is_err());
        assert!(kv.compare_and_set("doc:x", None, "{}".into()).await.is_err());

        let keys = kv.list_keys("doc:").await.unwrap();
        assert!(keys.iter().any(|k| k == &format!("doc:{room_id}")));
        kv.delete(&format!("meta:{room_id}")).await.unwrap();
        assert_eq!(reg.get(&room_id).await.unwrap(), None);
    }
}

