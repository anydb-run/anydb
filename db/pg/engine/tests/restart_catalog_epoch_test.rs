//! Regression tests for a restarted or newly attached core that takes over an
//! existing keyspace.
//!
//! The persisted descriptor header carries the catalog epoch that advanced the
//! invalidation sequence of the previous process incarnation. A cold core must
//! seed its in-memory epoch from that value before it rewrites any descriptor,
//! otherwise every migration DDL fails with `catalog epoch regressed`.

mod support;

use std::{rc::Rc, str, time::Instant};

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{ObjHeader, obj_key};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

type TestResult = Result<(), String>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec_all(session: &mut EmbedSqlSession<MockTiKvClient>, batch: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(batch, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(diag)
}

async fn query_one(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let out: PgResult<_> = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await;
  let mut out = out.map_err(diag)?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| str::from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

fn table_id(
  engine: &EngineCtx<MockTiKvClient>,
  tenant_id: TenantId,
  db_id: DatabaseId,
) -> Result<TableId, String> {
  engine
    .dir
    .borrow()
    .table(tenant_id, db_id, "events")
    .map(|table| table.meta.table_id)
    .ok_or_else(|| String::from("events is not resident"))
}

/// Epoch stored in the live `events` descriptor header.
async fn persisted_epoch(
  engine: &EngineCtx<MockTiKvClient>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  table_id: TableId,
) -> Result<u64, String> {
  let backend = engine.catalog.backend();
  let ts = backend.tso().await.map_err(|err| err.to_string())?;
  let raw = backend
    .get(GetReq {
      key_li: vec![obj_key(
        tenant_id.get(),
        db_id.get(),
        schema_id.get(),
        table_id.get(),
      )],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| err.to_string())?
    .into_iter()
    .next()
    .flatten()
    .ok_or_else(|| String::from("events descriptor is missing"))?;
  ObjHeader::decode(&raw)
    .map(|header| header.catalog_epoch)
    .map_err(|err| err.to_string())
}

/// Runs every migration DDL class on a fresh core over an existing keyspace.
#[test]
fn restarted_core_continues_the_persisted_catalog_epoch() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (tenant, db, role) = engine
      .seed("epoch_t", "epoch_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|err| err.to_string())?;
    let identity = auth_lookup(tenant.clone(), db.clone(), role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());

    exec_all(
      &mut session,
      "CREATE TABLE events (id bigint, region int) PARTITION BY RANGE (region);
       CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (0) TO (100);
       INSERT INTO events VALUES (1, 7);
       ALTER TABLE events ADD COLUMN note text;
       CREATE FUNCTION evt_one() RETURNS bigint LANGUAGE sql AS $$ SELECT 1 $$;
       CREATE MATERIALIZED VIEW mv_events AS SELECT id FROM events_p1;",
    )
    .await?;

    let schema_id = engine
      .dir
      .borrow()
      .table(tenant.tenant_id, db.db_id, "events")
      .map(|table| table.meta.schema_id)
      .ok_or_else(|| String::from("events is not resident"))?;
    let events_id = table_id(&engine, tenant.tenant_id, db.db_id)?;
    let epoch_before =
      persisted_epoch(&engine, tenant.tenant_id, db.db_id, schema_id, events_id).await?;
    let local_before = engine.db_epoch(tenant.tenant_id, db.db_id);
    assert!(local_before > epoch_before);

    // A new node over the same storage starts with no in-memory catalog state,
    // exactly like a restarted process.
    let restarted = Rc::new(engine.clone_node(&cfg).map_err(|err| err.to_string())?);
    assert_eq!(restarted.db_epoch(tenant.tenant_id, db.db_id), 0);

    let mut cold = EmbedSqlSession::new(Rc::clone(&restarted), identity);
    exec_all(
      &mut cold,
      "ALTER TABLE events ADD COLUMN qty int DEFAULT 1;
       CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (100) TO (200);
       COMMENT ON TABLE events IS 'restarted';
       CREATE OR REPLACE FUNCTION evt_one() RETURNS bigint LANGUAGE sql AS $$ SELECT 2 $$;
       REFRESH MATERIALIZED VIEW mv_events;",
    )
    .await?;

    // Repeated index builds re-acquire the durable shard lease every round; a
    // slow round must not surface an unwarranted lease loss.
    for _ in 0..3 {
      exec_all(&mut cold, "CREATE INDEX evt_p1_id ON events_p1 (id)").await?;
      exec_all(&mut cold, "DROP INDEX evt_p1_id").await?;
    }

    assert_eq!(
      query_one(&mut cold, "SELECT evt_one()").await?,
      Some(String::from("2"))
    );
    assert_eq!(
      query_one(&mut cold, "SELECT count(*) FROM mv_events").await?,
      Some(String::from("1"))
    );

    let epoch_after =
      persisted_epoch(&restarted, tenant.tenant_id, db.db_id, schema_id, events_id).await?;
    assert!(
      epoch_after >= epoch_before,
      "restart rewrote the descriptor with a regressed epoch: {epoch_after} < {epoch_before}"
    );
    assert!(
      restarted.db_epoch(tenant.tenant_id, db.db_id) >= epoch_before,
      "a cold core must seed its epoch from the persisted catalog"
    );
    Ok(())
  })
}
