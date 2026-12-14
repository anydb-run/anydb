//! Dropping a table, column or sequence removes its durable `SYS_AUTOID` row.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::{rc::Rc, time::Instant};

use anydb_autoid::{AutoIdKey, SYS_DOMAIN_FLAG};
use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{autoid_tenant_end, autoid_tenant_prefix, parse_autoid_key};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::exec_all;

type TestResult = Result<(), String>;

// The shared SQL helper module compiles every entry point into this binary.
const _: () = {
  let _ = pl_sql::cell_str;
  let _ = pl_sql::exec_err;
};

/// Every user-column sequence id of one tenant's durable rows.
async fn autoid_seq_li(
  engine: &EngineCtx<MockTiKvClient>,
  tenant_id: TenantId,
) -> Result<Vec<u64>, String> {
  let kv = engine.kv_backend();
  let ts = kv.tso().await.map_err(|e| e.to_string())?;
  let pair_li = kv
    .scan(ScanReq {
      begin: autoid_tenant_prefix(tenant_id.get()),
      end: autoid_tenant_end(tenant_id.get()),
      limit: 4_096,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: true,
      request_source: "rev07f3e4a_drop".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .map_err(|e| e.to_string())?;
  Ok(
    pair_li
      .into_iter()
      .filter_map(|(key, _)| parse_autoid_key(&key))
      .map(|(_, _, seq_id)| seq_id)
      .filter(|seq_id| seq_id & SYS_DOMAIN_FLAG == 0)
      .collect(),
  )
}

/// Column ids of one table component, plus the independent sequence id.
fn table_sequence_id(
  engine: &EngineCtx<MockTiKvClient>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  table: &str,
  sequence: &str,
) -> Result<(u64, u64), String> {
  let dir = engine.probe().dir.borrow();
  let entry = dir
    .sequence_in(tenant_id, db_id, SchemaId::new(1), sequence)
    .cloned()
    .ok_or_else(|| format!("sequence {sequence} is not resident"))?;
  let (table_id, _col_id) = entry
    .owned_by
    .ok_or_else(|| format!("sequence {sequence} has no owner"))?;
  let table_entry = dir
    .table_in(tenant_id, db_id, SchemaId::new(1), table)
    .cloned()
    .ok_or_else(|| format!("table {table} is not resident"))?;
  let component = AutoIdKey::column_table_component(table_id.get(), table_entry.meta.phys_table_id)
    .map_err(|e| e.to_string())?;
  Ok((component, u64::from(entry.meta.pg_oid.get())))
}

#[test]
fn drop_table_purges_column_and_owned_sequence_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (tenant, db, role) = engine
      .seed(
        "rev07f3e4a_drop_t",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), db.clone(), role).identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_t (id serial PRIMARY KEY, v int4);\
       INSERT INTO drop_t (v) VALUES (1), (2);\
       CREATE SEQUENCE own_seq;\
       ALTER SEQUENCE own_seq OWNED BY drop_t.id;\
       SELECT nextval('own_seq');",
    )
    .await?;
    let (component, own_oid) =
      table_sequence_id(&engine, tenant.tenant_id, db.db_id, "drop_t", "own_seq")?;
    assert!(!autoid_seq_li(&engine, tenant.tenant_id).await?.is_empty());

    exec_all(&mut sess, "DROP TABLE drop_t").await?;
    let seq_li = autoid_seq_li(&engine, tenant.tenant_id).await?;
    assert!(
      !seq_li.iter().any(|seq| (seq >> 32) == component),
      "the dropped table kept its column watermark rows: {seq_li:?}"
    );
    assert!(
      !seq_li.contains(&own_oid),
      "the dropped OWNED BY sequence kept its durable row: {seq_li:?}"
    );
    Ok(())
  })
}

#[test]
fn drop_column_purges_the_owned_column_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (tenant, db, role) = engine
      .seed(
        "rev07f3e4a_drop_c",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), db.clone(), role).identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_c (id serial PRIMARY KEY, v int4);\
       INSERT INTO drop_c (v) VALUES (1), (2);",
    )
    .await?;
    let (component, _) = table_sequence_id(
      &engine,
      tenant.tenant_id,
      db.db_id,
      "drop_c",
      "drop_c_id_seq",
    )?;

    exec_all(&mut sess, "ALTER TABLE drop_c DROP COLUMN id").await?;
    let seq_li = autoid_seq_li(&engine, tenant.tenant_id).await?;
    assert!(
      !seq_li.iter().any(|seq| (seq >> 32) == component),
      "the dropped column kept its durable row: {seq_li:?}"
    );
    Ok(())
  })
}

#[test]
fn drop_sequence_cascade_purges_the_independent_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (tenant, db, role) = engine
      .seed(
        "rev07f3e4a_drop_s",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant.clone(), db.clone(), role).identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_s (id int4 PRIMARY KEY);\
       CREATE SEQUENCE ind_seq;\
       ALTER SEQUENCE ind_seq OWNED BY drop_s.id;\
       SELECT nextval('ind_seq');",
    )
    .await?;
    let (_, ind_oid) = table_sequence_id(&engine, tenant.tenant_id, db.db_id, "drop_s", "ind_seq")?;
    assert!(
      autoid_seq_li(&engine, tenant.tenant_id)
        .await?
        .contains(&ind_oid)
    );

    exec_all(&mut sess, "DROP SEQUENCE ind_seq CASCADE").await?;
    let seq_li = autoid_seq_li(&engine, tenant.tenant_id).await?;
    assert!(
      !seq_li.contains(&ind_oid),
      "DROP SEQUENCE CASCADE kept the durable row: {seq_li:?}"
    );
    Ok(())
  })
}
