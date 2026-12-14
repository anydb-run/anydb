//! Regression coverage for foreign-key action persistence in the Tier-2
//! table extension codec:
//! - an explicit `ON UPDATE`/`ON DELETE`/`MATCH` declaration survives a
//!   persisted descriptor reload through the plan-level foreign-key record
//! - `pg_constraint` renders the stored action characters after persistence
//! - a legacy descriptor without action bytes decodes to PostgreSQL's implicit
//!   `NO ACTION`/`NO ACTION`/`SIMPLE` defaults

mod support;

use std::{rc::Rc, str};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{FkAction, FkMatch, ForeignKeyMeta, TableExt};
use anydb_kv::KvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use anydb_plan::ForeignKey;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{SimEngine, mock_engine};

type TestResult = Result<(), String>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec_all(
  session: &mut EmbedSqlSession<anydb_kv_mock::MockTiKvClient>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(diag)
}

async fn query_one(
  session: &mut EmbedSqlSession<anydb_kv_mock::MockTiKvClient>,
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

/// Resident plan-level foreign keys of one table.
fn resident_fk_li(
  engine: &anydb_pg_engine::EngineCtx<anydb_kv_mock::MockTiKvClient>,
  tenant_id: anydb_base::TenantId,
  db_id: anydb_base::DatabaseId,
  table: &str,
) -> Result<Vec<ForeignKey>, String> {
  engine
    .probe()
    .dir
    .borrow()
    .table(tenant_id, db_id, table)
    .map(|entry| entry.fk_li.clone())
    .ok_or_else(|| format!("{table} is not resident"))
}

fn put_len(w: &mut Vec<u8>, len: usize) {
  w.extend_from_slice(&(len as u32).to_be_bytes());
}

fn put_str(w: &mut Vec<u8>, text: &str) {
  put_len(w, text.len());
  w.extend_from_slice(text.as_bytes());
}

fn put_opt_str(w: &mut Vec<u8>, text: Option<&str>) {
  match text {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_str(w, inner);
    }
  }
}

/// Rebuilds the pre-action table extension bytes for one legacy foreign key.
fn legacy_reloption(fk: &ForeignKey) -> Vec<u8> {
  let mut w = Vec::new();
  w.extend_from_slice(b"ADTE");
  w.push(1);
  w.push(0);
  put_len(&mut w, 1);
  put_str(&mut w, fk.name.as_str());
  put_len(&mut w, fk.col_li.len());
  for col in &fk.col_li {
    w.extend_from_slice(&col.get().to_be_bytes());
  }
  put_str(&mut w, fk.ref_table.as_str());
  put_opt_str(&mut w, fk.ref_schema.as_ref().map(|schema| schema.as_str()));
  put_len(&mut w, fk.ref_col_name_li.len());
  for name in &fk.ref_col_name_li {
    put_str(&mut w, name.as_str());
  }
  w.push(0);
  w
}

#[test]
fn fk_actions_round_trip_and_legacy_payload_defaults() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (tenant, db, role) = engine
      .seed(
        "fk_sync_t",
        "fk_sync_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| format!("seed: {err:?}"))?;
    let identity = auth_lookup(tenant.clone(), db.clone(), role.clone()).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);

    exec_all(
      &mut session,
      "CREATE TABLE fk_parent (id int4 PRIMARY KEY); \
       CREATE TABLE fk_child ( \
         id int4 PRIMARY KEY, \
         pid int4, \
         CONSTRAINT fk_child_pid FOREIGN KEY (pid) REFERENCES fk_parent(id) \
           ON UPDATE CASCADE ON DELETE SET NULL MATCH FULL);",
    )
    .await?;

    let persisted = resident_fk_li(&engine, tenant.tenant_id, db.db_id, "fk_child")?;
    let persisted = persisted.first().ok_or("child foreign key is missing")?;
    assert_eq!(persisted.on_update, FkAction::Cascade);
    assert_eq!(persisted.on_delete, FkAction::SetNull);
    assert_eq!(persisted.match_type, FkMatch::Full);

    // A fresh node over the same storage decodes the persisted descriptor
    // instead of the in-memory binder snapshot.
    let restarted = Rc::new(engine.clone_node(&cfg).map_err(|err| err.to_string())?);
    restarted
      .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("reload: {err:?}"))?;
    let reloaded = resident_fk_li(&restarted, tenant.tenant_id, db.db_id, "fk_child")?;
    let reloaded = reloaded.first().ok_or("reloaded foreign key is missing")?;
    assert_eq!(reloaded.on_update, FkAction::Cascade);
    assert_eq!(reloaded.on_delete, FkAction::SetNull);
    assert_eq!(reloaded.match_type, FkMatch::Full);

    // The engine keeps unresolved plan-level foreign keys in the table
    // extension. Resolve this one into the catalog row so `pg_constraint` can
    // render the action characters after a cold reload, and rewrite the same
    // descriptor in the legacy extension layout without action bytes.
    let parent = engine
      .probe()
      .dir
      .borrow()
      .table(tenant.tenant_id, db.db_id, "fk_parent")
      .map(|entry| entry.meta.clone())
      .ok_or("parent table is not resident")?;
    let ref_col_li = reloaded
      .ref_col_name_li
      .iter()
      .map(|name| {
        parent
          .column_li
          .iter()
          .find(|column| column.name.as_str() == name.as_str())
          .map(|column| column.col_id)
          .ok_or_else(|| format!("referenced column {name} is missing"))
      })
      .collect::<Result<Vec<_>, String>>()?;

    let ts = engine
      .probe()
      .kv
      .backend()
      .tso()
      .await
      .map_err(|err| err.to_string())?;
    let table_li = engine
      .probe()
      .kv
      .list_table_with_ext_li_at(
        tenant.tenant_id,
        db.db_id,
        anydb_base::Tso(ts),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| format!("list: {err:?}"))?;
    let (mut meta, mut ext, epoch) = table_li
      .into_iter()
      .find(|(meta, ..)| meta.name.as_str() == "fk_child")
      .ok_or("persisted child descriptor is missing")?;
    meta.foreign_key_li = vec![ForeignKeyMeta {
      name: reloaded.name.clone(),
      pg_oid: 0,
      ref_schema_id: meta.schema_id,
      ref_table_id: parent.table_id,
      col_li: reloaded.col_li.clone(),
      ref_col_li,
      on_delete: reloaded.on_delete,
      on_update: reloaded.on_update,
      match_type: reloaded.match_type,
      deferrable: false,
      initially_deferred: false,
    }];
    let raw = legacy_reloption(reloaded);
    for item in &mut ext.ext_li {
      if let TableExt::Pg(pg) = item {
        pg.reloption_raw.clone_from(&raw);
      }
    }
    engine
      .probe()
      .kv
      .put_table_with_ext(&meta, epoch, &ext, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("rewrite: {err:?}"))?;

    let legacy = Rc::new(engine.clone_node(&cfg).map_err(|err| err.to_string())?);
    legacy
      .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("legacy reload: {err:?}"))?;
    let mut legacy_session = EmbedSqlSession::new(
      Rc::clone(&legacy),
      auth_lookup(tenant.clone(), db.clone(), role).identity,
    );
    let rendered = query_one(
      &mut legacy_session,
      "SELECT confupdtype::text || confdeltype::text || confmatchtype::text \
       FROM pg_catalog.pg_constraint WHERE conname = 'fk_child_pid'",
    )
    .await?;
    assert_eq!(
      rendered.as_deref(),
      Some("cnf"),
      "pg_constraint must render the declared update/delete/match characters"
    );

    let decoded = resident_fk_li(&legacy, tenant.tenant_id, db.db_id, "fk_child")?;
    let decoded = decoded.first().ok_or("legacy foreign key is missing")?;
    assert_eq!(
      decoded.on_update,
      FkAction::NoAction,
      "legacy rows must decode the implicit update action"
    );
    assert_eq!(
      decoded.on_delete,
      FkAction::NoAction,
      "legacy rows must decode the implicit delete action"
    );
    assert_eq!(
      decoded.match_type,
      FkMatch::Simple,
      "legacy rows must decode the implicit match type"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
