//! Shared fixtures for the `r7c7` `TRUNCATE` regression suite.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, PgDiag, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, Catalog, SYS_SCHEMA_DIFF, SchemaDiff, autoid_key, schema_diff_db_prefix,
  table_boundary,
};
use anydb_ddl::{GcQueue, physical_range_li};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login,
  fk_probe::{ProbeEngine, ProbeSession, probe_engine},
  probe_store::ProbeMetric,
  statement::cell_str,
  support::{MockEngine, MockSession},
};

pub(super) type TestResult = Result<(), String>;

pub(super) fn run_test(fut: impl Future<Output = TestResult>) -> TestResult {
  MockRuntime::new()
    .map_err(|e| e.to_string())?
    .block_on(Box::pin(fut))
}

pub(super) async fn setup(
  org_name: &str,
  db_name: &str,
) -> Result<(Rc<ProbeEngine>, Rc<ProbeMetric>, ProbeSession), String> {
  let (engine, metric) = probe_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?;
  let engine = Rc::new(engine);
  let (org, db, role) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let admin = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((engine, metric, admin))
}

pub(super) async fn expect_diag<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<PgDiag, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected an error from {sql}")),
    Err(diag) => Ok(*diag),
  }
}

pub(super) async fn count<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  table: &str,
) -> Result<String, String> {
  cell_str(session, &format!("SELECT count(*) FROM {table}"))
    .await?
    .ok_or_else(|| format!("missing count for {table}"))
}

/// Resolves the org and database ids of one seeded fixture.
pub(super) fn org_db_ids<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_name: &str,
  db_name: &str,
) -> Result<(OrgId, DatabaseId), String> {
  let dir = engine.probe().dir.borrow();
  let org_id = dir
    .org(org_name)
    .ok_or_else(|| format!("{org_name} missing"))?;
  let db_id = dir
    .database(org_id, db_name)
    .ok_or_else(|| format!("{db_name} missing"))?;
  Ok((org_id, db_id))
}

/// Reads `(phys_table_id, table_version)` of one resident table.
pub(super) fn table_state<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Result<(i64, u64), String> {
  let dir = engine.probe().dir.borrow();
  let entry = dir
    .table(org_id, db_id, name)
    .ok_or_else(|| format!("missing table {name}"))?;
  Ok((entry.meta.phys_table_id, entry.meta.table_version))
}

/// Reads `(current_val, called)` of one resident public sequence.
pub(super) fn sequence_state<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Result<(i64, bool), String> {
  let dir = engine.probe().dir.borrow();
  let entry = dir
    .sequence_in(org_id, db_id, SchemaId::new(1), name)
    .ok_or_else(|| format!("missing sequence {name}"))?;
  Ok((entry.current_val, entry.called))
}

/// A standalone sequence keeps its own allocation key even after `OWNED BY`.
pub(super) async fn independent_watermark(
  engine: &MockEngine,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Result<i64, String> {
  let oid = engine
    .probe()
    .dir
    .borrow()
    .sequence_in(org_id, db_id, SchemaId::new(1), name)
    .ok_or_else(|| format!("missing sequence {name}"))?
    .meta
    .pg_oid;
  let key = autoid_key(
    org_id.get(),
    db_id.get(),
    AUTOID_KIND_COLUMN,
    0,
    oid.get().into(),
  );
  let raw = engine
    .kv_backend()
    .get(&key, None, None)
    .await
    .map_err(|e| e.to_string())?
    .ok_or_else(|| format!("missing watermark for {name}"))?;
  Ok(i64::from_be_bytes(
    raw
      .as_slice()
      .try_into()
      .map_err(|_| format!("invalid watermark for {name}"))?,
  ))
}

/// Scans every committed `SYS_SCHEMA_DIFF` record of one database.
pub(super) async fn table_diff_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> Result<Vec<SchemaDiff>, String> {
  let begin = schema_diff_db_prefix(org_id.get(), db_id.get());
  let end = table_boundary(SYS_SCHEMA_DIFF + 1);
  let ts = engine
    .probe()
    .tso
    .tso()
    .await
    .map_err(|err| err.to_string())?;
  let (pair_li, _) = engine
    .probe()
    .kv
    .scan_page_at(begin, end, ts, 256, TimeoutBudget::empty())
    .await
    .map_err(|err| err.to_string())?;
  let mut diff_li = Vec::with_capacity(pair_li.len());
  for (_, raw) in pair_li {
    diff_li.push(SchemaDiff::decode(&raw).map_err(|err| err.to_string())?);
  }
  Ok(diff_li)
}

pub(super) type DecodedTruncateDiff = (u64, u64, (u64, i64, i64, u32, bool, bool));

/// Decodes every truncate diff in ascending schema version order.
pub(super) fn decode_truncate_diffs<B: KvStore + Clone + 'static>(
  diff_li: &[SchemaDiff],
) -> Result<Vec<DecodedTruncateDiff>, String> {
  let mut out = Vec::new();
  for diff in diff_li {
    if let Some(item) = Catalog::<B>::decode_truncate_diff(diff).map_err(|e| e.to_string())? {
      out.push((diff.table_id.get(), diff.version, item));
    }
  }
  out.sort_by_key(|(_, version, _)| *version);
  Ok(out)
}

/// Lists durable `SYS_GC_TASK` identifiers and checks physical range hits.
pub(super) async fn gc_tasks<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
) -> Result<Vec<anydb_ddl::GcTask>, String> {
  GcQueue::new()
    .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
    .await
    .map_err(|err| err.to_string())
}

pub(super) fn gc_ids(task_li: &[anydb_ddl::GcTask]) -> Vec<u64> {
  let mut id_li: Vec<u64> = task_li.iter().map(|task| task.task_id).collect();
  id_li.sort_unstable();
  id_li
}

pub(super) fn gc_has_range(task_li: &[anydb_ddl::GcTask], phys_table_id: i64) -> bool {
  let want = physical_range_li(phys_table_id);
  task_li.iter().any(|task| task.range_li.contains(&want[0]))
}

/// Reads `nextval(seq)` parsed as `i64`.
pub(super) async fn nextval_i64<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  seq: &str,
) -> Result<i64, String> {
  cell_str(session, &format!("SELECT nextval('{seq}')"))
    .await?
    .ok_or_else(|| format!("missing nextval for {seq}"))?
    .parse()
    .map_err(|err| format!("bad nextval for {seq}: {err}"))
}

pub(super) type ColdPair = (Rc<MockEngine>, MockSession);

/// Reopen the same store and tenant plane with an empty engine catalog.
pub(super) async fn cold_session(
  engine: &ProbeEngine,
  org: &str,
  db: &str,
) -> Result<ColdPair, String> {
  let store = engine.kv_backend().inner;
  let keyspace = store.codec().clone();
  let plane = Rc::clone(engine.tenant_plane());
  let reopened = Rc::new(
    EngineCtx::from_backend_with_keyspace_and_plane(
      store,
      keyspace,
      plane,
      &AnyDbConfig::default(),
    )
    .map_err(|e| e.to_string())?,
  );
  let org_auth = PgOrgAuth::new(Rc::clone(&reopened), Some(org));
  let identity = login(&org_auth, org, "admin", db).await?;
  Ok((
    Rc::clone(&reopened),
    EmbedSqlSession::new(reopened, identity),
  ))
}

/// Expected table row: name, row count, and `(phys_table_id, catalog_version)`.
pub(super) type ExpectedTable<'a> = (&'a str, &'a str, (i64, u64));

/// Verifies tables, sequence cursor, and GC queue stay unchanged after failure.
pub(super) async fn assert_fail_unchanged<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  session: &mut EmbedSqlSession<B, P>,
  scope: (OrgId, DatabaseId),
  seq_before: (i64, bool),
  gc_before: &[u64],
  expected: &[ExpectedTable<'_>],
) -> TestResult {
  let (org_id, db_id) = scope;
  let tasks = gc_tasks(engine).await?;
  assert_eq!(gc_ids(&tasks), gc_before);
  for &(name, want_rows, want_state) in expected {
    assert_eq!(count(session, name).await?, want_rows);
    assert_eq!(table_state(engine, org_id, db_id, name)?, want_state);
    assert!(!gc_has_range(&tasks, want_state.0));
  }
  assert_eq!(sequence_state(engine, org_id, db_id, "fa")?, seq_before);
  Ok(())
}
