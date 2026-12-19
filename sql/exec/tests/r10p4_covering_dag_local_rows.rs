//! Covering DAG scans must keep draining uncommitted local index writes after
//! the remote index stream reaches EOF.

use core::num::NonZeroU32;
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{ExecContext, IndexLookUpExec, PhysExec, Result as ExecResult, ScanExec};
use anydb_index::{Handle, IndexSpec, Row};
use anydb_kv::{CoprClient, CoprValue};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_plan::{
  ir::CoveringScanPlan,
  opt::index::{CoveringCheck, build_covering_scan_plan},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Table `(id, k)` with non-unique secondary index `idx_k(k)`.
fn table_meta() -> TableMeta {
  let idx = IndexMeta::new(
    IndexId::new(1),
    "idx_k",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  );
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "k", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![idx],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec),
    SqlTxnCfg::new(),
  )
  .await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn insert_row(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  id: i64,
  k: i64,
) -> Result<(), Box<dyn error::Error>> {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), OwnedDatum::Int8(id)),
      (ColId::new(2), OwnedDatum::Int8(k)),
    ],
  )?;
  Ok(())
}

fn covering_plan(
  meta: &TableMeta,
  proj: &[ColId],
) -> Result<CoveringScanPlan, Box<dyn error::Error>> {
  build_covering_scan_plan(&CoveringCheck {
    table: meta,
    index: &meta.index_li[0],
    scan_scope_id: None,
    projection_li: proj,
    used_slot_li: None,
    sys_col_li: &[],
    has_lock: false,
  })
  .ok_or_else(|| "expected covering plan".into())
}

fn copr_row(
  spec: &IndexSpec,
  id: i64,
  k: i64,
) -> Result<CoprRow, Box<dyn error::Error>> {
  let idx_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), OwnedDatum::Int8(k));
  let entry = spec
    .entry(&idx_row, &Handle::Int(id))?
    .ok_or("missing entry")?;
  Ok(CoprRow::new(
    entry.key,
    vec![CoprValue::Int(k), CoprValue::Int(id)],
  ))
}

async fn collect_keys(exec: &mut PhysExec<MockTiKvClient>) -> ExecResult<Vec<i64>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    for row in chunk.row_iter() {
      if let Some(OwnedDatum::Int8(k)) = row.first() {
        out.push(*k);
      }
    }
  }
  Ok(out)
}

async fn run_scan(
  cluster: &MockCluster,
  meta: &TableMeta,
  txn: SqlTxn<MockTiKvClient>,
) -> Result<Vec<i64>, Box<dyn error::Error>> {
  let idx = meta.index_li[0].clone();
  let codec = cluster.codec("anydb")?;
  let copr = Rc::new(CoprClient::new(MockTiKvClient::new(cluster.clone(), codec)));
  let proj = vec![ColId::new(2)];
  let plan = covering_plan(meta, &proj)?;
  let exec = IndexLookUpExec::from_index(
    TableStore::new(meta.clone(), ColId::new(1))?,
    Rc::new(Mutex::new(txn)),
    idx,
    proj,
    vec![SqlType::Int8],
  )?
  .with_copr(copr)
  .with_covering(plan);
  let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
  Ok(collect_keys(&mut phys).await?)
}

#[test]
fn r10p4_covering_dag_drains_local_rows_after_empty_remote_stream() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    cluster.seed_table(1024, Vec::new());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for id in 1..=1500 {
      insert_row(&store, &mut txn, id, id)?;
    }
    let got = run_scan(&cluster, &meta, txn).await?;
    let expected: Vec<i64> = (1..=1500).collect();
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p4_covering_dag_merges_remote_and_local_rows_after_stream_eof() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &idx,
      None,
      None,
    )?;
    let copr_row_li = (1..=500)
      .map(|k| copr_row(&spec, 10000 + k, k))
      .collect::<Result<Vec<_>, _>>()?;
    cluster.seed_table(1024, copr_row_li);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for id in 501..=2000 {
      insert_row(&store, &mut txn, id, id)?;
    }
    let got = run_scan(&cluster, &meta, txn).await?;
    let expected: Vec<i64> = (1..=2000).collect();
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
