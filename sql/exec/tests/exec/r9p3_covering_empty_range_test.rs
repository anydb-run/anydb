//! Covering scans over a contradictory range must yield zero rows instead of
//! feeding reversed bounds to the overlay range scan.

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
      ColumnMeta::new(ColId::new(3), "x", SqlType::Int4),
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

async fn collect_rows(exec: &mut PhysExec<MockTiKvClient>) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn index_key(spec: &IndexSpec, k: i64) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(1))
    .with_field(ColId::new(2), OwnedDatum::Int8(k));
  Ok(
    spec
      .entry(&row, &Handle::Int(1))?
      .ok_or("expected index entry")?
      .key,
  )
}

fn covering_plan(
  meta: &TableMeta,
  proj: &[ColId],
) -> Result<CoveringScanPlan, Box<dyn error::Error>> {
  let idx = &meta.index_li[0];
  build_covering_scan_plan(&CoveringCheck {
    table: meta,
    index: idx,
    scan_scope_id: None,
    projection_li: proj,
    used_slot_li: None,
    sys_col_li: &[],
    has_lock: false,
  })
  .ok_or_else(|| "expected covering plan".into())
}

#[test]
fn r9p3_dag_covering_contradictory_range_returns_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &idx,
      None,
      None,
    )?;
    let lo = index_key(&spec, 10)?;
    let hi = index_key(&spec, 5)?;

    let mut txn = begin(&cluster).await?;
    store.insert(
      &mut txn,
      &Handle::Int(3),
      &[
        (ColId::new(1), OwnedDatum::Int8(3)),
        (ColId::new(2), OwnedDatum::Int8(3)),
        (ColId::new(3), OwnedDatum::Int4(1)),
      ],
    )?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        spec
          .entry(
            &Row::new()
              .with_field(ColId::new(1), OwnedDatum::Int8(1))
              .with_field(ColId::new(2), OwnedDatum::Int8(1)),
            &Handle::Int(1),
          )?
          .ok_or("entry")?
          .key,
        vec![CoprValue::Int(1), CoprValue::Int(1)],
      )],
    );

    let codec = cluster.codec("anydb")?;
    let copr = Rc::new(CoprClient::new(MockTiKvClient::new(cluster.clone(), codec)));
    let proj = vec![ColId::new(2)];
    let plan = covering_plan(&meta, &proj)?;
    let exec = IndexLookUpExec::from_index(
      TableStore::new(meta, ColId::new(1))?,
      Rc::new(Mutex::new(txn)),
      idx,
      proj,
      vec![SqlType::Int8],
    )?
    .with_range(lo, hi)
    .with_copr(copr)
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert!(collect_rows(&mut phys).await?.is_empty());
    phys.reset()?;
    assert!(collect_rows(&mut phys).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p3_local_covering_contradictory_range_returns_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &idx,
      None,
      None,
    )?;
    let lo = index_key(&spec, 10)?;
    let hi = index_key(&spec, 5)?;

    let mut txn = begin(&cluster).await?;
    store.insert(
      &mut txn,
      &Handle::Int(3),
      &[
        (ColId::new(1), OwnedDatum::Int8(3)),
        (ColId::new(2), OwnedDatum::Int8(3)),
        (ColId::new(3), OwnedDatum::Int4(1)),
      ],
    )?;
    let proj = vec![ColId::new(2)];
    let plan = covering_plan(&meta, &proj)?;
    let exec = IndexLookUpExec::from_index(
      TableStore::new(meta, ColId::new(1))?,
      Rc::new(Mutex::new(txn)),
      idx,
      proj,
      vec![SqlType::Int8],
    )?
    .with_range(lo, hi)
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert!(collect_rows(&mut phys).await?.is_empty());
    phys.reset()?;
    assert!(collect_rows(&mut phys).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
