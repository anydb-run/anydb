//! Covering and two-stage index scans past the old 4096-handle dedupe window
//! must stay duplicate-free and gap-free without any evicting window.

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

/// The old bounded window held 4096 handles; exceed it by one distinct row.
const ROW_CNT: i64 = 4097;

/// Table `(id, k, x)` with non-unique B-tree index `idx_k(k)`.
fn table_meta() -> TableMeta {
  table_meta_with_include(false)
}

/// Same table, optionally storing `x` inside the index as an INCLUDE column.
fn table_meta_with_include(include_x: bool) -> TableMeta {
  let mut idx = IndexMeta::new(
    IndexId::new(1),
    "idx_k",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  );
  if include_x {
    idx.include_col_li = vec![ColId::new(3)];
  }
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

fn insert_row(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  id: i64,
  k: i64,
  x: i32,
) -> Result<(), Box<dyn error::Error>> {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), OwnedDatum::Int8(id)),
      (ColId::new(2), OwnedDatum::Int8(k)),
      (ColId::new(3), OwnedDatum::Int4(x)),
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

async fn collect_rows(exec: &mut PhysExec<MockTiKvClient>) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn collect_int8(rows: Vec<Vec<OwnedDatum>>) -> Vec<i64> {
  rows
    .into_iter()
    .filter_map(|row| match row.first() {
      Some(OwnedDatum::Int8(value)) => Some(*value),
      _ => None,
    })
    .collect()
}

fn collect_int4(rows: Vec<Vec<OwnedDatum>>) -> Vec<i32> {
  rows
    .into_iter()
    .filter_map(|row| match row.first() {
      Some(OwnedDatum::Int4(value)) => Some(*value),
      _ => None,
    })
    .collect()
}

fn collect_second_int4(rows: Vec<Vec<OwnedDatum>>) -> Vec<i32> {
  rows
    .into_iter()
    .filter_map(|row| match row.get(1) {
      Some(OwnedDatum::Int4(value)) => Some(*value),
      _ => None,
    })
    .collect()
}

#[test]
fn r9p3b_covering_scan_past_window_is_complete_and_unique() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta_with_include(true);
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut writer = begin(&cluster).await?;
    for id in 0..ROW_CNT {
      // Non-unique keys spanning multiple index pages.
      insert_row(&store, &mut writer, id, id / 4, i32::try_from(id * 10)?)?;
    }
    writer.commit().await?;

    let reader = Rc::new(Mutex::new(begin(&cluster).await?));
    let proj = vec![ColId::new(2), ColId::new(3)];
    let plan = covering_plan(&meta, &proj)?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta, ColId::new(1))?,
        reader,
        idx,
        proj,
        vec![SqlType::Int8, SqlType::Int4],
      )?
      .with_covering(plan),
    )));
    let rows = collect_rows(&mut exec).await?;
    assert_eq!(rows.len(), usize::try_from(ROW_CNT)?);
    let got = collect_second_int4(rows);
    let expected: Vec<i32> = (0..ROW_CNT)
      .map(|id| i32::try_from(id * 10))
      .collect::<Result<_, _>>()?;
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p3b_lookup_scan_past_window_is_complete_and_unique() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta, ColId::new(1))?;

    let mut writer = begin(&cluster).await?;
    for id in 0..ROW_CNT {
      insert_row(&store, &mut writer, id, id / 4, i32::try_from(id * 10)?)?;
    }
    writer.commit().await?;

    let reader = Rc::new(Mutex::new(begin(&cluster).await?));
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(table_meta(), ColId::new(1))?,
        reader,
        idx,
        vec![ColId::new(3)],
        vec![SqlType::Int4],
      )?,
    )));
    let rows = collect_rows(&mut exec).await?;
    assert_eq!(rows.len(), usize::try_from(ROW_CNT)?);
    let got = collect_int4(rows);
    let expected: Vec<i32> = (0..ROW_CNT)
      .map(|id| i32::try_from(id * 10))
      .collect::<Result<_, _>>()?;
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p3b_lookup_exact_dedupe_after_window_eviction_point() -> TestResult {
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

    let mut writer = begin(&cluster).await?;
    for id in 0..ROW_CNT {
      insert_row(&store, &mut writer, id, id, i32::try_from(id * 10)?)?;
    }
    // Re-emit handle 0 after more than 4096 distinct handles so the old FIFO
    // window would have evicted it and produced a duplicate row.
    let stale_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(0))
      .with_field(ColId::new(2), OwnedDatum::Int8(ROW_CNT))
      .with_field(ColId::new(3), OwnedDatum::Int4(0));
    let stale = spec
      .entry(&stale_row, &Handle::Int(0))?
      .ok_or("missing stale index entry")?;
    writer.put(&stale.key, &stale.value)?;
    writer.commit().await?;

    let reader = Rc::new(Mutex::new(begin(&cluster).await?));
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta, ColId::new(1))?,
        reader,
        idx,
        vec![ColId::new(3)],
        vec![SqlType::Int4],
      )?,
    )));
    let rows = collect_rows(&mut exec).await?;
    assert_eq!(rows.len(), usize::try_from(ROW_CNT)?);
    let got = collect_int4(rows);
    let expected: Vec<i32> = (0..ROW_CNT)
      .map(|id| i32::try_from(id * 10))
      .collect::<Result<_, _>>()?;
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p3b_covering_dag_exact_dedupe_after_window_eviction_point() -> TestResult {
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

    let mut copr_row_li = Vec::new();
    for id in 0..ROW_CNT {
      let idx_row = Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(id))
        .with_field(ColId::new(2), OwnedDatum::Int8(id))
        .with_field(ColId::new(3), OwnedDatum::Int4(0));
      let entry = spec.entry(&idx_row, &Handle::Int(id))?.ok_or("entry")?;
      copr_row_li.push(CoprRow::new(
        entry.key,
        vec![CoprValue::Int(id), CoprValue::Int(id)],
      ));
    }
    // Same handle 0 under a later key, beyond the old window capacity.
    let stale_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(0))
      .with_field(ColId::new(2), OwnedDatum::Int8(ROW_CNT))
      .with_field(ColId::new(3), OwnedDatum::Int4(0));
    let stale = spec
      .entry(&stale_row, &Handle::Int(0))?
      .ok_or("missing stale index entry")?;
    copr_row_li.push(CoprRow::new(
      stale.key,
      vec![CoprValue::Int(ROW_CNT), CoprValue::Int(0)],
    ));
    cluster.seed_table(1024, copr_row_li);

    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    // Local write forces the covering DAG merge path with handle decoding.
    insert_row(&store, &mut txn, ROW_CNT, ROW_CNT + 2, 0)?;

    let codec = cluster.codec("anydb")?;
    let copr = Rc::new(CoprClient::new(MockTiKvClient::new(cluster.clone(), codec)));
    let proj = vec![ColId::new(2)];
    let plan = covering_plan(&meta, &proj)?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta, ColId::new(1))?,
        Rc::new(Mutex::new(txn)),
        idx,
        proj,
        vec![SqlType::Int8],
      )?
      .with_copr(copr)
      .with_covering(plan),
    )));
    let rows = collect_rows(&mut exec).await?;
    let got = collect_int8(rows);
    let mut expected: Vec<i64> = (0..ROW_CNT).collect();
    expected.push(ROW_CNT + 2);
    assert_eq!(got, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
