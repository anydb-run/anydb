//! Partial-index covering scans respect `WHERE` predicate membership across
//! committed snapshots and uncommitted local mutations.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{ExecContext, IndexLookUpExec, PhysExec, Result as ExecResult, ScanExec};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{Handle, encode_expr};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  ir::CoveringScanPlan,
  opt::index::{CoveringCheck, build_covering_scan_plan},
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn partial_pred_bytes() -> Vec<u8> {
  let node_li = [
    ExprNode::Column(3),
    ExprNode::Int8(0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  encode_expr(&node_li, &[], ExprId(2)).expect("predicate bytes")
}

/// Table `(id, k, v)` with partial index `idx_k(k) WHERE v > 0`.
fn table_meta() -> TableMeta {
  let mut idx = IndexMeta::new(
    IndexId::new(1),
    "idx_k",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  );
  idx.pred_raw = Some(partial_pred_bytes());
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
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
      ColumnMeta::new(ColId::new(3), "v", SqlType::Int8),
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

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn covering_plan(
  meta: &TableMeta,
  proj: &[ColId],
) -> Result<CoveringScanPlan, Box<dyn error::Error>> {
  build_covering_scan_plan(&CoveringCheck {
    table: meta,
    index: &meta.index_li[0],
    projection_li: proj,
    used_slot_li: None,
    sys_col_li: &[],
    has_lock: false,
  })
  .ok_or_else(|| "expected covering plan".into())
}

async fn collect_keys(exec: &mut PhysExec<ScopedMemKvStore>) -> ExecResult<Vec<i64>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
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

fn insert_row(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  id: i64,
  k: i64,
  v: i64,
) -> Result<(), Box<dyn error::Error>> {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), OwnedDatum::Int8(id)),
      (ColId::new(2), OwnedDatum::Int8(k)),
      (ColId::new(3), OwnedDatum::Int8(v)),
    ],
  )?;
  Ok(())
}

#[test]
fn r9p3a_partial_covering_local_write_merges_with_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut writer = begin(&cluster).await?;
    insert_row(&store, &mut writer, 1, 1, 1)?;
    insert_row(&store, &mut writer, 2, 3, 1)?;
    writer.commit().await?;

    let mut txn = begin(&cluster).await?;
    store
      .update(
        &mut txn,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Int8(4)),
          (ColId::new(3), OwnedDatum::Int8(1)),
        ],
      )
      .await?;
    assert!(store.delete(&mut txn, &Handle::Int(1)).await?);
    insert_row(&store, &mut txn, 4, 6, 1)?;
    insert_row(&store, &mut txn, 5, 9, -1)?;

    let proj = vec![ColId::new(2)];
    let plan = covering_plan(&meta, &proj)?;
    let exec = IndexLookUpExec::from_index(
      TableStore::new(meta, ColId::new(1))?,
      SqlTxnOwner::new(txn).handle(),
      idx,
      proj,
      vec![SqlType::Int8],
    )?
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert_eq!(collect_keys(&mut phys).await?, vec![4, 6]);
    phys.reset()?;
    assert_eq!(collect_keys(&mut phys).await?, vec![4, 6]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r9p3a_partial_covering_clean_snapshot_filters_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    insert_row(&store, &mut writer, 1, 7, 1)?;
    insert_row(&store, &mut writer, 2, 8, -1)?;
    writer.commit().await?;

    let txn = begin(&cluster).await?;
    let proj = vec![ColId::new(2)];
    let plan = covering_plan(&meta, &proj)?;
    let exec = IndexLookUpExec::from_index(
      TableStore::new(meta, ColId::new(1))?,
      SqlTxnOwner::new(txn).handle(),
      idx,
      proj,
      vec![SqlType::Int8],
    )?
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert_eq!(collect_keys(&mut phys).await?, vec![7]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
