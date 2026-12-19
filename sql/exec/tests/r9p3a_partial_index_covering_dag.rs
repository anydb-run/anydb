//! Partial-index covering scans use the same DAG admission rule as plain
//! index scans: local writes fall back to the local covering scan while clean
//! snapshots still stream through the pushed DAG.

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
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{Handle, IndexSpec, Row, compile_expr, encode_expr};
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

fn partial_spec(meta: &TableMeta, index: &IndexMeta) -> Result<IndexSpec, Box<dyn error::Error>> {
  let slot_col_li = meta.column_li.iter().map(|col| col.col_id).collect();
  let pred = compile_expr(
    index.pred_raw.as_deref().ok_or("missing predicate")?,
    slot_col_li,
  )?;
  Ok(IndexSpec::from_meta(
    meta.org_id,
    meta.phys_table_id,
    meta.scope_id,
    index,
    Some(pred),
    None,
  )?)
}

fn copr_row(spec: &IndexSpec, id: i64, k: i64) -> Result<CoprRow, Box<dyn error::Error>> {
  let idx_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), OwnedDatum::Int8(k))
    .with_field(ColId::new(3), OwnedDatum::Int8(1));
  let entry = spec
    .entry(&idx_row, &Handle::Int(id))?
    .ok_or("missing entry")?;
  Ok(CoprRow::new(
    entry.key,
    vec![CoprValue::Int(k), CoprValue::Int(id)],
  ))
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

fn insert_row(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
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
fn r9p3a_partial_covering_local_write_falls_back_to_local_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let spec = partial_spec(&meta, &idx)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut writer = begin(&cluster).await?;
    insert_row(&store, &mut writer, 1, 1, 1)?;
    insert_row(&store, &mut writer, 2, 3, 1)?;
    writer.commit().await?;
    cluster.seed_table(1024, vec![copr_row(&spec, 1, 1)?, copr_row(&spec, 2, 3)?]);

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
    .with_copr(copr)
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert_eq!(collect_keys(&mut phys).await?, vec![4, 6]);
    phys.reset()?;
    assert_eq!(collect_keys(&mut phys).await?, vec![4, 6]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p3a_partial_covering_clean_snapshot_uses_dag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let idx = meta.index_li[0].clone();
    let spec = partial_spec(&meta, &idx)?;
    // Seed only the pushed coprocessor table, never the KV snapshot, so a
    // local-covering fallback would observe zero rows.
    cluster.seed_table(1024, vec![copr_row(&spec, 1, 7)?]);

    let txn = begin(&cluster).await?;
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
    .with_copr(copr)
    .with_covering(plan);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    assert_eq!(collect_keys(&mut phys).await?, vec![7]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
