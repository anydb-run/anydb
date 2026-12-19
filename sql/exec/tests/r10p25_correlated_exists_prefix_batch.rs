//! r10p25: correlated EXISTS prefix probes stay bounded under `work_mem`.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder,
  PREFIX_EXISTS_KEY_LIMIT, PhysExec, PkScanPart, Predicate, Result as ExecResult, RowChunkSource,
  ScalarExpr, ScanExec, SlotValue, TableScanExec, compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, SubqueryKind,
  SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{
  MockRuntime,
  sync::{AbortSource, Mutex},
  yield_now,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type InnerScanPart = (TableStore, Vec<ColId>, Option<Predicate>);

const OUTER_TABLE_ID: u64 = 501;
const INNER_TABLE_ID: u64 = 502;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn lineitem_meta(pk_col_li: &[u32]) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "lineitem".into(),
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
      ColumnMeta::new(ColId::new(1), "l_orderkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "l_linenumber", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "l_quantity", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "lineitem_pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: pk_col_li.iter().copied().map(ColId::new).collect(),
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn insert_lineitem(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  orderkey: i64,
  linenumber: i32,
  quantity: i64,
) -> TestResult {
  let val_li = [int(orderkey), OwnedDatum::Int4(linenumber), int(quantity)];
  let pk_li = store
    .meta()
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.clone())
    .unwrap_or_default();
  let ref_li: Vec<&OwnedDatum> = pk_li
    .iter()
    .map(|cid| &val_li[cid.get().saturating_sub(1) as usize])
    .collect();
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &ref_li)?
    .ok_or(ExecError::Invalid("invalid lineitem key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), val_li[0].clone()),
      (ColId::new(2), val_li[1].clone()),
      (ColId::new(3), val_li[2].clone()),
    ],
  )?;
  Ok(())
}

struct BatchSource {
  batches: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl BatchSource {
  fn new(rows: Vec<DataRow>, batch_size: usize) -> Self {
    let batches = if rows.is_empty() {
      Vec::new()
    } else {
      rows
        .chunks(batch_size.max(1))
        .map(<[DataRow]>::to_vec)
        .collect()
    };
    Self { batches, cursor: 0 }
  }
}

impl RowChunkSource for BatchSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    let Some(batch) = self.batches.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(batch))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

struct PrefixLeaf {
  outer_rows: Vec<DataRow>,
  outer_batch: usize,
  meta: TableMeta,
  inner_out_ty: Vec<SqlType>,
  txn: Rc<Mutex<SqlTxn<MockTiKvClient>>>,
  plan: Rc<RefCell<Rc<PlanIr>>>,
}

impl PrefixLeaf {
  fn inner_scan_part(&self, plan: &PlanRef<'_>, scan: &ScanNode) -> ExecResult<InnerScanPart> {
    let store = TableStore::new(self.meta.clone(), ColId::new(1)).map_err(ExecError::from)?;
    let projection = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
      .map(<[ColId]>::to_vec)
      .unwrap_or_default();
    let owner = {
      let guard = self.plan.borrow();
      Rc::clone(&guard)
    };
    let residual = scan.filter.map(|expr| {
      Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
        plan: owner,
        expr,
        slot: Rc::new(SlotValue::default()),
      })))
    });
    Ok((store, projection, residual))
  }
}

impl LeafBuilder<MockTiKvClient> for PrefixLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<MockTiKvClient>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    if scan.table_id.get() == OUTER_TABLE_ID {
      let chunk_exec = ChunkRowsExec::new(
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8],
        Box::new(BatchSource::new(self.outer_rows.clone(), self.outer_batch)),
      );
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        chunk_exec,
      ))))));
    }
    if scan.table_id.get() == INNER_TABLE_ID {
      let (store, projection, residual) = self.inner_scan_part(plan, scan)?;
      let mut table_scan = TableScanExec::new(
        store,
        Rc::clone(&self.txn),
        projection,
        self.inner_out_ty.clone(),
      );
      if let Some(pred) = residual {
        table_scan = table_scan.with_residual(pred);
      }
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        table_scan,
      ))))));
    }
    Ok(None)
  }

  fn build_pk_scan_part(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<PkScanPart<MockTiKvClient>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    if scan.table_id.get() != INNER_TABLE_ID {
      return Ok(None);
    }
    let (store, projection, residual) = self.inner_scan_part(plan, scan)?;
    Ok(Some(PkScanPart {
      store,
      txn: Rc::clone(&self.txn),
      projection,
      residual,
    }))
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    *self.plan.borrow_mut() = Rc::clone(plan);
  }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: usize) -> ExecResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  for idx in 1..=col_cnt {
    plan
      .col_ref_li
      .push(ColId::new(u32::try_from(idx).unwrap_or(1)));
  }
  let end = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 0,
    scope_id: None,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn lit_i8(plan: &mut PlanIr, value: i64) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Int8(value), ty(SqlType::Int8))?)
}

fn col(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(sql_type))?)
}

fn outer_expr(plan: &mut PlanIr, col_slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef { depth: 1, col_slot }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type))?)
}

fn binary(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, ty(SqlType::Bool))?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), ty(SqlType::Bool))?)
}

#[derive(Default, Clone, Copy)]
struct CaseCfg {
  outer_date: Option<(i64, i64)>,
  outer_flag: Option<i64>,
  inner_floor: Option<i64>,
  residual_outer_col: Option<u32>,
  negate_exists: bool,
}

fn compile_case(
  meta: TableMeta,
  txn: Rc<Mutex<SqlTxn<MockTiKvClient>>>,
  outer_rows: Vec<DataRow>,
  outer_batch: usize,
  cfg: CaseCfg,
) -> Result<PhysExec<MockTiKvClient>, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, 4)?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, 3)?;
  let inner_k = col(&mut plan, 0, SqlType::Int8)?;
  let outer_k = outer_expr(&mut plan, 0, SqlType::Int8)?;
  let corr_eq = binary(&mut plan, BinaryOp::Eq, inner_k, outer_k)?;
  let mut inner_pred = corr_eq;
  if let Some(floor) = cfg.inner_floor {
    let inner_q = col(&mut plan, 2, SqlType::Int8)?;
    let floor = lit_i8(&mut plan, floor)?;
    let local = binary(&mut plan, BinaryOp::Gt, inner_q, floor)?;
    inner_pred = and(&mut plan, inner_pred, local)?;
  }
  if let Some(outer_col) = cfg.residual_outer_col {
    let inner_q = col(&mut plan, 2, SqlType::Int8)?;
    let outer_limit = outer_expr(&mut plan, outer_col, SqlType::Int8)?;
    let residual = binary(&mut plan, BinaryOp::Lt, inner_q, outer_limit)?;
    inner_pred = and(&mut plan, inner_pred, residual)?;
  }
  let inner_root = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: inner_pred,
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let exists_expr = if cfg.negate_exists {
    plan.push_expr(ExprNode::Not(exists_expr), ty(SqlType::Bool))?
  } else {
    exists_expr
  };
  let mut outer_pred = exists_expr;
  if let Some((lo, hi)) = cfg.outer_date {
    let date = col(&mut plan, 1, SqlType::Int8)?;
    let lo = lit_i8(&mut plan, lo)?;
    let hi = lit_i8(&mut plan, hi)?;
    let ge = binary(&mut plan, BinaryOp::Ge, date, lo)?;
    let lt = binary(&mut plan, BinaryOp::Lt, date, hi)?;
    let date_pred = and(&mut plan, ge, lt)?;
    outer_pred = and(&mut plan, date_pred, outer_pred)?;
  }
  if let Some(flag) = cfg.outer_flag {
    let flag_col = col(&mut plan, 2, SqlType::Int8)?;
    let flag_val = lit_i8(&mut plan, flag)?;
    let flag_pred = binary(&mut plan, BinaryOp::Eq, flag_col, flag_val)?;
    outer_pred = and(&mut plan, flag_pred, outer_pred)?;
  }
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: outer_pred,
  })?;
  plan.root = root;
  plan.output_li = [SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8]
    .into_iter()
    .map(|sql_type| OutputCol {
      name_id: 0,
      sql_type,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    })
    .collect();
  let plan_rc = Rc::new(plan);
  let leaf = Rc::new(RefCell::new(PrefixLeaf {
    outer_rows,
    outer_batch,
    meta,
    inner_out_ty: vec![SqlType::Int8, SqlType::Int4, SqlType::Int8],
    txn,
    plan: Rc::new(RefCell::new(Rc::clone(&plan_rc))),
  }));
  Ok(compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(
    plan_rc, leaf,
  )?)
}

async fn drain_exec(
  exec: &mut PhysExec<MockTiKvClient>,
  work_mem: usize,
) -> ExecResult<Vec<DataRow>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
    .with_work_mem(work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn open_txn(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec),
    SqlTxnCfg::new(),
  )
  .await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn outer_row(key: OwnedDatum, date: i64, flag: i64, limit: i64) -> DataRow {
  vec![key, int(date), int(flag), int(limit)]
}

const HOT_PREFIX_ROWS: i64 = 1_024;

async fn seed_hot_prefix(
  cluster: &MockCluster,
  meta: &TableMeta,
  row_cnt: i64,
) -> Result<Rc<Mutex<SqlTxn<MockTiKvClient>>>, Box<dyn error::Error>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = open_txn(cluster).await?;
  for line in 1..=row_cnt {
    insert_lineitem(
      &store,
      &mut txn,
      1,
      i32::try_from(line).unwrap_or(i32::MAX),
      line,
    )?;
  }
  txn.commit().await?;
  Ok(Rc::new(Mutex::new(open_txn(cluster).await?)))
}

fn assert_bounded_pages(cluster: &MockCluster, row_cnt: i64) {
  let limit_li = cluster.scan_limit_li();
  assert!(!limit_li.is_empty());
  let row_cnt = u32::try_from(row_cnt).unwrap_or(u32::MAX);
  for limit in limit_li {
    assert!(limit > 0);
    assert!(limit < row_cnt, "prefix page must stop before the whole prefix");
  }
}

#[test]
fn prefix_exists_local_filtered_batches_do_not_fall_back_to_inner_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for key in (1..=200_i64).chain(1025..=1224) {
      insert_lineitem(&store, &mut txn, key, 1, 10)?;
    }
    for key in 100_000..102_000_i64 {
      insert_lineitem(&store, &mut txn, key, 1, 10)?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let mut outer_rows = Vec::with_capacity(2048);
    for key in 1..=2048_i64 {
      let date = if (1..=200).contains(&key) || (1025..=1224).contains(&key) {
        10
      } else {
        100
      };
      outer_rows.push(outer_row(int(key), date, 1, 10));
    }
    let expected: Vec<DataRow> = outer_rows
      .iter()
      .filter(|row| row[1] == int(10))
      .cloned()
      .collect();
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows,
      1024,
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        inner_floor: Some(5),
        residual_outer_col: None,
        negate_exists: false,
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert_eq!(cluster.scan_call_cnt(), 400);
    Ok(())
  })
}

#[test]
fn prefix_exists_single_batch_over_range_limit_handles_nulls_and_misses() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for key in (1..=100_i64).chain(201..=250) {
      insert_lineitem(&store, &mut txn, key, 1, 10)?;
    }
    for key in 100_000..102_000_i64 {
      insert_lineitem(&store, &mut txn, key, 1, 10)?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let mut outer_rows: Vec<DataRow> = (1..=300_i64)
      .map(|key| outer_row(int(key), 10, 1, 10))
      .collect();
    outer_rows.push(outer_row(OwnedDatum::Null, 10, 1, 10));
    let expected: Vec<DataRow> = outer_rows
      .iter()
      .filter(|row| {
        matches!(row[0], OwnedDatum::Int8(key) if (1..=100).contains(&key) || (201..=250).contains(&key))
      })
      .cloned()
      .collect();
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows,
      400,
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        inner_floor: None,
        residual_outer_col: None,
        negate_exists: false,
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert_eq!(cluster.scan_call_cnt(), 300);
    Ok(())
  })
}

#[test]
fn prefix_exists_full_pk_point_probe_respects_outer_residual_and_filters() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1]);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for (key, quantity) in [(1_i64, 5_i64), (2, 15), (3, 4), (5, 1)] {
      insert_lineitem(&store, &mut txn, key, 1, quantity)?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let outer_rows = vec![
      outer_row(int(1), 10, 1, 10),
      outer_row(int(2), 10, 1, 10),
      outer_row(int(3), 10, 1, 5),
      outer_row(int(4), 10, 1, 10),
      outer_row(OwnedDatum::Null, 10, 1, 10),
      outer_row(int(5), 100, 1, 10),
    ];
    let expected = vec![outer_rows[0].clone(), outer_rows[2].clone()];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows,
      4,
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        inner_floor: None,
        residual_outer_col: Some(3),
        negate_exists: false,
      },
    )?;
    let rows = drain_exec(&mut exec, 1_024).await?;
    assert_eq!(rows, expected);
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn prefix_exists_point_probe_chunks_past_key_limit_without_inner_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1]);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    insert_lineitem(&store, &mut txn, 1, 1, 10)?;
    for key in 100_000..101_000_i64 {
      insert_lineitem(&store, &mut txn, key, 1, 10)?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let row_cnt = PREFIX_EXISTS_KEY_LIMIT + 1;
    let outer_rows: Vec<DataRow> = (1..=row_cnt)
      .map(|key| outer_row(int(i64::try_from(key).unwrap_or(i64::MAX)), 10, 1, 10))
      .collect();
    let first_row = outer_rows[0].clone();
    let mut exec = compile_case(meta, txn, outer_rows, row_cnt, CaseCfg::default())?;
    let rows = drain_exec(&mut exec, 1_024).await?;
    assert_eq!(rows, vec![first_row]);
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_first_row_hit_reads_one_bounded_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg::default(),
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(cluster.scan_call_cnt(), 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_last_row_hit_scans_bounded_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS - 1),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_without_match_scans_bounded_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows,
      1,
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert!(rows.is_empty());
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_not_exists_returns_only_missing_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![
      outer_row(int(1), 10, 1, 10),
      outer_row(int(2), 10, 1, 10),
    ];
    let expected = vec![outer_rows[1].clone()];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        negate_exists: true,
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_residual_uses_per_outer_row_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![
      outer_row(int(1), 10, 1, 10),
      outer_row(int(1), 10, 1, -1),
      outer_row(int(1), 10, 1, HOT_PREFIX_ROWS + 1),
    ];
    let expected = vec![outer_rows[0].clone(), outer_rows[2].clone()];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        residual_outer_col: Some(3),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_hot_prefix_residual_stops_when_all_outer_rows_hit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![
      outer_row(int(1), 10, 1, 10),
      outer_row(int(1), 10, 1, 20),
    ];
    let mut exec = compile_case(
      meta,
      txn,
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        residual_outer_col: Some(3),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(cluster.scan_call_cnt(), 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  })
}

#[test]
fn prefix_exists_cancel_mid_prefix_does_not_keep_partial_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta.clone(),
      Rc::clone(&txn),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS - 1),
        ..CaseCfg::default()
      },
    )?;
    cluster.set_yield_each_call(true);
    let abort = Rc::new(AbortSource::new());
    let spawn_cluster = cluster.clone();
    let spawn_abort = Rc::clone(&abort);
    hio::spawn_local(async move {
      spawn_cluster.grant_yield_call();
      while spawn_cluster.scan_call_cnt() == 0 {
        yield_now().await;
      }
      spawn_abort.abort();
    })
    .detach();
    let mut cancel_ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_work_mem(4_096)
        .with_abort(abort.token());
    let err = exec
      .next_chunk(&mut cancel_ctx)
      .await
      .expect_err("mid-prefix cancellation must abort the probe");
    assert!(matches!(err, ExecError::Canceled));
    cluster.set_yield_each_call(false);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);

    // Remove the matching row after the reader snapshot. A retry must rescan
    // from the original snapshot instead of trusting a partial miss.
    let store = TableStore::new(meta, ColId::new(1))?;
    let values = [int(1), OwnedDatum::Int4(
      i32::try_from(HOT_PREFIX_ROWS).unwrap_or(i32::MAX),
    )];
    let handle = anydb_exec::encode_pk_handle_ordered(
      store.meta(),
      &[&values[0], &values[1]],
    )?
    .ok_or(ExecError::Invalid("invalid lineitem key"))?;
    let mut writer = open_txn(&cluster).await?;
    assert!(store.delete(&mut writer, &handle).await?);
    writer.commit().await?;

    exec.reset()?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    Ok(())
  })
}
