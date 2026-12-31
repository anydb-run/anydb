#![recursion_limit = "256"]

//! r16p3: O(1) `TwoDistinct` handling for correlated `EXISTS`/`NOT EXISTS` with
//! `<>` residuals (hash-decorrelated and primary-key prefix probe paths) plus
//! filtered non-partial correlated scalar aggregation.

use core::num::NonZeroU32;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  PkScanPart, Predicate, Result as ExecResult, RowChunkSource, ScalarExpr, ScanExec, SlotValue,
  TableScanExec, compile_rc, compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type InnerScanPart = (TableStore, Vec<ColId>, Option<Predicate>);

const OUTER_TABLE_ID: u64 = 901;
const INNER_TABLE_ID: u64 = 902;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn num(value: i64) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::from(value))
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn lineitem_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "lineitem".into(),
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
      ColumnMeta::new(ColId::new(1), "l_orderkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "l_linenumber", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "l_suppkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(4), "l_late", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "lineitem_pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1), ColId::new(2)],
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
  txn: &mut SqlTxn<ScopedMemKvStore>,
  orderkey: i64,
  linenumber: i32,
  suppkey: OwnedDatum,
  late: i64,
) -> TestResult {
  let ok = int(orderkey);
  let ln = OwnedDatum::Int4(linenumber);
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &[&ok, &ln])?
    .ok_or(ExecError::Invalid("invalid lineitem key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), ok),
      (ColId::new(2), ln),
      (ColId::new(3), suppkey),
      (ColId::new(4), int(late)),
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

struct MemLeaf {
  outer_rows: Vec<DataRow>,
  inner_rows: Vec<DataRow>,
  outer_ty: Vec<SqlType>,
  inner_ty: Vec<SqlType>,
  outer_batch: usize,
  inner_scan_cnt: Rc<Cell<usize>>,
}

impl LeafBuilder<ScopedMemKvStore> for MemLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    if scan.table_id.get() == OUTER_TABLE_ID {
      let exec = ChunkRowsExec::new(
        self.outer_ty.clone(),
        Box::new(BatchSource::new(self.outer_rows.clone(), self.outer_batch)),
      );
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        exec,
      ))))));
    }
    if scan.table_id.get() == INNER_TABLE_ID {
      self
        .inner_scan_cnt
        .set(self.inner_scan_cnt.get().saturating_add(1));
      let exec = ChunkRowsExec::new(
        self.inner_ty.clone(),
        Box::new(BatchSource::new(self.inner_rows.clone(), 4)),
      );
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        exec,
      ))))));
    }
    Ok(None)
  }
}

struct PrefixLeaf {
  outer_rows: Vec<DataRow>,
  outer_batch: usize,
  meta: TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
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
    let owner = Rc::clone(&self.plan.borrow());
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

impl LeafBuilder<ScopedMemKvStore> for PrefixLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    if scan.table_id.get() == OUTER_TABLE_ID {
      let exec = ChunkRowsExec::new(
        vec![SqlType::Int8, SqlType::Int8],
        Box::new(BatchSource::new(self.outer_rows.clone(), self.outer_batch)),
      );
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        exec,
      ))))));
    }
    if scan.table_id.get() == INNER_TABLE_ID {
      let (store, projection, residual) = self.inner_scan_part(plan, scan)?;
      let mut table_scan = TableScanExec::new(
        store,
        self.txn.clone(),
        projection,
        vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Int8],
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
  ) -> ExecResult<Option<PkScanPart<ScopedMemKvStore>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    if scan.table_id.get() != INNER_TABLE_ID {
      return Ok(None);
    }
    let (store, projection, residual) = self.inner_scan_part(plan, scan)?;
    Ok(Some(PkScanPart {
      store,
      txn: self.txn.clone(),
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
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn col(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(sql_type))?)
}

fn outer_ref(plan: &mut PlanIr, col_slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef { depth: 1, col_slot }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type))?)
}

fn binary(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, ty(SqlType::Bool))?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), ty(SqlType::Bool))?)
}

fn build_exists_ne_plan(
  inner_col_cnt: usize,
  suppkey_slot: u32,
  late_slot: Option<u32>,
  negate: bool,
) -> ExecResult<PlanIr> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, 2)?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_col_cnt)?;
  let inner_k = col(&mut plan, 0, SqlType::Int8)?;
  let outer_k = outer_ref(&mut plan, 0, SqlType::Int8)?;
  let eq_pred = binary(&mut plan, BinaryOp::Eq, inner_k, outer_k)?;
  let inner_s = col(&mut plan, suppkey_slot, SqlType::Int8)?;
  let outer_s = outer_ref(&mut plan, 1, SqlType::Int8)?;
  let ne_pred = binary(&mut plan, BinaryOp::Ne, inner_s, outer_s)?;
  let mut inner_pred = and(&mut plan, eq_pred, ne_pred)?;
  if let Some(slot) = late_slot {
    let late_col = col(&mut plan, slot, SqlType::Int8)?;
    let zero = plan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8))?;
    let local_pred = binary(&mut plan, BinaryOp::Gt, late_col, zero)?;
    inner_pred = and(&mut plan, inner_pred, local_pred)?;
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
  let outer_pred = if negate {
    plan.push_expr(ExprNode::Not(exists_expr), ty(SqlType::Bool))?
  } else {
    exists_expr
  };
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: outer_pred,
  })?;
  plan.root = root;
  plan.output_li = [SqlType::Int8, SqlType::Int8]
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
  Ok(plan)
}

fn ne_case_outer_rows() -> Vec<DataRow> {
  vec![
    // Key 1: inner has [10, NULL] -> 1 distinct value (10)
    vec![int(1), int(10)],
    vec![int(1), int(20)],
    vec![int(1), OwnedDatum::Null],
    // Key 2: inner has [10, 20, 30] -> Many
    vec![int(2), int(10)],
    vec![int(2), int(99)],
    vec![int(2), OwnedDatum::Null],
    // Key 3: inner has only [NULL] -> Empty
    vec![int(3), int(10)],
    vec![int(3), OwnedDatum::Null],
    // Key 4: missing key -> Empty
    vec![int(4), int(10)],
    // Outer correlation key NULL -> UNKNOWN / no match
    vec![OwnedDatum::Null, int(10)],
  ]
}

fn ne_case_expected(negate: bool) -> Vec<DataRow> {
  let rows = ne_case_outer_rows();
  let matched = [
    false, true, false, true, true, false, false, false, false, false,
  ];
  rows
    .into_iter()
    .zip(matched)
    .filter_map(|(row, hit)| ((hit && !negate) || (!hit && negate)).then_some(row))
    .collect()
}

async fn drain_mem(
  exec: &mut PhysExec<ScopedMemKvStore>,
  work_mem: usize,
) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_work_mem(work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn drain_mock(
  exec: &mut PhysExec<ScopedMemKvStore>,
  work_mem: usize,
) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_work_mem(work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn open_txn(
  cluster: &MockKvCluster,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[test]
fn hash_exists_two_distinct_handles_nulls_one_many_and_missing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), OwnedDatum::Null],
      vec![int(2), int(10)],
      vec![int(2), int(20)],
      vec![int(2), int(30)],
      vec![int(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, int(55)],
    ];
    for negate in [false, true] {
      let plan = build_exists_ne_plan(2, 1, None, negate)?;
      let scan_cnt = Rc::new(Cell::new(0));
      let leaf = Rc::new(RefCell::new(MemLeaf {
        outer_rows: ne_case_outer_rows(),
        inner_rows: inner_rows.clone(),
        outer_ty: vec![SqlType::Int8, SqlType::Int8],
        inner_ty: vec![SqlType::Int8, SqlType::Int8],
        outer_batch: 3,
        inner_scan_cnt: Rc::clone(&scan_cnt),
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
      let rows = drain_mem(&mut exec, 1 << 20).await?;
      assert_eq!(rows, ne_case_expected(negate));
      assert_eq!(scan_cnt.get(), 1);
    }
    Ok(())
  }))
}

#[test]
fn prefix_exists_two_distinct_handles_nulls_local_filter_and_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    // Order 1: late rows have [10, NULL], early row has 20 (filtered out).
    insert_lineitem(&store, &mut txn, 1, 1, int(10), 1)?;
    insert_lineitem(&store, &mut txn, 1, 2, OwnedDatum::Null, 1)?;
    insert_lineitem(&store, &mut txn, 1, 3, int(20), 0)?;
    // Order 2: late rows have [10, 20, 30] -> Many.
    insert_lineitem(&store, &mut txn, 2, 1, int(10), 1)?;
    insert_lineitem(&store, &mut txn, 2, 2, int(20), 1)?;
    insert_lineitem(&store, &mut txn, 2, 3, int(30), 1)?;
    // Order 3: late row is NULL, early row has 10 (filtered out) -> Empty.
    insert_lineitem(&store, &mut txn, 3, 1, OwnedDatum::Null, 1)?;
    insert_lineitem(&store, &mut txn, 3, 2, int(10), 0)?;
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);

    for negate in [false, true] {
      let before = cluster.scan_call_cnt();
      let plan = Rc::new(build_exists_ne_plan(4, 2, Some(3), negate)?);
      let leaf = Rc::new(RefCell::new(PrefixLeaf {
        outer_rows: ne_case_outer_rows(),
        outer_batch: 1,
        meta: meta.clone(),
        txn: txn.handle(),
        plan: Rc::new(RefCell::new(Rc::clone(&plan))),
      }));
      let mut exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan, leaf)?;
      let rows = drain_mock(&mut exec, 1 << 20).await?;
      assert_eq!(rows, ne_case_expected(negate));
      // Distinct non-null outer keys are {1, 2, 3, 4}, so repeated keys across
      // single-row batches must hit the `TwoDistinct` cache without rescanning.
      assert_eq!(cluster.scan_call_cnt() - before, 4);

      exec.reset()?;
      let after_reset = cluster.scan_call_cnt();
      let rows_again = drain_mock(&mut exec, 1 << 20).await?;
      assert_eq!(rows_again, ne_case_expected(negate));
      assert_eq!(cluster.scan_call_cnt() - after_reset, 4);
    }
    Ok(())
  }))
}

#[test]
fn prefix_exists_two_distinct_short_circuits_hot_prefix_on_many() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for line in 1..=512_i32 {
      insert_lineitem(&store, &mut txn, 7, line, int(i64::from(line)), 1)?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let plan = Rc::new(build_exists_ne_plan(4, 2, Some(3), false)?);
    let outer_rows = vec![
      vec![int(7), int(1)],
      vec![int(7), int(2)],
      vec![int(7), OwnedDatum::Null],
    ];
    let expected = vec![outer_rows[0].clone(), outer_rows[1].clone()];
    let leaf = Rc::new(RefCell::new(PrefixLeaf {
      outer_rows,
      outer_batch: 1,
      meta,
      txn: txn.handle(),
      plan: Rc::new(RefCell::new(Rc::clone(&plan))),
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan, leaf)?;
    let rows = drain_mock(&mut exec, 1 << 20).await?;
    assert_eq!(rows, expected);
    // Reaches `Many` on the very first page and serves the remaining rows from cache.
    assert_eq!(cluster.scan_call_cnt(), 1);
    Ok(())
  }))
}

#[test]
fn filtered_scalar_agg_lane_key_matches_sum_and_skips_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::default();
    let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, 1)?;
    let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, 2)?;
    let inner_k = col(&mut plan, 0, SqlType::Int8)?;
    let outer_k = outer_ref(&mut plan, 0, SqlType::Int8)?;
    let eq_pred = binary(&mut plan, BinaryOp::Eq, inner_k, outer_k)?;
    let inner_filter = plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: eq_pred,
    })?;
    let inner_v = col(&mut plan, 1, SqlType::Int8)?;
    let agg_idx = u32::try_from(plan.agg_item_li.len())?;
    plan.agg_item_li.push(AggItem {
      func: AggFunc::Sum,
      arg: Some(inner_v),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    });
    let agg_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(agg_idx);
    let agg_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner_filter,
      group_li: 0..0,
      agg_li: agg_start..agg_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: agg_node,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Numeric,
    }))?;
    let outer_col = col(&mut plan, 0, SqlType::Int8)?;
    let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Numeric))?;
    let item_start = u32::try_from(plan.project_item_li.len())?;
    plan.project_item_li.push(ProjectItem {
      expr: outer_col,
      name_id: 0,
    });
    plan.project_item_li.push(ProjectItem {
      expr: sub_expr,
      name_id: 0,
    });
    let item_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: outer_scan,
      item_li: item_start..item_end,
    })?;
    plan.output_li = [SqlType::Int8, SqlType::Numeric]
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

    let outer_rows = vec![
      vec![int(1)],
      vec![int(2)],
      vec![int(9)],
      vec![OwnedDatum::Null],
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(15)],
      vec![int(2), int(7)],
      vec![OwnedDatum::Null, int(100)],
      vec![int(3), int(99)],
    ];
    let scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(MemLeaf {
      outer_rows,
      inner_rows,
      outer_ty: vec![SqlType::Int8],
      inner_ty: vec![SqlType::Int8, SqlType::Int8],
      outer_batch: 2,
      inner_scan_cnt: Rc::clone(&scan_cnt),
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = drain_mem(&mut exec, 1 << 20).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), num(25)],
        vec![int(2), num(7)],
        vec![int(9), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Null],
      ]
    );
    assert_eq!(scan_cnt.get(), 1);
    Ok(())
  }))
}
