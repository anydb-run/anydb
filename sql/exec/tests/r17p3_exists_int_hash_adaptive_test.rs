//! r17p3: compact integer hash fast path and adaptive `PkExistsProbe` switching
//! for correlated `EXISTS` / `NOT EXISTS` (TPC-H Q4 and Q21 shapes).

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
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
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, SubqueryKind,
  SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use core::num::NonZeroU32;
use hio::{MockRuntime, sync::Mutex};
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type InnerScanPart = (TableStore, Vec<ColId>, Option<Predicate>);

const OUTER_TABLE_ID: u64 = 1701;
const INNER_TABLE_ID: u64 = 1702;
const SWITCH_KEY_THRESHOLD: i64 = 2048;
const MIN_ADAPTIVE_WORK_MEM: usize = 8 * 1024 * 1024;
const LARGE_WORK_MEM: usize = 16 * 1024 * 1024;
/// Rows fetched per `TableScanExec` KV scan page (`DEFAULT_CHUNK_ROW_CNT`).
const SCAN_PAGE_ROW_CNT: u64 = 1024;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn lineitem_ty(with_note: bool) -> Vec<SqlType> {
  let mut ty_li = vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Int8];
  if with_note {
    ty_li.push(SqlType::Text);
  }
  ty_li
}

fn lineitem_meta(with_note: bool) -> TableMeta {
  let mut column_li = vec![
    ColumnMeta::new(ColId::new(1), "l_orderkey", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "l_linenumber", SqlType::Int4),
    ColumnMeta::new(ColId::new(3), "l_suppkey", SqlType::Int8),
    ColumnMeta::new(ColId::new(4), "l_late", SqlType::Int8),
  ];
  if with_note {
    column_li.push(ColumnMeta::new(ColId::new(5), "l_note", SqlType::Text));
  }
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "lineitem".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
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

struct LineitemRow<'a> {
  orderkey: i64,
  linenumber: i32,
  suppkey: i64,
  late: i64,
  note: Option<&'a str>,
}

fn insert_lineitem(store: &TableStore, txn: &mut SqlTxn<MockTiKvClient>, row: LineitemRow<'_>) -> TestResult {
  let ok = OwnedDatum::Int8(row.orderkey);
  let ln = OwnedDatum::Int4(row.linenumber);
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &[&ok, &ln])?
    .ok_or(ExecError::Invalid("invalid lineitem key"))?;
  let mut col_li = vec![(ColId::new(1), ok), (ColId::new(2), ln), (ColId::new(3), OwnedDatum::Int8(row.suppkey)), (ColId::new(4), OwnedDatum::Int8(row.late))];
  if let Some(text) = row.note {
    col_li.push((ColId::new(5), OwnedDatum::Text(text.into())));
  }
  store.insert(txn, &handle, &col_li)?;
  Ok(())
}

struct BatchSource {
  batch_li: Vec<Vec<DataRow>>,
  cursor: usize,
  on_pull: Option<Rc<Cell<usize>>>,
}

impl BatchSource {
  fn new(row_li: Vec<DataRow>, batch_size: usize, on_pull: Option<Rc<Cell<usize>>>) -> Self {
    let batch_li = row_li
      .chunks(batch_size.max(1))
      .map(<[DataRow]>::to_vec)
      .collect();
    Self {
      batch_li,
      cursor: 0,
      on_pull,
    }
  }
}

impl RowChunkSource for BatchSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    let Some(batch) = self.batch_li.get(self.cursor).cloned() else {
      return Ok(None);
    };
    if let Some(counter) = self.on_pull.as_ref() {
      counter.set(counter.get().saturating_add(1));
    }
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(batch))
  }
  fn reset(&mut self) {
    self.cursor = 0;
  }
}

struct MemLeaf {
  outer_row_li: Vec<DataRow>,
  inner_row_li: Vec<DataRow>,
  outer_ty: Vec<SqlType>,
  inner_ty: Vec<SqlType>,
  outer_batch: usize,
  inner_pull_cnt: Rc<Cell<usize>>,
}

impl LeafBuilder for MemLeaf {
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let (ty_li, row_li, batch, counter) = if scan.table_id.get() == OUTER_TABLE_ID {
      (&self.outer_ty, &self.outer_row_li, self.outer_batch, None)
    } else if scan.table_id.get() == INNER_TABLE_ID {
      (
        &self.inner_ty,
        &self.inner_row_li,
        3,
        Some(Rc::clone(&self.inner_pull_cnt)),
      )
    } else {
      return Ok(None);
    };
    let exec = ChunkRowsExec::new(
      ty_li.clone(),
      Box::new(BatchSource::new(row_li.clone(), batch, counter)),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      exec,
    ))))))
  }
}

struct PrefixLeaf {
  outer_row_li: Vec<DataRow>,
  outer_ty: Vec<SqlType>,
  inner_ty: Vec<SqlType>,
  outer_batch: usize,
  meta: TableMeta,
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
      let exec = ChunkRowsExec::new(
        self.outer_ty.clone(),
        Box::new(BatchSource::new(
          self.outer_row_li.clone(),
          self.outer_batch,
          None,
        )),
      );
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        exec,
      ))))));
    }
    if scan.table_id.get() == INNER_TABLE_ID {
      let (store, projection, residual) = self.inner_scan_part(plan, scan)?;
      let mut ts =
        TableScanExec::new(store, Rc::clone(&self.txn), projection, self.inner_ty.clone());
      if let Some(pred) = residual {
        ts = ts.with_residual(pred);
      }
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(ts))))));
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

fn col(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(sql_type))?)
}

fn outer_ref(plan: &mut PlanIr, col_slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef { depth: 1, col_slot }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type))?)
}

fn bin(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, ty(SqlType::Bool))?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), ty(SqlType::Bool))?)
}

fn push_exists(plan: &mut PlanIr, inner_root: PlanId, negate: bool) -> ExecResult<ExprId> {
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  Ok(if negate {
    plan.push_expr(ExprNode::Not(exists_expr), ty(SqlType::Bool))?
  } else {
    exists_expr
  })
}

fn finish_filter(plan: &mut PlanIr, outer: PlanId, pred: ExprId, ty_li: &[SqlType]) -> ExecResult<()> {
  plan.root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.output_li = ty_li
    .iter()
    .copied()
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
  Ok(())
}

fn build_plain_exists(ik_ty: SqlType, ok_ty: SqlType, inner_cols: usize, neg: bool) -> ExecResult<PlanIr> {
  let mut p = PlanIr::default();
  let o = push_scan(&mut p, OUTER_TABLE_ID, 1)?;
  let i = push_scan(&mut p, INNER_TABLE_ID, inner_cols)?;
  let ik = col(&mut p, 0, ik_ty)?;
  let ok = outer_ref(&mut p, 0, ok_ty)?;
  let eq_p = bin(&mut p, BinaryOp::Eq, ik, ok)?;
  let inner = p.push_node(PlanNode::Filter { input: i, pred: eq_p })?;
  let pred = push_exists(&mut p, inner, neg)?;
  finish_filter(&mut p, o, pred, &[ok_ty])?;
  Ok(p)
}

fn build_ne_exists(ik_ty: SqlType, ok_ty: SqlType, v_ty: SqlType, inner_cols: usize, v_slot: u32, neg: bool) -> ExecResult<PlanIr> {
  let mut p = PlanIr::default();
  let o = push_scan(&mut p, OUTER_TABLE_ID, 2)?;
  let i = push_scan(&mut p, INNER_TABLE_ID, inner_cols)?;
  let ik = col(&mut p, 0, ik_ty)?;
  let ok = outer_ref(&mut p, 0, ok_ty)?;
  let iv = col(&mut p, v_slot, v_ty)?;
  let ov = outer_ref(&mut p, 1, v_ty)?;
  let eq_p = bin(&mut p, BinaryOp::Eq, ik, ok)?;
  let ne_p = bin(&mut p, BinaryOp::Ne, iv, ov)?;
  let both = and(&mut p, eq_p, ne_p)?;
  let inner = p.push_node(PlanNode::Filter { input: i, pred: both })?;
  let pred = push_exists(&mut p, inner, neg)?;
  finish_filter(&mut p, o, pred, &[ok_ty, v_ty])?;
  Ok(p)
}

fn build_q21_dual_exists() -> ExecResult<PlanIr> {
  let mut p = PlanIr::default();
  let o = push_scan(&mut p, OUTER_TABLE_ID, 2)?;
  let push_ne = |p: &mut PlanIr, late_only: bool| -> ExecResult<ExprId> {
    let i = push_scan(p, INNER_TABLE_ID, 4)?;
    let ik = col(p, 0, SqlType::Int8)?;
    let ok = outer_ref(p, 0, SqlType::Int8)?;
    let is = col(p, 2, SqlType::Int8)?;
    let os = outer_ref(p, 1, SqlType::Int8)?;
    let eq_p = bin(p, BinaryOp::Eq, ik, ok)?;
    let ne_p = bin(p, BinaryOp::Ne, is, os)?;
    let mut pred = and(p, eq_p, ne_p)?;
    if late_only {
      let late = col(p, 3, SqlType::Int8)?;
      let zero = p.push_expr(ExprNode::Int8(0), ty(SqlType::Int8))?;
      let gt = bin(p, BinaryOp::Gt, late, zero)?;
      pred = and(p, pred, gt)?;
    }
    let inner = p.push_node(PlanNode::Filter { input: i, pred })?;
    push_exists(p, inner, late_only)
  };
  let e1 = push_ne(&mut p, false)?;
  let e2 = push_ne(&mut p, true)?;
  let pred = and(&mut p, e1, e2)?;
  finish_filter(&mut p, o, pred, &[SqlType::Int8, SqlType::Int8])?;
  Ok(p)
}

fn build_mixed_dual_exists() -> ExecResult<PlanIr> {
  let mut p = PlanIr::default();
  let o = push_scan(&mut p, OUTER_TABLE_ID, 3)?;
  let push_on = |p: &mut PlanIr, outer_col: u32| -> ExecResult<ExprId> {
    let i = push_scan(p, INNER_TABLE_ID, 4)?;
    let ik = col(p, 0, SqlType::Int8)?;
    let ok = outer_ref(p, outer_col, SqlType::Int8)?;
    let pred = bin(p, BinaryOp::Eq, ik, ok)?;
    let inner = p.push_node(PlanNode::Filter { input: i, pred })?;
    push_exists(p, inner, false)
  };
  let high = push_on(&mut p, 0)?;
  let low = push_on(&mut p, 2)?;
  let pred = and(&mut p, high, low)?;
  finish_filter(&mut p, o, pred, &[SqlType::Int8, SqlType::Int8, SqlType::Int8])?;
  Ok(p)
}

async fn open_txn(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn drain_mem(exec: &mut PhysExec, work_mem: usize) -> ExecResult<Vec<DataRow>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

struct PrefixCase {
  plan: PlanIr,
  outer_row_li: Vec<DataRow>,
  outer_ty: Vec<SqlType>,
  inner_ty: Vec<SqlType>,
  outer_batch: usize,
  work_mem: usize,
}

async fn run_prefix_case(cluster: &MockCluster, meta: &TableMeta, txn: &Rc<Mutex<SqlTxn<MockTiKvClient>>>, case: PrefixCase) -> Result<(Vec<DataRow>, u64), Box<dyn error::Error>> {
  let plan_rc = Rc::new(case.plan);
  let leaf = Rc::new(RefCell::new(PrefixLeaf {
    outer_row_li: case.outer_row_li,
    outer_ty: case.outer_ty,
    inner_ty: case.inner_ty,
    outer_batch: case.outer_batch,
    meta: meta.clone(),
    txn: Rc::clone(txn),
    plan: Rc::new(RefCell::new(Rc::clone(&plan_rc))),
  }));
  let before = cluster.scan_call_cnt();
  let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(plan_rc, leaf)?;
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()).with_work_mem(case.work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok((out, cluster.scan_call_cnt() - before))
}

#[test]
fn int_set_widens_exact_integers_and_date_with_nulls_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cases = [
      (
        SqlType::Int1,
        SqlType::Int4,
        vec![vec![OwnedDatum::Int1(1)], vec![OwnedDatum::Int1(1)], vec![OwnedDatum::Int1(7)], vec![OwnedDatum::Null]],
        vec![vec![OwnedDatum::Int4(1)], vec![OwnedDatum::Int4(1)], vec![OwnedDatum::Int4(2)], vec![OwnedDatum::Int4(7)], vec![OwnedDatum::Null]],
        vec![true, true, false, true, false],
      ),
      (
        SqlType::Int2,
        SqlType::Int8,
        vec![vec![OwnedDatum::Int2(-5)], vec![OwnedDatum::Int2(42)], vec![OwnedDatum::Null]],
        vec![vec![OwnedDatum::Int8(-5)], vec![OwnedDatum::Int8(42)], vec![OwnedDatum::Int8(43)], vec![OwnedDatum::Null]],
        vec![true, true, false, false],
      ),
      (
        SqlType::Date,
        SqlType::Date,
        vec![vec![OwnedDatum::Date(19_000)], vec![OwnedDatum::Date(19_000)], vec![OwnedDatum::Date(19_010)], vec![OwnedDatum::Null]],
        vec![vec![OwnedDatum::Date(19_000)], vec![OwnedDatum::Date(19_005)], vec![OwnedDatum::Date(19_010)], vec![OwnedDatum::Null]],
        vec![true, false, true, false],
      ),
    ];
    for (ik_ty, ok_ty, inner_row_li, outer_row_li, hit_li) in cases {
      for neg in [false, true] {
        let plan = build_plain_exists(ik_ty, ok_ty, 1, neg)?;
        let pull_cnt = Rc::new(Cell::new(0));
        let leaf = Rc::new(RefCell::new(MemLeaf {
          outer_row_li: outer_row_li.clone(),
          inner_row_li: inner_row_li.clone(),
          outer_ty: vec![ok_ty],
          inner_ty: vec![ik_ty],
          outer_batch: 2,
          inner_pull_cnt: Rc::clone(&pull_cnt),
        }));
        let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
        let rows = drain_mem(&mut exec, 1 << 20).await?;
        let expected: Vec<DataRow> = outer_row_li
          .iter()
          .zip(&hit_li)
          .filter_map(|(r, &h)| (h != neg).then_some(r.clone()))
          .collect();
        assert_eq!(rows, expected);
        assert!(pull_cnt.get() <= inner_row_li.len().div_ceil(3));
      }
    }
    Ok(())
  })
}

#[test]
fn int_two_distinct_handles_nulls_one_many_duplicates_and_date() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let inner = vec![
      vec![OwnedDatum::Int4(1), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(1), OwnedDatum::Null],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int4(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int2(99)],
    ];
    let outer = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Null],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int2(99)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int2(10)],
    ];
    let hit_li = [false, true, true, false, true, true, false, false, false, false];
    for neg in [false, true] {
      let plan = build_ne_exists(SqlType::Int4, SqlType::Int8, SqlType::Int2, 2, 1, neg)?;
      let leaf = Rc::new(RefCell::new(MemLeaf {
        outer_row_li: outer.clone(),
        inner_row_li: inner.clone(),
        outer_ty: vec![SqlType::Int8, SqlType::Int2],
        inner_ty: vec![SqlType::Int4, SqlType::Int2],
        outer_batch: 3,
        inner_pull_cnt: Rc::new(Cell::new(0)),
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
      let rows = drain_mem(&mut exec, 1 << 20).await?;
      let expected: Vec<DataRow> = outer
        .iter()
        .zip(hit_li)
        .filter_map(|(r, h)| (h != neg).then_some(r.clone()))
        .collect();
      assert_eq!(rows, expected);
    }
    let d_in = vec![
      vec![OwnedDatum::Date(100), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(100), OwnedDatum::Null],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(201)],
    ];
    let d_out = vec![
      vec![OwnedDatum::Date(100), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(100), OwnedDatum::Date(205)],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(101), OwnedDatum::Null],
    ];
    let plan = build_ne_exists(SqlType::Date, SqlType::Date, SqlType::Date, 2, 1, false)?;
    let leaf = Rc::new(RefCell::new(MemLeaf {
      outer_row_li: d_out.clone(),
      inner_row_li: d_in,
      outer_ty: vec![SqlType::Date, SqlType::Date],
      inner_ty: vec![SqlType::Date, SqlType::Date],
      outer_batch: 2,
      inner_pull_cnt: Rc::new(Cell::new(0)),
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    assert_eq!(drain_mem(&mut exec, 1 << 20).await?, vec![d_out[1].clone(), d_out[2].clone()]);
    Ok(())
  })
}

#[test]
fn prefix_probe_stays_active_at_threshold_and_under_small_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for key in (1..=SWITCH_KEY_THRESHOLD).step_by(2) {
      insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 1, suppkey: 10, late: 1, note: None })?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let inner_ty = lineitem_ty(false);
    let outer_at_limit: Vec<DataRow> = (1..=SWITCH_KEY_THRESHOLD).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
      outer_row_li: outer_at_limit, outer_ty: vec![SqlType::Int8], inner_ty: inner_ty.clone(),
      outer_batch: 512, work_mem: LARGE_WORK_MEM,
    }).await?;
    assert_eq!(rows.len(), usize::try_from(SWITCH_KEY_THRESHOLD / 2)?);
    assert_eq!(scans, u64::try_from(SWITCH_KEY_THRESHOLD)?);

    let over_cnt = SWITCH_KEY_THRESHOLD + 152;
    let outer_over: Vec<DataRow> = (1..=over_cnt).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
      outer_row_li: outer_over, outer_ty: vec![SqlType::Int8], inner_ty,
      outer_batch: 512, work_mem: 64 * 1024,
    }).await?;
    assert_eq!(rows.len(), usize::try_from(SWITCH_KEY_THRESHOLD / 2)?);
    assert_eq!(scans, u64::try_from(over_cnt)?);
    Ok(())
  })
}

#[test]
fn prefix_probe_switches_to_hash_exists_past_threshold_with_single_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    let mut inner_cnt = 0_u64;
    for key in (1..=2600_i64).step_by(2) {
      insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 1, suppkey: 10, late: 1, note: None })?;
      inner_cnt += 1;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let inner_ty = lineitem_ty(false);
    let scan_page_cnt = inner_cnt.div_ceil(SCAN_PAGE_ROW_CNT);
    let mut outer: Vec<DataRow> = (1..=2600_i64).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    outer.push(vec![OwnedDatum::Null]);
    let expected: Vec<DataRow> = (1..=2600_i64).step_by(2).map(|k| vec![OwnedDatum::Int8(k)]).collect();

    // Single batch switches before issuing any prefix probe RPC.
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
      outer_row_li: outer.clone(), outer_ty: vec![SqlType::Int8], inner_ty: inner_ty.clone(),
      outer_batch: 3000, work_mem: LARGE_WORK_MEM,
    }).await?;
    assert_eq!(rows, expected);
    assert_eq!(scans, scan_page_cnt);

    // Multi-batch crosses 2048 on batch 5: batches 1..=4 use prefix probes (2048 RPCs),
    // batch 5 runs one paginated inner scan, and batch 6 performs 0 RPCs.
    for key in 2601..=3500_i64 {
      outer.push(vec![OwnedDatum::Int8(key)]);
    }
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
      outer_row_li: outer, outer_ty: vec![SqlType::Int8], inner_ty,
      outer_batch: 512, work_mem: LARGE_WORK_MEM,
    }).await?;
    assert_eq!(rows, expected);
    assert_eq!(scans, 2048 + scan_page_cnt);
    Ok(())
  })
}

#[test]
fn q21_dual_exists_and_mixed_sibling_switch_accurately() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    let mut inner_cnt = 0_u64;
    for key in 1..=2500_i64 {
      insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 1, suppkey: 10, late: 1, note: None })?;
      inner_cnt += 1;
      if key % 3 == 0 {
        insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 2, suppkey: 20, late: 0, note: None })?;
        inner_cnt += 1;
      } else if key % 3 == 1 {
        insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 2, suppkey: 20, late: 1, note: None })?;
        inner_cnt += 1;
      }
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let inner_ty = lineitem_ty(false);
    let scan_page_cnt = inner_cnt.div_ceil(SCAN_PAGE_ROW_CNT);

    let outer: Vec<DataRow> = (1..=2500_i64).map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(10)]).collect();
    let expected: Vec<DataRow> = (1..=2500_i64).filter(|k| k % 3 == 0).map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(10)]).collect();
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_q21_dual_exists()?,
      outer_row_li: outer, outer_ty: vec![SqlType::Int8, SqlType::Int8], inner_ty: inner_ty.clone(),
      outer_batch: 2600, work_mem: LARGE_WORK_MEM,
    }).await?;
    assert_eq!(rows, expected);
    assert_eq!(scans, scan_page_cnt * 2);

    // Mixed sibling state: plan 0 switches to HashExists while plan 1 stays on PkExistsProbe.
    let mixed: Vec<DataRow> = (1..=2500_i64).map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(10), OwnedDatum::Int8(3)]).collect();
    let (rows, scans) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_mixed_dual_exists()?,
      outer_row_li: mixed.clone(), outer_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8], inner_ty,
      outer_batch: 2600, work_mem: LARGE_WORK_MEM,
    }).await?;
    assert_eq!(rows, mixed);
    assert_eq!(scans, scan_page_cnt + 1);
    Ok(())
  })
}

#[test]
fn prefix_probe_falls_back_gracefully_when_hash_build_exceeds_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = lineitem_meta(true);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let big_note = "x".repeat(20 * 1024);
    let mut txn = open_txn(&cluster).await?;
    for key in 1..=500_i64 {
      insert_lineitem(&store, &mut txn, LineitemRow { orderkey: key, linenumber: 1, suppkey: 10, late: 1, note: Some(&big_note) })?;
    }
    txn.commit().await?;
    let txn = Rc::new(Mutex::new(open_txn(&cluster).await?));
    let outer: Vec<DataRow> = (1..=2200_i64).map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text("other".into())]).collect();
    let expected: Vec<DataRow> = (1..=500_i64).map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text("other".into())]).collect();
    let (rows, _) = run_prefix_case(&cluster, &meta, &txn, PrefixCase {
      plan: build_ne_exists(SqlType::Int8, SqlType::Int8, SqlType::Text, 5, 4, false)?,
      outer_row_li: outer,
      outer_ty: vec![SqlType::Int8, SqlType::Text],
      inner_ty: lineitem_ty(true),
      outer_batch: 700,
      work_mem: MIN_ADAPTIVE_WORK_MEM,
    }).await?;
    assert_eq!(rows, expected);
    Ok(())
  })
}
