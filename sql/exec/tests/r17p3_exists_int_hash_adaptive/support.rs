//! Fixtures, mock leaf builders, and IR builders for `r17p3_exists_int_hash_adaptive_test`.

use core::num::NonZeroU32;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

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
  TableScanExec, compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, SubqueryKind,
  SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio_sync::Mutex;

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;
type InnerScanPart = (TableStore, Vec<ColId>, Option<Predicate>);

pub(super) const OUTER_TABLE_ID: u64 = 1701;
pub(super) const INNER_TABLE_ID: u64 = 1702;
pub(super) const SWITCH_KEY_THRESHOLD: i64 = 2048;
pub(super) const MIN_ADAPTIVE_WORK_MEM: usize = 8 * 1024 * 1024;
pub(super) const LARGE_WORK_MEM: usize = 16 * 1024 * 1024;
/// Rows fetched per `TableScanExec` KV scan page (`DEFAULT_CHUNK_ROW_CNT`).
pub(super) const SCAN_PAGE_ROW_CNT: u64 = 1024;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

pub(super) fn lineitem_ty(with_note: bool) -> Vec<SqlType> {
  let mut ty_li = vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Int8];
  if with_note {
    ty_li.push(SqlType::Text);
  }
  ty_li
}

pub(super) fn lineitem_meta(with_note: bool) -> TableMeta {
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

pub(super) struct LineitemRow<'a> {
  pub(super) orderkey: i64,
  pub(super) linenumber: i32,
  pub(super) suppkey: i64,
  pub(super) late: i64,
  pub(super) note: Option<&'a str>,
}

pub(super) fn insert_lineitem(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  row: LineitemRow<'_>,
) -> TestResult {
  let ok = OwnedDatum::Int8(row.orderkey);
  let ln = OwnedDatum::Int4(row.linenumber);
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &[&ok, &ln])?
    .ok_or(ExecError::Invalid("invalid lineitem key"))?;
  let mut col_li = vec![
    (ColId::new(1), ok),
    (ColId::new(2), ln),
    (ColId::new(3), OwnedDatum::Int8(row.suppkey)),
    (ColId::new(4), OwnedDatum::Int8(row.late)),
  ];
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

pub(super) struct MemLeaf {
  pub(super) outer_row_li: Vec<DataRow>,
  pub(super) inner_row_li: Vec<DataRow>,
  pub(super) outer_ty: Vec<SqlType>,
  pub(super) inner_ty: Vec<SqlType>,
  pub(super) outer_batch: usize,
  pub(super) inner_pull_cnt: Rc<Cell<usize>>,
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
  txn: Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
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
      let mut ts = TableScanExec::new(
        store,
        Rc::clone(&self.txn),
        projection,
        self.inner_ty.clone(),
      );
      if let Some(pred) = residual {
        ts = ts.with_residual(pred);
      }
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        ts,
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

fn finish_filter(
  plan: &mut PlanIr,
  outer: PlanId,
  pred: ExprId,
  ty_li: &[SqlType],
) -> ExecResult<()> {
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

pub(super) fn build_plain_exists(
  ik_ty: SqlType,
  ok_ty: SqlType,
  inner_cols: usize,
  neg: bool,
) -> ExecResult<PlanIr> {
  let mut p = PlanIr::default();
  let o = push_scan(&mut p, OUTER_TABLE_ID, 1)?;
  let i = push_scan(&mut p, INNER_TABLE_ID, inner_cols)?;
  let ik = col(&mut p, 0, ik_ty)?;
  let ok = outer_ref(&mut p, 0, ok_ty)?;
  let eq_p = bin(&mut p, BinaryOp::Eq, ik, ok)?;
  let inner = p.push_node(PlanNode::Filter {
    input: i,
    pred: eq_p,
  })?;
  let pred = push_exists(&mut p, inner, neg)?;
  finish_filter(&mut p, o, pred, &[ok_ty])?;
  Ok(p)
}

pub(super) fn build_ne_exists(
  ik_ty: SqlType,
  ok_ty: SqlType,
  v_ty: SqlType,
  inner_cols: usize,
  v_slot: u32,
  neg: bool,
) -> ExecResult<PlanIr> {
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
  let inner = p.push_node(PlanNode::Filter {
    input: i,
    pred: both,
  })?;
  let pred = push_exists(&mut p, inner, neg)?;
  finish_filter(&mut p, o, pred, &[ok_ty, v_ty])?;
  Ok(p)
}

pub(super) fn build_q21_dual_exists() -> ExecResult<PlanIr> {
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

pub(super) fn build_mixed_dual_exists() -> ExecResult<PlanIr> {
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
  finish_filter(
    &mut p,
    o,
    pred,
    &[SqlType::Int8, SqlType::Int8, SqlType::Int8],
  )?;
  Ok(p)
}

pub(super) async fn open_txn(
  cluster: &MockKvCluster,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

pub(super) async fn drain_mem(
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

pub(super) struct PrefixCase {
  pub(super) plan: PlanIr,
  pub(super) outer_row_li: Vec<DataRow>,
  pub(super) outer_ty: Vec<SqlType>,
  pub(super) inner_ty: Vec<SqlType>,
  pub(super) outer_batch: usize,
  pub(super) work_mem: usize,
}

pub(super) async fn run_prefix_case(
  cluster: &MockKvCluster,
  meta: &TableMeta,
  txn: &Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
  case: PrefixCase,
) -> Result<(Vec<DataRow>, u64), Box<dyn error::Error>> {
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
  let mut exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan_rc, leaf)?;
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_work_mem(case.work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok((out, cluster.scan_call_cnt() - before))
}
