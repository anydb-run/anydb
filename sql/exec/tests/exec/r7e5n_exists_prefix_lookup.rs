//! r7e5n: correlated `EXISTS` probes a primary-key prefix instead of scanning the inner table.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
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
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

type InnerScanPart = (TableStore, Vec<ColId>, Option<Predicate>);

const OUTER_TABLE_ID: u64 = 401;
const INNER_TABLE_ID: u64 = 402;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn lineitem_meta(with_pk: bool) -> TableMeta {
  let mut meta = TableMeta {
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
      ColumnMeta::new(ColId::new(3), "l_quantity", SqlType::Int8),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  if with_pk {
    meta.constraint_li.push(ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "lineitem_pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1), ColId::new(2)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    });
  } else {
    meta.constraint_li.push(ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "lineitem_pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(2), ColId::new(3)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    });
  }
  meta
}

fn insert_lineitem(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  orderkey: i64,
  linenumber: i32,
  quantity: i64,
) -> TestResult {
  let val_li = [
    OwnedDatum::Int8(orderkey),
    OwnedDatum::Int4(linenumber),
    OwnedDatum::Int8(quantity),
  ];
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
      let chunk_exec = ChunkRowsExec::new(
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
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
        self.txn.clone(),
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

fn compile_prefix_exists(
  meta: TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  outer_rows: Vec<DataRow>,
  outer_batch: usize,
  local_floor: Option<i64>,
  residual_outer_col: Option<u32>,
) -> Result<PhysExec<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, 3)?;
  let inner_k = col(&mut plan, 0, SqlType::Int8)?;
  let outer_k = outer_expr(&mut plan, 0, SqlType::Int8)?;
  let corr_eq = binary(&mut plan, BinaryOp::Eq, inner_k, outer_k)?;
  let mut pred = corr_eq;
  if let Some(floor) = local_floor {
    let inner_q = col(&mut plan, 2, SqlType::Int8)?;
    let floor = lit_i8(&mut plan, floor)?;
    let local = binary(&mut plan, BinaryOp::Gt, inner_q, floor)?;
    pred = and(&mut plan, pred, local)?;
  }
  if let Some(outer_col) = residual_outer_col {
    let inner_q = col(&mut plan, 2, SqlType::Int8)?;
    let outer_limit = outer_expr(&mut plan, outer_col, SqlType::Int8)?;
    let residual = binary(&mut plan, BinaryOp::Lt, inner_q, outer_limit)?;
    pred = and(&mut plan, pred, residual)?;
  }
  let inner_root = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred,
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: exists_expr,
  })?;
  plan.root = root;
  plan.output_li = [SqlType::Int8, SqlType::Int8, SqlType::Int8]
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
  Ok(compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(
    plan_rc, leaf,
  )?)
}

async fn drain_exec(exec: &mut PhysExec<ScopedMemKvStore>) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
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
fn prefix_exists_handles_residual_local_filter_nulls_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(true);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for (orderkey, linenumber, quantity) in [
      (100_i64, 1, 4),
      (100, 2, 8),
      (100, 3, 20),
      (200, 1, 7),
      (200, 2, 9),
      (200, 3, 9),
      (300, 1, 4),
    ] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, quantity)?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let outer_rows = vec![
      vec![int(100), int(10), int(1)],
      vec![int(100), int(5), int(2)],
      vec![int(200), int(100), int(3)],
      vec![int(300), int(100), int(4)],
      vec![int(400), int(100), int(5)],
      vec![OwnedDatum::Null, int(100), int(6)],
      vec![int(100), int(100), int(7)],
    ];
    let mut exec =
      compile_prefix_exists(meta, txn.handle(), outer_rows.clone(), 3, Some(5), Some(1))?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(
      rows,
      vec![
        outer_rows[0].clone(),
        outer_rows[2].clone(),
        outer_rows[6].clone(),
      ]
    );
    // The last outer batch repeats key 100 after earlier batches completed;
    // residual payloads are no longer cached across batches, so it rescans.
    assert_eq!(cluster.scan_call_cnt(), 5);
    Ok(())
  }))
}

#[test]
fn prefix_exists_local_filter_dedupes_across_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(true);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for (orderkey, linenumber, quantity) in
      [(100_i64, 1, 10), (100, 2, 4), (200, 1, 20), (200, 2, 30)]
    {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, quantity)?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let outer_rows = vec![
      vec![int(100), int(100), int(1)],
      vec![int(200), int(100), int(2)],
      vec![int(100), int(100), int(3)],
      vec![int(300), int(100), int(4)],
    ];
    let mut exec = compile_prefix_exists(meta, txn.handle(), outer_rows.clone(), 1, Some(5), None)?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(
      rows,
      vec![
        outer_rows[0].clone(),
        outer_rows[1].clone(),
        outer_rows[2].clone(),
      ]
    );
    assert_eq!(cluster.scan_call_cnt(), 3);
    Ok(())
  }))
}

#[test]
fn prefix_exists_without_pk_prefix_falls_back_to_single_inner_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    insert_lineitem(&store, &mut txn, 100, 1, 10)?;
    insert_lineitem(&store, &mut txn, 200, 1, 20)?;
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let outer_rows = vec![
      vec![int(100), int(100), int(1)],
      vec![int(300), int(100), int(2)],
    ];
    let mut exec = compile_prefix_exists(meta, txn.handle(), outer_rows.clone(), 2, None, None)?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(rows, vec![outer_rows[0].clone()]);
    assert_eq!(cluster.scan_call_cnt(), 1);
    Ok(())
  }))
}

#[test]
fn prefix_exists_large_batch_batches_prefix_probes_without_inner_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(true);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    insert_lineitem(&store, &mut txn, 1, 1, 10)?;
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let row_cnt = 260;
    let outer_rows: Vec<DataRow> = (1..=row_cnt)
      .map(|key| {
        vec![
          int(i64::try_from(key).unwrap_or(i64::MAX)),
          int(100),
          int(1),
        ]
      })
      .collect();
    let first_row = outer_rows[0].clone();
    let mut exec = compile_prefix_exists(meta, txn.handle(), outer_rows, row_cnt, None, None)?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(rows, vec![first_row]);
    assert_eq!(
      cluster.scan_call_cnt(),
      u64::try_from(row_cnt).unwrap_or(u64::MAX)
    );
    Ok(())
  }))
}
