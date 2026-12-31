#![recursion_limit = "256"]

//! r18p1 executor tests: `StreamAgg` O(1) memory, cross-batch group
//! boundaries, NULL grouping, `reset()`, and compiler physical-order selection.

use std::{
  cell::{Cell, RefCell},
  error,
  num::NonZeroU32,
  rc::Rc,
};

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyRange, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, ChunkRowsExec, DataRow, ExecContext, ExecutorMeta, IndexLookUpExec,
  LeafBuilder, PhysExec, RowChunkSource, ScanExec, TableScanExec, ValuesExec, compile_rc_as,
  encode_pk_handle_ordered,
};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, IndexMergeBranch, IndexMergePlan, PlanId, PlanIr,
  PlanNode, PlanRef, ScanNode, SortKey,
  ir::ScanOrder,
  opt::order::{index_order_li, pk_scan_order},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type CompiledLeaf = (PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>);

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn agg_spec(func: AggFunc, col: Option<usize>) -> AggSpec {
  AggSpec {
    func,
    arg: col.map(anydb_exec::ScalarExpr::Col),
    delim: None,
    distinct: false,
    filter: None,
    order_li: Vec::new(),
    within_group_dir: None,
    partial: None,
  }
}

struct MultiChunkSource {
  chunks: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl RowChunkSource for MultiChunkSource {
  fn next_chunk(&mut self) -> anydb_exec::Result<Option<Vec<DataRow>>> {
    if self.cursor >= self.chunks.len() {
      return Ok(None);
    }
    let chunk = self.chunks[self.cursor].clone();
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(chunk))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

fn run_agg_exec(
  exec: AggregateExec<ScopedMemKvStore>,
  work_mem: usize,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let exec = PhysExec::Aggregate(Box::new(exec.with_work_mem(work_mem)));
  run_phys(exec, work_mem)
}

fn run_phys<B: KvStore + 'static>(
  mut exec: PhysExec<B>,
  work_mem: usize,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, B>::new_in(TimeoutBudget::empty()).with_work_mem(work_mem);
  rt.block_on(Box::pin(async move {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>(out)
  }))
}

#[test]
fn stream_agg_handles_cross_batch_nulls_empty_and_reset() -> TestResult {
  let in_ty = vec![SqlType::Int8, SqlType::Int4];
  let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];

  // NULL group and key=1 each span multiple chunks with an empty chunk interleaved.
  let chunks = vec![
    vec![vec![OwnedDatum::Null, OwnedDatum::Int4(10)]],
    Vec::new(),
    vec![
      vec![OwnedDatum::Null, OwnedDatum::Int4(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(3)],
    ],
    vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int4(4)]],
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(5)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int4(9)],
    ],
  ];
  let flat_rows: Vec<DataRow> = chunks.iter().flatten().cloned().collect();

  let stream_rows = run_agg_exec(
    AggregateExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        ChunkRowsExec::new(
          in_ty.clone(),
          Box::new(MultiChunkSource { chunks, cursor: 0 }),
        ),
      )))),
      vec![0],
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      out_ty.clone(),
    )
    .with_streamed(true),
    64,
  )?;
  let mut hash_rows = run_agg_exec(
    AggregateExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(in_ty.clone(), flat_rows))),
      vec![0],
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      out_ty.clone(),
    ),
    1024 * 1024,
  )?;
  hash_rows.sort_by_key(|row| match row[0] {
    OwnedDatum::Int8(v) => Some(v),
    _ => None,
  });
  assert_eq!(stream_rows, hash_rows);
  assert_eq!(
    stream_rows,
    vec![
      vec![OwnedDatum::Null, OwnedDatum::Int8(2), OwnedDatum::Int8(30)],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(12)
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(9)
      ],
    ]
  );

  // NULL group at the end.
  let rows_null_last = vec![
    vec![OwnedDatum::Int8(10), OwnedDatum::Int4(1)],
    vec![OwnedDatum::Int8(10), OwnedDatum::Int4(2)],
    vec![OwnedDatum::Null, OwnedDatum::Int4(7)],
  ];
  let out_last = run_agg_exec(
    AggregateExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        in_ty.clone(),
        rows_null_last,
      ))),
      vec![0],
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      out_ty.clone(),
    )
    .with_streamed(true),
    64,
  )?;
  assert_eq!(
    out_last,
    vec![
      vec![
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(3)
      ],
      vec![OwnedDatum::Null, OwnedDatum::Int8(1), OwnedDatum::Int8(7)],
    ]
  );

  // Empty grouped input -> 0 rows; empty global input -> 1 row.
  let empty_grouped = run_agg_exec(
    AggregateExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(in_ty.clone(), Vec::new()))),
      vec![0],
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      out_ty.clone(),
    )
    .with_streamed(true),
    64,
  )?;
  assert!(empty_grouped.is_empty());

  let empty_global = run_agg_exec(
    AggregateExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(in_ty.clone(), Vec::new()))),
      Vec::new(),
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_streamed(true),
    64,
  )?;
  assert_eq!(
    empty_global,
    vec![vec![OwnedDatum::Int8(0), OwnedDatum::Null]]
  );

  // 5,000 groups under tiny 64-byte work_mem succeed without spilling.
  let mut many_rows = Vec::with_capacity(10_000);
  for k in 0_i64..5_000 {
    many_rows.push(vec![OwnedDatum::Int8(k), OwnedDatum::Int4(1)]);
    many_rows.push(vec![OwnedDatum::Int8(k), OwnedDatum::Int4(2)]);
  }
  let mut exec = PhysExec::Aggregate(Box::new(
    AggregateExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(in_ty, many_rows))),
      vec![0],
      Vec::new(),
      vec![
        agg_spec(AggFunc::Count, None),
        agg_spec(AggFunc::Sum, Some(1)),
      ],
      out_ty,
    )
    .with_streamed(true)
    .with_work_mem(64),
  ));
  assert_eq!(exec.name(), "StreamAgg");

  let rt = MockRuntime::new()?;
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
    .with_work_mem(64);
  let (pass1, pass2) = rt.block_on(Box::pin(async move {
    let mut pass1 = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      pass1.extend(chunk.row_iter());
    }
    exec.reset()?;
    let mut pass2 = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      pass2.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>((pass1, pass2))
  }))?;
  assert_eq!(pass1.len(), 5_000);
  assert_eq!(pass1, pass2);
  assert_eq!(
    pass1[0],
    vec![
      OwnedDatum::Int8(0),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(3)
    ]
  );
  assert_eq!(
    pass1[4_999],
    vec![
      OwnedDatum::Int8(4_999),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(3)
    ]
  );
  Ok(())
}

fn lineitem_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(10),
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
      ColumnMeta::new(ColId::new(3), "l_suppkey", SqlType::Int4),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk_lineitem".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1), ColId::new(2)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![IndexMeta::new(
      IndexId::new(1),
      "idx_lineitem_suppkey",
      FIRST_USER_OID + 3,
      vec![ColId::new(3)],
    )],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

struct TableScanLeaf {
  scan_id: PlanId,
  meta: TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  proj: Vec<ColId>,
  out_ty: Vec<SqlType>,
}

impl LeafBuilder<ScopedMemKvStore> for TableScanLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    let store =
      TableStore::new(self.meta.clone(), ColId::new(1)).map_err(anydb_exec::Error::from)?;
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      TableScanExec::new(
        store,
        self.txn.clone(),
        self.proj.clone(),
        self.out_ty.clone(),
      ),
    ))))))
  }
}

#[test]
fn compiler_selects_stream_agg_only_for_pk_prefix() -> TestResult {
  let cluster = MockKvCluster::new();
  let meta = lineitem_meta();
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let rt = MockRuntime::new()?;
  let txn = rt.block_on(Box::pin(async {
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    for (orderkey, linenum, suppkey) in [(1_i64, 1_i32, 10_i32), (1, 2, 20), (2, 1, 10)] {
      let ok = OwnedDatum::Int8(orderkey);
      let ln = OwnedDatum::Int4(linenum);
      let handle =
        encode_pk_handle_ordered(store.meta(), &[&ok, &ln])?.ok_or("invalid lineitem key")?;
      store.insert(
        &mut txn,
        &handle,
        &[
          (ColId::new(1), ok),
          (ColId::new(2), ln),
          (ColId::new(3), OwnedDatum::Int4(suppkey)),
        ],
      )?;
    }
    txn.commit().await?;
    let read_txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    Ok::<_, Box<dyn error::Error>>(read_txn)
  }))?;
  let txn = SqlTxnOwner::new(txn);
  let order = pk_scan_order(&meta, false).ok_or("expected pk order")?;

  let compile_group = |group_slot: u32,
                       group_ty: SqlType|
   -> Result<PhysExec<ScopedMemKvStore>, Box<dyn error::Error>> {
    let mut plan = PlanIr::new();
    let start = u32::try_from(plan.col_ref_li.len())?;
    plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3)]);
    let end = u32::try_from(plan.col_ref_li.len())?;
    let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: meta.table_id,
      schema_sig: 0,
      col_li: start..end,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: vec![order.clone()],
    })))?;
    let g_expr = plan.push_expr(ExprNode::Column(group_slot), ty(group_ty))?;
    let g0 = plan.push_expr_ref(g_expr)?;
    let item = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    let a0 = plan.push_agg_ref(item)?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g0..g0 + 1,
      agg_li: a0..a0 + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let plan = plan.with_root(agg);
    let leaf = Rc::new(RefCell::new(TableScanLeaf {
      scan_id: scan,
      meta: meta.clone(),
      txn: txn.handle(),
      proj: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      out_ty: vec![SqlType::Int8, SqlType::Int4, SqlType::Int4],
    }));
    Ok(compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      Rc::new(plan),
      leaf,
    )?)
  };

  // Grouping by l_orderkey (PK prefix) chooses StreamAgg.
  let stream_exec = compile_group(0, SqlType::Int8)?;
  assert_eq!(stream_exec.name(), "StreamAgg");
  let out = run_phys(stream_exec, 64)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(1)],
    ]
  );

  // Grouping by l_suppkey (not a PK prefix) stays on HashAgg ("Aggregate").
  let hash_exec = compile_group(2, SqlType::Int4)?;
  assert_eq!(hash_exec.name(), "Aggregate");
  let mut out = run_phys(hash_exec, 1024 * 1024)?;
  out.sort_by_key(|row| match row[0] {
    OwnedDatum::Int4(v) => v,
    _ => i32::MAX,
  });
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int4(10), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int4(20), OwnedDatum::Int8(1)],
    ]
  );
  Ok(())
}

#[derive(Clone, Copy)]
enum LeafKind {
  Table,
  Index { reverse: bool },
}

struct CountingLeaf {
  scan_id: PlanId,
  meta: TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  calls: Rc<Cell<usize>>,
  kind: LeafKind,
}

impl LeafBuilder<ScopedMemKvStore> for CountingLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    self.calls.set(self.calls.get() + 1);
    let store =
      TableStore::new(self.meta.clone(), ColId::new(1)).map_err(anydb_exec::Error::from)?;
    let proj = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    let out_ty = vec![SqlType::Int8, SqlType::Int4, SqlType::Int4];
    let scan = match self.kind {
      LeafKind::Table => ScanExec::Table(TableScanExec::new(store, self.txn.clone(), proj, out_ty)),
      LeafKind::Index { reverse } => {
        let index = self.meta.index_li.first().cloned().expect("test index");
        ScanExec::IndexLookUp(
          IndexLookUpExec::from_index(store, self.txn.clone(), index, proj, out_ty)?
            .with_reverse(reverse),
        )
      }
    };
    Ok(Some(Box::new(PhysExec::Scan(Box::new(scan)))))
  }
}

async fn seed_lineitem(
  cluster: &MockKvCluster,
  meta: &TableMeta,
) -> Result<SqlTxnOwner<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for (orderkey, linenum, suppkey) in [(1_i64, 1_i32, 10_i32), (1, 2, 20), (2, 1, 10)] {
    let ok = OwnedDatum::Int8(orderkey);
    let ln = OwnedDatum::Int4(linenum);
    let handle =
      encode_pk_handle_ordered(store.meta(), &[&ok, &ln])?.ok_or("invalid lineitem key")?;
    store.insert(
      &mut txn,
      &handle,
      &[
        (ColId::new(1), ok),
        (ColId::new(2), ln),
        (ColId::new(3), OwnedDatum::Int4(suppkey)),
      ],
    )?;
  }
  txn.commit().await?;
  let read = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  Ok(SqlTxnOwner::new(read))
}

fn lineitem_plan(
  meta: &TableMeta,
  order_li: Vec<ScanOrder>,
  group: (u32, SqlType),
  sort: Option<(u32, SqlType, SortDir, NullOrder)>,
) -> Result<(PlanIr, PlanId), Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3)]);
  let end = u32::try_from(plan.col_ref_li.len())?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 0,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?;
  let g_expr = plan.push_expr(ExprNode::Column(group.0), ty(group.1))?;
  let g0 = plan.push_expr_ref(g_expr)?;
  let item = plan.push_agg_item(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let a0 = plan.push_agg_ref(item)?;
  let mut root = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  if let Some((slot, sql_type, dir, null_order)) = sort {
    let expr = plan.push_expr(ExprNode::Column(slot), ty(sql_type))?;
    let key_start = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr,
      dir,
      null_order,
    })?;
    let key_li = plan.sort_range_tail(key_start)?;
    root = plan.push_node(PlanNode::Sort {
      input: root,
      key_li,
    })?;
  }
  plan.root = root;
  Ok((plan, scan))
}

fn compile_lineitem_leaf(
  plan: PlanIr,
  scan: PlanId,
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  kind: LeafKind,
) -> Result<CompiledLeaf, Box<dyn error::Error>> {
  let calls = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(CountingLeaf {
    scan_id: scan,
    meta: meta.clone(),
    txn,
    calls: Rc::clone(&calls),
    kind,
  }));
  let exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
  Ok((exec, calls))
}

#[test]
fn secondary_index_selects_stream_agg_on_prefix_only() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = lineitem_meta();
  let index = meta.index_li[0].clone();
  let txn = rt.block_on(Box::pin(seed_lineitem(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let (plan, scan) = lineitem_plan(&meta, order_li.clone(), (2, SqlType::Int4), None)?;
  let (exec, _) = compile_lineitem_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafKind::Index { reverse: false },
  )?;
  assert_eq!(exec.name(), "StreamAgg");
  let out = run_phys(exec, 1024)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int4(10), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int4(20), OwnedDatum::Int8(1)],
    ]
  );
  let (plan, scan) = lineitem_plan(&meta, order_li.clone(), (2, SqlType::Int4), None)?;
  let (exec, _) = compile_lineitem_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafKind::Index { reverse: true },
  )?;
  assert_eq!(exec.name(), "StreamAgg");
  let out = run_phys(exec, 1024)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int4(20), OwnedDatum::Int8(1)],
      vec![OwnedDatum::Int4(10), OwnedDatum::Int8(2)],
    ]
  );
  let (plan, scan) = lineitem_plan(&meta, order_li, (0, SqlType::Int8), None)?;
  let (exec, _) = compile_lineitem_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafKind::Index { reverse: false },
  )?;
  assert_eq!(exec.name(), "Aggregate");
  let mut out = run_phys(exec, 1024 * 1024)?;
  out.sort_by_key(|row| match &row[0] {
    OwnedDatum::Int8(v) => *v,
    _ => i64::MAX,
  });
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(1)],
    ]
  );
  Ok(())
}

#[test]
fn secondary_index_sort_above_stream_agg_reuses_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = lineitem_meta();
  let index = meta.index_li[0].clone();
  let txn = rt.block_on(Box::pin(seed_lineitem(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let sort = Some((0, SqlType::Int4, SortDir::Asc, NullOrder::First));
  let (plan, scan) = lineitem_plan(&meta, order_li, (2, SqlType::Int4), sort)?;
  let (exec, calls) = compile_lineitem_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafKind::Index { reverse: false },
  )?;
  assert_eq!(exec.name(), "StreamAgg");
  assert_eq!(calls.get(), 1);
  let out = run_phys(exec, 1024)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int4(10), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int4(20), OwnedDatum::Int8(1)],
    ]
  );
  Ok(())
}

#[test]
fn index_merge_scan_falls_back_to_aggregate_with_single_leaf_build() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = lineitem_meta();
  let index = meta.index_li[0].clone();
  let txn = rt.block_on(Box::pin(seed_lineitem(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let merge = IndexMergePlan {
    table_id: meta.table_id,
    branch_li: vec![
      IndexMergeBranch {
        index_id: Some(index.index_id),
        key_col_li: vec![ColId::new(3)],
        filter: None,
        range_li: vec![store.index_range(&index)?],
        selectivity: 0.5,
      },
      IndexMergeBranch {
        index_id: None,
        key_col_li: vec![ColId::new(1)],
        filter: None,
        range_li: vec![KeyRange::all()],
        selectivity: 0.5,
      },
    ],
    estimated_row_cnt: 3.0,
    estimated_cost: 1.0,
  };
  let (mut plan, scan) = lineitem_plan(&meta, order_li, (2, SqlType::Int4), None)?;
  plan.push_index_merge(scan, merge);
  let (exec, calls) = compile_lineitem_leaf(plan, scan, &meta, txn.handle(), LeafKind::Table)?;
  assert_eq!(exec.name(), "Aggregate");
  assert_eq!(calls.get(), 1);
  let mut out = run_phys(exec, 1024 * 1024)?;
  out.sort_by_key(|row| match &row[0] {
    OwnedDatum::Int4(v) => *v,
    _ => i32::MAX,
  });
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int4(10), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int4(20), OwnedDatum::Int8(1)],
    ]
  );
  Ok(())
}
