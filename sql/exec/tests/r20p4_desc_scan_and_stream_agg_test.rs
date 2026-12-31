//! Tests for `r20p4`: mixed-direction `StreamAgg` execution (`O(1)` memory)
//! and redundant outer `Sort` elimination.

#![recursion_limit = "256"]

use core::num::NonZeroU32;
use std::{
  cell::{Cell, RefCell},
  error,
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
  ExecContext, ExecutorMeta, IndexLookUpExec, LeafBuilder, PhysExec, ScanExec, TableScanExec,
  compile,
};
use anydb_expr::ExprNode;
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, IndexMergeBranch, IndexMergePlan, OutputCol, PlanId,
  PlanIr, PlanNode, PlanRef, ScanNode,
  ir::{ScanOrder, SortKey},
  opt::order::index_order_li,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type CompiledLeaf = (PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>);
type SortCaseOut = (bool, Vec<Vec<OwnedDatum>>, usize);

struct NoDefaultLeaf;

impl LeafBuilder<ScopedMemKvStore> for NoDefaultLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(None)
  }
}

#[test]
fn compile_uses_stream_agg_over_mixed_dir_sort_and_elides_outer_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let i8_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    };
    let rows = [(1i64, 10i64), (1, 20), (1, 10), (2, 5), (2, 5)];
    let r_start = u32::try_from(plan.expr_ref_li.len())?;
    for &(a, b) in &rows {
      let ea = plan.push_expr(ExprNode::Int8(a), i8_ty)?;
      let eb = plan.push_expr(ExprNode::Int8(b), i8_ty)?;
      plan.push_expr_ref(ea)?;
      plan.push_expr_ref(eb)?;
    }
    let r_end = u32::try_from(plan.expr_ref_li.len())?;
    let values = plan.push_node(PlanNode::Values(anydb_plan::ValuesNode {
      item_li: r_start..r_end,
      col_len: 2,
    }))?;
    let c0 = plan.push_expr(ExprNode::Column(0), i8_ty)?;
    let c1 = plan.push_expr(ExprNode::Column(1), i8_ty)?;
    let s_in = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr: c0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    })?;
    plan.push_sort_key(SortKey {
      expr: c1,
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    })?;
    let inner_keys = plan.sort_range_tail(s_in)?;
    let inner_sort = plan.push_node(PlanNode::Sort {
      input: values,
      key_li: inner_keys,
    })?;

    // Outer redundant Sort(c0 ASC) above Sort(c0 ASC, c1 DESC) is eliminated at compile time.
    let s_out = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr: c0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    })?;
    let outer_keys = plan.sort_range_tail(s_out)?;
    let outer_sort = plan.push_node(PlanNode::Sort {
      input: inner_sort,
      key_li: outer_keys,
    })?;
    let mut sort_plan = plan.clone();
    sort_plan.root = outer_sort;
    sort_plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: false,
        hidden: false,
      },
      OutputCol {
        name_id: 1,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: false,
        hidden: false,
      },
    ];
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      &sort_plan,
      Rc::new(RefCell::new(NoDefaultLeaf)),
    )?;
    assert!(matches!(exec, PhysExec::Sort(_)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut sorted_got = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      sorted_got.extend(chunk.row_iter());
    }
    assert_eq!(
      sorted_got,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
      ]
    );
    // Aggregate(GROUP BY c0, c1, COUNT(*)) above Sort(c0 ASC, c1 DESC) uses streaming O(1) mode.
    let g_start = u32::try_from(plan.expr_ref_li.len())?;
    plan.push_expr_ref(c0)?;
    plan.push_expr_ref(c1)?;
    let g_end = u32::try_from(plan.expr_ref_li.len())?;
    let item_idx = u32::try_from(plan.agg_item_li.len())?;
    plan.agg_item_li.push(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    });
    let a_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(item_idx);
    let a_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner_sort,
      group_li: g_start..g_end,
      agg_li: a_start..a_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    plan.root = agg;
    let mut agg_exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      &plan,
      Rc::new(RefCell::new(NoDefaultLeaf)),
    )?;
    assert!(matches!(agg_exec, PhysExec::Aggregate(_)));
    assert_eq!(agg_exec.name(), "StreamAgg");
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut got = Vec::new();
    while let Some(chunk) = agg_exec.next_chunk(&mut ctx).await? {
      got.extend(chunk.row_iter());
    }
    assert_eq!(
      got,
      vec![
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(20),
          OwnedDatum::Int8(1)
        ],
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(10),
          OwnedDatum::Int8(2)
        ],
        vec![
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(5),
          OwnedDatum::Int8(2)
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn sec_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(10),
    name: "sec".into(),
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
      ColumnMeta::new(ColId::new(2), "k1", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "k2", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "sec_pkey".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![sec_index()],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn sec_index() -> IndexMeta {
  IndexMeta::new(
    IndexId::new(1),
    "idx_k1_k2",
    FIRST_USER_OID + 2,
    vec![ColId::new(2), ColId::new(3)],
  )
}

async fn seed_sec(
  cluster: &MockKvCluster,
  meta: &TableMeta,
) -> Result<SqlTxnOwner<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for (id, k1, k2) in [
    (1_i64, 2_i64, 20_i64),
    (2, 1, 10),
    (3, 2, 10),
    (4, 1, 20),
    (5, 2, 20),
  ] {
    store.insert(
      &mut txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Int8(k1)),
        (ColId::new(3), OwnedDatum::Int8(k2)),
      ],
    )?;
  }
  txn.commit().await?;
  let read = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  Ok(SqlTxnOwner::new(read))
}

#[derive(Clone, Copy)]
enum LeafSource {
  Table,
  Index { reverse: bool },
}

struct CountingLeaf {
  scan_id: PlanId,
  meta: TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  calls: Rc<Cell<usize>>,
  source: LeafSource,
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
    let projection = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let exec = match self.source {
      LeafSource::Table => ScanExec::Table(TableScanExec::new(
        store,
        self.txn.clone(),
        projection,
        out_ty,
      )),
      LeafSource::Index { reverse } => {
        let index = self.meta.index_li.first().cloned().expect("test index");
        ScanExec::IndexLookUp(
          IndexLookUpExec::from_index(store, self.txn.clone(), index, projection, out_ty)?
            .with_reverse(reverse),
        )
      }
    };
    Ok(Some(Box::new(PhysExec::Scan(Box::new(exec)))))
  }
}

fn compile_leaf(
  plan: PlanIr,
  scan: PlanId,
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  source: LeafSource,
) -> Result<CompiledLeaf, Box<dyn error::Error>> {
  let calls = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(CountingLeaf {
    scan_id: scan,
    meta: meta.clone(),
    txn,
    calls: Rc::clone(&calls),
    source,
  }));
  let exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
  Ok((exec, calls))
}

fn run_rows(
  rt: &MockRuntime,
  exec: &mut PhysExec<ScopedMemKvStore>,
) -> Result<Vec<Vec<OwnedDatum>>, Box<dyn error::Error>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  rt.block_on(Box::pin(async {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>(out)
  }))
}

fn push_values(plan: &mut PlanIr, rows: &[(i64, i64)]) -> Result<PlanId, Box<dyn error::Error>> {
  let i8_ty = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let start = u32::try_from(plan.expr_ref_li.len())?;
  for &(a, b) in rows {
    let ea = plan.push_expr(ExprNode::Int8(a), i8_ty)?;
    let eb = plan.push_expr(ExprNode::Int8(b), i8_ty)?;
    plan.push_expr_ref(ea)?;
    plan.push_expr_ref(eb)?;
  }
  let end = u32::try_from(plan.expr_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Values(anydb_plan::ValuesNode {
    item_li: start..end,
    col_len: 2,
  }))?)
}

fn push_sec_scan(
  plan: &mut PlanIr,
  meta: &TableMeta,
  order_li: Vec<ScanOrder>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3)]);
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 0,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?)
}

fn push_sort(
  plan: &mut PlanIr,
  input: PlanId,
  keys: &[(u32, SortDir, NullOrder)],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_sort_key();
  for &(slot, dir, null_order) in keys {
    let expr = plan.push_expr(
      ExprNode::Column(slot),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: true,
      },
    )?;
    plan.push_sort_key(SortKey {
      expr,
      dir,
      null_order,
    })?;
  }
  let key_li = plan.sort_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Sort { input, key_li })?)
}

fn push_count_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_slots: &[u32],
) -> Result<PlanId, Box<dyn error::Error>> {
  let g_start = u32::try_from(plan.expr_ref_li.len())?;
  for &slot in group_slots {
    let expr = plan.push_expr(
      ExprNode::Column(slot),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: true,
      },
    )?;
    plan.push_expr_ref(expr)?;
  }
  let g_end = u32::try_from(plan.expr_ref_li.len())?;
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
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li: g_start..g_end,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

fn sec_merge_plan(meta: &TableMeta) -> Result<IndexMergePlan, Box<dyn error::Error>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let index = meta
    .index_li
    .first()
    .cloned()
    .ok_or("expected test index")?;
  Ok(IndexMergePlan {
    table_id: meta.table_id,
    branch_li: vec![
      IndexMergeBranch {
        index_id: Some(index.index_id),
        key_col_li: vec![ColId::new(2), ColId::new(3)],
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
    estimated_row_cnt: 5.0,
    estimated_cost: 1.0,
  })
}

fn i8_row(v: &[i64]) -> Vec<OwnedDatum> {
  v.iter().map(|&x| OwnedDatum::Int8(x)).collect()
}

fn i8_rows(rows: &[&[i64]]) -> Vec<Vec<OwnedDatum>> {
  rows.iter().map(|row| i8_row(row)).collect()
}

fn sec_row_rows(rows: &[(i64, i64, i64)]) -> Vec<Vec<OwnedDatum>> {
  rows
    .iter()
    .map(|&(id, k1, k2)| {
      vec![
        OwnedDatum::Int8(id),
        OwnedDatum::Int8(k1),
        OwnedDatum::Int8(k2),
      ]
    })
    .collect()
}

#[test]
fn mixed_direction_scan_does_not_elide_outer_ascending_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  let rows = [(1_i64, 20_i64), (1, 10), (1, 10), (2, 5), (2, 5)];
  let mut plan = PlanIr::new();
  let values = push_values(&mut plan, &rows)?;
  let inner = push_sort(
    &mut plan,
    values,
    &[
      (0, SortDir::Asc, NullOrder::First),
      (1, SortDir::Desc, NullOrder::Last),
    ],
  )?;
  let outer = push_sort(
    &mut plan,
    inner,
    &[
      (0, SortDir::Asc, NullOrder::First),
      (1, SortDir::Asc, NullOrder::First),
    ],
  )?;
  plan.root = outer;
  let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
    &plan,
    Rc::new(RefCell::new(NoDefaultLeaf)),
  )?;
  assert!(matches!(exec, PhysExec::Sort(_)));
  let got = run_rows(&rt, &mut exec)?;
  assert_eq!(
    got,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
    ]
  );
  Ok(())
}

#[test]
fn secondary_index_sort_elision_follows_scan_direction() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = sec_meta();
  let index = sec_index();
  let txn = rt.block_on(Box::pin(seed_sec(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let forward = sec_row_rows(&[(2, 1, 10), (4, 1, 20), (3, 2, 10), (1, 2, 20), (5, 2, 20)]);
  let reverse = sec_row_rows(&[(5, 2, 20), (1, 2, 20), (3, 2, 10), (4, 1, 20), (2, 1, 10)]);
  let run_case = |keys: &[(u32, SortDir, NullOrder)],
                  source: LeafSource|
   -> Result<SortCaseOut, Box<dyn error::Error>> {
    let mut plan = PlanIr::new();
    let scan = push_sec_scan(&mut plan, &meta, order_li.clone())?;
    let sort = push_sort(&mut plan, scan, keys)?;
    plan.root = sort;
    let (mut exec, calls) = compile_leaf(plan, scan, &meta, txn.handle(), source)?;
    let is_sort = matches!(exec, PhysExec::Sort(_));
    let rows = run_rows(&rt, &mut exec)?;
    Ok((is_sort, rows, calls.get()))
  };
  let (is_sort, rows, calls) = run_case(
    &[
      (1, SortDir::Asc, NullOrder::First),
      (2, SortDir::Asc, NullOrder::First),
    ],
    LeafSource::Index { reverse: false },
  )?;
  assert!(!is_sort);
  assert_eq!(rows, forward);
  assert_eq!(calls, 1);
  let (is_sort, rows, calls) = run_case(
    &[
      (1, SortDir::Desc, NullOrder::Last),
      (2, SortDir::Desc, NullOrder::Last),
    ],
    LeafSource::Index { reverse: true },
  )?;
  assert!(!is_sort);
  assert_eq!(rows, reverse);
  assert_eq!(calls, 1);
  let (is_sort, rows, calls) = run_case(
    &[(1, SortDir::Desc, NullOrder::Last)],
    LeafSource::Index { reverse: false },
  )?;
  assert!(is_sort);
  assert_eq!(calls, 1);
  let k1_seq: Vec<OwnedDatum> = rows.iter().map(|row| row[1].clone()).collect();
  assert_eq!(
    k1_seq,
    vec![
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(1),
    ]
  );
  Ok(())
}

#[test]
fn secondary_index_stream_agg_covers_mixed_and_reverse_order() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = sec_meta();
  let index = sec_index();
  let txn = rt.block_on(Box::pin(seed_sec(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let mut plan = PlanIr::new();
  let scan = push_sec_scan(&mut plan, &meta, order_li.clone())?;
  let agg = push_count_agg(&mut plan, scan, &[1, 2])?;
  plan.root = agg;
  let (mut exec, calls) = compile_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafSource::Index { reverse: false },
  )?;
  assert_eq!(exec.name(), "StreamAgg");
  assert_eq!(calls.get(), 1);
  let rows = run_rows(&rt, &mut exec)?;
  assert_eq!(
    rows,
    i8_rows(&[&[1, 10, 1], &[1, 20, 1], &[2, 10, 1], &[2, 20, 2],])
  );
  let mut plan = PlanIr::new();
  let scan = push_sec_scan(&mut plan, &meta, order_li)?;
  let agg = push_count_agg(&mut plan, scan, &[2, 1])?;
  plan.root = agg;
  let (mut exec, calls) = compile_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafSource::Index { reverse: true },
  )?;
  assert_eq!(exec.name(), "StreamAgg");
  assert_eq!(calls.get(), 1);
  let rows = run_rows(&rt, &mut exec)?;
  assert_eq!(
    rows,
    i8_rows(&[&[20, 2, 2], &[10, 2, 1], &[20, 1, 1], &[10, 1, 1],])
  );
  Ok(())
}

#[test]
fn sort_above_stream_agg_reuses_single_leaf_build() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = sec_meta();
  let index = sec_index();
  let txn = rt.block_on(Box::pin(seed_sec(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let mut plan = PlanIr::new();
  let scan = push_sec_scan(&mut plan, &meta, order_li)?;
  let agg = push_count_agg(&mut plan, scan, &[1])?;
  let sort = push_sort(&mut plan, agg, &[(0, SortDir::Asc, NullOrder::First)])?;
  plan.root = sort;
  let (mut exec, calls) = compile_leaf(
    plan,
    scan,
    &meta,
    txn.handle(),
    LeafSource::Index { reverse: false },
  )?;
  assert!(matches!(exec, PhysExec::Aggregate(_)));
  assert_eq!(exec.name(), "StreamAgg");
  assert_eq!(calls.get(), 1);
  let rows = run_rows(&rt, &mut exec)?;
  assert_eq!(
    rows,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(3)],
    ]
  );
  Ok(())
}

#[test]
fn index_merge_scan_blocks_sort_elision_and_stream_agg() -> TestResult {
  let rt = MockRuntime::new()?;
  let cluster = MockKvCluster::new();
  let meta = sec_meta();
  let index = sec_index();
  let txn = rt.block_on(Box::pin(seed_sec(&cluster, &meta)))?;
  let order_li = index_order_li(&meta, &index);
  let merge = sec_merge_plan(&meta)?;
  let mut plan = PlanIr::new();
  let scan = push_sec_scan(&mut plan, &meta, order_li.clone())?;
  plan.push_index_merge(scan, merge.clone());
  let sort = push_sort(&mut plan, scan, &[(1, SortDir::Asc, NullOrder::First)])?;
  plan.root = sort;
  let (mut exec, calls) = compile_leaf(plan, scan, &meta, txn.handle(), LeafSource::Table)?;
  assert!(matches!(exec, PhysExec::Sort(_)));
  assert_eq!(calls.get(), 1);
  let rows = run_rows(&rt, &mut exec)?;
  assert_eq!(rows.len(), 5);
  let k1_seq: Vec<OwnedDatum> = rows.iter().map(|row| row[1].clone()).collect();
  assert_eq!(
    k1_seq,
    vec![
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(2),
    ]
  );
  let mut plan = PlanIr::new();
  let scan = push_sec_scan(&mut plan, &meta, order_li)?;
  plan.push_index_merge(scan, merge);
  let agg = push_count_agg(&mut plan, scan, &[1])?;
  plan.root = agg;
  let (mut exec, calls) = compile_leaf(plan, scan, &meta, txn.handle(), LeafSource::Table)?;
  assert_eq!(exec.name(), "Aggregate");
  assert_eq!(calls.get(), 1);
  let mut rows = run_rows(&rt, &mut exec)?;
  rows.sort_by_key(|row| match &row[0] {
    OwnedDatum::Int8(v) => *v,
    _ => i64::MAX,
  });
  assert_eq!(
    rows,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(3)],
    ]
  );
  Ok(())
}

#[test]
fn values_under_aggregate_stays_hash_aggregate() -> TestResult {
  let mut plan = PlanIr::new();
  let values = push_values(&mut plan, &[(1, 10), (1, 20), (2, 5)])?;
  let agg = push_count_agg(&mut plan, values, &[0])?;
  plan.root = agg;
  let exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
    &plan,
    Rc::new(RefCell::new(NoDefaultLeaf)),
  )?;
  assert!(matches!(exec, PhysExec::Aggregate(_)));
  assert_eq!(exec.name(), "Aggregate");
  Ok(())
}
