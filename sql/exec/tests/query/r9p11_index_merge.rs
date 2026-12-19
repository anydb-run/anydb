//! r9p11: empty IndexMerge branches are pruned instead of becoming full scans.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, KeyBound, KeyRange, OrgId, OwnedDatum, RoleId, SchemaId,
  SqlType, TableId, TierPolicy, TimeoutBudget, strinc,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  DataRow, ExecContext, LeafBuilder, PhysExec, Result as ExecResult, ScanExec, TableScanExec,
  compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  ExprTy, IndexMergeBranch, IndexMergePlan, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  StatsCatalog, TableSnapshot,
  opt::{ByteHistogram, ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(40),
    name: "items".into(),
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
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "b", SqlType::Int8),
      ColumnMeta::new(ColId::new(4), "tag", SqlType::Text),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero oid"),
      name: "items_pkey".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![
      IndexMeta::new(
        IndexId::new(101),
        "idx_items_a",
        FIRST_USER_OID + 2,
        vec![ColId::new(2)],
      ),
      IndexMeta::new(
        IndexId::new(102),
        "idx_items_b",
        FIRST_USER_OID + 3,
        vec![ColId::new(3)],
      ),
    ],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn b_byte_histogram() -> ByteHistogram {
  let samples: Vec<Vec<u8>> = (0..100_i64)
    .map(|i| {
      let mut buf = IndexKeyBuf::new();
      let _ = encode_key_col_into(Datum::Int8(i * 100), &mut buf);
      buf.to_vec()
    })
    .collect();
  ByteHistogram::equi_height(samples, 20)
}

fn selective_stats(table_id: TableId) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat = |ndv: u64, correlation: f64, byte_histogram: Option<ByteHistogram>| ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram,
    top_n: None,
    correlation,
    sketch: None,
  };
  stats.insert(
    table_id,
    TableStat {
      row_cnt: 100_000,
      col_li: vec![
        col_stat(100_000, 1.0, None),
        col_stat(1_000, 0.0, None),
        col_stat(1_000, 0.0, Some(b_byte_histogram())),
        ColumnStat {
          kind: SqlType::Text,
          numeric_prec: None,
          numeric_scale: None,
          ndv: 10,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
      ],
    },
  );
  stats
}

fn output_col_li() -> Vec<OutputCol> {
  vec![
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Text,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
  ]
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

struct StoreLeaf {
  meta: TableMeta,
  txn: Rc<Mutex<SqlTxn<MockTiKvClient>>>,
}

impl LeafBuilder<MockTiKvClient> for StoreLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<MockTiKvClient>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let projection: Vec<ColId> = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
      .unwrap_or(&[])
      .to_vec();
    let out_ty: Vec<SqlType> = projection
      .iter()
      .map(|cid| self.meta.column(*cid).map_or(SqlType::Int8, |c| c.pg_type))
      .collect();
    let store = TableStore::new(self.meta.clone(), ColId::new(1))?;
    let exec = TableScanExec::new(store, Rc::clone(&self.txn), projection, out_ty);
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      exec,
    ))))))
  }
}

/// Builds `(a > 10 AND a < 5) OR id = 1`.
fn build_contradictory_or_plan(meta: &TableMeta) -> TestResult<(PlanIr, PlanId)> {
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;

  let a_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  let hi = plan.push_expr(ExprNode::Int8(10), ty(SqlType::Int8))?;
  let gt = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: a_col,
      right: hi,
    },
    ty(SqlType::Bool),
  )?;
  let a_col2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  let lo = plan.push_expr(ExprNode::Int8(5), ty(SqlType::Int8))?;
  let lt = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: a_col2,
      right: lo,
    },
    ty(SqlType::Bool),
  )?;
  let contradiction = plan.push_expr(ExprNode::And(gt, lt), ty(SqlType::Bool))?;

  let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let id_lit = plan.push_expr(ExprNode::Int8(1), ty(SqlType::Int8))?;
  let id_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id_col,
      right: id_lit,
    },
    ty(SqlType::Bool),
  )?;
  let or_pred = plan.push_expr(ExprNode::Or(contradiction, id_eq), ty(SqlType::Bool))?;

  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 1,
    scope_id: meta.scope_id,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;
  plan.output_li = output_col_li();
  Ok((plan, scan_id))
}

/// Builds a bare scan carrying a handwritten [`IndexMergePlan`].
fn build_merged_scan_plan(meta: &TableMeta, merge: IndexMergePlan) -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 1,
    scope_id: meta.scope_id,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.push_index_merge(scan_id, merge);
  plan.root = scan_id;
  plan.output_li = output_col_li();
  Ok(plan)
}

async fn collect_rows(
  exec: &mut PhysExec<MockTiKvClient>,
  ctx: &mut ExecContext<PgDialect, NoSysView, MockTiKvClient>,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn seed_rows(store: &TableStore, txn: &mut SqlTxn<MockTiKvClient>) -> TestResult {
  for (id, a, b, tag) in [
    (1_i64, 1_i64, 10_i64, "pk_hit"),
    (2, 100, 2, "a_hi"),
    (3, 1, 3, "a_lo"),
    (4, 99, 4, "other"),
  ] {
    store.insert(
      txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), int(id)),
        (ColId::new(2), int(a)),
        (ColId::new(3), int(b)),
        (ColId::new(4), text(tag)),
      ],
    )?;
  }
  Ok(())
}

fn pk_point_range(id: i64) -> KeyRange {
  let start = anydb_tuple::encode_i64(id).to_vec();
  let stop = strinc(&start).map_or(KeyBound::Unbounded, KeyBound::Excluded);
  KeyRange::with_bound(KeyBound::Included(start), stop)
}

#[test]
fn r9p11_contradictory_secondary_arm_is_pruned_before_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    seed_rows(&store, &mut seed_txn).await?;
    seed_txn.commit().await?;

    let (mut plan, scan_id) = build_contradictory_or_plan(&meta)?;
    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan.index_merge_of(scan_id).expect("index merge attached");
    assert_eq!(merge.branch_li.len(), 1);
    assert_eq!(merge.branch_li[0].index_id, None);
    assert_eq!(merge.branch_li[0].range_li.len(), 1);

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta,
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(ids, vec![int(1)]);
    Ok(())
  })
}

#[test]
fn r9p11_empty_branch_range_scans_nothing_while_explicit_all_scans_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    seed_rows(&store, &mut seed_txn).await?;
    seed_txn.commit().await?;

    // An empty range vector is a pruned branch, not a full index scan.
    let pruned_merge = IndexMergePlan {
      table_id: meta.table_id,
      branch_li: vec![
        IndexMergeBranch {
          index_id: Some(IndexId::new(101)),
          key_col_li: vec![ColId::new(2)],
          filter: None,
          range_li: Vec::new(),
          selectivity: 0.0,
        },
        IndexMergeBranch {
          index_id: None,
          key_col_li: vec![ColId::new(1)],
          filter: None,
          range_li: vec![pk_point_range(1)],
          selectivity: 1.0,
        },
      ],
      estimated_row_cnt: 1.0,
      estimated_cost: 1.0,
    };
    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta: meta.clone(),
      txn: Rc::clone(&read_txn),
    }));
    let mut pruned_exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(
      Rc::new(build_merged_scan_plan(&meta, pruned_merge)?),
      Rc::clone(&leaf),
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut pruned_exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(ids, vec![int(1)]);

    // An unbounded full scan must be explicit via `KeyRange::all()`.
    let full_merge = IndexMergePlan {
      table_id: meta.table_id,
      branch_li: vec![IndexMergeBranch {
        index_id: None,
        key_col_li: vec![ColId::new(1)],
        filter: None,
        range_li: vec![KeyRange::all()],
        selectivity: 1.0,
      }],
      estimated_row_cnt: 4.0,
      estimated_cost: 4.0,
    };
    let mut full_exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(
      Rc::new(build_merged_scan_plan(&meta, full_merge)?),
      leaf,
    )?;
    let rows = collect_rows(&mut full_exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(ids, vec![int(1), int(2), int(3), int(4)]);
    Ok(())
  })
}
