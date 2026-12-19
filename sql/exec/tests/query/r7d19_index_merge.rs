//! r7d19: `IndexMerge` OR multi-index planning + execution tests.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType,
  TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec, Result as ExecResult, ScanExec,
  TableScanExec, compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  ExprTy, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, StatsCatalog, TableSnapshot,
  opt::{ByteHistogram, ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{
  MockRuntime,
  sync::{AbortSource, Mutex},
};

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
  stats.insert(
    table_id,
    TableStat {
      row_cnt: 100_000,
      col_li: vec![
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv: 100_000,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 1.0,
          sketch: None,
        },
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv: 1_000,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv: 1_000,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: Some(b_byte_histogram()),
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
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

struct OrPlanSpec {
  col_left: u32,
  op_left: BinaryOp,
  val_left: i64,
  col_right: u32,
  op_right: BinaryOp,
  val_right: i64,
  extra_tag: Option<&'static str>,
}

fn build_or_plan(meta: &TableMeta, spec: OrPlanSpec) -> TestResult<(PlanIr, PlanId)> {
  let OrPlanSpec {
    col_left,
    op_left,
    val_left,
    col_right,
    op_right,
    val_right,
    extra_tag,
  } = spec;
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;

  let lc = plan.push_expr(ExprNode::Column(col_left), ty(SqlType::Int8))?;
  let lv = plan.push_expr(ExprNode::Int8(val_left), ty(SqlType::Int8))?;
  let lp = plan.push_expr(
    ExprNode::Binary {
      op: op_left,
      left: lc,
      right: lv,
    },
    ty(SqlType::Bool),
  )?;

  let rc = plan.push_expr(ExprNode::Column(col_right), ty(SqlType::Int8))?;
  let rv = plan.push_expr(ExprNode::Int8(val_right), ty(SqlType::Int8))?;
  let rp = plan.push_expr(
    ExprNode::Binary {
      op: op_right,
      left: rc,
      right: rv,
    },
    ty(SqlType::Bool),
  )?;

  let or_pred = plan.push_expr(ExprNode::Or(lp, rp), ty(SqlType::Bool))?;
  let root_pred = if let Some(tag) = extra_tag {
    let tc = plan.push_expr(ExprNode::Column(3), ty(SqlType::Text))?;
    let tv = plan.push_expr(ExprNode::Text(tag), ty(SqlType::Text))?;
    let tp = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: tc,
        right: tv,
      },
      ty(SqlType::Bool),
    )?;
    plan.push_expr(ExprNode::And(or_pred, tp), ty(SqlType::Bool))?
  } else {
    or_pred
  };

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
  let filter_id = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: root_pred,
  })?;
  plan.root = filter_id;
  plan.output_li = vec![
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
  ];
  Ok((plan, scan_id))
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

#[test]
fn index_merge_deduplicates_overlapping_rows_and_honors_residual_and_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for (id, a, b, tag) in [
      (1_i64, 1_i64, 99_i64, "keep"),
      (2, 1, 2, "keep"), // matches BOTH a=1 AND b=2 -> must emit once!
      (3, 99, 2, "drop"),
      (4, 99, 2, "keep"),
      (5, 50, 50, "keep"),
    ] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    txn.commit().await?;

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let (mut plan, scan_id) = build_or_plan(
      &meta,
      OrPlanSpec {
        col_left: 1,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Eq,
        val_right: 2,
        extra_tag: Some("keep"),
      },
    )?;
    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    assert!(plan.index_merge_of(scan_id).is_some());

    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta,
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec![int(1), int(2), int(4)]);

    // Re-execution via reset returns identical deduplicated rows.
    exec.reset()?;
    let rows2 = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(rows2, rows);
    Ok(())
  })
}

#[test]
fn index_merge_observes_local_txn_writes_savepoints_pk_range_and_limits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    for (id, a, b, tag) in [
      (1_i64, 1_i64, 10_i64, "committed"),
      (2, 99, 9_920, "committed"),
      (3, 1, 9_920, "will_delete"),
    ] {
      store.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    seed_txn.commit().await?;

    // Active transaction with uncommitted insert, update, delete, and savepoint rollback.
    let mut txn = begin(&cluster).await?;
    store.delete(&mut txn, &Handle::Int(3)).await?;
    store.insert(
      &mut txn,
      &Handle::Int(10),
      &[
        (ColId::new(1), int(10)),
        (ColId::new(2), int(99)),
        (ColId::new(3), int(9_950)),
        (ColId::new(4), text("local_insert")),
      ],
    )?;
    let _sp = txn.savepoint("sp1")?;
    store.insert(
      &mut txn,
      &Handle::Int(11),
      &[
        (ColId::new(1), int(11)),
        (ColId::new(2), int(99)),
        (ColId::new(3), int(9_950)),
        (ColId::new(4), text("rolled_back")),
      ],
    )?;
    txn.rollback_to_savepoint("sp1").await?;

    let shared_txn = Rc::new(Mutex::new(txn));
    // Query: `id = 1 OR b >= 9900` (PK + secondary index range).
    let (mut plan, scan_id) = build_or_plan(
      &meta,
      OrPlanSpec {
        col_left: 0,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Ge,
        val_right: 9_900,
        extra_tag: None,
      },
    )?;
    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan.index_merge_of(scan_id).expect("pk + range merge");
    assert_eq!(merge.branch_li[0].index_id, None);
    assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(102)));

    let plan_rc = Rc::new(plan);
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta,
      txn: Rc::clone(&shared_txn),
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(
      Rc::clone(&plan_rc),
      Rc::clone(&leaf),
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec![int(1), int(2), int(10)]);

    // Tight work_mem rejects oversized handle set.
    let mut exec_tight = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(
      Rc::clone(&plan_rc),
      Rc::clone(&leaf),
    )?;
    let mut tight_ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_work_mem(16);
    let err = collect_rows(&mut exec_tight, &mut tight_ctx)
      .await
      .expect_err("tight work_mem must fail");
    assert!(matches!(err, ExecError::WorkMemExceeded), "{err:?}");

    // Pre-aborted context cancels cleanly.
    let source = AbortSource::new();
    source.abort();
    let mut exec_abort = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(plan_rc, leaf)?;
    let mut abort_ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_abort(source.token());
    let err = collect_rows(&mut exec_abort, &mut abort_ctx)
      .await
      .expect_err("aborted context must cancel");
    assert!(matches!(err, ExecError::Canceled), "{err:?}");
    Ok(())
  })
}

#[test]
fn index_merge_mode_a_scoped_table_pk_branch_returns_matching_rows_without_cross_scope_leak()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta7 = table_meta();
    meta7.scope_id = Some(ScopeId::new(7));
    let mut meta8 = meta7.clone();
    meta8.scope_id = Some(ScopeId::new(8));

    let store7 = TableStore::new(meta7.clone(), ColId::new(1))?;
    let store8 = TableStore::new(meta8, ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;

    // Seed matching keys in both scopes sharing the same physical table id.
    for (id, a, b, tag) in [
      (1_i64, 10_i64, 100_i64, "s7_pk"),
      (2, 20, 200, "s7_idx"),
      (3, 30, 300, "s7_skip"),
    ] {
      store7.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    for (id, a, b, tag) in [
      (1_i64, 10_i64, 200_i64, "s8_leak"),
      (2, 20, 200, "s8_leak2"),
    ] {
      store8.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    seed_txn.commit().await?;

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    // `id = 1 OR b = 200` combines PK branch and secondary index branch inside scope 7.
    let (mut plan, scan_id) = build_or_plan(
      &meta7,
      OrPlanSpec {
        col_left: 0,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Eq,
        val_right: 200,
        extra_tag: None,
      },
    )?;
    let snap = TableSnapshot::from_meta(meta7.clone());
    let stats = selective_stats(meta7.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan.index_merge_of(scan_id).expect("scoped PK + idx merge");
    assert_eq!(merge.branch_li[0].index_id, None);
    assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(102)));

    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta: meta7,
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(10), int(100), text("s7_pk")],
        vec![int(2), int(20), int(200), text("s7_idx")],
      ]
    );
    Ok(())
  })
}

#[test]
fn index_merge_executes_typed_date_cast_and_skips_unsafe_cross_family_cast() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "d", SqlType::Date),
      ColumnMeta::new(ColId::new(4), "tag", SqlType::Text),
    ];
    meta.index_li = vec![
      IndexMeta::new(
        IndexId::new(101),
        "idx_items_a",
        FIRST_USER_OID + 2,
        vec![ColId::new(2)],
      ),
      IndexMeta::new(
        IndexId::new(102),
        "idx_items_d",
        FIRST_USER_OID + 3,
        vec![ColId::new(3)],
      ),
    ];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    // 2024-01-15 in days since 1970-01-01 (Unix epoch) = 19737.
    let target_day = 19_737_i32;
    for (id, a, d, tag) in [
      (1_i64, 1_i64, 10_i32, "pk_hit"),
      (2, 99, target_day, "date_hit"),
      (3, 99, target_day + 1, "skip"),
    ] {
      store.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), OwnedDatum::Date(d)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    seed_txn.commit().await?;

    // Build `id = 1 OR d = CAST('2024-01-15' AS date)`.
    let mut plan = PlanIr::new();
    let c_start = u32::try_from(plan.col_ref_li.len())?;
    plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
    let c_end = u32::try_from(plan.col_ref_li.len())?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let id_lit = plan.push_expr(ExprNode::Int8(1), ty(SqlType::Int8))?;
    let p_id = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: id_col,
        right: id_lit,
      },
      ty(SqlType::Bool),
    )?;
    let d_col = plan.push_expr(ExprNode::Column(2), ty(SqlType::Date))?;
    let d_txt = plan.push_expr(ExprNode::Text("2024-01-15"), ty(SqlType::Text))?;
    let d_lit = plan.push_expr(
      ExprNode::Cast {
        arg: d_txt,
        to: SqlType::Date,
        type_mod: -1,
      },
      ty(SqlType::Date),
    )?;
    let p_date = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: d_col,
        right: d_lit,
      },
      ty(SqlType::Bool),
    )?;
    let or_pred = plan.push_expr(ExprNode::Or(p_id, p_date), ty(SqlType::Bool))?;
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
    plan.output_li = vec![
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
        sql_type: SqlType::Date,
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
    ];

    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    assert!(plan.index_merge_of(scan_id).is_some());

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta: meta.clone(),
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(1), OwnedDatum::Date(10), text("pk_hit")],
        vec![
          int(2),
          int(99),
          OwnedDatum::Date(target_day),
          text("date_hit")
        ],
      ]
    );

    // Unsafe cross-family cast `CAST(a AS text) = '1' OR d = CAST('2024-01-15' AS date)`
    // must NOT plan `IndexMerge` (still executes accurately via SeqScan + Filter).
    let mut unsafe_plan = PlanIr::new();
    let u_start = u32::try_from(unsafe_plan.col_ref_li.len())?;
    unsafe_plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
    let u_end = u32::try_from(unsafe_plan.col_ref_li.len())?;
    let a_col = unsafe_plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let a_txt = unsafe_plan.push_expr(
      ExprNode::Cast {
        arg: a_col,
        to: SqlType::Text,
        type_mod: -1,
      },
      ty(SqlType::Text),
    )?;
    let one_txt = unsafe_plan.push_expr(ExprNode::Text("1"), ty(SqlType::Text))?;
    let p_cross = unsafe_plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: a_txt,
        right: one_txt,
      },
      ty(SqlType::Bool),
    )?;
    let d_col2 = unsafe_plan.push_expr(ExprNode::Column(2), ty(SqlType::Date))?;
    let d_txt2 = unsafe_plan.push_expr(ExprNode::Text("2024-01-15"), ty(SqlType::Text))?;
    let d_lit2 = unsafe_plan.push_expr(
      ExprNode::Cast {
        arg: d_txt2,
        to: SqlType::Date,
        type_mod: -1,
      },
      ty(SqlType::Date),
    )?;
    let p_date2 = unsafe_plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: d_col2,
        right: d_lit2,
      },
      ty(SqlType::Bool),
    )?;
    let unsafe_or = unsafe_plan.push_expr(ExprNode::Or(p_cross, p_date2), ty(SqlType::Bool))?;
    let unsafe_scan = unsafe_plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: meta.table_id,
      schema_sig: 1,
      scope_id: meta.scope_id,
      col_li: u_start..u_end,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    unsafe_plan.root = unsafe_plan.push_node(PlanNode::Filter {
      input: unsafe_scan,
      pred: unsafe_or,
    })?;
    unsafe_plan.output_li = vec![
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
        sql_type: SqlType::Date,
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
    ];
    assert!(!OptimizerPipeline::plan_index_merge(
      &mut unsafe_plan,
      &snap,
      &stats
    ));
    assert!(unsafe_plan.index_merge_of(unsafe_scan).is_none());
    Ok(())
  })
}
