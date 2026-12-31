//! Tests for `r25p1`: lowering `Semi`, `AntiSemi`, and `Left` joins whose
//! right child is a pure `Filter(Scan)` into `PkLookupJoinExec` while
//! preserving inner filter, scan residual, and NULL semantics.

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
  Compiler, DataRow, Error, ExecContext, PhysExec, Predicate, ScalarExpr, ScanExec, TableScanExec,
  encode_pk_handle_ordered,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode as PlanExprNode};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  ExprTy as PlanExprTy, JoinNode as PlanJoinNode, PlanId, PlanIr as TestPlanIr,
  PlanNode as PlanNodeIr, PlanRef, ScanNode, ValuesNode,
  opt::{ReorderReport, join::JoinKindPlan},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::JoinKind as PlanJoinKind;
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BOOL_TY: PlanExprTy = PlanExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const I8_TY: PlanExprTy = PlanExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};

const I4_TY: PlanExprTy = PlanExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};

fn exec_ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

async fn collect(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = exec_ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  let client = cluster.scoped_by_name("anydb").map_err(Error::from)?;
  let mut txn = SqlTxn::begin(client, SqlTxnCfg::new())
    .await
    .map_err(Error::from)?;
  txn.set_write_xid(FIRST_NORMAL_TXID).map_err(Error::from)?;
  Ok(txn)
}

fn detail_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "detail".into(),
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
      ColumnMeta::new(ColId::new(1), "k", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "seq", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "d1", SqlType::Int4),
      ColumnMeta::new(ColId::new(4), "d2", SqlType::Int4),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk".into(),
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

fn insert_detail<B: KvStore>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  k: i64,
  seq: i32,
  d1: Option<i32>,
  d2: Option<i32>,
) -> TestResult {
  let kv = OwnedDatum::Int8(k);
  let seqv = OwnedDatum::Int4(seq);
  let handle = encode_pk_handle_ordered(store.meta(), &[&kv, &seqv])?
    .ok_or(Error::Invalid("invalid detail key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), kv),
      (ColId::new(2), seqv),
      (ColId::new(3), d1.map_or(OwnedDatum::Null, OwnedDatum::Int4)),
      (ColId::new(4), d2.map_or(OwnedDatum::Null, OwnedDatum::Int4)),
    ],
  )?;
  Ok(())
}

async fn seed_detail(cluster: &MockKvCluster) -> TestResult {
  let store = TableStore::new(detail_meta(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for (k, seq, d1, d2) in [
    // k=10: passes d1 < d2 on seq=2 (seq=1 fails).
    (10_i64, 1_i32, Some(5), Some(5)),
    (10, 2, Some(1), Some(9)),
    // k=20: fails d1 < d2 on every row.
    (20, 1, Some(8), Some(3)),
    // k=30: NULL in d1 -> filter evaluates to UNKNOWN -> must not match.
    (30, 1, None, Some(10)),
    // k=40: passes d1 < d2 AND passes scan residual d2 > 2.
    (40, 1, Some(1), Some(5)),
    // k=50: passes d1 < d2 but fails scan residual d2 > 2.
    (50, 1, Some(0), Some(1)),
  ] {
    insert_detail(&store, &mut txn, k, seq, d1, d2)?;
  }
  txn.commit().await?;
  Ok(())
}

struct BuildPlanCfg {
  kind: PlanJoinKind,
  outer_k_li: Vec<Option<i64>>,
  stacked_second_filter: bool,
  join_on_non_pk: bool,
}

fn build_filter_scan_join_plan(cfg: &BuildPlanCfg) -> TestResult<(TestPlanIr, PlanId)> {
  let mut plan = TestPlanIr::new();
  let outer_start = plan.mark_expr_ref();
  for k_opt in &cfg.outer_k_li {
    let expr = match k_opt {
      Some(k) => plan.push_expr(PlanExprNode::Int8(*k), I8_TY)?,
      None => plan.push_expr(PlanExprNode::Null, I8_TY)?,
    };
    plan.push_expr_ref(expr)?;
  }
  let item_li = plan.range_tail(outer_start)?;
  let outer = plan.push_node(PlanNodeIr::Values(ValuesNode {
    item_li,
    col_len: 1,
  }))?;

  plan.col_ref_li = vec![ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)];
  let scan_id = plan.push_node(PlanNodeIr::Scan(Box::new(ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    col_li: 0..4,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;

  // Inner-local filter: d1 < d2 (local slots 2 and 3).
  let d1_local = plan.push_expr(PlanExprNode::Column(2), I4_TY)?;
  let d2_local = plan.push_expr(PlanExprNode::Column(3), I4_TY)?;
  let lt_pred = plan.push_expr(
    PlanExprNode::Binary {
      op: PlanBinaryOp::Lt,
      left: d1_local,
      right: d2_local,
    },
    BOOL_TY,
  )?;
  let mut right = plan.push_node(PlanNodeIr::Filter {
    input: scan_id,
    pred: lt_pred,
  })?;

  if cfg.stacked_second_filter {
    // Second stacked inner-local filter: d2 >= 6 (filters out k=40 while keeping k=10 seq=2).
    let d2_local_2 = plan.push_expr(PlanExprNode::Column(3), I4_TY)?;
    let six = plan.push_expr(PlanExprNode::Int4(6), I4_TY)?;
    let ge_pred = plan.push_expr(
      PlanExprNode::Binary {
        op: PlanBinaryOp::Ge,
        left: d2_local_2,
        right: six,
      },
      BOOL_TY,
    )?;
    right = plan.push_node(PlanNodeIr::Filter {
      input: right,
      pred: ge_pred,
    })?;
  }

  let outer_k = plan.push_expr(PlanExprNode::Column(0), I8_TY)?;
  let inner_col = if cfg.join_on_non_pk {
    plan.push_expr(PlanExprNode::Column(4), I4_TY)?
  } else {
    plan.push_expr(PlanExprNode::Column(1), I8_TY)?
  };
  let on = plan.push_expr(
    PlanExprNode::Binary {
      op: PlanBinaryOp::Eq,
      left: inner_col,
      right: outer_k,
    },
    BOOL_TY,
  )?;
  let join_id = plan.push_node(PlanNodeIr::Join(PlanJoinNode {
    kind: cfg.kind,
    left: outer,
    right,
    on: Some(on),
  }))?;
  plan.root = join_id;
  Ok((plan, join_id))
}

async fn compile_and_run(
  cluster: &MockKvCluster,
  plan: TestPlanIr,
  join_id: PlanId,
  allow_index_join: bool,
  scan_residual: Option<Predicate>,
) -> TestResult<(bool, Vec<SqlType>, Vec<DataRow>)> {
  let store = TableStore::new(detail_meta(), ColId::new(1))?;
  let txn = SqlTxnOwner::new(begin(cluster).await?);
  let mut store_opt = Some(store);
  let leaf = Rc::new(RefCell::new(move |_: &PlanRef<'_>, _: PlanId| {
    let Some(store) = store_opt.take() else {
      return Ok(None);
    };
    let mut ts = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)],
      vec![SqlType::Int8, SqlType::Int4, SqlType::Int4, SqlType::Int4],
    );
    if let Some(res) = scan_residual.clone() {
      ts = ts.with_residual(res);
    }
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      ts,
    ))))))
  }));
  let mut report = ReorderReport::default();
  report.join_kind_li.insert(join_id, JoinKindPlan::HashJoin);
  if allow_index_join {
    report.index_join_li.insert(join_id);
  }
  let mut exec = Compiler::<PgDialect, NoSysView, _, ScopedMemKvStore>::new(&plan, leaf)
    .with_reorder_report(Rc::new(report))
    .build_root()?;
  let is_pk = matches!(exec, PhysExec::PkLookupJoin(_));
  let schema = exec.schema().to_vec();
  let rows = collect(&mut exec).await?;
  Ok((is_pk, schema, rows))
}

#[test]
fn semi_and_anti_with_filter_scan_preserve_filter_and_null_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    seed_detail(&cluster).await?;
    let outer_k_li = vec![
      Some(10),
      Some(20),
      Some(30),
      Some(40),
      Some(50),
      Some(99),
      None,
    ];
    let scan_res = Predicate::Gt(ScalarExpr::Col(3), ScalarExpr::Const(OwnedDatum::Int4(2)));

    // Semi with Filter(Scan) + scan residual (d2 > 2) and inner filter (d1 < d2).
    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::Semi,
      outer_k_li: outer_k_li.clone(),
      stacked_second_filter: false,
      join_on_non_pk: false,
    })?;
    let (is_pk, schema, rows) = compile_and_run(
      &cluster,
      plan.clone(),
      join_id,
      true,
      Some(scan_res.clone()),
    )
    .await?;
    assert!(
      is_pk,
      "expected Semi over Filter(Scan) to use PkLookupJoinExec"
    );
    assert_eq!(schema, vec![SqlType::Int8]);
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(10)], vec![OwnedDatum::Int8(40)]]
    );
    let (is_pk_hash, _, hash_rows) =
      compile_and_run(&cluster, plan, join_id, false, Some(scan_res.clone())).await?;
    assert!(!is_pk_hash);
    assert_eq!(hash_rows, rows);

    // AntiSemi with Filter(Scan) + scan residual + NULL key and NULL filter col.
    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::AntiSemi,
      outer_k_li: outer_k_li.clone(),
      stacked_second_filter: false,
      join_on_non_pk: false,
    })?;
    let (is_pk, schema, rows) = compile_and_run(
      &cluster,
      plan.clone(),
      join_id,
      true,
      Some(scan_res.clone()),
    )
    .await?;
    assert!(
      is_pk,
      "expected AntiSemi over Filter(Scan) to use PkLookupJoinExec"
    );
    assert_eq!(schema, vec![SqlType::Int8]);
    assert_eq!(
      rows,
      vec![
        vec![OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(30)],
        vec![OwnedDatum::Int8(50)],
        vec![OwnedDatum::Int8(99)],
        vec![OwnedDatum::Null],
      ]
    );
    let (is_pk_hash, _, hash_rows) =
      compile_and_run(&cluster, plan, join_id, false, Some(scan_res)).await?;
    assert!(!is_pk_hash);
    assert_eq!(hash_rows, rows);

    // Stacked Filter(Filter(Scan)): d1 < d2 AND d2 >= 6.
    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::Semi,
      outer_k_li: outer_k_li.clone(),
      stacked_second_filter: true,
      join_on_non_pk: false,
    })?;
    let (is_pk, _, rows) = compile_and_run(&cluster, plan, join_id, true, None).await?;
    assert!(is_pk);
    assert_eq!(rows, vec![vec![OwnedDatum::Int8(10)]]);

    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::AntiSemi,
      outer_k_li,
      stacked_second_filter: true,
      join_on_non_pk: false,
    })?;
    let (is_pk, _, rows) = compile_and_run(&cluster, plan, join_id, true, None).await?;
    assert!(is_pk);
    assert_eq!(
      rows,
      vec![
        vec![OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(30)],
        vec![OwnedDatum::Int8(40)],
        vec![OwnedDatum::Int8(50)],
        vec![OwnedDatum::Int8(99)],
        vec![OwnedDatum::Null],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn left_join_with_filter_scan_and_non_pk_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    seed_detail(&cluster).await?;

    // Left join over Filter(Scan): k=10 matches seq=2; k=20/30/NULL emit NULL-extended.
    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::Left,
      outer_k_li: vec![Some(10), Some(20), Some(30), None],
      stacked_second_filter: false,
      join_on_non_pk: false,
    })?;
    let (is_pk, schema, rows) = compile_and_run(&cluster, plan, join_id, true, None).await?;
    assert!(
      is_pk,
      "expected Left join over Filter(Scan) to use PkLookupJoinExec"
    );
    assert_eq!(
      schema,
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int4,
        SqlType::Int4,
        SqlType::Int4,
      ]
    );
    assert_eq!(
      rows,
      vec![
        vec![
          OwnedDatum::Int8(10),
          OwnedDatum::Int8(10),
          OwnedDatum::Int4(2),
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(9),
        ],
        vec![
          OwnedDatum::Int8(20),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Int8(30),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ]
    );

    // When join ON is not a PK prefix, compile falls back to HashJoin and keeps the Filter.
    // d2=3 (k=20, d1=8<3 false) and d2=10 (k=30, d1=NULL unknown) must NOT match.
    let (plan, join_id) = build_filter_scan_join_plan(&BuildPlanCfg {
      kind: PlanJoinKind::Semi,
      outer_k_li: vec![Some(1), Some(3), Some(5), Some(9), Some(10)],
      stacked_second_filter: false,
      join_on_non_pk: true,
    })?;
    let (is_pk, _, rows) = compile_and_run(&cluster, plan, join_id, true, None).await?;
    assert!(!is_pk, "non-PK join key must fall back to HashJoin");
    assert_eq!(
      rows,
      vec![
        vec![OwnedDatum::Int8(1)],
        vec![OwnedDatum::Int8(5)],
        vec![OwnedDatum::Int8(9)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
