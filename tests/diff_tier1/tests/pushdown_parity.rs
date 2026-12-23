//! Scan pushdown ON versus local-fallback OFF self-diff.
//!
//! Both execution paths consume the same four-row dataset:
//!
//! 1. the **pushdown path** plans through [`PushdownSplitter::split`], runs
//!    storage-side scan pushdown (`TableScanExec` with projection, reverse
//!    scan, and limit over [`MockKvCluster`]), then applies the remaining
//!    coordinator [`PhysExec`] operators;
//! 2. the **local-fallback path** runs the same operators as local [`PhysExec`]
//!    nodes over the raw rows and is cross-checked against the embedded
//!    session, which reads the table through `TableStore`.
//!
//! Filters, SQL three-valued logic, arithmetic, aggregates, `ORDER BY` and
//! `LIMIT` must produce byte-identical rows on both paths.

mod test_support;

use core::num::NonZeroU32;
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, StorageTier, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID,
};
use anydb_diff_tier1::{column_li, execute, text_row_li, value};
use anydb_exec::{
  AggSpec, AggregateExec, BoundScalar, DataRow, ExecContext, FilterExec, LimitExec, PhysExec,
  Predicate, ProjectExec, ScalarExpr, ScanExec, SlotValue, SortKeySpec, SortedExec, TableScanExec,
  ValuesExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvStore;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_engine::{QueryOutcome, auth::auth_lookup};
use anydb_plan::{
  AggFunc, BindContext, PlanIr, PlanNode, ProjectItem, RoleContext, SchemaSnapshot, TableSnapshot,
  opt::{LocalExec, PushdownSplitter, ScanPushdown, SplitterCtx},
};
use anydb_pg_engine::AnyDbConfig;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{Error as StoreError, SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hio_sync::Mutex;
use test_support::{SharedTableSpec, TestError, shared_table};

type TestResult = Result<(), TestError>;

/// Physical table identifier seeded into the mock KV cluster.
const PHYS_TABLE_ID: i64 = FIRST_USER_PHYS_TABLE_ID;

/// Full scan schema shared by the storage scan and local rows.
fn dataset_ty() -> Vec<SqlType> {
  vec![
    SqlType::Int8,
    SqlType::Float8,
    SqlType::Float8,
    SqlType::Text,
  ]
}

/// Catalog table descriptor with `id` as the integer primary key.
fn table_snapshot(cold: bool) -> TableSnapshot {
  let mut table = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(100),
    name: "m",
    phys_table_id: PHYS_TABLE_ID,
    col_li: &[
      ("id", SqlType::Int8),
      ("v", SqlType::Float8),
      ("score", SqlType::Float8),
      ("name", SqlType::Text),
    ],
  });
  table.meta.constraint_li = vec![ConstraintMeta {
    name: "m_pkey".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    convalidated: true,
    conperiod: false,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  }];
  if cold {
    table.meta.tier_policy = TierPolicy {
      tier: StorageTier::Cold,
      ..TierPolicy::HOT_ONLY
    };
  }
  table
}

/// Catalog facts shared by the hot and cold bindings.
fn snapshot(cold: bool) -> Result<SchemaSnapshot, TestError> {
  let mut snapshot = SchemaSnapshot::from_ddl("")?;
  snapshot.with_table(table_snapshot(cold));
  Ok(snapshot)
}

/// Binds one statement against a detached catalog snapshot.
fn bind(snapshot: &SchemaSnapshot, sql: &str) -> Result<PlanIr, TestError> {
  let ctx = BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), "offline", "alice");
  Ok(bind_sql(
    snapshot,
    ctx,
    RoleContext::role(RoleId::new(1)),
    sql,
  )?)
}

/// Same four rows in executor layout.
fn local_dataset() -> Vec<DataRow> {
  vec![
    vec![
      OwnedDatum::Int8(1),
      OwnedDatum::Float8(5.0),
      OwnedDatum::Float8(1.5),
      OwnedDatum::Text("a".into()),
    ],
    vec![
      OwnedDatum::Int8(2),
      OwnedDatum::Float8(15.0),
      OwnedDatum::Float8(2.5),
      OwnedDatum::Text("b".into()),
    ],
    vec![
      OwnedDatum::Int8(3),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
    vec![
      OwnedDatum::Int8(4),
      OwnedDatum::Float8(20.0),
      OwnedDatum::Float8(4.5),
      OwnedDatum::Text("b".into()),
    ],
  ]
}

/// Maps an `anydb_store` error into `TestError`.
fn store_err(err: StoreError) -> TestError {
  TestError::Message(err.to_string())
}

/// Builds a transactional `TableScanExec` over the seeded four-row mock cluster.
async fn seeded_table_scan(
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  reverse: bool,
  limit: Option<u32>,
) -> Result<PhysExec<ScopedMemKvStore>, TestError> {
  let cluster = MockKvCluster::new();
  let backend = cluster.scoped_by_name("anydb")?;
  let meta = table_snapshot(false).meta;
  let store = TableStore::new(meta, ColId::new(1)).map_err(store_err)?;
  let cfg = SqlTxnCfg::new().with_keyspace_id(backend.codec().id());
  let mut write_txn = SqlTxn::begin(backend.clone(), cfg.clone())
    .await
    .map_err(store_err)?;
  write_txn
    .set_write_xid(FIRST_NORMAL_TXID)
    .map_err(store_err)?;
  for row in local_dataset() {
    let OwnedDatum::Int8(id) = row[0] else {
      return Err(TestError::Message("expected int8 primary key".to_owned()));
    };
    let val_li = vec![
      (ColId::new(1), row[0].clone()),
      (ColId::new(2), row[1].clone()),
      (ColId::new(3), row[2].clone()),
      (ColId::new(4), row[3].clone()),
    ];
    store
      .insert(&mut write_txn, &Handle::Int(id), &val_li)
      .map_err(store_err)?;
  }
  write_txn.commit().await.map_err(store_err)?;

  let read_txn = SqlTxn::begin(backend, cfg).await.map_err(store_err)?;
  let mut scan = TableScanExec::new(store, Rc::new(Mutex::new(read_txn)), projection, out_ty)
    .with_reverse(reverse);
  if let Some(cap) = limit {
    scan = scan.with_limit(cap);
  }
  Ok(PhysExec::Scan(Box::new(ScanExec::Table(scan))))
}

/// Pulls every row of one operator tree.
async fn collect<B: KvStore>(exec: &mut PhysExec<B>) -> Result<Vec<DataRow>, TestError> {
  let mut exec_ctx: ExecContext<PgDialect, NoSysView, B> =
    ExecContext::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut exec_ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

/// Runs one statement on the embedded session and owns its first output.
async fn run_sql(
  session: &mut test_support::MockSession,
  sql: &str,
) -> Result<QueryOutcome, TestError> {
  Ok(value(Box::pin(execute(session, sql)).await)?)
}

/// Opens the embedded session with the shared four-row table.
async fn seeded_session() -> Result<test_support::MockSession, TestError> {
  let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("tier1", "tier1_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, database, role).identity.clone();
  let mut session = test_support::MockSession::new(engine, auth);
  run_sql(
    &mut session,
    "CREATE TABLE m (id int8 PRIMARY KEY, v float8, score float8, name text)",
  )
  .await?;
  run_sql(
    &mut session,
    "INSERT INTO m VALUES (1, 5.0, 1.5, 'a'), (2, 15.0, 2.5, 'b'), \
     (3, NULL, NULL, NULL), (4, 20.0, 4.5, 'b')",
  )
  .await?;
  Ok(session)
}

/// Extracts the expression of one bound `SELECT` item.
fn item_expr(plan: &PlanIr) -> Option<ProjectItem> {
  let plan_ref = PlanIr::as_ref(plan);
  let PlanNode::Project { item_li, .. } = plan_ref.node(plan.root())? else {
    return None;
  };
  plan_ref
    .project_item_li
    .get(item_li.start as usize)
    .copied()
}

/// `count(*)`, `sum(v)`, `min(v)` and `max(v)` over `v`.
fn agg_spec_li() -> Vec<AggSpec> {
  vec![
    AggSpec::count_star(),
    AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    AggSpec::new(AggFunc::Min, Some(ScalarExpr::Col(1))),
    AggSpec::new(AggFunc::Max, Some(ScalarExpr::Col(1))),
  ]
}

#[test]
fn pushdown_and_local_fallback_agree_on_shape() -> TestResult {
  let query_li = [
    "SELECT id, id + 1 FROM m WHERE v > 10 ORDER BY id",
    "SELECT count(*), sum(v), min(v), max(v) FROM m",
    "SELECT id FROM m ORDER BY id DESC LIMIT 2",
    "SELECT id FROM m WHERE v > 10 OR v IS NULL",
  ];
  for sql in query_li {
    let hot = snapshot(false)?;
    let cold = snapshot(true)?;
    let hot_plan = bind(&hot, sql)?;
    let cold_plan = bind(&cold, sql)?;
    let on = PushdownSplitter::<PgDialect>::new(hot_plan.as_ref(), SplitterCtx::default())
      .split(hot_plan.root())?;
    let off = PushdownSplitter::<PgDialect>::new(cold_plan.as_ref(), SplitterCtx::default())
      .split(cold_plan.root())?;

    assert!(on.has_pushdown(), "pushdown ON must push scan stage: {sql}");
    assert!(!off.has_pushdown(), "local fallback must stay local: {sql}");
    assert_eq!(on.out_field_li, off.out_field_li, "{sql}");
  }

  let hot = snapshot(false)?;
  let plan = bind(&hot, "SELECT id, id + 1 FROM m WHERE id > 1 ORDER BY id")?;
  let split =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root())?;
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));

  let plan = bind(&hot, "SELECT sum(id) FROM m")?;
  let split =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root())?;
  assert!(
    split.has_exec(|exec| matches!(exec, ScanPushdown::PartialAgg { .. })),
    "an integer SUM pushes with an exact decimal partial state"
  );
  assert!(
    split.has_local(|exec| matches!(exec, LocalExec::FinalAgg)),
    "the final aggregate stays on the coordinator"
  );

  // A plain scalar `ORDER BY` stays on the coordinator; the storage
  // scan reverse/limit path is exercised against the local sort/limit below.
  let plan = bind(&hot, "SELECT id FROM m ORDER BY id DESC LIMIT 2")?;
  let on =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root())?;
  assert!(on.has_pushdown(), "the scan still enters pushdown");

  // A join is a coordinator barrier: the splitter must keep the join local in
  // both shapes while preserving the same output contract.
  let join_sql = "SELECT m.id FROM m m JOIN m n ON m.id = n.id";
  let hot = snapshot(false)?;
  let cold = snapshot(true)?;
  let hot_plan = bind(&hot, join_sql)?;
  let cold_plan = bind(&cold, join_sql)?;
  let on = PushdownSplitter::<PgDialect>::new(hot_plan.as_ref(), SplitterCtx::default())
    .split(hot_plan.root())?;
  let off = PushdownSplitter::<PgDialect>::new(cold_plan.as_ref(), SplitterCtx::default())
    .split(cold_plan.root())?;
  assert!(on.has_join);
  assert!(!off.has_pushdown(), "the local fallback must stay local");
  assert_eq!(on.out_field_li, off.out_field_li);
  Ok(())
}

#[test]
fn pushdown_and_local_filter_agree_on_rows() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = seeded_session().await?;

    // `id + 1` bound once and shared by both projections.
    let bound = Rc::new(bind(&snapshot(false)?, "SELECT id + 1 FROM m")?);
    let item = item_expr(&bound).ok_or("bound arithmetic expression is missing")?;
    let plus = ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&bound),
      expr: item.expr,
      slot: Rc::new(SlotValue::default()),
    }));

    // The storage scan feeds the local filter, projection and sort. NULL `v`
    // rows are rejected by SQL three-valued logic on both paths.
    let push_exec = seeded_table_scan(
      vec![ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)],
      dataset_ty(),
      false,
      None,
    )
    .await?;
    let mut coord = PhysExec::Sort(Box::new(SortedExec::new(
      Box::new(PhysExec::Project(ProjectExec::new(
        Box::new(PhysExec::Filter(FilterExec::new(
          Box::new(push_exec),
          Predicate::Gt(
            ScalarExpr::Col(1),
            ScalarExpr::Const(OwnedDatum::Float8(10.0)),
          ),
          dataset_ty(),
        ))),
        vec![ScalarExpr::Col(0), plus.clone()],
        vec![SqlType::Int8, SqlType::Int8],
      ))),
      vec![SqlType::Int8, SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    )));
    let pushed_row_li = collect(&mut coord).await?;

    let mut local: PhysExec<ScopedMemKvStore> = PhysExec::Sort(Box::new(SortedExec::new(
      Box::new(PhysExec::Project(ProjectExec::new(
        Box::new(PhysExec::Filter(FilterExec::new(
          Box::new(PhysExec::Values(ValuesExec::new(
            dataset_ty(),
            local_dataset(),
          ))),
          Predicate::Gt(
            ScalarExpr::Col(1),
            ScalarExpr::Const(OwnedDatum::Float8(10.0)),
          ),
          dataset_ty(),
        ))),
        vec![ScalarExpr::Col(0), plus],
        vec![SqlType::Int8, SqlType::Int8],
      ))),
      vec![SqlType::Int8, SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    )));
    assert_eq!(coord.schema(), local.schema());
    let local_row_li = collect(&mut local).await?;
    assert_eq!(pushed_row_li, local_row_li);
    assert_eq!(
      pushed_row_li,
      vec![
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(3)],
        vec![OwnedDatum::Int8(4), OwnedDatum::Int8(5)],
      ]
    );
    let out = run_sql(
      &mut session,
      "SELECT id, id + 1 FROM m WHERE v > 10 ORDER BY id",
    )
    .await?;
    assert_eq!(text_row_li(&out), vec![vec!["2", "3"], vec!["4", "5"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn pushdown_and_local_aggregate_agree_on_rows() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = seeded_session().await?;
    let agg_ty = vec![
      SqlType::Int8,
      SqlType::Float8,
      SqlType::Float8,
      SqlType::Float8,
    ];
    let push_exec = seeded_table_scan(
      vec![ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)],
      dataset_ty(),
      false,
      None,
    )
    .await?;
    let mut push_agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      Box::new(push_exec),
      Vec::new(),
      Vec::new(),
      agg_spec_li(),
      agg_ty.clone(),
    )));
    let pushed_row_li = collect(&mut push_agg).await?;

    let mut local_agg: PhysExec<ScopedMemKvStore> =
      PhysExec::Aggregate(Box::new(AggregateExec::new(
        Box::new(PhysExec::Values(ValuesExec::new(
          dataset_ty(),
          local_dataset(),
        ))),
        Vec::new(),
        Vec::new(),
        agg_spec_li(),
        agg_ty,
      )));
    assert_eq!(push_agg.schema(), local_agg.schema());
    let local_row_li = collect(&mut local_agg).await?;
    assert_eq!(pushed_row_li, local_row_li);
    assert_eq!(
      pushed_row_li,
      vec![vec![
        OwnedDatum::Int8(4),
        OwnedDatum::Float8(40.0),
        OwnedDatum::Float8(5.0),
        OwnedDatum::Float8(20.0),
      ]]
    );
    let out = run_sql(
      &mut session,
      "SELECT count(*), sum(v), min(v), max(v) FROM m",
    )
    .await?;
    assert_eq!(text_row_li(&out), vec![vec!["4", "40.0", "5.0", "20.0"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn pushdown_top_n_and_local_sort_limit_agree_on_rows() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = seeded_session().await?;
    let mut push_exec =
      seeded_table_scan(vec![ColId::new(1)], vec![SqlType::Int8], true, Some(2)).await?;
    let pushed_row_li = collect(&mut push_exec).await?;

    let mut local: PhysExec<ScopedMemKvStore> = PhysExec::Limit(LimitExec::new(
      Box::new(PhysExec::Sort(Box::new(SortedExec::new(
        Box::new(PhysExec::Project(ProjectExec::new(
          Box::new(PhysExec::Values(ValuesExec::new(
            dataset_ty(),
            local_dataset(),
          ))),
          vec![ScalarExpr::Col(0)],
          vec![SqlType::Int8],
        ))),
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Desc,
          null_order: NullOrder::Last,
        }],
      )))),
      vec![SqlType::Int8],
      2,
      0,
    ));
    assert_eq!(push_exec.schema(), local.schema());
    let local_row_li = collect(&mut local).await?;
    assert_eq!(pushed_row_li, local_row_li);
    assert_eq!(
      pushed_row_li,
      vec![vec![OwnedDatum::Int8(4)], vec![OwnedDatum::Int8(3)]]
    );
    let out = run_sql(&mut session, "SELECT id FROM m ORDER BY id DESC LIMIT 2").await?;
    assert_eq!(column_li(&out), vec!["id"]);
    assert_eq!(text_row_li(&out), vec![vec!["4"], vec!["3"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
