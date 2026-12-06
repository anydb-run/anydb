//! TiKV 9 range pruning, pushdown legality, read strategy and join ordering.

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, KeyRange, RoleId, SQLSTATE_UNDEFINED_OBJECT, SchemaId,
  ScopeId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::IndexMeta;
use anydb_expr::{ColumnHint, ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, Error, OFFLINE_DB_NAME, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  ir::{IndexScanNode, ScanNode},
  opt::{
    AnalyzePlan, ColumnStat, CountMinSketch, Histogram, JoinEdge, JoinKindPlan, LocalExec,
    PartialAggKind, PartialColumn, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, ReadStrategy, RelStat,
    ReorderAlgorithm, ReplicaRead, RuntimeFilterKind, SCOPE_COL_ID, SCOPE_KEY_PREFIX, SplitterCtx,
    StaleRead, TiKvExec, TiKvPushdownSplitter, analyze_aggregate, detect_partition_top_n,
    literal_key_bytes, normalize, prune_scan, register_scope_col, reorder, scope_range,
  },
  test_support::{SharedTableSpec, shared_table},
};
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;

fn ctx() -> BindContext<PgDialect> {
  BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  )
}

fn role() -> RoleContext {
  RoleContext::role(RoleId::new(1))
}

fn bind(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx(), role(), sql)
}

fn mode_a_schema() -> Result<SchemaSnapshot, Error> {
  let mut snapshot = SchemaSnapshot::from_ddl("")?;
  snapshot.with_table(shared_table(SharedTableSpec {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(100),
    name: "shared",
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024,
    col_li: &[("id", SqlType::Int8), ("v", SqlType::Int8)],
  }));
  Ok(snapshot)
}

fn plain_schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE plain (id int8 NOT NULL, name text, v int8, score float8, emb vector);",
  )
}

fn first_node(plan: &PlanIr, pred: impl Fn(&PlanNode) -> bool) -> Option<&PlanNode> {
  (0..64)
    .filter_map(|index| plan.node(PlanId(index)))
    .find(|node| pred(node))
}

fn filter_pred(plan: &PlanIr, id: PlanId) -> Option<anydb_expr::ExprId> {
  match plan.node(id)? {
    PlanNode::Filter { pred, .. } => Some(*pred),
    PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => filter_pred(plan, *input),
    PlanNode::Aggregate(agg) => filter_pred(plan, agg.input),
    PlanNode::Window(window) => filter_pred(plan, window.input),
    _ => None,
  }
}

fn scope_bytes(scope: u64) -> Vec<u8> {
  let mut out = vec![SCOPE_KEY_PREFIX];
  out.extend_from_slice(&scope.to_be_bytes());
  out
}

#[test]
fn mode_a_ranges_are_clamped_into_the_scope() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT id FROM shared WHERE id >= 5 AND id < 9")?;
  let pred = filter_pred(&plan, plan.root()).ok_or(Error::InvalidPlan("missing filter"))?;
  let reference = plan.as_ref();
  let pruned = prune_scan(&reference, Some(pred), 0, Some(ScopeId::new(7)))?;
  assert!(!pruned.range_li.is_empty());
  let prefix = scope_bytes(7);
  let scope = scope_range(ScopeId::new(7));
  for range in &pruned.range_li {
    let begin = range
      .begin
      .as_key()
      .ok_or(Error::InvalidPlan("open begin"))?;
    let end = range.end.as_key().ok_or(Error::InvalidPlan("open end"))?;
    assert!(
      begin.starts_with(&prefix),
      "begin={begin:?} ranges={:?}",
      pruned.range_li
    );
    assert!(
      end.starts_with(&prefix),
      "end={end:?} ranges={:?}",
      pruned.range_li
    );
    if let (KeyBound::Included(begin), KeyBound::Excluded(end)) =
      (scope.begin.clone(), scope.end.clone())
    {
      assert!(begin <= range.begin.as_key().unwrap_or_default().to_vec());
      assert!(range.end.as_key().unwrap_or_default() < end.as_slice());
    }
  }
  Ok(())
}

#[test]
fn range_normalization_merges_overlapping_intervals() {
  let range_li = normalize(vec![
    KeyRange::new(b"a", b"c"),
    KeyRange::new(b"b", b"d"),
    KeyRange::new(b"x", b"z"),
  ]);
  assert_eq!(range_li.len(), 2);
}

#[test]
fn scope_column_is_registered_at_position_zero() {
  let mut primary = vec![ColId::new(3), ColId::new(4)];
  register_scope_col(&mut primary, Some(ScopeId::new(7)));
  assert_eq!(primary.first(), Some(&SCOPE_COL_ID));

  let mut plain = vec![ColId::new(3)];
  register_scope_col(&mut plain, None);
  assert_eq!(plain.first(), Some(&ColId::new(3)));
}

#[test]
fn table_scan_exec_carries_scope_and_primary_columns() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT id FROM shared")?;
  let reference = plan.as_ref();
  let split =
    TiKvPushdownSplitter::<PgDialect>::new(reference, SplitterCtx::default()).split(plan.root())?;
  assert_eq!(split.scope_id, Some(ScopeId::new(7)));
  let scan = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TableScan {
        primary_col_id_li,
        scope_id,
        ..
      } => Some((primary_col_id_li, scope_id)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing table scan"))?;
  assert_eq!(*scan.1, Some(ScopeId::new(7)));
  assert_eq!(scan.0.first(), Some(&SCOPE_COL_ID));
  assert_eq!(split.primary_col_id_li.len(), 1);
  assert_eq!(split.primary_col_id_li.first(), Some(&SCOPE_COL_ID));
  Ok(())
}

#[test]
fn projectless_table_scan_reports_output_offset() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  let plan = plan.with_root(node);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.output_offset_li, vec![0, 1, 2]);
  assert!(split.primary_col_id_li.is_empty());
  Ok(())
}

#[test]
fn projectless_index_scan_reports_scope_handle_and_offset() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..2,
    key_slot: Some(0),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  let plan = plan.with_root(node);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.output_offset_li, vec![0, 1]);
  assert_eq!(split.primary_col_id_li.first(), Some(&SCOPE_COL_ID));
  let index = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::IndexScan {
        primary_col_id_li,
        primary_col_id_len,
        ..
      } => Some((primary_col_id_li, *primary_col_id_len)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing index scan"))?;
  assert_eq!(index.0.first(), Some(&SCOPE_COL_ID));
  assert_eq!(index.1, 2);
  Ok(())
}

#[test]
fn include_index_routes_to_local_kv_scan() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..0,
    key_slot: Some(0),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  let plan = plan.with_root(node);
  let mut meta = IndexMeta::new(
    IndexId::new(1),
    LocalHipStr::from(String::from("idx")).as_str(),
    10_000,
    vec![ColId::new(1)],
  );
  meta.include_col_li = vec![ColId::new(2)];
  let ctx = SplitterCtx {
    index_meta: Some(meta),
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::IndexScan { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::KvScan)));
  Ok(())
}

#[test]
fn index_without_include_pushes_index_scan() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..0,
    key_slot: Some(0),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  let plan = plan.with_root(node);
  let ctx = SplitterCtx::default();
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  let index = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::IndexScan {
        primary_col_id_len,
        scope_id,
        ..
      } => Some((*primary_col_id_len, *scope_id)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing index scan"))?;
  assert_eq!(index.0, 2);
  assert_eq!(index.1, Some(ScopeId::new(3)));
  Ok(())
}

#[test]
fn two_stage_avg_and_variance_push_partial_aggregates() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT avg(v) FROM shared")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
  assert!(analysis.pushable);
  assert_eq!(analysis.partial, Some(PartialAggKind::Avg));
  assert_eq!(
    PartialAggKind::Avg.output_order(),
    &[PartialColumn::Count, PartialColumn::Sum]
  );

  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::PartialAgg { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  Ok(())
}

#[test]
fn variance_partial_order_is_count_sum_variance() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT var_samp(v) FROM shared")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
  assert_eq!(analysis.partial, Some(PartialAggKind::VarSamp));
  assert_eq!(
    analysis.partial.map(PartialAggKind::output_order),
    Some(
      &[
        PartialColumn::Count,
        PartialColumn::Sum,
        PartialColumn::Variance,
      ][..]
    )
  );
  Ok(())
}

#[test]
fn blacklisted_aggregates_stay_local() -> Result<(), Error> {
  let schema = plain_schema()?;
  let case_li = [
    "SELECT count(DISTINCT id) FROM plain",
    "SELECT count(*) FILTER (WHERE id > 0) FROM plain",
    "SELECT string_agg(name, ',' ORDER BY id) FROM plain",
  ];
  for sql in case_li {
    let plan = bind(&schema, sql)?;
    let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
      .and_then(|node| match node {
        PlanNode::Aggregate(agg) => Some(agg.clone()),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing aggregate"))?;
    let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
    assert!(!analysis.pushable, "unexpected pushdown for {sql}");
    assert!(analysis.reason.is_some());
  }
  Ok(())
}

#[test]
fn unbounded_numeric_aggregate_stays_local() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT sum(v) FROM plain")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let hint_li = [
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Numeric),
    ColumnHint::new(SqlType::Vector),
  ];
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &hint_li);
  assert!(!analysis.pushable);
  Ok(())
}

#[test]
fn partition_top_n_disables_paging_and_keeps_stage_two() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain QUALIFY row_number() OVER (PARTITION BY name ORDER BY id) <= 5",
  )?;
  let window = first_node(&plan, |node| matches!(node, PlanNode::Window(_)))
    .and_then(|node| match node {
      PlanNode::Window(window) => Some(window.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing window"))?;
  let topn = detect_partition_top_n(&plan.as_ref(), &window, Some(5))
    .ok_or(Error::InvalidPlan("missing partition top-N"))?;
  assert!(!topn.partition_by.is_empty());

  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  let pushed = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TopN {
        partition_by_li,
        paging_size,
        ..
      } => Some((partition_by_li.clone(), *paging_size)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing top-N"))?;
  assert!(!pushed.0.is_empty());
  assert_eq!(pushed.1, 0);
  assert_eq!(split.paging_size, 0);
  assert!(split.has_local(|local| matches!(local, LocalExec::WindowAgg)));
  assert!(split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  Ok(())
}

#[test]
fn vector_top_n_pushes_without_paging() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain ORDER BY emb <-> $1 ASC LIMIT 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  let topn = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TopN {
        vector_metric,
        paging_size,
        ..
      } => Some((*vector_metric, *paging_size)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing vector top-N"))?;
  assert_eq!(topn.0, Some(FuncId::VecL2Distance));
  assert_eq!(topn.1, 0);
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}

#[test]
fn joins_never_reach_the_coprocessor() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT p.id FROM plain p JOIN plain q ON p.id = q.id",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_join);
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Join)));
  Ok(())
}

#[test]
fn cop_cache_forbids_store_batch() {
  let strategy = ReadStrategy::cop_cache().with_store_batch(true);
  assert!(strategy.cop_cache);
  assert!(!strategy.use_store_batch);
  assert!(strategy.is_consistent());

  let strategy = ReadStrategy::cop_cache()
    .with_replica_read(ReplicaRead::LeaderAndFollower)
    .with_stale_read(StaleRead::MaxTs);
  assert_eq!(strategy.replica_read, ReplicaRead::LeaderAndFollower);
  assert_eq!(strategy.stale_read, StaleRead::MaxTs);
}

#[test]
fn splitter_read_strategy_honors_cop_cache() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain")?;
  let ctx = SplitterCtx {
    cop_cache: true,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(split.read.cop_cache);
  assert!(!split.read.use_store_batch);
  Ok(())
}

#[test]
fn pushdown_plan_populates_request_metadata() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id, score FROM plain")?;
  let ctx = SplitterCtx {
    busy_threshold_ms: 50,
    rc_check_ts: true,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert_eq!(split.req_type, REQ_TYPE_DAG);
  assert_eq!(split.out_field_li, vec![SqlType::Int8, SqlType::Float8]);
  assert_eq!(split.output_offset_li, vec![0, 1]);
  assert_eq!(split.read.busy_threshold_ms, 50);
  assert!(split.read.rc_check_ts);
  Ok(())
}

#[test]
fn analyze_plan_uses_analyze_request_type_and_stats_policy() {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1)],
    ColId::new(1),
    512,
    vec![SqlType::Int8],
  );
  assert_eq!(plan.req_type, REQ_TYPE_ANALYZE);
  assert!(plan.not_fill_cache);
  assert_eq!(plan.request_source, "internal_stats");
  assert_eq!(plan.output_offset_li, vec![0]);
  assert!(!plan.is_index());
}

#[test]
fn histogram_and_count_min_sketch_estimate_selectivity() {
  let sample_li = vec![1.0, 1.0, 2.0, 3.0, 4.0, 5.0, 5.0, 9.0];
  let histogram = Histogram::equi_height(sample_li.clone(), 4);
  assert!(histogram.selectivity_range(Some(1.0), Some(5.0)) > 0.5);
  assert_eq!(histogram.selectivity_range(Some(100.0), Some(200.0)), 0.0);

  let mut sketch = CountMinSketch::new(64, 4);
  for _ in 0..7 {
    sketch.add(b"alpha", 1);
  }
  sketch.add(b"beta", 1);
  assert!(sketch.estimate(b"alpha") >= 7);
  assert!(sketch.estimate(b"beta") >= 1);

  let stat = ColumnStat::from_sample(SqlType::Int8, &sample_li, 8, 4);
  assert!(stat.selectivity_eq(1.0) > 0.0);
}

#[test]
fn join_reordering_uses_dp_under_eight_relations() -> Result<(), Error> {
  let rel_li = [
    RelStat::new(1000.0, 100, false),
    RelStat::new(10.0, 10, true),
    RelStat::new(500.0, 50, false),
  ];
  let edge_li = [
    JoinEdge::new(0, 1, 0.01, true),
    JoinEdge::new(1, 2, 0.02, true),
  ];
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.algorithm, ReorderAlgorithm::DynamicProgramming);
  assert_eq!(plan.leaf_cnt(), 3);
  assert!(matches!(
    plan.left.as_ref().map(|left| left.kind),
    Some(JoinKindPlan::HashJoin | JoinKindPlan::MergeJoin)
  ));
  Ok(())
}

#[test]
fn join_reordering_falls_back_to_greedy_above_eight() -> Result<(), Error> {
  let rel_li: Vec<_> = (0..9)
    .map(|index| RelStat::new(100.0 + index as f64, 10, false))
    .collect();
  let edge_li: Vec<_> = (0..8)
    .map(|index| JoinEdge::new(index, index + 1, 0.1, true))
    .collect();
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.algorithm, ReorderAlgorithm::Greedy);
  assert_eq!(plan.leaf_cnt(), 9);
  Ok(())
}

#[test]
fn rls_scan_filter_is_kept_in_range_pruning() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL PRIMARY KEY);\
     CREATE POLICY docs_read ON docs USING (id >= 42);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "exec={:?} local={:?}",
    split.exec_li,
    split.local_li
  );
  assert!(
    split
      .range_li
      .iter()
      .any(|range| matches!(range.begin, KeyBound::Included(_))),
    "RLS predicate must prune the scan"
  );
  Ok(())
}

#[test]
fn non_leakproof_user_filter_stays_above_the_rls_barrier() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL PRIMARY KEY);\
     CREATE POLICY docs_read ON docs USING (id >= 42);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs WHERE id + 1 > 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "the leakproof policy predicate may still prune"
  );
  assert!(
    split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "the non-leakproof arithmetic predicate must stay local: exec={:?} local={:?}",
    split.exec_li,
    split.local_li
  );
  Ok(())
}

#[test]
fn float_guard_and_local_filter_block_limit_pushdown() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain WHERE score > 1.0 LIMIT 5")?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Limit { .. })));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
  Ok(())
}

#[test]
fn join_is_a_pipeline_barrier() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT p.id FROM plain p JOIN plain q ON p.id = q.id WHERE p.id > 1 LIMIT 3",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_join);
  assert!(split.exec_li.is_empty(), "no operator may cross a join");
  assert!(split.has_local(|local| matches!(local, LocalExec::Join)));
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  Ok(())
}

#[test]
fn memcomparable_ranges_order_numerically() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain WHERE id >= 5 AND id < 10")?;
  let pred = filter_pred(&plan, plan.root()).ok_or(Error::InvalidPlan("missing filter"))?;
  let reference = plan.as_ref();
  let scan = first_node(&plan, |node| matches!(node, PlanNode::Scan(_)))
    .and_then(|node| match node {
      PlanNode::Scan(scan) => Some(scan.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing scan"))?;
  let key_slot = scan.key_slot.unwrap_or(0);
  let pruned = prune_scan(&reference, Some(pred), key_slot, None)?;
  let range = pruned
    .range_li
    .first()
    .ok_or(Error::InvalidPlan("missing range"))?;
  let low = literal_key_bytes(
    &reference,
    SqlType::Int8,
    find_literal(&plan, pred, 5).ok_or(Error::InvalidPlan("literal 5"))?,
  )
  .ok_or(Error::InvalidPlan("literal 5"))?;
  let high = literal_key_bytes(
    &reference,
    SqlType::Int8,
    find_literal(&plan, pred, 10).ok_or(Error::InvalidPlan("literal 10"))?,
  )
  .ok_or(Error::InvalidPlan("literal 10"))?;
  assert!(low < high, "memcomparable encoding must order 5 before 10");
  assert_eq!(range.begin, KeyBound::Included(low));
  assert_eq!(range.end, KeyBound::Excluded(high));
  Ok(())
}

fn find_literal(
  plan: &PlanIr,
  root: anydb_expr::ExprId,
  wanted: i64,
) -> Option<anydb_expr::ExprId> {
  let _ = root;
  let ir = plan.expr_ir();
  for index in 0..ir.node_li().len() {
    let Ok(index) = u32::try_from(index) else {
      break;
    };
    let id = anydb_expr::ExprId(index);
    match ir.node(id)? {
      ExprNode::Int1(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int2(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int4(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int8(value) if *value == wanted => return Some(id),
      _ => {}
    }
  }
  None
}

#[test]
fn static_in_list_emits_runtime_filter() -> Result<(), Error> {
  let schema = plain_schema()?;
  let value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  let sql = format!("SELECT id FROM plain WHERE id IN ({})", value_li.join(","));
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  let hint = split
    .runtime_filter
    .ok_or(Error::InvalidPlan("missing runtime filter"))?;
  assert_eq!(hint.kind, RuntimeFilterKind::StaticIn);
  assert!(hint.is_enabled());
  assert!(hint.build_row_cnt >= 128);
  Ok(())
}

#[test]
fn runtime_filter_disabled_for_null_and_not_in() -> Result<(), Error> {
  let schema = plain_schema()?;
  let mut value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  value_li.push(String::from("NULL"));
  let sql = format!("SELECT id FROM plain WHERE id IN ({})", value_li.join(","));
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.runtime_filter.is_none());

  let value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  let sql = format!(
    "SELECT id FROM plain WHERE id NOT IN ({})",
    value_li.join(",")
  );
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.runtime_filter.is_none());
  Ok(())
}

#[test]
fn runtime_filter_disabled_for_non_binary_collation() -> Result<(), Error> {
  let schema = plain_schema()?;
  let value_li: Vec<String> = (1..=128).map(|value| format!("'name{value}'")).collect();
  let sql = format!(
    "SELECT id FROM plain WHERE name IN ({})",
    value_li.join(",")
  );
  let plan = bind(&schema, &sql)?;
  let ctx = SplitterCtx {
    collation_is_binary: false,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(split.runtime_filter.is_none());
  Ok(())
}

#[test]
fn vector_desc_is_not_pushed() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain ORDER BY emb <-> $1 DESC LIMIT 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(!split.has_exec(|exec| matches!(
    exec,
    TiKvExec::TopN {
      vector_metric: Some(_),
      ..
    }
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}

#[test]
fn pg19_virtual_catalogs_and_unknown_type_sqlstate() -> Result<(), Error> {
  let schema = plain_schema()?;
  assert!(bind(&schema, "SELECT gss_authenticated FROM pg_stat_gssapi").is_ok());
  assert!(bind(&schema, "SELECT usename FROM pg_user").is_ok());
  assert!(bind(&schema, "SELECT seqrelid FROM pg_sequence").is_ok());
  assert!(bind(&schema, "SELECT datlocale FROM pg_database").is_ok());

  let error = SchemaSnapshot::from_ddl("CREATE TABLE bad (x no_such_type);").err();
  assert_eq!(
    error.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_OBJECT)
  );
  Ok(())
}

#[test]
fn hash_join_emits_runtime_filter_hint() -> Result<(), Error> {
  let rel_li = [
    RelStat::new(1000.0, 100, false),
    RelStat::new(500.0, 50, false),
  ];
  let edge_li = [JoinEdge::new(0, 1, 0.01, true)];
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  let hint = plan
    .runtime_filter
    .ok_or(Error::InvalidPlan("missing hash join hint"))?;
  assert_eq!(hint.kind, RuntimeFilterKind::HashJoinBuild);
  Ok(())
}
