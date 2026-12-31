//! `SYS_STATS`-driven join ordering and point selectivity.

use anydb_base::TableId;
use anydb_plan::{
  NoStatsCatalog, StatsCatalog, StatsCatalogSpi,
  opt::{
    ColumnStat, DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, JoinEdge, JoinPlan, RelStat, TableStat,
    reorder,
  },
};
use anydb_spi_type::SqlType;

fn column(ndv: u64) -> ColumnStat {
  ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 0.0,
    sketch: None,
  }
}

fn table(row_cnt: u64, ndv: u64) -> TableStat {
  TableStat::new(row_cnt, vec![column(ndv)])
}

#[test]
fn table_and_point_estimates_come_from_the_stat_catalog() {
  let mut stat_catalog = StatsCatalog::new();
  stat_catalog.insert(TableId::new(1), table(1_000_000, 1_000));
  stat_catalog.insert(TableId::new(2), table(10, 10));
  assert_eq!(stat_catalog.len(), 2);
  assert!(!stat_catalog.is_empty());

  let big = stat_catalog
    .table_stat(TableId::new(1))
    .expect("table statistics");
  assert_eq!(big.row_cnt, 1_000_000);
  assert_eq!(big.column(0).map(|column| column.ndv), Some(1_000));
  assert_eq!(
    stat_catalog
      .table_stat(TableId::new(2))
      .map(|stat| stat.row_cnt),
    Some(10)
  );

  // A table without an ANALYZE row keeps the conservative point estimate.
  assert_eq!(
    stat_catalog.point_row_cnt(TableId::new(9), 0, 42.0),
    DEFAULT_ROW_CNT * DEFAULT_POINT_SELECTIVITY
  );

  assert_eq!(
    stat_catalog
      .remove(TableId::new(2))
      .map(|stat| stat.row_cnt),
    Some(10)
  );
  assert_eq!(stat_catalog.len(), 1);
}

/// Collects the hash-join node that emitted a runtime filter.
fn hint_node(plan: &JoinPlan) -> Option<&JoinPlan> {
  if plan.runtime_filter.is_some() {
    return Some(plan);
  }
  plan
    .left
    .as_deref()
    .and_then(hint_node)
    .or_else(|| plan.right.as_deref().and_then(hint_node))
}

#[test]
fn the_dynamic_tree_puts_the_smaller_build_side_on_the_left() {
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(10.0, 10, false),
  ];
  let edge_li = [
    // A leading non-equi edge must not force the key type back to `Int8`.
    JoinEdge::new_typed(0, 1, 0.5, false, SqlType::Text),
    JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int4),
  ];
  let plan = reorder(&rel_li, &edge_li).expect("join plan");
  let hint = plan.runtime_filter.expect("hash-join hint");
  assert_eq!(hint.sql_type, SqlType::Int4);
  assert_eq!(hint.build_row_cnt, 10);
  // The build side is the 10-row relation and occupies `left`.
  assert_eq!(plan.left.as_deref().and_then(|left| left.rel), Some(1));
  assert_eq!(plan.right.as_deref().and_then(|right| right.rel), Some(0));
}

#[test]
fn greedy_flips_the_build_side_and_counts_the_smaller_relation() {
  let stat_li: Vec<RelStat> = (0..9)
    .map(|index| {
      if index == 0 {
        RelStat::new(10.0, 10, false)
      } else {
        RelStat::new(1_000.0, 100, false)
      }
    })
    .collect();
  let edge_li = [
    JoinEdge::new_typed(0, 1, 0.5, false, SqlType::Text),
    JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int4),
  ];
  let plan = reorder(&stat_li, &edge_li).expect("greedy plan");
  let node = hint_node(&plan).expect("hash-join node");
  let hint = node.runtime_filter.as_ref().expect("hint");
  assert_eq!(hint.sql_type, SqlType::Int4);
  assert_eq!(hint.build_row_cnt, 10);
  assert_eq!(node.left.as_deref().and_then(|left| left.rel), Some(0));
  assert_eq!(node.right.as_deref().and_then(|right| right.rel), Some(1));
}

#[test]
fn point_selectivity_uses_column_statistics() {
  let mut stat_catalog = StatsCatalog::new();
  stat_catalog.insert(TableId::new(1), table(1_000_000, 1_000));
  let selectivity = stat_catalog.point_selectivity(TableId::new(1), 0, 42.0);
  assert!((selectivity - 0.001).abs() < 1e-9);
  assert!((stat_catalog.point_row_cnt(TableId::new(1), 0, 42.0) - 1_000.0).abs() < 1.0);

  let unknown = NoStatsCatalog;
  assert_eq!(
    unknown.point_selectivity(TableId::new(1), 0, 42.0),
    DEFAULT_POINT_SELECTIVITY
  );
  assert_eq!(
    unknown.point_row_cnt(TableId::new(1), 0, 42.0),
    DEFAULT_ROW_CNT * DEFAULT_POINT_SELECTIVITY
  );
}
