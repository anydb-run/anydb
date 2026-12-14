//! Cost-based access path choice between a scan and a secondary index.

mod support;

use anydb_base::{ColId, DatabaseId, IndexId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_catalog::IndexMeta;
use anydb_plan::{
  TableSnapshot,
  opt::{AccessPath, AccessProbe, IndexPredicate, IndexProbe, select_access_path},
};
use support::{SharedTableSpec, shared_table};

fn table() -> TableSnapshot {
  shared_table(SharedTableSpec {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "event",
    scope_id: ScopeId::new(1),
    phys_table_id: 1,
    col_li: &[
      ("id", SqlType::Int8),
      ("name", SqlType::Text),
      ("created", SqlType::Int8),
    ],
  })
}

fn index(index_id: u64, key_col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(IndexId::new(index_id), "event_idx", 0, key_col_li)
}

fn probe<'a>(
  pred_li: &'a [IndexPredicate],
  projection_li: &'a [ColId],
  selectivity: f64,
  correlation: f64,
) -> AccessProbe<'a> {
  AccessProbe {
    probe: IndexProbe {
      pred_li,
      projection_li,
      order_col_li: &[],
    },
    table_row_cnt: 1_000_000.0,
    selectivity,
    correlation,
    row_width: 100.0,
  }
}

#[test]
fn a_low_selectivity_index_beats_the_full_scan() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(11, vec![ColId::new(1)])];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let projection = [ColId::new(2)];
  let probe = probe(&pred_li, &projection, 0.001, 0.0);
  let (path, choice, cost) = select_access_path(&snapshot.meta, &probe);
  assert_eq!(path, AccessPath::IndexLookUp);
  assert_eq!(
    choice.map(|choice| choice.index.index_id),
    Some(IndexId::new(11))
  );
  assert!(cost.total_cost > 0.0);
}

#[test]
fn a_scattered_half_table_index_loses_to_a_scan() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(11, vec![ColId::new(1)])];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let projection = [ColId::new(2)];
  // Half the table through an uncorrelated index costs more random I/O than
  // reading every page once.
  let probe = probe(&pred_li, &projection, 0.5, 0.0);
  let (path, choice, _) = select_access_path(&snapshot.meta, &probe);
  assert_eq!(path, AccessPath::TableScan);
  assert!(choice.is_none());
}

#[test]
fn a_covering_index_is_chosen_as_index_only() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(12, vec![ColId::new(1)])];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  // Projecting only the index key keeps every fetched column inside the index.
  let projection = [ColId::new(1)];
  let probe = probe(&pred_li, &projection, 0.5, 0.0);
  let (path, choice, _) = select_access_path(&snapshot.meta, &probe);
  assert_eq!(path, AccessPath::IndexOnly);
  assert!(choice.is_some());
}

#[test]
fn correlation_lowers_the_cost_of_a_lookup() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(13, vec![ColId::new(1)])];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let projection = [ColId::new(2)];
  let scattered = select_access_path(&snapshot.meta, &probe(&pred_li, &projection, 0.01, 0.0));
  let ordered = select_access_path(&snapshot.meta, &probe(&pred_li, &projection, 0.01, 1.0));
  assert_eq!(scattered.0, AccessPath::IndexLookUp);
  assert_eq!(ordered.0, AccessPath::IndexLookUp);
  assert!(
    ordered.2.total_cost < scattered.2.total_cost,
    "a correlated column reads fewer random pages"
  );
}
