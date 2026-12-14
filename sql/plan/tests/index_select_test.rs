//! Static scan range, composite-PK and secondary-index selection.

mod support;

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, IndexMeta};
use anydb_plan::{
  TableSnapshot,
  opt::{
    IndexPredicate, IndexProbe, PredClass, is_plain_btree, pk_point_col_li, primary_key_col_li,
    select_index,
  },
};
use hipstr::LocalHipStr;
use support::{SharedTableSpec, shared_table};

fn table() -> TableSnapshot {
  let mut snapshot = shared_table(SharedTableSpec {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "event",
    scope_id: ScopeId::new(1),
    phys_table_id: 1,
    col_li: &[
      ("tenant", SqlType::Int8),
      ("id", SqlType::Int8),
      ("name", SqlType::Text),
      ("created", SqlType::Int8),
    ],
  });
  snapshot.meta.constraint_li.push(ConstraintMeta {
    name: LocalHipStr::from("event_pkey"),
    pg_oid: NonZeroU32::new(1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(1), ColId::new(2)],
    expr_raw: None,
  });
  snapshot
}

fn index(index_id: u64, key_col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(IndexId::new(index_id), "event_idx", 0, key_col_li)
}

#[test]
fn a_composite_primary_key_needs_every_column_pinned() {
  let snapshot = table();
  let pk = primary_key_col_li(&snapshot.meta).expect("primary key");
  assert_eq!(pk, [ColId::new(1), ColId::new(2)]);

  let both = [
    IndexPredicate::eq(ColId::new(1)),
    IndexPredicate::eq(ColId::new(2)),
  ];
  assert_eq!(
    pk_point_col_li(&snapshot.meta, &both),
    Some(pk),
    "both key columns are equality predicates"
  );

  let only_one = [IndexPredicate::eq(ColId::new(1))];
  assert!(pk_point_col_li(&snapshot.meta, &only_one).is_none());
  let range = [
    IndexPredicate::eq(ColId::new(1)),
    IndexPredicate::range(ColId::new(2)),
  ];
  assert!(
    pk_point_col_li(&snapshot.meta, &range).is_none(),
    "a range is not a point get"
  );
}

#[test]
fn the_best_index_balances_prefix_range_coverage_and_order() {
  let mut snapshot = table();
  let mut covering = index(11, vec![ColId::new(1), ColId::new(4)]);
  covering.include_col_li.push(ColId::new(3));
  let trailing = index(12, vec![ColId::new(4)]);
  let mut expression = index(13, vec![ColId::new(3)]);
  expression.expr_raw = Some(vec![9]);
  assert!(!is_plain_btree(&expression));
  snapshot.meta.index_li = vec![trailing, covering, expression];

  let pred_li = [
    IndexPredicate::eq(ColId::new(1)),
    IndexPredicate::range(ColId::new(4)),
  ];
  let projection = [ColId::new(3)];
  let order = [ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    order_col_li: &order,
  };
  let choice = select_index(&snapshot.meta, &probe).expect("index choice");
  assert_eq!(choice.index.index_id, IndexId::new(11));
  assert_eq!(choice.eq_prefix_len, 1);
  assert!(choice.range_after_prefix);
  assert!(choice.covering);
  assert!(choice.ordered);

  // Without the covering index the trailing-key index still matches the order.
  snapshot.meta.index_li = vec![index(12, vec![ColId::new(4)])];
  let choice = select_index(&snapshot.meta, &probe).expect("trailing index");
  assert_eq!(choice.index.index_id, IndexId::new(12));
  assert_eq!(choice.eq_prefix_len, 0);
  assert!(!choice.covering);
}

#[test]
fn predicate_classes_are_distinct() {
  assert_eq!(IndexPredicate::eq(ColId::new(4)).class, PredClass::Eq);
  assert_eq!(IndexPredicate::range(ColId::new(4)).class, PredClass::Range);
}

#[test]
fn an_unrelated_index_never_wins() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(21, vec![ColId::new(3)])];

  // No predicate, projection or sort matches, so every candidate scores zero.
  let probe = IndexProbe::default();
  assert!(select_index(&snapshot.meta, &probe).is_none());
}

#[test]
fn an_empty_projection_keeps_the_predicate_score() {
  let mut snapshot = table();
  let unrelated = index(21, vec![ColId::new(3)]);
  let matched = index(22, vec![ColId::new(1)]);
  snapshot.meta.index_li = vec![unrelated, matched];

  // `COUNT(*)` has no projection, but the equality predicate still selects the
  // index whose leading column it pins.
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let probe = IndexProbe {
    pred_li: &pred_li,
    ..IndexProbe::default()
  };
  let choice = select_index(&snapshot.meta, &probe).expect("predicate index");
  assert_eq!(choice.index.index_id, IndexId::new(22));
  assert_eq!(choice.eq_prefix_len, 1);
  // An empty projection never claims coverage, so the bonus cannot reorder the
  // choice when several indexes share the same predicate.
  assert!(!choice.covering);
}
