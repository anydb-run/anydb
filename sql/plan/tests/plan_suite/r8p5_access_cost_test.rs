//! r8p5 access-path bounds: dominance replaces fixed weights and the primary
//! key and secondary index candidates share one proof-based selection rule.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_plan::{
  TableSnapshot,
  opt::{
    AccessBound, AccessSource, BoundCount, BoundSource, IndexPredicate, IndexProbe, MissingInfo,
    index_choice_li_with_limit, select_index, select_scan_access, select_scan_access_with_limit,
  },
};
use hipstr::LocalHipStr;

use crate::support::{SharedTableSpec, index, shared_table};

fn table() -> TableSnapshot {
  let mut snapshot = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "event",
    scope_id: ScopeId::new(1),
    phys_table_id: 1,
    col_li: &[
      ("id", SqlType::Int8),
      ("a", SqlType::Int8),
      ("b", SqlType::Int8),
      ("payload", SqlType::Int8),
    ],
  });
  snapshot.meta.constraint_li.push(ConstraintMeta {
    name: LocalHipStr::from("event_pkey"),
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  });
  snapshot
}

#[derive(Debug, PartialEq, Eq)]
struct BoundSummary {
  key_read: BoundCount,
  key_source: Vec<&'static str>,
  row_fetch: BoundCount,
  serial_rounds: u8,
  sort_rows: BoundCount,
  sort_source: Vec<&'static str>,
  missing: Vec<&'static str>,
}

fn bound_summary(bound: AccessBound) -> BoundSummary {
  BoundSummary {
    key_read: bound.key_read,
    key_source: bound.key_read_source.label_li(),
    row_fetch: bound.row_fetch,
    serial_rounds: bound.serial_rounds,
    sort_rows: bound.sort_rows,
    sort_source: bound.sort_source.label_li(),
    missing: bound.missing.label_li(),
  }
}

#[test]
fn r8p5_distribution_and_index_id_swaps_keep_the_same_bound_sources() {
  let pred_li = [
    IndexPredicate::eq(ColId::new(2)),
    IndexPredicate::eq(ColId::new(3)),
  ];
  let projection = [ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    ..IndexProbe::default()
  };

  let mut forward = table();
  forward.meta.index_li = vec![
    index(101, vec![ColId::new(2)]),
    index(102, vec![ColId::new(3)]),
  ];
  let mut swapped = table();
  swapped.meta.index_li = vec![
    index(102, vec![ColId::new(2)]),
    index(101, vec![ColId::new(3)]),
  ];

  let first = select_index(&forward.meta, &probe).expect("first choice");
  let second = select_index(&swapped.meta, &probe).expect("swapped choice");
  assert_eq!(first.index.index_id, IndexId::new(101));
  assert_eq!(second.index.index_id, IndexId::new(101));
  assert_ne!(first.index.key_col_li, second.index.key_col_li);

  // The two predicates are incomparable. Both paths report Unknown with the
  // same proof source and missing distribution evidence; neither invents a
  // fixed weight or calls index numbering a cost.
  assert_eq!(bound_summary(first.bound), bound_summary(second.bound));
  assert_eq!(first.bound.key_read, BoundCount::Unknown);
  assert!(
    first
      .bound
      .key_read_source
      .contains(BoundSource::EQUALITY_KEY_PREFIX)
  );
  assert!(
    !first
      .bound
      .key_read_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );
  assert_eq!(first.bound.row_fetch, BoundCount::Unknown);
  assert_eq!(first.bound.serial_rounds, 2);
  assert_eq!(first.bound.sort_rows, BoundCount::AtMost(0));
  assert!(
    first
      .bound
      .sort_source
      .contains(BoundSource::NO_ORDER_REQUESTED)
  );
  assert!(
    first
      .bound
      .missing
      .contains(MissingInfo::COLUMN_DISTRIBUTION)
  );

  let enumerated = index_choice_li_with_limit(&forward.meta, &probe, None);
  assert_eq!(enumerated.len(), 2);
  assert_eq!(enumerated[0].bound, enumerated[1].bound);
  assert!(
    enumerated
      .iter()
      .all(|choice| choice.bound.key_read == BoundCount::Unknown)
  );
}

#[test]
fn r8p5_unique_point_and_nullable_ranges_have_distinct_bounds() {
  let mut snapshot = table();
  let mut unique = index(201, vec![ColId::new(2)]);
  unique.unique = true;
  snapshot.meta.index_li = vec![unique];

  let eq_pred = [IndexPredicate::eq(ColId::new(2))];
  let projection = [ColId::new(4)];
  let eq_probe = IndexProbe {
    pred_li: &eq_pred,
    projection_li: &projection,
    ..IndexProbe::default()
  };
  let point = select_index(&snapshot.meta, &eq_probe).expect("point choice");
  assert_eq!(point.bound.key_read, BoundCount::AtMost(1));
  assert!(
    point
      .bound
      .key_read_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );
  assert_eq!(point.bound.row_fetch, BoundCount::AtMost(1));
  assert!(
    point
      .bound
      .row_fetch_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );
  assert_eq!(point.bound.serial_rounds, 2);

  // A unique index on a nullable column can hold repeated NULLs. The range
  // predicate cannot prove a point mass, so the unique bound is not applied.
  let range_pred = [IndexPredicate::range(ColId::new(2))];
  let range_probe = IndexProbe {
    pred_li: &range_pred,
    projection_li: &projection,
    ..IndexProbe::default()
  };
  let range_choice = select_index(&snapshot.meta, &range_probe).expect("range choice");
  assert_eq!(range_choice.bound.key_read, BoundCount::Unknown);
  assert!(
    !range_choice
      .bound
      .key_read_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );
  assert!(
    range_choice
      .bound
      .missing
      .contains(MissingInfo::COLUMN_DISTRIBUTION)
  );
}

#[test]
fn r8p5_covering_and_limit_bounds_report_their_sources() {
  let mut snapshot = table();
  let mut idx = index(301, vec![ColId::new(2)]);
  idx.include_col_li.push(ColId::new(4));
  snapshot.meta.index_li = vec![idx];

  let pred_li = [IndexPredicate::eq(ColId::new(2))];
  let projection = [ColId::new(4)];
  let ordered_probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    order_col_li: &[ColId::new(2)],
    ..IndexProbe::default()
  };
  let covering = select_index(&snapshot.meta, &ordered_probe).expect("covering choice");
  assert!(covering.covering);
  assert_eq!(covering.bound.row_fetch, BoundCount::AtMost(0));
  assert!(
    covering
      .bound
      .row_fetch_source
      .contains(BoundSource::COVERING_INDEX)
  );
  assert_eq!(covering.bound.sort_rows, BoundCount::AtMost(0));
  assert!(
    covering
      .bound
      .sort_source
      .contains(BoundSource::ORDERED_PATH)
  );
  assert_eq!(covering.bound.serial_rounds, 1);

  // Exact equality span, covering projection and resolved LIMIT cap the key
  // read even without column distribution evidence.
  let limited =
    select_scan_access_with_limit(&snapshot.meta, &ordered_probe, Some(5)).expect("limited choice");
  assert_eq!(limited.bound.key_read, BoundCount::AtMost(5));
  assert!(
    limited
      .bound
      .key_read_source
      .contains(BoundSource::LIMIT_CAP)
  );
  assert!(
    limited
      .bound
      .key_read_source
      .contains(BoundSource::EQUALITY_KEY_PREFIX)
  );
  assert_eq!(limited.bound.row_fetch, BoundCount::AtMost(0));

  // An unmatched sort blocks limit pushdown and leaves sort memory unbounded.
  let wrong_order = [ColId::new(3)];
  let sorted_probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    order_col_li: &wrong_order,
    ..IndexProbe::default()
  };
  let unordered =
    select_scan_access_with_limit(&snapshot.meta, &sorted_probe, Some(5)).expect("sorted choice");
  assert_eq!(unordered.bound.key_read, BoundCount::Unknown);
  assert!(
    !unordered
      .bound
      .key_read_source
      .contains(BoundSource::LIMIT_CAP)
  );
  assert_eq!(unordered.bound.sort_rows, BoundCount::Unknown);
  assert!(
    unordered
      .bound
      .missing
      .contains(MissingInfo::SORT_INPUT_CARDINALITY)
  );
}

#[test]
fn r8p5_primary_key_and_secondary_candidates_share_one_rule() {
  let mut snapshot = table();
  let mut secondary_id = index(401, vec![ColId::new(1)]);
  secondary_id.unique = true;
  snapshot.meta.index_li = vec![index(402, vec![ColId::new(2)]), secondary_id];

  // A unique equality on the primary key proves a one-row table lookup.
  let pk_pred = [IndexPredicate::eq(ColId::new(1))];
  let projection = [ColId::new(4)];
  let pk_probe = IndexProbe {
    pred_li: &pk_pred,
    projection_li: &projection,
    ..IndexProbe::default()
  };
  let pk = select_scan_access(&snapshot.meta, &pk_probe).expect("pk choice");
  assert_eq!(pk.source, AccessSource::PrimaryKey);
  assert_eq!(pk.bound.key_read, BoundCount::AtMost(1));
  assert!(
    pk.bound
      .key_read_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );
  assert_eq!(pk.bound.row_fetch, BoundCount::AtMost(0));
  assert!(
    pk.bound
      .row_fetch_source
      .contains(BoundSource::PRIMARY_KEY_PATH)
  );
  assert_eq!(pk.bound.serial_rounds, 1);

  // A predicate on a non-key column narrows the index range enough to beat the
  // full table path, while still recording the missing distribution evidence.
  let pred = [IndexPredicate::eq(ColId::new(2))];
  let probe = IndexProbe {
    pred_li: &pred,
    projection_li: &projection,
    ..IndexProbe::default()
  };
  let chosen = select_scan_access(&snapshot.meta, &probe).expect("secondary choice");
  let AccessSource::Index(index) = chosen.source else {
    panic!("expected secondary index, got {:?}", chosen.source);
  };
  assert_eq!(index.index_id, IndexId::new(402));
  assert_eq!(chosen.bound.key_read, BoundCount::Unknown);
  assert_eq!(chosen.bound.serial_rounds, 2);
  assert!(
    chosen
      .bound
      .missing
      .contains(MissingInfo::COLUMN_DISTRIBUTION)
  );
}

#[test]
fn r8p5_enumerated_paths_record_keys_fetches_rounds_and_sort_memory() {
  let mut snapshot = table();
  let mut unique = index(501, vec![ColId::new(2)]);
  unique.unique = true;
  let mut covering = index(502, vec![ColId::new(2)]);
  covering.include_col_li.push(ColId::new(4));
  let mut ordered = index(503, vec![ColId::new(2)]);
  ordered.include_col_li.push(ColId::new(4));
  snapshot.meta.index_li = vec![unique, covering, ordered];

  let pred_li = [IndexPredicate::eq(ColId::new(2))];
  let projection = [ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    order_col_li: &[ColId::new(2)],
    ..IndexProbe::default()
  };
  let enumerated = index_choice_li_with_limit(&snapshot.meta, &probe, Some(4));
  assert_eq!(enumerated.len(), 3);
  let unique_row = enumerated
    .iter()
    .find(|choice| choice.index.index_id == IndexId::new(501))
    .expect("unique candidate");
  assert_eq!(unique_row.bound.key_read, BoundCount::AtMost(1));
  assert_eq!(unique_row.bound.row_fetch, BoundCount::AtMost(1));
  assert_eq!(unique_row.bound.serial_rounds, 2);
  assert!(
    unique_row
      .bound
      .key_read_source
      .contains(BoundSource::UNIQUE_CONSTRAINT)
  );

  let covering_row = enumerated
    .iter()
    .find(|choice| choice.index.index_id == IndexId::new(502))
    .expect("covering candidate");
  assert_eq!(covering_row.bound.key_read, BoundCount::AtMost(4));
  assert_eq!(covering_row.bound.row_fetch, BoundCount::AtMost(0));
  assert_eq!(covering_row.bound.serial_rounds, 1);
  assert_eq!(covering_row.bound.sort_rows, BoundCount::AtMost(0));
  assert!(
    covering_row
      .bound
      .key_read_source
      .contains(BoundSource::LIMIT_CAP)
  );
  assert!(
    covering_row
      .bound
      .row_fetch_source
      .contains(BoundSource::COVERING_INDEX)
  );

  let ordered_row = enumerated
    .iter()
    .find(|choice| choice.index.index_id == IndexId::new(503))
    .expect("ordered candidate");
  assert_eq!(ordered_row.bound, covering_row.bound);
  assert!(
    ordered_row
      .bound
      .sort_source
      .contains(BoundSource::ORDERED_PATH)
  );
}
