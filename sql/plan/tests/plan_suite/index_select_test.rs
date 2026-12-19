//! Static scan range, composite-PK and secondary-index selection.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta};
use anydb_plan::{
  TableSnapshot,
  opt::{
    IndexPredicate, IndexProbe, PredClass, is_plain_btree, pk_point_col_li, primary_key_col_li,
    select_index,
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
      ("org", SqlType::Int8),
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
    convalidated: true,
    col_li: vec![ColId::new(1), ColId::new(2)],
    expr_raw: None,
  });
  snapshot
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
    ..IndexProbe::default()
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

#[test]
fn order_matching_skips_equality_prefix_columns() {
  let mut snapshot = table();
  snapshot.meta.index_li = vec![index(31, vec![ColId::new(1), ColId::new(4)])];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let order = [ColId::new(1), ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    order_col_li: &order,
    ..IndexProbe::default()
  };
  let choice = select_index(&snapshot.meta, &probe).expect("index choice");
  assert_eq!(choice.eq_prefix_len, 1);
  assert!(choice.ordered);

  let wrong_order = [ColId::new(1), ColId::new(3)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    order_col_li: &wrong_order,
    ..IndexProbe::default()
  };
  let choice = select_index(&snapshot.meta, &probe).expect("index choice");
  assert!(!choice.ordered);
}

#[test]
fn covering_ignores_unreferenced_projection_slots() {
  let mut snapshot = table();
  let mut idx = index(41, vec![ColId::new(1), ColId::new(4)]);
  idx.include_col_li.push(ColId::new(3));
  snapshot.meta.index_li = vec![idx];
  let pred_li = [IndexPredicate::eq(ColId::new(1))];
  let projection = [ColId::new(2), ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    ..IndexProbe::default()
  };
  assert!(
    !select_index(&snapshot.meta, &probe)
      .expect("choice")
      .covering
  );
  let used = [1usize];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &projection,
    used_slot_li: Some(&used),
    ..IndexProbe::default()
  };
  assert!(
    select_index(&snapshot.meta, &probe)
      .expect("choice")
      .covering
  );
}

#[test]
fn expression_and_partial_indexes_match_structural_terms() {
  use anydb_expr::{ExprId, ExprIr, ExprNode, FuncId};
  use anydb_index::encode_expr;
  use anydb_plan::opt::index::{ExprProbe, IndexExprPredicate};

  let mut snapshot = table();
  let expr_nodes = [
    ExprNode::Column(3),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let expr_args = [ExprId(0)];
  let expr_raw = encode_expr(&expr_nodes, &expr_args, ExprId(1)).expect("encode expression");
  let pred_raw =
    encode_expr(&[ExprNode::Column(1)], &[], ExprId(0)).expect("encode predicate");
  let mut idx = index(51, Vec::new());
  idx.expr_raw = Some(expr_raw);
  idx.pred_raw = Some(pred_raw);
  snapshot.meta.index_li = vec![idx];

  let query_nodes = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let query_args = [ExprId(0)];
  let ir = ExprIr::new(&query_nodes, &query_args);
  let slots = [ColId::new(3)];
  let expr_pred = [IndexExprPredicate {
    expr: ExprProbe {
      ir,
      root: ExprId(1),
      slot_col_li: &slots,
      param_li: &[],
    },
    class: PredClass::Eq,
  }];
  let conj_slots = [ColId::new(1)];
  let conj_nodes = [ExprNode::Column(0)];
  let conj = [ExprProbe {
    ir: ExprIr::new(&conj_nodes, &[]),
    root: ExprId(0),
    slot_col_li: &conj_slots,
    param_li: &[],
  }];
  let probe = IndexProbe {
    expr_pred_li: &expr_pred,
    ..IndexProbe::default()
  };
  assert!(select_index(&snapshot.meta, &probe).is_none());
  let probe = IndexProbe {
    expr_pred_li: &expr_pred,
    conj_li: &conj,
    ..IndexProbe::default()
  };
  let choice = select_index(&snapshot.meta, &probe).expect("expression choice");
  assert_eq!(choice.eq_prefix_len, 1);
  assert!(!choice.covering);
}
