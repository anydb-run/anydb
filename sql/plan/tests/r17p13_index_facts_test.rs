//! Regression tests for r17p13: secondary-index facts stay strongly typed
//! until promoted for mixed access-path comparison, with no `unreachable!`.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, IndexState,
  ReplicaIdentity, TableMeta,
};
use anydb_expr::{ExprId, ExprIr, ExprNode, FuncId};
use anydb_index::encode_expr;
use anydb_plan::opt::{
  AccessSource, BoundCount, BoundSource, IndexPredicate, IndexProbe, PredClass,
  index::{ExprProbe, IndexExprPredicate},
  index_choice_li, index_choice_li_with_limit, select_index, select_scan_access,
};
use hipstr::LocalHipStr;

fn build_meta(index_li: Vec<IndexMeta>) -> TableMeta {
  let col_specs = [
    ("id", SqlType::Int8),
    ("org", SqlType::Int8),
    ("name", SqlType::Text),
    ("created", SqlType::Int8),
  ];
  let column_li = col_specs
    .iter()
    .enumerate()
    .map(|(idx, (name, ty))| {
      let mut col = ColumnMeta::new(ColId::new((idx + 1) as u32), name, *ty);
      col.not_null = true;
      col
    })
    .collect();
  let constraint_li = vec![ConstraintMeta {
    name: LocalHipStr::from("event_pkey"),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 100).expect("non-zero oid"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  }];
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("event"),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1,
    scope_id: Some(ScopeId::new(1)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li,
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn plain_index(id: u64, key_col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(IndexId::new(id), "event_idx", 0, key_col_li)
}

#[test]
fn no_index_and_disabled_indexes_fall_back_cleanly() {
  let pred_li = [IndexPredicate::eq(ColId::new(2))];
  let proj_li = [ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &proj_li,
    ..IndexProbe::default()
  };

  let empty = build_meta(Vec::new());
  assert!(index_choice_li(&empty, &probe).is_empty());
  assert!(select_index(&empty, &probe).is_none());
  let access = select_scan_access(&empty, &probe).expect("fallback primary key");
  assert_eq!(access.source, AccessSource::PrimaryKey);

  let mut write_only = plain_index(11, vec![ColId::new(2)]);
  write_only.state = IndexState::WriteOnly;
  let mut delete_only = plain_index(12, vec![ColId::new(2)]);
  delete_only.state = IndexState::DeleteOnly;
  let mut absent = plain_index(13, vec![ColId::new(2)]);
  absent.state = IndexState::Absent;
  let disabled = build_meta(vec![write_only, delete_only, absent]);
  assert!(index_choice_li(&disabled, &probe).is_empty());
  assert!(select_index(&disabled, &probe).is_none());
  let access = select_scan_access(&disabled, &probe).expect("fallback primary key");
  assert_eq!(access.source, AccessSource::PrimaryKey);
}

#[test]
fn partial_predicate_and_expression_index_respect_typed_facts() {
  let expr_nodes = [
    ExprNode::Column(3),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let expr_args = [ExprId(0)];
  let expr_raw = encode_expr(&expr_nodes, &expr_args, ExprId(1)).expect("encode expression");
  let pred_raw = encode_expr(&[ExprNode::Column(2)], &[], ExprId(0)).expect("encode predicate");

  let mut partial_expr = plain_index(21, Vec::new());
  partial_expr.expr_raw = Some(expr_raw);
  partial_expr.pred_raw = Some(pred_raw);
  let meta = build_meta(vec![partial_expr]);

  let query_nodes = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let query_args = [ExprId(0)];
  let expr_pred_li = [IndexExprPredicate {
    expr: ExprProbe {
      ir: ExprIr::new(&query_nodes, &query_args),
      root: ExprId(1),
      slot_col_li: &[ColId::new(3)],
      param_li: &[],
    },
    class: PredClass::Eq,
  }];

  // Without the entailing conjunct, the partial expression index is excluded.
  let unentailed = IndexProbe {
    expr_pred_li: &expr_pred_li,
    ..IndexProbe::default()
  };
  assert!(index_choice_li(&meta, &unentailed).is_empty());
  assert!(select_index(&meta, &unentailed).is_none());
  assert_eq!(
    select_scan_access(&meta, &unentailed)
      .expect("table fallback")
      .source,
    AccessSource::PrimaryKey
  );

  // With the entailing conjunct, both selection paths pick the expression index.
  let conj_nodes = [ExprNode::Column(0)];
  let conj_li = [ExprProbe {
    ir: ExprIr::new(&conj_nodes, &[]),
    root: ExprId(0),
    slot_col_li: &[ColId::new(2)],
    param_li: &[],
  }];
  let entailed = IndexProbe {
    expr_pred_li: &expr_pred_li,
    conj_li: &conj_li,
    ..IndexProbe::default()
  };
  let choice = select_index(&meta, &entailed).expect("expression index");
  assert_eq!(choice.index.index_id, IndexId::new(21));
  assert_eq!(choice.eq_prefix_len, 1);
  assert!(!choice.covering);

  let mixed = select_scan_access(&meta, &entailed).expect("mixed access choice");
  let AccessSource::Index(idx) = mixed.source else {
    panic!("expected secondary index, got {:?}", mixed.source);
  };
  assert_eq!(idx.index_id, IndexId::new(21));
}

#[test]
fn tied_candidates_stay_deterministic_and_keep_all_usable_choices() {
  let pred_li = [
    IndexPredicate::eq(ColId::new(2)),
    IndexPredicate::eq(ColId::new(4)),
  ];
  let proj_li = [ColId::new(3)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &proj_li,
    ..IndexProbe::default()
  };
  let unrelated = plain_index(300, vec![ColId::new(3)]);
  let forward = build_meta(vec![
    plain_index(102, vec![ColId::new(4)]),
    plain_index(101, vec![ColId::new(2)]),
    unrelated.clone(),
  ]);
  let reversed = build_meta(vec![
    plain_index(101, vec![ColId::new(2)]),
    unrelated,
    plain_index(102, vec![ColId::new(4)]),
  ]);

  // Enumeration retains all usable candidates without silently dropping them.
  assert_eq!(index_choice_li(&forward, &probe).len(), 3);
  assert_eq!(
    index_choice_li_with_limit(&forward, &probe, Some(4)).len(),
    3
  );

  let c1 = select_index(&forward, &probe).expect("first choice");
  let c2 = select_index(&reversed, &probe).expect("reversed choice");
  assert_eq!(c1.index.index_id, IndexId::new(101));
  assert_eq!(c2.index.index_id, IndexId::new(101));
  assert_eq!(c1.bound, c2.bound);
  assert_eq!(c1.bound.key_read, BoundCount::Unknown);
  assert!(
    c1.bound
      .key_read_source
      .contains(BoundSource::EQUALITY_KEY_PREFIX)
  );
}

#[test]
fn replan_after_index_invalidation_preserves_covering_and_order_facts() {
  let mut primary = plain_index(41, vec![ColId::new(2), ColId::new(4)]);
  primary.include_col_li.push(ColId::new(3));
  let mut secondary = plain_index(42, vec![ColId::new(2), ColId::new(4)]);
  secondary.include_col_li.push(ColId::new(3));

  let pred_li = [IndexPredicate::eq(ColId::new(2))];
  let proj_li = [ColId::new(3), ColId::new(4)];
  let order_li = [ColId::new(4)];
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &proj_li,
    order_col_li: &order_li,
    ..IndexProbe::default()
  };

  let before = build_meta(vec![primary.clone(), secondary.clone()]);
  let chosen_before = select_index(&before, &probe).expect("before invalidation");
  assert_eq!(chosen_before.index.index_id, IndexId::new(41));
  assert!(chosen_before.covering);
  assert!(chosen_before.ordered);

  // Invalidate the winning index and replan: the equivalent covering ordered
  // index must be chosen with identical covering and order properties.
  primary.state = IndexState::WriteOnly;
  let after_one = build_meta(vec![primary.clone(), secondary.clone()]);
  let chosen_after_one = select_index(&after_one, &probe).expect("after first invalidation");
  assert_eq!(chosen_after_one.index.index_id, IndexId::new(42));
  assert!(chosen_after_one.covering);
  assert!(chosen_after_one.ordered);
  assert_eq!(chosen_after_one.bound, chosen_before.bound);

  // Invalidate the remaining index and replan: mixed selection must fall back
  // legally to the primary-key path.
  secondary.state = IndexState::DeleteOnly;
  let after_all = build_meta(vec![primary, secondary]);
  assert!(select_index(&after_all, &probe).is_none());
  let fallback = select_scan_access(&after_all, &probe).expect("primary-key fallback");
  assert_eq!(fallback.source, AccessSource::PrimaryKey);
  assert!(fallback.covering);
}
