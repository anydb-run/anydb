//! r8p3 regressions: a literal on the left of `LIKE` is not a prefix
//! condition, and the shared pattern parser separates exact, necessary and
//! unprunable `LIKE` ranges.

use core::num::NonZeroU32;
use std::borrow::Cow;

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, KeyBound, KeyRange, OrgId, SchemaId, ScopeId, SqlType,
  TableId, TierPolicy,
};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprNode, ParamValue, eval_row};
use anydb_index::index_prefix;
use anydb_plan::{
  BoundValue, Error, ExprTy, PlanId, PlanIr, PlanNode, ScanNode, Slot, StatsCatalog, TableSnapshot,
  opt::{ColumnStat, OptimizerPipeline, TableStat, keyrange, prune_scan},
};
use anydb_tuple::{KeyDatum, encode_key};

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn expr_id(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> ExprId {
  plan
    .push_expr(
      node,
      ExprTy {
        sql_type,
        nullable: true,
      },
    )
    .expect("expression")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr_id(plan, ExprNode::Binary { op, left, right }, SqlType::Bool)
}

fn column_slot(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExprId {
  expr_id(plan, ExprNode::Column(slot), sql_type)
}

fn column(plan: &mut PlanIr, sql_type: SqlType) -> ExprId {
  column_slot(plan, 0, sql_type)
}

fn text_key(text: &str) -> Vec<u8> {
  let mut out = Vec::new();
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(text.as_bytes())), &mut out).expect("text key");
  out
}

fn short_words(alphabet: &[char], max_len: usize) -> Vec<String> {
  let mut out = vec![String::new()];
  let mut frontier = vec![String::new()];
  for _ in 0..max_len {
    let mut next = Vec::new();
    for word in &frontier {
      for &ch in alphabet {
        let mut candidate = word.clone();
        candidate.push(ch);
        out.push(candidate.clone());
        next.push(candidate);
      }
    }
    frontier = next;
  }
  out
}

fn like_param_plan(pattern: &str) -> (PlanIr, ExprId) {
  let mut plan = PlanIr::new();
  let slot = plan
    .push_slot(Slot::Literal(BoundValue::Text(pattern.to_owned())))
    .expect("literal slot");
  let col = column(&mut plan, SqlType::Text);
  let lit = expr_id(&mut plan, ExprNode::Param(slot), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Like, col, lit);
  (plan, pred)
}

#[test]
fn r8p3_shared_pattern_parser_classifies_exact_necessary_unprunable() {
  use keyrange::{LikePrefix, like_prefix};

  assert_eq!(like_prefix("abc%"), LikePrefix::Exact(Cow::Borrowed("abc")));
  assert_eq!(
    like_prefix("abc"),
    LikePrefix::Necessary(Cow::Borrowed("abc"))
  );
  assert_eq!(
    like_prefix("ab_c%"),
    LikePrefix::Necessary(Cow::Borrowed("ab"))
  );
  assert_eq!(
    like_prefix("ab%c"),
    LikePrefix::Necessary(Cow::Borrowed("ab"))
  );
  assert_eq!(like_prefix("%abc"), LikePrefix::Unprunable);
  assert_eq!(like_prefix("_abc"), LikePrefix::Unprunable);
  assert_eq!(like_prefix(""), LikePrefix::Unprunable);
  assert_eq!(
    like_prefix("abc\\_%"),
    LikePrefix::Exact(Cow::Owned(String::from("abc_")))
  );
  assert_eq!(
    like_prefix("abc\\\\%"),
    LikePrefix::Exact(Cow::Owned(String::from("abc\\")))
  );
  assert_eq!(
    like_prefix("abc\\%"),
    LikePrefix::Necessary(Cow::Owned(String::from("abc%")))
  );
  assert_eq!(like_prefix("abc\\"), LikePrefix::Unprunable);
}

#[test]
fn r8p3_like_constant_patterns_keep_the_expected_depth() {
  let cases = [
    ("abc%", true, false),
    ("abc", false, false),
    ("ab_c%", false, false),
    ("ab%c", false, false),
    ("%abc", false, true),
    ("_abc", false, true),
    ("\\%", false, false),
    ("abc\\%", false, false),
    ("abc\\\\%", true, false),
    ("abc\\_%", true, false),
    ("abc\\", false, true),
    ("", false, true),
  ];
  for (pattern, full, unprunable) in cases {
    let mut plan = PlanIr::new();
    let col = column(&mut plan, SqlType::Text);
    let lit = expr_id(&mut plan, ExprNode::Text(pattern), SqlType::Text);
    let pred = compare(&mut plan, BinaryOp::Like, col, lit);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert_eq!(pruned.full, full, "pattern {pattern:?}");
    if unprunable {
      assert_eq!(
        pruned.range_li,
        vec![KeyRange::all()],
        "pattern {pattern:?} must stay unpruned"
      );
    }
  }
}

#[test]
fn r8p3_exhaustive_short_patterns_contain_every_match() {
  let alphabet = ['a', 'b', '%', '_', '\\'];
  let patterns = short_words(&alphabet, 3);
  let texts = short_words(&alphabet, 3);
  for pattern in &patterns {
    let (plan, pred) = like_param_plan(pattern);
    let plan_ref = plan.as_ref();
    let pruned = prune_scan(&plan_ref, Some(pred), 0, None).expect("prune");
    for text in &texts {
      let col_li = [Datum::Text(text.as_str())];
      let param_li = [Datum::Text(pattern.as_str())];
      let ctx = EvalCtx::new(&col_li, &param_li);
      let matched = match eval_row(&plan_ref.expr, pred, &ctx) {
        Ok(Datum::Bool(value)) => value,
        Ok(Datum::Null) => false,
        Ok(other) => panic!("unexpected LIKE result {other:?}"),
        Err(_) => {
          assert!(
            !pruned.full,
            "invalid LIKE pattern {pattern:?} must remain unprunable"
          );
          continue;
        }
      };
      let key = text_key(text);
      let inside = pruned.range_li.iter().any(|range| range.contains(&key));
      assert!(
        !matched || inside,
        "pattern {pattern:?} matched {text:?} outside {:?}",
        pruned.range_li
      );
      if pruned.full {
        assert_eq!(
          inside, matched,
          "exact range for pattern {pattern:?} disagreed on {text:?}"
        );
      }
    }
  }
}

#[test]
fn r8p3_literals_on_the_left_of_like_never_prune() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let lit = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Like, lit, col);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);

  let mut plan = PlanIr::new();
  let col_a = column(&mut plan, SqlType::Text);
  let lit_a = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let left = compare(&mut plan, BinaryOp::Like, lit_a, col_a);
  let col_b = column(&mut plan, SqlType::Text);
  let lit_b = expr_id(&mut plan, ExprNode::Text("cd%"), SqlType::Text);
  let right = compare(&mut plan, BinaryOp::Like, lit_b, col_b);
  let pred = expr_id(&mut plan, ExprNode::And(left, right), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(
    !pruned.full,
    "reversed LIKE conjuncts must keep the original predicate"
  );
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);

  let mut plan = PlanIr::new();
  let col_a = column(&mut plan, SqlType::Text);
  let lit_a = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let left = compare(&mut plan, BinaryOp::Like, col_a, lit_a);
  let col_b = column(&mut plan, SqlType::Text);
  let lit_b = expr_id(&mut plan, ExprNode::Text("cd%"), SqlType::Text);
  let right = compare(&mut plan, BinaryOp::Like, col_b, lit_b);
  let pred = expr_id(&mut plan, ExprNode::And(left, right), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert!(pruned.range_li.is_empty());

  let mut plan = PlanIr::new();
  let col_a = column(&mut plan, SqlType::Text);
  let lit_a = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let left = compare(&mut plan, BinaryOp::Like, col_a, lit_a);
  let col_b = column(&mut plan, SqlType::Text);
  let lit_b = expr_id(&mut plan, ExprNode::Text("cd%"), SqlType::Text);
  let right = compare(&mut plan, BinaryOp::Like, col_b, lit_b);
  let pred = expr_id(&mut plan, ExprNode::Or(left, right), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li.len(), 2);
}

#[test]
fn r8p3_reversed_comparisons_remain_prunable() {
  for op in [
    BinaryOp::Eq,
    BinaryOp::Lt,
    BinaryOp::Le,
    BinaryOp::Gt,
    BinaryOp::Ge,
  ] {
    let mut plan = PlanIr::new();
    let col = column(&mut plan, SqlType::Int8);
    let lit = expr_id(&mut plan, ExprNode::Int8(7), SqlType::Int8);
    let pred = compare(&mut plan, op, lit, col);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert!(pruned.full, "op {op:?} must still commute");
    assert_eq!(pruned.range_li.len(), 1);
    assert!(!pruned.range_li[0].is_empty());
  }
}

#[test]
fn r8p3_like_params_resolve_bound_values_and_leave_unbound_unpruned() {
  let mut plan = PlanIr::new();
  let slot = plan
    .push_slot(Slot::Param(0))
    .expect("runtime parameter slot");
  let col = column(&mut plan, SqlType::Text);
  let lit = expr_id(&mut plan, ExprNode::Param(slot), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Like, col, lit);

  let bound = [Some(ParamValue::Text("ab%"))];
  let pruned =
    keyrange::prune_scan_with_params(&plan.as_ref(), Some(pred), 0, None, &bound).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li.len(), 1);
  assert!(pruned.range_li[0].contains(&text_key("ab%")));
  assert!(!pruned.range_li[0].contains(&text_key("cd%")));

  let unbound = [None];
  let pruned =
    keyrange::prune_scan_with_params(&plan.as_ref(), Some(pred), 0, None, &unbound).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}

#[test]
fn r8p3_null_like_pattern_never_prunes() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let null = expr_id(&mut plan, ExprNode::Null, SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Like, col, null);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}

fn like_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "like_orders",
    scope_id: ScopeId::new(1),
    phys_table_id: 1036,
    col_li: &[
      ("id", SqlType::Int8),
      ("k", SqlType::Text),
      ("n", SqlType::Int8),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "like_orders_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![
    index(201, vec![ColId::new(2)]),
    index(202, vec![ColId::new(3)]),
  ];
  snap
}

fn like_stats(table_id: TableId) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat = |kind| ColumnStat {
    kind,
    numeric_prec: None,
    numeric_scale: None,
    ndv: 1_000,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 1.0,
    sketch: None,
  };
  stats.insert(
    table_id,
    TableStat {
      row_cnt: 100_000,
      col_li: vec![
        col_stat(SqlType::Int8),
        col_stat(SqlType::Text),
        col_stat(SqlType::Int8),
      ],
    },
  );
  stats
}

fn like_scan_plan(table: &TableSnapshot) -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3)]);
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: table.meta.table_id,
    schema_sig: 1,
    scope_id: table.meta.scope_id,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  Ok((plan, scan_id))
}

#[test]
fn r8p3_index_merge_rejects_reversed_like_arms() -> Result<(), Error> {
  let table = like_table();
  let stats = like_stats(table.meta.table_id);
  let (mut plan, scan_id) = like_scan_plan(&table)?;
  let lit_ab = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let k_a = column_slot(&mut plan, 1, SqlType::Text);
  let left = compare(&mut plan, BinaryOp::Like, lit_ab, k_a);
  let lit_cd = expr_id(&mut plan, ExprNode::Text("cd%"), SqlType::Text);
  let k_b = column_slot(&mut plan, 1, SqlType::Text);
  let right = compare(&mut plan, BinaryOp::Like, lit_cd, k_b);
  let or_pred = expr(&mut plan, ExprNode::Or(left, right), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;

  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  assert!(plan.index_merge_of(scan_id).is_none());
  Ok(())
}

#[test]
fn r8p3_index_merge_keeps_forward_like_range() -> Result<(), Error> {
  let table = like_table();
  let mut stats = StatsCatalog::new();
  let id_stat = ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv: 1_000,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 1.0,
    sketch: None,
  };
  let sample_li: Vec<Vec<u8>> = (b'a'..=b'z')
    .flat_map(|first| {
      (b'a'..=b'z').map(move |second| {
        let mut buf = anydb_index::IndexKeyBuf::new();
        let raw = [first, second];
        let _ = anydb_index::encode_key_col_into(anydb_base::Datum::Bytea(&raw), &mut buf);
        buf.to_vec()
      })
    })
    .collect();
  let mut k_stat = ColumnStat::from_byte_sample(SqlType::Text, sample_li, 100_000, 32);
  k_stat.correlation = 1.0;
  let mut n_stat = id_stat.clone();
  n_stat.ndv = 10_000;
  stats.insert(
    table.meta.table_id,
    TableStat {
      row_cnt: 100_000,
      col_li: vec![id_stat, k_stat, n_stat],
    },
  );
  let (mut plan, scan_id) = like_scan_plan(&table)?;
  let k = column_slot(&mut plan, 1, SqlType::Text);
  let lit_ab = expr_id(&mut plan, ExprNode::Text("ab%"), SqlType::Text);
  let left = compare(&mut plan, BinaryOp::Like, k, lit_ab);
  let n = column_slot(&mut plan, 2, SqlType::Int8);
  let lit_n = expr_id(&mut plan, ExprNode::Int8(42), SqlType::Int8);
  let right = compare(&mut plan, BinaryOp::Eq, n, lit_n);
  let or_pred = expr(&mut plan, ExprNode::Or(left, right), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;

  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  let branch = merge
    .branch_li
    .iter()
    .find(|branch| branch.index_id == Some(IndexId::new(201)))
    .expect("secondary branch");
  assert_eq!(branch.range_li.len(), 1);
  let mut expected = index_prefix(
    table.meta.phys_table_id,
    IndexId::new(201),
    table.meta.scope_id,
  )
  .map_err(|_| Error::Internal("index prefix"))?;
  expected.extend_from_slice(&text_key("ab"));
  match &branch.range_li[0].begin {
    KeyBound::Included(begin) => assert_eq!(begin, &expected),
    other => panic!("unexpected lower bound {other:?}"),
  }
  Ok(())
}
