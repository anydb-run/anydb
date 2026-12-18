//! r8k5a regressions: plan scope ranges delegate to the tuple codec and keep
//! adjacent-scope and pagination boundaries exact.

use anydb_base::{KeyBound, KeyRange, ScopeId, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  BoundValue, ExprTy, PlanIr, Slot,
  opt::{
    SCOPE_KEY_PREFIX, SCOPE_UPPER_TAG, clamp_range, literal_key_bytes, prune_scan, scope_prefix,
    scope_range,
  },
};
use anydb_tuple::{UINT_TAG, encode_scope_datum, scope_prefix_range};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> ExprId {
  plan
    .push_expr(
      node,
      ExprTy {
        sql_type,
        nullable: false,
      },
    )
    .expect("expression")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr(plan, ExprNode::Binary { op, left, right }, SqlType::Bool)
}

fn column(plan: &mut PlanIr, sql_type: SqlType) -> ExprId {
  expr(plan, ExprNode::Column(0), sql_type)
}

fn boundary_scopes() -> [ScopeId; 5] {
  [
    ScopeId::new(0),
    ScopeId::new(1),
    ScopeId::new(0xFF),
    ScopeId::new(0x100),
    ScopeId::new(u64::MAX),
  ]
}

#[test]
fn r8k5a_plan_scope_boundaries_match_tuple_and_empty_endpoints_stay_bounded() {
  assert_eq!(SCOPE_KEY_PREFIX, UINT_TAG);
  assert_eq!(SCOPE_UPPER_TAG, 0x05);

  for scope in boundary_scopes() {
    let prefix = encode_scope_datum(scope.get()).to_vec();
    assert_eq!(scope_prefix(scope), prefix);
    let range = scope_range(scope);
    assert_eq!(range, scope_prefix_range(scope.get()));
    assert_eq!(range.begin, KeyBound::Included(prefix.clone()));
    assert!(
      matches!(&range.end, KeyBound::Excluded(end) if !end.is_empty()),
      "scope={} must keep a non-empty exclusive end: {:?}",
      scope.get(),
      range.end
    );
    if scope.get() == u64::MAX {
      assert_eq!(range.end, KeyBound::Excluded(vec![SCOPE_UPPER_TAG]));
    } else {
      assert_eq!(
        range.end,
        KeyBound::Excluded(encode_scope_datum(scope.get() + 1).to_vec())
      );
    }

    let (start, end) = range.to_kv_bounds();
    assert!(!start.is_empty(), "scope={} start", scope.get());
    assert!(!end.is_empty(), "scope={} end", scope.get());
    assert!(
      start < end,
      "scope={} bounds {start:?} {end:?}",
      scope.get()
    );

    assert_eq!(clamp_range(&KeyRange::all(), scope), Some(range.clone()));
    assert_eq!(clamp_range(&range, scope), Some(range.clone()));

    let before = KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Excluded(vec![0x04]));
    assert_eq!(clamp_range(&before, scope), None, "scope={}", scope.get());
    let after = KeyRange::with_bound(KeyBound::Included(vec![0x05]), KeyBound::Unbounded);
    assert_eq!(clamp_range(&after, scope), None, "scope={}", scope.get());

    let mut plan = PlanIr::new();
    let _ = column(&mut plan, SqlType::Int8);
    let pruned = prune_scan(&plan.as_ref(), None, 0, Some(scope)).expect("prune");
    assert!(!pruned.full);
    assert_eq!(pruned.range_li, vec![range]);
  }
}

#[test]
fn r8k5a_pruned_bytea_ranges_cover_empty_all_ff_and_trailing_zero_tails() {
  let literals: &[&'static [u8]] = &[
    b"",
    &[0x00],
    &[0x61, 0x00],
    &[0x00, 0xFF, 0x00],
    &[0xFF, 0xFF, 0xFF],
  ];
  for scope in boundary_scopes() {
    let prefix = scope_prefix(scope);
    for &raw in literals {
      let mut plan = PlanIr::new();
      let col = column(&mut plan, SqlType::Bytea);
      let slot = plan
        .push_slot(Slot::Literal(BoundValue::Bytea(raw.to_vec())))
        .expect("bytea slot");
      let literal = expr(&mut plan, ExprNode::Param(slot), SqlType::Bytea);
      let key = literal_key_bytes(&plan.as_ref(), SqlType::Bytea, literal).expect("literal key");
      let pred = compare(&mut plan, BinaryOp::Eq, col, literal);
      let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, Some(scope)).expect("prune");
      assert!(pruned.full);
      assert_eq!(pruned.range_li.len(), 1);
      let range = &pruned.range_li[0];
      assert!(!range.is_empty(), "scope={} raw={raw:?}", scope.get());

      let mut begin = prefix.clone();
      begin.extend_from_slice(&key);
      assert_eq!(range.begin, KeyBound::Included(begin.clone()));
      assert!(range.contains(&begin), "scope={} raw={raw:?}", scope.get());
      assert!(
        matches!(&range.end, KeyBound::Excluded(end) if !end.is_empty()),
        "scope={} raw={raw:?} end={:?}",
        scope.get(),
        range.end
      );
      if scope.get() != u64::MAX {
        let mut next = scope_prefix(ScopeId::new(scope.get() + 1));
        next.extend_from_slice(&key);
        assert!(
          !range.contains(&next),
          "scope={} raw={raw:?} leaked into next scope",
          scope.get()
        );
      }
    }
  }
}

#[test]
fn r8k5a_scope_pagination_forward_and_reverse_has_no_gap_or_duplicate() {
  let scopes = [
    ScopeId::new(7),
    ScopeId::new(8),
    ScopeId::new(0xFF),
    ScopeId::new(0x100),
    ScopeId::new(u64::MAX),
  ];
  let tails: Vec<Vec<u8>> = vec![
    Vec::new(),
    vec![0x00],
    vec![0x00, 0x00],
    vec![0x61, 0x00],
    vec![0xFF],
    vec![0xFF, 0x00],
    vec![0xFF, 0xFF],
  ];
  let mut keys = Vec::new();
  for scope in scopes {
    let prefix = scope_prefix(scope);
    for tail in &tails {
      let mut key = prefix.clone();
      key.extend_from_slice(tail);
      keys.push(key);
    }
  }
  keys.sort();
  keys.dedup();

  let mut covered = Vec::new();
  for (index, scope) in scopes.into_iter().enumerate() {
    let range = scope_range(scope);
    let scoped: Vec<Vec<u8>> = keys
      .iter()
      .filter(|key| range.contains(key))
      .cloned()
      .collect();
    assert_eq!(scoped.len(), tails.len(), "scope={}", scope.get());
    covered.extend(scoped.clone());

    if let Some(next_scope) = scopes.get(index + 1) {
      let next_range = scope_range(*next_scope);
      assert!(
        range.end.as_key() <= next_range.begin.as_key(),
        "ordered scopes"
      );
      if next_scope.get() == scope.get() + 1 {
        assert_eq!(
          range.end.as_key(),
          next_range.begin.as_key(),
          "adjacent scopes"
        );
      }
      assert!(scoped.iter().all(|key| !next_range.contains(key)));
    }

    let page = 3;
    let mut forward = Vec::new();
    let mut begin = range.begin.clone();
    loop {
      let window = KeyRange::with_bound(begin.clone(), range.end.clone());
      let batch: Vec<Vec<u8>> = scoped
        .iter()
        .filter(|key| window.contains(key))
        .take(page)
        .cloned()
        .collect();
      let Some(last) = batch.last() else {
        break;
      };
      begin = KeyBound::Excluded(last.clone());
      forward.extend(batch);
    }
    assert_eq!(forward, scoped, "forward scope={}", scope.get());

    let mut reverse = Vec::new();
    let mut end = range.end.clone();
    loop {
      let window = KeyRange::with_bound(range.begin.clone(), end.clone());
      let batch: Vec<Vec<u8>> = scoped
        .iter()
        .rev()
        .filter(|key| window.contains(key))
        .take(page)
        .cloned()
        .collect();
      let Some(first) = batch.last() else {
        break;
      };
      end = KeyBound::Excluded(first.clone());
      reverse.extend(batch);
    }
    reverse.reverse();
    assert_eq!(reverse, scoped, "reverse scope={}", scope.get());
  }

  covered.sort();
  assert_eq!(covered, keys);
}
