//! r11p13 coverage: endpoint selection through the total-order comparators
//! and the resulting range algebra.

use core::slice::from_ref;

use anydb_base::{KeyBound, KeyRange};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanIr,
  opt::{
    intersect_list,
    keyrange::{max_lower, min_upper},
    literal_key_bytes, normalize, prune_scan,
  },
};
use anydb_spi_type::SqlType;

fn bound_li(keys: &[&[u8]]) -> Vec<KeyBound> {
  let mut out = vec![KeyBound::Unbounded];
  for key in keys {
    out.push(KeyBound::Included((*key).to_vec()));
    out.push(KeyBound::Excluded((*key).to_vec()));
  }
  out
}

fn witness_li(keys: &[&[u8]]) -> Vec<Vec<u8>> {
  let mut out = Vec::new();
  for key in keys {
    out.push((*key).to_vec());
    for tail in [0x00_u8, 0x01, 0xff] {
      let mut keyed = (*key).to_vec();
      keyed.push(tail);
      out.push(keyed);
    }
  }
  out.sort();
  out.dedup();
  out
}

fn admits_lower(bound: &KeyBound, key: &[u8]) -> bool {
  match bound {
    KeyBound::Unbounded => true,
    KeyBound::Included(end) => key >= end.as_slice(),
    KeyBound::Excluded(end) => key > end.as_slice(),
  }
}

fn admits_upper(bound: &KeyBound, key: &[u8]) -> bool {
  match bound {
    KeyBound::Unbounded => true,
    KeyBound::Included(end) => key <= end.as_slice(),
    KeyBound::Excluded(end) => key < end.as_slice(),
  }
}

fn nonempty_ranges(bounds: &[KeyBound]) -> Vec<KeyRange> {
  let mut out = Vec::new();
  for begin in bounds {
    for end in bounds {
      let range = KeyRange::with_bound(begin.clone(), end.clone());
      if !range.is_empty() {
        out.push(range);
      }
    }
  }
  out
}

const KEYS: &[&[u8]] = &[
  b"",
  b"\x00",
  b"a",
  b"a\x00",
  b"a\x01",
  b"a\xff",
  b"b",
  b"\xff",
  b"\xff\x00",
];

#[test]
fn max_lower_and_min_upper_select_the_tighter_endpoint() {
  let bounds = bound_li(KEYS);
  let witness = witness_li(KEYS);
  for left in &bounds {
    for right in &bounds {
      let lower = max_lower(left.clone(), right.clone());
      assert_eq!(lower, max_lower(right.clone(), left.clone()));
      assert_eq!(max_lower(left.clone(), left.clone()), *left);
      for key in &witness {
        assert_eq!(
          admits_lower(&lower, key),
          admits_lower(left, key) && admits_lower(right, key),
          "lower {left:?} {right:?} key {key:?}"
        );
      }
      let upper = min_upper(left.clone(), right.clone());
      assert_eq!(upper, min_upper(right.clone(), left.clone()));
      assert_eq!(min_upper(left.clone(), left.clone()), *left);
      for key in &witness {
        assert_eq!(
          admits_upper(&upper, key),
          admits_upper(left, key) && admits_upper(right, key),
          "upper {left:?} {right:?} key {key:?}"
        );
      }
    }
  }
  for first in &bounds {
    for second in &bounds {
      for third in &bounds {
        assert_eq!(
          max_lower(max_lower(first.clone(), second.clone()), third.clone()),
          max_lower(first.clone(), max_lower(second.clone(), third.clone())),
          "lower associativity {first:?} {second:?} {third:?}"
        );
        assert_eq!(
          min_upper(min_upper(first.clone(), second.clone()), third.clone()),
          min_upper(first.clone(), min_upper(second.clone(), third.clone())),
          "upper associativity {first:?} {second:?} {third:?}"
        );
      }
    }
  }
}

#[test]
fn normalize_union_matches_key_membership_and_laws() {
  let bounds = bound_li(KEYS);
  let witness = witness_li(KEYS);
  let ranges = nonempty_ranges(&bounds);
  for left in &ranges {
    for right in &ranges {
      let union = normalize(vec![left.clone(), right.clone()]);
      assert_eq!(union, normalize(vec![right.clone(), left.clone()]));
      assert_eq!(
        normalize(vec![left.clone(), left.clone()]),
        vec![left.clone()]
      );
      for key in &witness {
        assert_eq!(
          union.iter().any(|range| range.contains(key)),
          left.contains(key) || right.contains(key),
          "union {left:?} {right:?} key {key:?}"
        );
      }
    }
  }

  let small_keys: &[&[u8]] = &[b"", b"a", b"a\x00", b"\xff"];
  let small = nonempty_ranges(&bound_li(small_keys));
  for first in &small {
    for second in &small {
      for third in &small {
        let left = normalize(
          normalize(vec![first.clone(), second.clone()])
            .into_iter()
            .chain([third.clone()])
            .collect(),
        );
        let right = normalize(
          normalize(vec![second.clone(), third.clone()])
            .into_iter()
            .chain([first.clone()])
            .collect(),
        );
        assert_eq!(
          left, right,
          "union associativity {first:?} {second:?} {third:?}"
        );
      }
    }
  }
}

#[test]
fn intersect_matches_key_membership_and_laws() {
  let bounds = bound_li(KEYS);
  let witness = witness_li(KEYS);
  let ranges = nonempty_ranges(&bounds);
  for left in &ranges {
    for right in &ranges {
      let inter = intersect_list(from_ref(left), from_ref(right));
      assert_eq!(inter, intersect_list(from_ref(right), from_ref(left)));
      assert_eq!(
        intersect_list(from_ref(left), from_ref(left)),
        vec![left.clone()]
      );
      for key in &witness {
        assert_eq!(
          inter.iter().any(|range| range.contains(key)),
          left.contains(key) && right.contains(key),
          "intersect {left:?} {right:?} key {key:?}"
        );
      }
    }
  }

  let small_keys: &[&[u8]] = &[b"", b"a", b"a\x00", b"\xff"];
  let small = nonempty_ranges(&bound_li(small_keys));
  for first in &small {
    for second in &small {
      for third in &small {
        let left = intersect_list(
          &intersect_list(from_ref(first), from_ref(second)),
          from_ref(third),
        );
        let right = intersect_list(
          from_ref(first),
          &intersect_list(from_ref(second), from_ref(third)),
        );
        assert_eq!(
          left, right,
          "intersect associativity {first:?} {second:?} {third:?}"
        );
      }
    }
  }
}

fn push(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> ExprId {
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

#[test]
fn prune_scan_matches_intersection_union_and_empty_bounds() {
  let mut plan = PlanIr::new();
  let col = push(&mut plan, ExprNode::Column(0), SqlType::Int8);
  let five = push(&mut plan, ExprNode::Int8(5), SqlType::Int8);
  let six = push(&mut plan, ExprNode::Int8(6), SqlType::Int8);

  let ge = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col,
      right: five,
    },
    SqlType::Bool,
  );
  let le = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: col,
      right: five,
    },
    SqlType::Bool,
  );
  let point = push(&mut plan, ExprNode::And(ge, le), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(point), 0).expect("prune");
  assert!(pruned.full);
  let k5 = literal_key_bytes(&plan.as_ref(), SqlType::Int8, five).expect("key 5");
  let k6 = literal_key_bytes(&plan.as_ref(), SqlType::Int8, six).expect("key 6");
  assert_eq!(pruned.range_li.len(), 1);
  let point_range = &pruned.range_li[0];
  assert_eq!(point_range.begin, KeyBound::Included(k5.clone()));
  assert_eq!(point_range.end, KeyBound::Excluded(k6.clone()));
  assert!(point_range.contains(&k5));
  assert!(!point_range.contains(&k6));

  let col = push(&mut plan, ExprNode::Column(0), SqlType::Int8);
  let gt_five = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: five,
    },
    SqlType::Bool,
  );
  let col = push(&mut plan, ExprNode::Column(0), SqlType::Int8);
  let lt_six = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: col,
      right: six,
    },
    SqlType::Bool,
  );
  let empty = push(&mut plan, ExprNode::And(gt_five, lt_six), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(empty), 0).expect("prune");
  assert!(pruned.full);
  assert!(pruned.range_li.is_empty());

  let col = push(&mut plan, ExprNode::Column(0), SqlType::Int8);
  let le = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: col,
      right: five,
    },
    SqlType::Bool,
  );
  let col = push(&mut plan, ExprNode::Column(0), SqlType::Int8);
  let gt = push(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: five,
    },
    SqlType::Bool,
  );
  let whole = push(&mut plan, ExprNode::Or(le, gt), SqlType::Bool);
  let pruned = prune_scan(&plan.as_ref(), Some(whole), 0).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}
