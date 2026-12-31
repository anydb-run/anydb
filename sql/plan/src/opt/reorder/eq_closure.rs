//! Transitive equality closure over two-relation equi-join edges.

use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt, HashSet};

use crate::ir::{ExprTy, PlanIr};

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const MAX_CLOSURE_LEAF: usize = 8;

type EqClass = (Vec<(usize, u32, ExprTy)>, HashSet<(usize, usize)>);

/// Result of transitive equality closure over two-relation equi-join edges.
pub(super) struct TransitiveEqOut {
  /// Synthesized missing `(expr_id, leaf_a, leaf_b)` equalities.
  pub(super) derived_li: Vec<(ExprId, usize, usize)>,
  /// Equivalence-class bitmask per participating `(slot, sql_type)`.
  pub(super) slot_class_map: HashMap<(u32, SqlType), u64>,
}

/// Derives missing pairwise equi-join equalities from equivalence classes of
/// direct same-type column equalities so star schemas can join selective
/// dimensions before probing the large fact table.
pub(super) fn derive_transitive_eq_li(
  plan: &mut PlanIr,
  leaf_span_li: &[(usize, usize)],
  pair_pred_li: &[(ExprId, usize, usize)],
) -> TransitiveEqOut {
  let empty = TransitiveEqOut {
    derived_li: Vec::new(),
    slot_class_map: HashMap::new(),
  };
  if leaf_span_li.len() < 3 || pair_pred_li.len() < 2 {
    return empty;
  }
  let mut slot_to_node: HashMap<(u32, SqlType), usize> = HashMap::new();
  let mut node_li: Vec<(usize, u32, ExprTy)> = Vec::new();
  let mut parent: Vec<usize> = Vec::new();
  let mut raw_edge_li: Vec<(usize, usize, usize)> = Vec::new();

  {
    let plan_ref = plan.as_ref();
    for &(expr, leaf_a, leaf_b) in pair_pred_li {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(expr)
      else {
        continue;
      };
      let (Some(ExprNode::Column(ls)), Some(ExprNode::Column(rs))) =
        (plan_ref.expr.node(*left), plan_ref.expr.node(*right))
      else {
        continue;
      };
      let (l_ty, r_ty) = (plan_ref.expr_ty(*left), plan_ref.expr_ty(*right));
      if l_ty.sql_type == SqlType::Unknown || l_ty.sql_type != r_ty.sql_type {
        continue;
      }
      let (Some(l_leaf), Some(r_leaf)) = (
        slot_leaf_idx(leaf_span_li, *ls as usize),
        slot_leaf_idx(leaf_span_li, *rs as usize),
      ) else {
        continue;
      };
      if l_leaf == r_leaf || (l_leaf.min(r_leaf), l_leaf.max(r_leaf)) != (leaf_a, leaf_b) {
        continue;
      }
      let li = register_eq_node(
        &mut slot_to_node,
        &mut node_li,
        &mut parent,
        l_leaf,
        *ls,
        l_ty,
      );
      let ri = register_eq_node(
        &mut slot_to_node,
        &mut node_li,
        &mut parent,
        r_leaf,
        *rs,
        r_ty,
      );
      union_eq(&mut parent, li, ri);
      raw_edge_li.push((li, leaf_a, leaf_b));
    }
  }

  let mut class_map: HashMap<usize, EqClass> = HashMap::new();
  for (idx, &info) in node_li.iter().enumerate() {
    let entry = class_map.entry(find_eq(&mut parent, idx)).or_default();
    if !entry.0.iter().any(|&(leaf, ..)| leaf == info.0) {
      entry.0.push(info);
    }
  }
  for (node_idx, leaf_a, leaf_b) in raw_edge_li {
    if let Some(entry) = class_map.get_mut(&find_eq(&mut parent, node_idx)) {
      entry.1.insert((leaf_a, leaf_b));
    }
  }

  let mut derived_li: Vec<(ExprId, usize, usize)> = Vec::new();
  let mut class_bit_map: HashMap<usize, u64> = HashMap::new();
  let mut next_bit = 0u32;
  let mut root_li: Vec<usize> = class_map.keys().copied().collect();
  root_li.sort_unstable();
  for root in root_li {
    let Some((mut rep_li, existing_set)) = class_map.remove(&root) else {
      continue;
    };
    if rep_li.len() < 3 || rep_li.len() > MAX_CLOSURE_LEAF {
      continue;
    }
    if next_bit < u64::BITS {
      class_bit_map.insert(root, 1u64 << next_bit);
      next_bit = next_bit.saturating_add(1);
    }
    rep_li.sort_unstable_by_key(|&(leaf, ..)| leaf);
    for (i, &(la, slot_a, ty_a)) in rep_li.iter().enumerate() {
      for &(lb, slot_b, ty_b) in &rep_li[i + 1..] {
        if existing_set.contains(&(la, lb)) {
          continue;
        }
        let (Ok(left), Ok(right)) = (
          plan.push_expr(ExprNode::Column(slot_a), ty_a),
          plan.push_expr(ExprNode::Column(slot_b), ty_b),
        ) else {
          continue;
        };
        if let Ok(eq) = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left,
            right,
          },
          BOOL_TY,
        ) {
          derived_li.push((eq, la, lb));
        }
      }
    }
  }
  let mut slot_class_map: HashMap<(u32, SqlType), u64> = HashMap::new();
  for (key, node_idx) in slot_to_node {
    if let Some(&bit) = class_bit_map.get(&find_eq(&mut parent, node_idx)) {
      slot_class_map.insert(key, bit);
    }
  }
  TransitiveEqOut {
    derived_li,
    slot_class_map,
  }
}

fn slot_leaf_idx(leaf_span_li: &[(usize, usize)], slot: usize) -> Option<usize> {
  leaf_span_li
    .iter()
    .position(|&(start, end)| slot >= start && slot < end)
}

fn register_eq_node(
  map: &mut HashMap<(u32, SqlType), usize>,
  node_li: &mut Vec<(usize, u32, ExprTy)>,
  parent: &mut Vec<usize>,
  leaf: usize,
  slot: u32,
  ty: ExprTy,
) -> usize {
  if let Some(&idx) = map.get(&(slot, ty.sql_type)) {
    return idx;
  }
  let idx = node_li.len();
  node_li.push((leaf, slot, ty));
  parent.push(idx);
  map.insert((slot, ty.sql_type), idx);
  idx
}

fn find_eq(parent: &mut [usize], mut x: usize) -> usize {
  while parent[x] != x {
    parent[x] = parent[parent[x]];
    x = parent[x];
  }
  x
}

fn union_eq(parent: &mut [usize], a: usize, b: usize) {
  let ra = find_eq(parent, a);
  let rb = find_eq(parent, b);
  if ra != rb {
    parent[rb] = ra;
  }
}
