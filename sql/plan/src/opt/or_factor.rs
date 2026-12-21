//! Factoring deterministic conjuncts shared by every branch of an `OR`.
//!
//! Predicates such as `(a AND b) OR (a AND c)` are equivalent to
//! `a AND (b OR c)`. Pulling `a` out exposes join equalities that were buried
//! inside disjuncts, allowing predicate pushdown and join reordering to use
//! them for hash joins instead of falling back to a cross product.

use core::{iter::repeat_n, ops::Range};

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use ihash::{HashSet, HashSetExt};

use crate::{
  Result,
  ir::{BoundValue, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{
    keyrange::{is_lossless_widening_cast, is_text_cast_type},
    splitter::conjunct_li,
  },
};

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const MAX_EXPR_DEPTH: u32 = 128;
const MAX_EXTRACT_BRANCH: usize = 32;

/// Factors common deterministic conjuncts out of disjunctions in every
/// predicate owned by the plan nodes, and extracts implied single-relation
/// point disjunctions from cross-table `OR`s. Returns whether any expression
/// changed.
pub fn factor_or_predicates(plan: &mut PlanIr) -> bool {
  let mut changed = false;
  for index in 0..plan.node_li.len() {
    let node_id = PlanId(index as u32);
    let (pred_opt, slot_owner) = {
      let plan_ref = plan.as_ref();
      match plan_ref.node(node_id) {
        Some(PlanNode::Filter { input, pred }) => {
          (Some(*pred), build_slot_owner(&plan_ref, *input))
        }
        Some(PlanNode::Scan(scan)) => (scan.filter, Vec::new()),
        Some(PlanNode::IndexScan(scan)) => (scan.filter, Vec::new()),
        Some(PlanNode::Join(join)) => (
          join.on,
          build_join_slot_owner(&plan_ref, join.left, join.right),
        ),
        Some(PlanNode::Aggregate(agg)) => (agg.having, Vec::new()),
        Some(PlanNode::Window(window)) => (window.qualify, Vec::new()),
        _ => (None, Vec::new()),
      }
    };
    let Some(pred) = pred_opt else {
      continue;
    };
    let mut existing_li = {
      let plan_ref = plan.as_ref();
      conjunct_li(&plan_ref, pred)
    };
    let Ok(rewritten) = rewrite_expr(plan, pred, &slot_owner, &mut existing_li, &mut changed)
    else {
      continue;
    };
    if rewritten == pred {
      continue;
    }
    match plan.node_mut(node_id) {
      Some(PlanNode::Filter { pred, .. }) => *pred = rewritten,
      Some(PlanNode::Scan(scan)) => scan.filter = Some(rewritten),
      Some(PlanNode::IndexScan(scan)) => scan.filter = Some(rewritten),
      Some(PlanNode::Join(join)) => join.on = Some(rewritten),
      Some(PlanNode::Aggregate(agg)) => agg.having = Some(rewritten),
      Some(PlanNode::Window(window)) => window.qualify = Some(rewritten),
      _ => {}
    }
  }
  changed
}

/// Rewrites a boolean predicate, descending through conjunctions, factoring
/// shared deterministic conjuncts, and appending implied single-relation
/// disjunctions for cross-table `OR`s.
fn rewrite_expr(
  plan: &mut PlanIr,
  id: ExprId,
  slot_owner: &[Option<usize>],
  existing_li: &mut Vec<ExprId>,
  changed: &mut bool,
) -> Result<ExprId> {
  let Some(node) = plan.expr_ir().node(id).cloned() else {
    return Ok(id);
  };
  match node {
    ExprNode::And(left, right) => {
      let new_left = rewrite_expr(plan, left, slot_owner, existing_li, changed)?;
      let new_right = rewrite_expr(plan, right, slot_owner, existing_li, changed)?;
      if new_left == left && new_right == right {
        Ok(id)
      } else {
        *changed = true;
        plan.push_expr(ExprNode::And(new_left, new_right), BOOL_TY)
      }
    }
    ExprNode::Or(..) => {
      let (factored, did_factor) = factor_or_tree(plan, id)?;
      if did_factor {
        *changed = true;
        return rewrite_expr(plan, factored, slot_owner, existing_li, changed);
      }
      let implied_li = extract_single_rel_or(plan, id, slot_owner, existing_li)?;
      if implied_li.is_empty() {
        return Ok(id);
      }
      *changed = true;
      let mut acc = id;
      for imp in implied_li {
        existing_li.push(imp);
        acc = plan.push_expr(ExprNode::And(acc, imp), BOOL_TY)?;
      }
      Ok(acc)
    }
    _ => Ok(id),
  }
}

/// Flattens an `OR` tree, intersects its branch conjuncts, and rewrites the
/// shared part outside a smaller disjunction.
fn factor_or_tree(plan: &mut PlanIr, root: ExprId) -> Result<(ExprId, bool)> {
  let (common, remaining) = {
    let plan_ref = plan.as_ref();
    let branch_li = flatten_or(&plan_ref, root);
    if branch_li.len() < 2 {
      return Ok((root, false));
    }
    let conj_li: Vec<Vec<ExprId>> = branch_li
      .iter()
      .map(|&branch| conjunct_li(&plan_ref, branch))
      .collect();
    let first = &conj_li[0];
    let mut common = Vec::new();
    for &candidate in first {
      if !is_factor_candidate(&plan_ref, candidate)
        || common
          .iter()
          .any(|&existing| expr_equal(&plan_ref, existing, candidate))
      {
        continue;
      }
      if conj_li[1..].iter().all(|branch| {
        branch
          .iter()
          .any(|&term| expr_equal(&plan_ref, candidate, term))
      }) {
        common.push(candidate);
      }
    }
    if common.is_empty() {
      return Ok((root, false));
    }
    let remaining: Vec<Vec<ExprId>> = conj_li
      .iter()
      .map(|branch| {
        branch
          .iter()
          .copied()
          .filter(|&term| {
            !common
              .iter()
              .any(|&shared| expr_equal(&plan_ref, shared, term))
          })
          .collect()
      })
      .collect();
    (common, remaining)
  };
  let Some(common_expr) = and_li(plan, &common)? else {
    return Ok((root, false));
  };
  if remaining.iter().any(Vec::is_empty) {
    return Ok((common_expr, true));
  }
  let mut rest_or = None;
  for branch in &remaining {
    let Some(branch_expr) = and_li(plan, branch)? else {
      continue;
    };
    rest_or = Some(match rest_or {
      None => branch_expr,
      Some(prev) => plan.push_expr(ExprNode::Or(prev, branch_expr), BOOL_TY)?,
    });
  }
  let Some(rest_or) = rest_or else {
    return Ok((common_expr, true));
  };
  let rewritten = plan.push_expr(ExprNode::And(common_expr, rest_or), BOOL_TY)?;
  Ok((rewritten, true))
}

fn flatten_or(plan: &PlanRef<'_>, root: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out.reverse();
  out
}

fn and_li(plan: &mut PlanIr, li: &[ExprId]) -> Result<Option<ExprId>> {
  let [first, rest @ ..] = li else {
    return Ok(None);
  };
  let mut acc = *first;
  for &term in rest {
    acc = plan.push_expr(ExprNode::And(acc, term), BOOL_TY)?;
  }
  Ok(Some(acc))
}

/// Extracts implied single-relation point disjunctions from a cross-table `OR`
/// such as `(A1 AND B1) OR (A2 AND B2)` -> `[(A1 OR A2), (B1 OR B2)]`, skipping
/// any disjunction already present in `existing_li`.
fn extract_single_rel_or(
  plan: &mut PlanIr,
  root: ExprId,
  slot_owner: &[Option<usize>],
  existing_li: &[ExprId],
) -> Result<Vec<ExprId>> {
  if !has_multiple_owner(slot_owner) {
    return Ok(Vec::new());
  }
  let candidate_li: Vec<Vec<Vec<ExprId>>> = {
    let plan_ref = plan.as_ref();
    let branch_li = flatten_or(&plan_ref, root);
    if branch_li.len() < 2 || branch_li.len() > MAX_EXTRACT_BRANCH {
      return Ok(Vec::new());
    }
    let mut owner_order: Vec<usize> = Vec::new();
    let mut all_owner_set: HashSet<usize> = HashSet::new();
    let mut per_branch: Vec<Vec<(usize, ExprId)>> = Vec::with_capacity(branch_li.len());
    for &branch in &branch_li {
      let mut entry_li: Vec<(usize, ExprId)> = Vec::new();
      for term in conjunct_li(&plan_ref, branch) {
        if let Some(owner) = expr_single_owner(&plan_ref, term, slot_owner, &mut all_owner_set)
          && is_extractable_term(&plan_ref, term)
        {
          if !owner_order.contains(&owner) {
            owner_order.push(owner);
          }
          entry_li.push((owner, term));
        }
      }
      per_branch.push(entry_li);
    }
    if all_owner_set.len() < 2 {
      return Ok(Vec::new());
    }
    let mut groups: Vec<Vec<Vec<ExprId>>> = Vec::new();
    for owner in owner_order {
      let mut branch_term_li: Vec<Vec<ExprId>> = Vec::with_capacity(per_branch.len());
      let mut covered = true;
      for entry_li in &per_branch {
        let term_li: Vec<ExprId> = entry_li
          .iter()
          .filter_map(|&(o, term)| (o == owner).then_some(term))
          .collect();
        if term_li.is_empty() {
          covered = false;
          break;
        }
        branch_term_li.push(term_li);
      }
      if covered {
        groups.push(branch_term_li);
      }
    }
    groups
  };

  let mut out: Vec<ExprId> = Vec::new();
  for branch_term_li in candidate_li {
    let mut unique_branch_li: Vec<Vec<ExprId>> = Vec::with_capacity(branch_term_li.len());
    {
      let plan_ref = plan.as_ref();
      for term_li in &branch_term_li {
        let dup = unique_branch_li
          .iter()
          .any(|prev| conj_li_equiv(&plan_ref, prev, term_li));
        if !dup {
          unique_branch_li.push(term_li.clone());
        }
      }
      if unique_branch_li.is_empty() {
        continue;
      }
      let already_present = existing_li
        .iter()
        .chain(out.iter())
        .any(|&existing| or_matches_branch_li(&plan_ref, existing, &unique_branch_li));
      if already_present {
        continue;
      }
    }
    let mut disjunct_li: Vec<ExprId> = Vec::with_capacity(unique_branch_li.len());
    for term_li in &unique_branch_li {
      if let Some(conj) = and_li(plan, term_li)? {
        disjunct_li.push(conj);
      }
    }
    if let Some(implied) = or_li(plan, &disjunct_li)? {
      out.push(implied);
    }
  }
  Ok(out)
}

fn or_li(plan: &mut PlanIr, li: &[ExprId]) -> Result<Option<ExprId>> {
  let [first, rest @ ..] = li else {
    return Ok(None);
  };
  let mut acc = *first;
  for &term in rest {
    acc = plan.push_expr(ExprNode::Or(acc, term), BOOL_TY)?;
  }
  Ok(Some(acc))
}

fn canonical_conj_li(plan: &PlanRef<'_>, term_li: &[ExprId]) -> Option<Vec<Vec<u8>>> {
  let mut key_li = Vec::with_capacity(term_li.len());
  for &term in term_li {
    key_li.push(canonical_key(plan, term)?);
  }
  key_li.sort_unstable();
  key_li.dedup();
  Some(key_li)
}

fn conj_li_equiv(plan: &PlanRef<'_>, left_li: &[ExprId], right_li: &[ExprId]) -> bool {
  if left_li == right_li {
    return true;
  }
  matches!(
    (canonical_conj_li(plan, left_li), canonical_conj_li(plan, right_li)),
    (Some(left), Some(right)) if left == right
  )
}

fn canonical_or_li(plan: &PlanRef<'_>, branch_li: &[Vec<ExprId>]) -> Option<Vec<Vec<Vec<u8>>>> {
  let mut key_li = Vec::with_capacity(branch_li.len());
  for branch in branch_li {
    if let [single] = branch.as_slice()
      && matches!(plan.expr.node(*single), Some(ExprNode::Or(..)))
    {
      for sub in flatten_or(plan, *single) {
        key_li.push(canonical_conj_li(plan, &conjunct_li(plan, sub))?);
      }
    } else {
      key_li.push(canonical_conj_li(plan, branch)?);
    }
  }
  key_li.sort_unstable();
  key_li.dedup();
  Some(key_li)
}

fn or_matches_branch_li(plan: &PlanRef<'_>, existing: ExprId, branch_li: &[Vec<ExprId>]) -> bool {
  let existing_branch_li: Vec<Vec<ExprId>> = flatten_or(plan, existing)
    .into_iter()
    .map(|branch| conjunct_li(plan, branch))
    .collect();
  matches!(
    (canonical_or_li(plan, &existing_branch_li), canonical_or_li(plan, branch_li)),
    (Some(left), Some(right)) if left == right
  )
}

fn is_extractable_term(plan: &PlanRef<'_>, id: ExprId) -> bool {
  is_factor_candidate(plan, id) && is_cmp_or_range_expr(plan, id, 0)
}

fn is_cmp_or_range_expr(plan: &PlanRef<'_>, id: ExprId, depth: u32) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  match node {
    ExprNode::Binary { op, .. } => matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
    ),
    ExprNode::Unary {
      op: UnaryOp::IsNull | UnaryOp::IsNotNull,
      ..
    } => true,
    ExprNode::Or(left, right) | ExprNode::And(left, right) => {
      is_cmp_or_range_expr(plan, *left, depth + 1) && is_cmp_or_range_expr(plan, *right, depth + 1)
    }
    _ => false,
  }
}

fn expr_single_owner(
  plan: &PlanRef<'_>,
  root: ExprId,
  slot_owner: &[Option<usize>],
  all_owner_set: &mut HashSet<usize>,
) -> Option<usize> {
  let mut single: Option<usize> = None;
  let mut ok = true;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        let Some(Some(owner)) = slot_owner.get(*slot as usize) else {
          ok = false;
          continue;
        };
        all_owner_set.insert(*owner);
        match single {
          None => single = Some(*owner),
          Some(existing) if existing == *owner => {}
          Some(_) => ok = false,
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::FuncCall { arg_li, .. } | ExprNode::Coalesce(arg_li) => {
        if let Some(slice) = plan.expr.arg_slice(arg_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
  ok.then_some(single).flatten()
}

fn has_multiple_owner(slot_owner: &[Option<usize>]) -> bool {
  let mut first: Option<usize> = None;
  for owner in slot_owner.iter().copied().flatten() {
    match first {
      None => first = Some(owner),
      Some(existing) if existing != owner => return true,
      Some(_) => {}
    }
  }
  false
}

fn build_slot_owner(plan: &PlanRef<'_>, root: PlanId) -> Vec<Option<usize>> {
  let mut next_owner = 0usize;
  let mut out = Vec::new();
  let mut active = HashSet::new();
  collect_slot_owner(plan, root, &mut next_owner, &mut out, &mut active);
  out
}

fn build_join_slot_owner(plan: &PlanRef<'_>, left: PlanId, right: PlanId) -> Vec<Option<usize>> {
  let mut next_owner = 0usize;
  let mut out = Vec::new();
  let mut active = HashSet::new();
  collect_slot_owner(plan, left, &mut next_owner, &mut out, &mut active);
  collect_slot_owner(plan, right, &mut next_owner, &mut out, &mut active);
  out
}

fn collect_slot_owner(
  plan: &PlanRef<'_>,
  id: PlanId,
  next_owner: &mut usize,
  out: &mut Vec<Option<usize>>,
  active: &mut HashSet<PlanId>,
) {
  if !active.insert(id) {
    return;
  }
  match plan.node(id) {
    Some(PlanNode::Join(join)) => {
      collect_slot_owner(plan, join.left, next_owner, out, active);
      collect_slot_owner(plan, join.right, next_owner, out, active);
    }
    Some(
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input),
    ) => {
      collect_slot_owner(plan, *input, next_owner, out, active);
    }
    Some(node) => {
      let width = leaf_width(plan, node);
      if width > 0 {
        let owner = *next_owner;
        *next_owner = next_owner.saturating_add(1);
        out.extend(repeat_n(Some(owner), width));
      }
    }
    None => {}
  }
  active.remove(&id);
}

fn leaf_width(plan: &PlanRef<'_>, node: &PlanNode) -> usize {
  match node {
    PlanNode::Scan(scan) => (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len(),
    PlanNode::IndexScan(scan) => {
      (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len()
    }
    PlanNode::Project { item_li, .. } => (item_li.end - item_li.start) as usize,
    PlanNode::Aggregate(agg) => {
      (agg.group_li.end - agg.group_li.start) as usize
        + (agg.agg_li.end - agg.agg_li.start) as usize
    }
    PlanNode::Window(win) => {
      win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize
    }
    PlanNode::Values(values) => values.col_len as usize,
    PlanNode::TableFunc(tf) => tf.col_len as usize,
    PlanNode::ViewScan(view) => view.col_len as usize,
    PlanNode::SysViewScan(view) => view.col_len as usize,
    PlanNode::SetOp { left, .. } => plan.node(*left).map_or(0, |child| leaf_width(plan, child)),
    _ => 0,
  }
}

/// Only deterministic, non-throwing, side-effect-free expression subtrees are
/// factored, so volatile calls, subqueries and error-prone expressions keep
/// their original evaluation positions.
fn is_factor_candidate(plan: &PlanRef<'_>, id: ExprId) -> bool {
  is_safe_expr(plan, id, 0)
}

fn is_safe_expr(plan: &PlanRef<'_>, id: ExprId, depth: u32) -> bool {
  if depth >= MAX_EXPR_DEPTH || plan.is_set_returning(id) {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  let child_safe = |child| is_safe_expr(plan, child, depth + 1);
  match node {
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Column(_) => true,
    ExprNode::Param(slot) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(
        Slot::Literal(_)
          | Slot::Param(_)
          | Slot::OuterRef(_)
          | Slot::Aggregate(_)
          | Slot::Window(_)
      )
    ),
    ExprNode::Unary { op, arg } => {
      matches!(
        op,
        UnaryOp::Not
          | UnaryOp::IsNull
          | UnaryOp::IsNotNull
          | UnaryOp::IsTrue
          | UnaryOp::IsFalse
          | UnaryOp::IsUnknown
          | UnaryOp::BitNot
      ) && child_safe(*arg)
    }
    ExprNode::Binary { op, left, right } => {
      matches!(
        op,
        BinaryOp::Eq
          | BinaryOp::Ne
          | BinaryOp::Lt
          | BinaryOp::Le
          | BinaryOp::Gt
          | BinaryOp::Ge
          | BinaryOp::Like
          | BinaryOp::LikeInsensitive
          | BinaryOp::BitAnd
          | BinaryOp::BitOr
          | BinaryOp::BitXor
      ) && child_safe(*left)
        && child_safe(*right)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      child_safe(*left) && child_safe(*right)
    }
    ExprNode::Not(arg) => child_safe(*arg),
    ExprNode::IsDistinct { left, right, .. } => child_safe(*left) && child_safe(*right),
    ExprNode::Cast { arg, to, type_mod } => {
      is_safe_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) && child_safe(*arg)
    }
    ExprNode::FuncCall { id, arg_li } => {
      id.is_pure_total()
        && plan
          .expr
          .arg_slice(arg_li.clone())
          .is_some_and(|arg_li| arg_li.iter().all(|&arg| child_safe(arg)))
    }
    ExprNode::Case { .. } | ExprNode::Coalesce(_) | ExprNode::NullIf(..) | ExprNode::SqlUdf(_) => {
      false
    }
  }
}

/// Structural equality over plan expressions via canonical keys.
fn expr_equal(plan: &PlanRef<'_>, left: ExprId, right: ExprId) -> bool {
  if left == right {
    return true;
  }
  matches!(
    (canonical_key(plan, left), canonical_key(plan, right)),
    (Some(l), Some(r)) if l == r
  )
}

fn canonical_key(plan: &PlanRef<'_>, id: ExprId) -> Option<Vec<u8>> {
  let mut buf = Vec::with_capacity(32);
  encode_expr_key(plan, id, 0, &mut buf).then_some(buf)
}

fn push_tag(buf: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
  buf.push(tag);
  buf.extend_from_slice(bytes);
}

fn push_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
  buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
  buf.extend_from_slice(bytes);
}

fn encode_bound_key(value: &BoundValue, buf: &mut Vec<u8>) {
  match value {
    BoundValue::Text(s) => {
      buf.push(0);
      push_bytes(buf, s.as_bytes());
    }
    BoundValue::Bytea(b) => {
      buf.push(1);
      push_bytes(buf, b);
    }
    BoundValue::Numeric(s) => {
      buf.push(2);
      push_bytes(buf, s.as_bytes());
    }
    BoundValue::Date(d) => push_tag(buf, 3, &d.to_le_bytes()),
    BoundValue::Timestamp(t) => push_tag(buf, 4, &t.to_le_bytes()),
    BoundValue::Interval(iv) => {
      push_tag(buf, 5, &iv.month.to_le_bytes());
      buf.extend_from_slice(&iv.day.to_le_bytes());
      buf.extend_from_slice(&iv.micro.to_le_bytes());
    }
  }
}

fn encode_arg_key(plan: &PlanRef<'_>, range: &Range<u32>, depth: u32, buf: &mut Vec<u8>) -> bool {
  let Some(arg_li) = plan.expr.arg_slice(range.clone()) else {
    push_tag(buf, 0, &range.start.to_le_bytes());
    buf.extend_from_slice(&range.end.to_le_bytes());
    return true;
  };
  push_tag(buf, 1, &(arg_li.len() as u32).to_le_bytes());
  arg_li
    .iter()
    .all(|&arg| encode_expr_key(plan, arg, depth, buf))
}

fn encode_expr_key(plan: &PlanRef<'_>, id: ExprId, depth: u32, buf: &mut Vec<u8>) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  let next = depth + 1;
  match node {
    ExprNode::Null => buf.push(0),
    ExprNode::Bool(v) => buf.extend_from_slice(&[1, u8::from(*v)]),
    ExprNode::Int1(v) => buf.extend_from_slice(&[2, *v as u8]),
    ExprNode::Uint1(v) => buf.extend_from_slice(&[3, *v]),
    ExprNode::Int2(v) => push_tag(buf, 4, &v.to_le_bytes()),
    ExprNode::Uint2(v) => push_tag(buf, 5, &v.to_le_bytes()),
    ExprNode::Int4(v) => push_tag(buf, 6, &v.to_le_bytes()),
    ExprNode::Uint4(v) => push_tag(buf, 7, &v.to_le_bytes()),
    ExprNode::Int8(v) => push_tag(buf, 8, &v.to_le_bytes()),
    ExprNode::Uint8(v) => push_tag(buf, 9, &v.to_le_bytes()),
    ExprNode::Int128(v) => push_tag(buf, 10, &v.get().to_le_bytes()),
    ExprNode::Uint128(v) => push_tag(buf, 11, &v.get().to_le_bytes()),
    ExprNode::Float4(v) if v.is_nan() => {
      buf.extend_from_slice(&[12, 1]);
      buf.extend_from_slice(&id.0.to_le_bytes());
    }
    ExprNode::Float4(v) => {
      buf.extend_from_slice(&[12, 0]);
      buf.extend_from_slice(
        &(if *v == 0.0 { 0.0_f32 } else { *v })
          .to_bits()
          .to_le_bytes(),
      );
    }
    ExprNode::Float8(v) if v.is_nan() => {
      buf.extend_from_slice(&[13, 1]);
      buf.extend_from_slice(&id.0.to_le_bytes());
    }
    ExprNode::Float8(v) => {
      buf.extend_from_slice(&[13, 0]);
      buf.extend_from_slice(
        &(if *v == 0.0 { 0.0_f64 } else { *v })
          .to_bits()
          .to_le_bytes(),
      );
    }
    ExprNode::Text(s) => {
      buf.push(14);
      push_bytes(buf, s.as_bytes());
    }
    ExprNode::Bytea(b) => {
      buf.push(15);
      push_bytes(buf, b);
    }
    ExprNode::Uuid(u) => push_tag(buf, 16, u),
    ExprNode::Column(c) => push_tag(buf, 17, &c.to_le_bytes()),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
      Some(Slot::Literal(lit)) => {
        buf.extend_from_slice(&[18, 1]);
        encode_bound_key(lit, buf);
      }
      _ => {
        buf.extend_from_slice(&[18, 0]);
        buf.extend_from_slice(&slot.to_le_bytes());
      }
    },
    ExprNode::Unary { op, arg } => {
      buf.extend_from_slice(&[19, *op as u8]);
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::Binary { op, left, right } => {
      buf.extend_from_slice(&[20, *op as u8]);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::And(left, right) => {
      buf.push(21);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Or(left, right) => {
      buf.push(22);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Not(arg) => {
      buf.push(23);
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      buf.extend_from_slice(&[24, u8::from(*negated)]);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Case { when_li, default } => {
      buf.push(25);
      return encode_expr_key(plan, *default, next, buf)
        && encode_arg_key(plan, when_li, next, buf);
    }
    ExprNode::Coalesce(range) => {
      buf.push(26);
      return encode_arg_key(plan, range, next, buf);
    }
    ExprNode::NullIf(left, right) => {
      buf.push(27);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Cast { arg, to, type_mod } => {
      push_tag(buf, 28, &to.type_id().to_le_bytes());
      buf.extend_from_slice(&type_mod.to_le_bytes());
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::FuncCall { id: func, arg_li } => {
      buf.push(29);
      push_bytes(buf, func.sql_name().as_bytes());
      if let FuncId::SqlUdf(rid) = func {
        buf.extend_from_slice(&rid.get().to_le_bytes());
      }
      return encode_arg_key(plan, arg_li, next, buf);
    }
    ExprNode::SqlUdf(rid) => push_tag(buf, 30, &rid.get().to_le_bytes()),
  }
  true
}

/// Lossless widening casts and deterministic character-family conversions do
/// not raise runtime errors; numeric and temporal conversions may throw.
///
/// An untyped bound literal keeps `Unknown` as its expression type while the
/// binder wraps it in a character cast, so that conversion is safe as long as
/// the target is a character family type.
fn is_safe_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  type_mod < 0
    && (is_lossless_widening_cast(from, to, type_mod)
      || (is_text_cast_type(from) && is_text_cast_type(to))
      || (from == SqlType::Unknown && is_text_cast_type(to)))
}
