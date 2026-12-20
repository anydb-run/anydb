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
  ir::{ExprTy, PlanId, PlanIr, PlanNode, PlanRef, Slot},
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
        Some(PlanNode::Filter { input, pred }) => (Some(*pred), build_slot_owner(&plan_ref, *input)),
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
    let Ok(rewritten) = rewrite_expr(plan, pred, &slot_owner, &mut existing_li, &mut changed) else {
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
          .any(|&existing| expr_equal(&plan_ref, existing, candidate, 0))
      {
        continue;
      }
      if conj_li[1..].iter().all(|branch| {
        branch
          .iter()
          .any(|&term| expr_equal(&plan_ref, candidate, term, 0))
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
              .any(|&shared| expr_equal(&plan_ref, shared, term, 0))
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

fn conj_li_equiv(plan: &PlanRef<'_>, left_li: &[ExprId], right_li: &[ExprId]) -> bool {
  left_li.len() == right_li.len()
    && left_li
      .iter()
      .all(|&l| right_li.iter().any(|&r| expr_equal(plan, l, r, 0)))
    && right_li
      .iter()
      .all(|&r| left_li.iter().any(|&l| expr_equal(plan, l, r, 0)))
}

fn or_matches_branch_li(plan: &PlanRef<'_>, existing: ExprId, branch_li: &[Vec<ExprId>]) -> bool {
  let existing_branch_li: Vec<Vec<ExprId>> = flatten_or(plan, existing)
    .into_iter()
    .map(|branch| conjunct_li(plan, branch))
    .collect();
  existing_branch_li.len() == branch_li.len()
    && existing_branch_li
      .iter()
      .all(|l| branch_li.iter().any(|r| conj_li_equiv(plan, l, r)))
    && branch_li
      .iter()
      .all(|r| existing_branch_li.iter().any(|l| conj_li_equiv(plan, l, r)))
}

fn is_extractable_term(plan: &PlanRef<'_>, id: ExprId) -> bool {
  if !is_factor_candidate(plan, id) {
    return false;
  }
  is_point_or_null_expr(plan, id, 0)
}

fn is_point_or_null_expr(plan: &PlanRef<'_>, id: ExprId, depth: u32) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  match node {
    ExprNode::Binary {
      op: BinaryOp::Eq, ..
    }
    | ExprNode::Unary {
      op: UnaryOp::IsNull | UnaryOp::IsNotNull,
      ..
    } => true,
    ExprNode::Or(left, right) | ExprNode::And(left, right) => {
      is_point_or_null_expr(plan, *left, depth + 1)
        && is_point_or_null_expr(plan, *right, depth + 1)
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
    PlanNode::Scan(scan) => {
      (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len()
    }
    PlanNode::IndexScan(scan) => {
      (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len()
    }
    PlanNode::Project { item_li, .. } => (item_li.end - item_li.start) as usize,
    PlanNode::Aggregate(agg) => {
      (agg.group_li.end - agg.group_li.start) as usize + (agg.agg_li.end - agg.agg_li.start) as usize
    }
    PlanNode::Window(win) => {
      win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize
    }
    PlanNode::Values(values) => values.col_len as usize,
    PlanNode::TableFunc(tf) => tf.col_len as usize,
    PlanNode::ViewScan(view) => view.col_len as usize,
    PlanNode::SysViewScan(view) => view.col_len as usize,
    PlanNode::SetOp { left, .. } => plan
      .node(*left)
      .map_or(0, |child| leaf_width(plan, child)),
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
      is_safe_func(*id)
        && plan
          .expr
          .arg_slice(arg_li.clone())
          .is_some_and(|arg_li| arg_li.iter().all(|&arg| child_safe(arg)))
    }
    ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::SqlUdf(_) => false,
  }
}

/// Explicit whitelist of deterministic, non-throwing, side-effect-free scalar
/// functions whose arguments are already safe to factor.
///
/// Volatile functions (`random`, `sleep`, `notify`, clock, uuid generators),
/// error-prone regexp/conversion functions, system functions and set-returning
/// expressions stay rejected so their evaluation positions never move.
const fn is_safe_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Rtrim | FuncId::Ltrim | FuncId::Btrim | FuncId::Trim
  )
}

/// Structural equality over plan expressions. Column slots are compared by
/// position and parameter slots by identity; bound literal slots are compared
/// by value because the binder allocates a fresh slot per occurrence.
fn expr_equal(plan: &PlanRef<'_>, left: ExprId, right: ExprId, depth: u32) -> bool {
  if left == right {
    return true;
  }
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let (Some(ln), Some(rn)) = (plan.expr.node(left), plan.expr.node(right)) else {
    return false;
  };
  match (ln, rn) {
    (ExprNode::Unary { op: lo, arg: la }, ExprNode::Unary { op: ro, arg: ra }) => {
      lo == ro && expr_equal(plan, *la, *ra, depth + 1)
    }
    (
      ExprNode::Binary {
        op: lo,
        left: ll,
        right: lr,
      },
      ExprNode::Binary {
        op: ro,
        left: rl,
        right: rr,
      },
    ) => lo == ro && expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1),
    (ExprNode::And(ll, lr), ExprNode::And(rl, rr))
    | (ExprNode::Or(ll, lr), ExprNode::Or(rl, rr)) => {
      expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1)
    }
    (ExprNode::Not(la), ExprNode::Not(ra)) => expr_equal(plan, *la, *ra, depth + 1),
    (
      ExprNode::IsDistinct {
        left: ll,
        right: lr,
        negated: ln,
      },
      ExprNode::IsDistinct {
        left: rl,
        right: rr,
        negated: rn,
      },
    ) => ln == rn && expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1),
    (
      ExprNode::Case {
        when_li: lw,
        default: ld,
      },
      ExprNode::Case {
        when_li: rw,
        default: rd,
      },
    ) => arg_equal(plan, lw, rw, depth + 1) && expr_equal(plan, *ld, *rd, depth + 1),
    (ExprNode::Coalesce(lr), ExprNode::Coalesce(rr)) => arg_equal(plan, lr, rr, depth + 1),
    (ExprNode::NullIf(ll, lr), ExprNode::NullIf(rl, rr)) => {
      expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1)
    }
    (
      ExprNode::Cast {
        arg: la,
        to: lt,
        type_mod: lm,
      },
      ExprNode::Cast {
        arg: ra,
        to: rt,
        type_mod: rm,
      },
    ) => lm == rm && lt == rt && expr_equal(plan, *la, *ra, depth + 1),
    (ExprNode::Param(ls), ExprNode::Param(rs)) => param_equal(plan, *ls, *rs),
    (ExprNode::FuncCall { id: lf, arg_li: la }, ExprNode::FuncCall { id: rf, arg_li: ra }) => {
      lf == rf && arg_equal(plan, la, ra, depth + 1)
    }
    _ => ln == rn,
  }
}

fn arg_equal(plan: &PlanRef<'_>, left: &Range<u32>, right: &Range<u32>, depth: u32) -> bool {
  let (Some(la), Some(ra)) = (
    plan.expr.arg_slice(left.clone()),
    plan.expr.arg_slice(right.clone()),
  ) else {
    return left == right;
  };
  la.len() == ra.len()
    && la
      .iter()
      .zip(ra)
      .all(|(&l, &r)| expr_equal(plan, l, r, depth))
}

/// Compares parameter slots by identity, except bound literals that the binder
/// allocates afresh for every occurrence and that must match by value.
fn param_equal(plan: &PlanRef<'_>, left: u32, right: u32) -> bool {
  if left == right {
    return true;
  }
  matches!(
    (
      plan.slot_li.get(left as usize),
      plan.slot_li.get(right as usize)
    ),
    (Some(Slot::Literal(l)), Some(Slot::Literal(r))) if l == r
  )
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
