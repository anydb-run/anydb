//! Bounded recursive inlining of `Project` output slots for aggregate pushdown.

use anydb_expr::{ExprId, ExprIr, ExprNode, FuncId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::agg::agg_expr_identity_on_project;
use crate::ir::{ExprTy, PlanRef};

/// Maximum expression nesting depth accepted when inlining a `Project` below
/// an aggregate.
pub(crate) const MAX_AGG_INLINE_DEPTH: u8 = 16;

/// Maximum expanded tree node count accepted when inlining a `Project` below
/// an aggregate, preventing exponential DAG-to-tree blowup when lowering to
/// TiPB protobuf expressions.
pub(crate) const MAX_AGG_INLINE_NODE_CNT: usize = 128;

/// Standalone expression arena holding one aggregate operand rewritten onto
/// raw scan column slots.
pub struct InlinedExpr {
  /// Rewritten expression nodes.
  pub node_li: Vec<ExprNode>,
  /// Flattened child argument list referenced by `node_li`.
  pub arg_li: Vec<ExprId>,
  /// Expression types aligned with `node_li`.
  pub ty_li: Vec<ExprTy>,
  /// Root expression id inside `node_li`.
  pub root: ExprId,
}

impl InlinedExpr {
  /// Borrows this rewritten arena as an [`ExprIr`].
  pub fn expr_ir(&self) -> ExprIr<'_> {
    ExprIr::new(&self.node_li, &self.arg_li)
  }

  /// Declared SQL type of the rewritten root expression.
  pub fn root_ty(&self) -> anydb_base::SqlType {
    self
      .ty_li
      .get(self.root.index())
      .map_or(anydb_base::SqlType::Unknown, |ty| ty.sql_type)
  }

  /// Builds a lightweight [`PlanRef`] view that exposes this inlined arena
  /// while borrowing every plan-level table (`slot_li`, `param_li`, etc.)
  /// from `base`.
  ///
  /// The inliner rejects set-returning nodes and extension/SQL UDFs, so the
  /// empty `expr_set_returning_li` and `func_name_index` slices stay exact.
  pub(crate) fn as_plan_ref<'a>(&'a self, base: &PlanRef<'a>) -> PlanRef<'a> {
    PlanRef {
      expr: self.expr_ir(),
      expr_ty_li: &self.ty_li,
      expr_set_returning_li: &[],
      func_name_index: &[],
      ..*base
    }
  }
}

/// Outcome of resolving an aggregate operand through a direct `Project`.
pub enum ResolvedAggExpr {
  /// Operand already exists verbatim in the parent `PlanRef`.
  Existing(ExprId),
  /// Operand was rewritten into a bounded standalone arena over scan slots.
  Inlined(InlinedExpr),
}

type InlineMemo = HashMap<(ExprId, bool), (ExprId, usize)>;

struct InlineFrame {
  id: ExprId,
  from_proj: bool,
  depth: u8,
  expanded: bool,
}

/// Resolves an aggregate operand over a direct `Project` onto raw scan slots.
///
/// Bare column references and identity expressions reuse the parent plan arena
/// with zero allocation. Compound expressions over remapped or computed
/// `Project` slots are recursively rewritten into a bounded [`InlinedExpr`].
pub fn resolve_agg_operand(
  plan: &PlanRef<'_>,
  expr: ExprId,
  proj_li: &[ExprId],
) -> Option<ResolvedAggExpr> {
  if let Some(ExprNode::Column(slot)) = plan.expr.node(expr) {
    return proj_li
      .get(*slot as usize)
      .copied()
      .map(ResolvedAggExpr::Existing);
  }
  if agg_expr_identity_on_project(plan, expr, proj_li) {
    return Some(ResolvedAggExpr::Existing(expr));
  }
  inline_agg_project_expr(plan, expr, proj_li).map(ResolvedAggExpr::Inlined)
}

/// Iteratively rewrites `root` (evaluated over `proj_li` output slots) into a
/// standalone [`InlinedExpr`] whose column leaves address raw scan slots.
///
/// Returns `None` if a slot is out of bounds, a cycle is detected, the
/// expression exceeds [`MAX_AGG_INLINE_DEPTH`] or [`MAX_AGG_INLINE_NODE_CNT`]
/// (measured as expanded tree size), or a volatile/UDF/set-returning node is
/// encountered.
pub(crate) fn inline_agg_project_expr(
  plan: &PlanRef<'_>,
  root: ExprId,
  proj_li: &[ExprId],
) -> Option<InlinedExpr> {
  let mut out = InlinedExpr {
    node_li: Vec::new(),
    arg_li: Vec::new(),
    ty_li: Vec::new(),
    root: ExprId(0),
  };
  let mut memo: InlineMemo = HashMap::new();
  let mut active: HashSet<(ExprId, bool)> = HashSet::new();
  let mut stack = vec![InlineFrame {
    id: root,
    from_proj: false,
    depth: 0,
    expanded: false,
  }];
  let mut child_li = Vec::new();
  while let Some(frame) = stack.pop() {
    let key = (frame.id, frame.from_proj);
    if memo.contains_key(&key) {
      continue;
    }
    if frame.depth > MAX_AGG_INLINE_DEPTH {
      return None;
    }
    if plan.is_set_returning(frame.id) {
      return None;
    }
    let node = plan.expr.node(frame.id)?;
    if !frame.expanded {
      if node_disallowed(node) {
        return None;
      }
      if !active.insert(key) {
        return None;
      }
      stack.push(InlineFrame {
        id: frame.id,
        from_proj: frame.from_proj,
        depth: frame.depth,
        expanded: true,
      });
      if let ExprNode::Column(slot) = node
        && !frame.from_proj
      {
        let &proj_expr = proj_li.get(*slot as usize)?;
        let next_key = (proj_expr, true);
        if active.contains(&next_key) {
          return None;
        }
        if !memo.contains_key(&next_key) {
          stack.push(InlineFrame {
            id: proj_expr,
            from_proj: true,
            depth: frame.depth.checked_add(1)?,
            expanded: false,
          });
        }
        continue;
      }
      child_li.clear();
      collect_children(plan, node, &mut child_li)?;
      for &child in child_li.iter().rev() {
        let next_key = (child, frame.from_proj);
        if active.contains(&next_key) {
          return None;
        }
        if !memo.contains_key(&next_key) {
          let next_depth = frame.depth.checked_add(1)?;
          if next_depth > MAX_AGG_INLINE_DEPTH {
            return None;
          }
          stack.push(InlineFrame {
            id: child,
            from_proj: frame.from_proj,
            depth: next_depth,
            expanded: false,
          });
        }
      }
      continue;
    }
    active.remove(&key);
    if let ExprNode::Column(slot) = node
      && !frame.from_proj
    {
      let &proj_expr = proj_li.get(*slot as usize)?;
      let mapped = *memo.get(&(proj_expr, true))?;
      memo.insert(key, mapped);
      continue;
    }
    if out.node_li.len() >= MAX_AGG_INLINE_NODE_CNT {
      return None;
    }
    let (new_node, tree_size) = remap_node(plan, node, frame.from_proj, &memo, &mut out.arg_li)?;
    if tree_size > MAX_AGG_INLINE_NODE_CNT {
      return None;
    }
    let new_idx = u32::try_from(out.node_li.len()).ok()?;
    out.node_li.push(new_node);
    out.ty_li.push(plan.expr_ty(frame.id));
    memo.insert(key, (ExprId(new_idx), tree_size));
  }
  out.root = memo.get(&(root, false))?.0;
  Some(out)
}

fn node_disallowed(node: &ExprNode) -> bool {
  match node {
    ExprNode::SqlUdf(_) => true,
    ExprNode::FuncCall { id, .. } => {
      id.is_volatile() || *id == FuncId::ExtFunc || matches!(id, FuncId::SqlUdf(_))
    }
    _ => false,
  }
}

fn collect_children(plan: &PlanRef<'_>, node: &ExprNode, out: &mut Vec<ExprId>) -> Option<()> {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      out.push(*arg);
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      out.push(*left);
      out.push(*right);
    }
    ExprNode::Case { when_li, default } => {
      out.extend_from_slice(plan.expr.arg_slice(when_li.clone())?);
      out.push(*default);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      out.extend_from_slice(plan.expr.arg_slice(range.clone())?);
    }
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
    | ExprNode::Column(_)
    | ExprNode::Param(_)
    | ExprNode::SqlUdf(_) => {}
  }
  Some(())
}

fn remap_node(
  plan: &PlanRef<'_>,
  node: &ExprNode,
  from_proj: bool,
  memo: &InlineMemo,
  arg_li: &mut Vec<ExprId>,
) -> Option<(ExprNode, usize)> {
  let map = |id: ExprId| memo.get(&(id, from_proj)).copied();
  match node {
    ExprNode::Unary { op, arg } => {
      let (m, s) = map(*arg)?;
      Some((ExprNode::Unary { op: *op, arg: m }, s.checked_add(1)?))
    }
    ExprNode::Not(arg) => {
      let (m, s) = map(*arg)?;
      Some((ExprNode::Not(m), s.checked_add(1)?))
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let (m, s) = map(*arg)?;
      Some((
        ExprNode::Cast {
          arg: m,
          to: *to,
          type_mod: *type_mod,
        },
        s.checked_add(1)?,
      ))
    }
    ExprNode::Binary { op, left, right } => {
      let (ml, sl) = map(*left)?;
      let (mr, sr) = map(*right)?;
      Some((
        ExprNode::Binary {
          op: *op,
          left: ml,
          right: mr,
        },
        sl.checked_add(sr)?.checked_add(1)?,
      ))
    }
    ExprNode::And(left, right) => {
      let (ml, sl) = map(*left)?;
      let (mr, sr) = map(*right)?;
      Some((ExprNode::And(ml, mr), sl.checked_add(sr)?.checked_add(1)?))
    }
    ExprNode::Or(left, right) => {
      let (ml, sl) = map(*left)?;
      let (mr, sr) = map(*right)?;
      Some((ExprNode::Or(ml, mr), sl.checked_add(sr)?.checked_add(1)?))
    }
    ExprNode::NullIf(left, right) => {
      let (ml, sl) = map(*left)?;
      let (mr, sr) = map(*right)?;
      Some((
        ExprNode::NullIf(ml, mr),
        sl.checked_add(sr)?.checked_add(1)?,
      ))
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let (ml, sl) = map(*left)?;
      let (mr, sr) = map(*right)?;
      Some((
        ExprNode::IsDistinct {
          left: ml,
          right: mr,
          negated: *negated,
        },
        sl.checked_add(sr)?.checked_add(1)?,
      ))
    }
    ExprNode::Case { when_li, default } => {
      let slice = plan.expr.arg_slice(when_li.clone())?;
      let start = u32::try_from(arg_li.len()).ok()?;
      let mut total = 1usize;
      for &item in slice {
        let (m, s) = map(item)?;
        arg_li.push(m);
        total = total.checked_add(s)?;
      }
      let end = u32::try_from(arg_li.len()).ok()?;
      let (md, sd) = map(*default)?;
      total = total.checked_add(sd)?;
      Some((
        ExprNode::Case {
          when_li: start..end,
          default: md,
        },
        total,
      ))
    }
    ExprNode::Coalesce(range) => {
      let slice = plan.expr.arg_slice(range.clone())?;
      let start = u32::try_from(arg_li.len()).ok()?;
      let mut total = 1usize;
      for &item in slice {
        let (m, s) = map(item)?;
        arg_li.push(m);
        total = total.checked_add(s)?;
      }
      let end = u32::try_from(arg_li.len()).ok()?;
      Some((ExprNode::Coalesce(start..end), total))
    }
    ExprNode::FuncCall { id, arg_li: range } => {
      let slice = plan.expr.arg_slice(range.clone())?;
      let start = u32::try_from(arg_li.len()).ok()?;
      let mut total = 1usize;
      for &item in slice {
        let (m, s) = map(item)?;
        arg_li.push(m);
        total = total.checked_add(s)?;
      }
      let end = u32::try_from(arg_li.len()).ok()?;
      Some((
        ExprNode::FuncCall {
          id: *id,
          arg_li: start..end,
        },
        total,
      ))
    }
    ExprNode::SqlUdf(_) => None,
    leaf => Some((leaf.clone(), 1)),
  }
}
