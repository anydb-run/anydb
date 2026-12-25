//! Compiled partial predicates and expression keys.
//!
//! The catalog stores opaque expression bytes so it never depends on the
//! expression kernel. This module compiles those bytes into the flat
//! [`anydb_expr::ExprIr`] once per index and evaluates them with the shared
//! zero-allocation row kernel. Text and byte-string literals live in owned
//! arenas inside the plan; evaluation borrows them for the duration of one
//! call and never leaks memory.
//!
//! The stable wire layout itself lives in [`crate::expr_codec`].

use core::ops::Range;

use anydb_base::{ColId, Datum, OwnedDatum};
use anydb_expr::{EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_row};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  expr_codec::{EXPR_MAGIC, EXPR_VERSION, Reader, encode_expr_impl},
  row::RowView,
};

/// Inline capacity for expression column slots.
const SLOT_INLINE: usize = 8;

/// Maximum node nesting accepted by [`ExprPlan::validate`].
const MAX_EXPR_DEPTH: usize = 256;

/// White mark of the three-color cycle walk: not visited yet.
const VISIT_WHITE: u8 = 0;
/// Gray mark: on the current walk stack.
const VISIT_GRAY: u8 = 1;
/// Black mark: fully explored without a cycle.
const VISIT_BLACK: u8 = 2;

/// Owned expression plan used by a predicate or a key expression.
///
/// Text and byte-string literals are stored in `param_li` and referenced by
/// `ExprNode::Param`, so evaluation borrows owned values from the plan and
/// never leaks or rebuilds a node slice.
#[derive(Debug, Clone, PartialEq)]
pub struct ExprPlan {
  node_li: Vec<ExprNode>,
  arg_li: Vec<ExprId>,
  root: ExprId,
  slot_col_li: Vec<ColId>,
  param_li: Vec<OwnedDatum>,
  policy: EvalPolicy,
}

impl ExprPlan {
  /// Number of nodes.
  #[inline]
  pub fn node_li(&self) -> &[ExprNode] {
    &self.node_li
  }

  /// Extra argument slice addressed by node ranges.
  #[inline]
  pub fn arg_li(&self) -> &[ExprId] {
    &self.arg_li
  }

  /// Root node producing the result.
  #[inline]
  pub const fn root(&self) -> ExprId {
    self.root
  }

  /// Columns the compiled expression actually references, deduplicated in
  /// first-use order.
  #[inline]
  pub fn referenced_col_li(&self) -> &[ColId] {
    &self.slot_col_li
  }

  /// Literal parameter values (`Text` / `Bytea`) referenced by `ExprNode::Param`.
  #[inline]
  pub fn param_li(&self) -> &[OwnedDatum] {
    &self.param_li
  }

  /// Dialect policy attached to evaluation.
  #[inline]
  pub const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Installs a dialect expression policy.
  #[must_use]
  #[inline]
  pub const fn with_policy(mut self, policy: EvalPolicy) -> Self {
    self.policy = policy;
    self
  }

  /// Serializes `node_li` using this plan's arguments, root, and owned literals.
  pub fn encode_node_li(&self, node_li: &[ExprNode]) -> Result<Vec<u8>> {
    encode_expr_impl(node_li, &self.arg_li, self.root, &self.param_li)
  }

  /// Rejects a plan with out-of-range node, argument or literal indices.
  pub fn validate(&self) -> Result<()> {
    if !self.root.is_valid(self.node_li.len()) {
      return Err(Error::InvalidSpec("expression root is out of range"));
    }
    for node in &self.node_li {
      match node {
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          require_node(*arg, self.node_li.len())?;
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::NullIf(left, right)
        | ExprNode::IsDistinct { left, right, .. } => {
          require_node(*left, self.node_li.len())?;
          require_node(*right, self.node_li.len())?;
        }
        ExprNode::Case { when_li, default } => {
          require_range(when_li, self.arg_li.len())?;
          // `when_li` interleaves condition and result ids, so an odd count
          // makes the evaluator read past the end of its own range.
          if !(when_li.end - when_li.start).is_multiple_of(2) {
            return Err(Error::InvalidSpec("CASE branch count is odd"));
          }
          require_node(*default, self.node_li.len())?;
        }
        ExprNode::Coalesce(range) => require_range(range, self.arg_li.len())?,
        ExprNode::FuncCall { arg_li, .. } => require_range(arg_li, self.arg_li.len())?,
        ExprNode::Column(slot) if *slot as usize >= self.slot_col_li.len() => {
          return Err(Error::InvalidSpec("column slot is out of range"));
        }
        ExprNode::Param(slot) if *slot as usize >= self.param_li.len() => {
          return Err(Error::InvalidSpec("parameter slot is out of range"));
        }
        _ => {}
      }
    }
    for arg in &self.arg_li {
      require_node(*arg, self.node_li.len())?;
    }
    // A shared subexpression is a DAG node, so every node may be visited once
    // per color walk; a gray back-edge means the graph is cyclic and the
    // evaluator would recurse forever.
    let mut color = vec![VISIT_WHITE; self.node_li.len()];
    for id in 0..self.node_li.len() {
      visit_node(
        &self.node_li,
        &self.arg_li,
        &mut color,
        ExprId(id as u32),
        0,
      )?;
    }
    Ok(())
  }

  /// Evaluates the plan for `row` and owns the result.
  pub fn eval(&self, row: &impl RowView) -> Result<OwnedDatum> {
    self.eval_with(row, |value| Ok(value.into_owned()))
  }

  /// Evaluates the plan for `row`, passing the borrowed result to `consume`
  /// before the evaluation arena is dropped.
  pub fn eval_with<R>(
    &self,
    row: &impl RowView,
    consume: impl FnOnce(Datum<'_>) -> Result<R>,
  ) -> Result<R> {
    let slot_li: SmallVec<[Datum<'_>; SLOT_INLINE]> = self
      .slot_col_li
      .iter()
      .map(|&col_id| {
        row
          .get(col_id)
          .map(OwnedDatum::as_datum)
          .ok_or(Error::MissingColumn(col_id))
      })
      .collect::<Result<_>>()?;
    let param_li: SmallVec<[Datum<'_>; SLOT_INLINE]> =
      self.param_li.iter().map(OwnedDatum::as_datum).collect();
    let ir = ExprIr::new(&self.node_li, &self.arg_li);
    let ctx = EvalCtx::new(&slot_li, &param_li).with_policy(self.policy);
    let value = eval_row(&ir, self.root, &ctx)?;
    consume(value)
  }

  /// Evaluates a `WHERE` predicate; `NULL` and `false` both exclude the row.
  pub fn matches(&self, row: &impl RowView) -> Result<bool> {
    self.eval_with(row, |value| match value {
      Datum::Bool(value) => Ok(value),
      Datum::Null => Ok(false),
      _ => Err(Error::PredicateType),
    })
  }
}

/// Rejects one child index that does not address a node.
pub(crate) fn require_node(id: ExprId, len: usize) -> Result<()> {
  if id.is_valid(len) {
    Ok(())
  } else {
    Err(Error::InvalidSpec("expression node is out of range"))
  }
}

/// Rejects one argument range that does not address the argument slice.
fn require_range(range: &Range<u32>, len: usize) -> Result<()> {
  if range.start <= range.end && range.end as usize <= len {
    Ok(())
  } else {
    Err(Error::InvalidSpec(
      "expression argument range is out of range",
    ))
  }
}

/// Visits every direct child of one node.
fn for_each_child(
  node: &ExprNode,
  arg_li: &[ExprId],
  mut visit: impl FnMut(ExprId) -> Result<()>,
) -> Result<()> {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => visit(*arg)?,
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::NullIf(left, right)
    | ExprNode::IsDistinct { left, right, .. } => {
      visit(*left)?;
      visit(*right)?;
    }
    ExprNode::Case { when_li, default } => {
      for id in &arg_li[when_li.start as usize..when_li.end as usize] {
        visit(*id)?;
      }
      visit(*default)?;
    }
    ExprNode::Coalesce(range) => {
      for id in &arg_li[range.start as usize..range.end as usize] {
        visit(*id)?;
      }
    }
    ExprNode::FuncCall { arg_li: range, .. } => {
      for id in &arg_li[range.start as usize..range.end as usize] {
        visit(*id)?;
      }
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
  Ok(())
}

/// Three-color depth-first walk rejecting cycles and excessive nesting.
fn visit_node(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  color: &mut [u8],
  id: ExprId,
  depth: usize,
) -> Result<()> {
  if depth > MAX_EXPR_DEPTH {
    return Err(Error::InvalidSpec("expression nesting is too deep"));
  }
  let index = id.0 as usize;
  match color[index] {
    VISIT_GRAY => return Err(Error::InvalidSpec("expression graph contains a cycle")),
    VISIT_BLACK => return Ok(()),
    _ => {}
  }
  color[index] = VISIT_GRAY;
  for_each_child(&node_li[index], arg_li, |child| {
    visit_node(node_li, arg_li, color, child, depth + 1)
  })?;
  color[index] = VISIT_BLACK;
  Ok(())
}

/// Maps persisted permanent column identifiers onto dense evaluation slots.
///
/// The caller supplies the live table columns. Every referenced `ColId` must
/// exist in that set, so a dropped column is rejected instead of shifting the
/// expression onto a neighbouring column. Evaluation slots are deduplicated in
/// first-use order and the surviving `Column` nodes are rewritten in place.
fn remap_column(node_li: &mut [ExprNode], col_id_li: &[ColId]) -> Result<Vec<ColId>> {
  let mut slot_col_li = Vec::new();
  let mut slot_by_col = Vec::<(u32, u32)>::new();
  for node in node_li.iter_mut() {
    let ExprNode::Column(col_raw) = node else {
      continue;
    };
    let slot = match slot_by_col.iter().find(|(raw, _)| raw == col_raw) {
      Some(&(_, mapped)) => mapped,
      None => {
        let col_id = ColId::new(*col_raw);
        if !col_id_li.contains(&col_id) {
          return Err(Error::InvalidSpec(
            "expression references an unavailable column",
          ));
        }
        let mapped = u32::try_from(slot_col_li.len()).map_err(|_| Error::IdOverflow)?;
        slot_col_li.push(col_id);
        slot_by_col.push((*col_raw, mapped));
        mapped
      }
    };
    *col_raw = slot;
  }
  Ok(slot_col_li)
}

/// Compiles serialized expression bytes into an evaluation plan.
pub fn compile_expr(raw: &[u8], col_id_li: Vec<ColId>) -> Result<ExprPlan> {
  let mut r = Reader::new(raw);
  if r.u16()? != EXPR_MAGIC || r.u8()? != EXPR_VERSION {
    return Err(Error::BadExprRaw);
  }
  let node_n = r.u32()? as usize;
  // Every node consumes at least one tag byte.
  if node_n > r.remain() {
    return Err(Error::BadExprRaw);
  }
  let arg_n = r.u32()? as usize;
  if arg_n > r.remain() / 4 {
    return Err(Error::BadExprRaw);
  }
  let mut node_li = Vec::with_capacity(node_n);
  let mut param_li = Vec::new();
  for _ in 0..node_n {
    node_li.push(r.node(&mut param_li)?);
  }
  let mut arg_li = Vec::with_capacity(arg_n);
  for _ in 0..arg_n {
    arg_li.push(ExprId(r.u32()?));
  }
  let root = ExprId(r.u32()?);
  if !r.is_empty() {
    return Err(Error::BadExprRaw);
  }
  let slot_col_li = remap_column(&mut node_li, &col_id_li)?;
  let plan = ExprPlan {
    node_li,
    arg_li,
    root,
    slot_col_li,
    param_li,
    policy: EvalPolicy::PG,
  };
  plan.validate()?;
  Ok(plan)
}
