//! Expression equality, index expression compilation and partial-index entailment.

use core::ops::Range;

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{ExprId, ExprNode};
use anydb_index::{ExprPlan, compile_expr};

use super::*;
use crate::{CorruptIndexMetaError, Error, Result};

/// Maps active table column positions to column identifiers.
fn active_col_li(meta: &TableMeta) -> Vec<ColId> {
  meta
    .column_li
    .iter()
    .filter(|col| !col.dropped && col.state.is_public())
    .map(|col| col.col_id)
    .collect()
}

pub(super) fn compile_index_expr(
  index: &IndexMeta,
  raw: &[u8],
  meta: &TableMeta,
) -> Result<ExprPlan> {
  compile_expr(raw, active_col_li(meta)).map_err(|err| {
    Error::CorruptIndexMeta(Box::new(CorruptIndexMetaError {
      index: Box::from(index.name.as_str()),
      reason: Box::from(err.to_string()),
    }))
  })
}

/// Whether `index` expression key structurally equals `expr`, propagating
/// corrupt index expression metadata as [`Error::CorruptIndexMeta`].
pub fn try_index_expression_matches(
  index: &IndexMeta,
  table: &TableMeta,
  expr: &ExprProbe<'_>,
) -> Result<bool> {
  let Some(raw) = index.expr_raw.as_deref() else {
    return Ok(false);
  };
  let plan = compile_index_expr(index, raw, table)?;
  Ok(expr_equal(
    &PlanExprView { plan: &plan },
    plan.root(),
    expr,
    expr.root,
    0,
  ))
}

/// Whether `index` expression key structurally equals `expr`.
pub fn index_expression_matches(
  index: &IndexMeta,
  table: &TableMeta,
  expr: &ExprProbe<'_>,
) -> bool {
  matches!(try_index_expression_matches(index, table, expr), Ok(true))
}

pub(super) trait ExprSource {
  fn node(&self, id: ExprId) -> Option<&ExprNode>;
  fn args(&self, range: &Range<u32>) -> Option<&[ExprId]>;
  fn column_id(&self, slot: u32) -> Option<ColId>;
  fn param(&self, slot: u32) -> Option<&OwnedDatum>;
}

impl ExprSource for ExprProbe<'_> {
  fn node(&self, id: ExprId) -> Option<&ExprNode> {
    self.ir.node(id)
  }

  fn args(&self, range: &Range<u32>) -> Option<&[ExprId]> {
    self.ir.arg_slice(range.clone())
  }

  fn column_id(&self, slot: u32) -> Option<ColId> {
    self.slot_col_li.get(slot as usize).copied()
  }

  fn param(&self, slot: u32) -> Option<&OwnedDatum> {
    self.param_li.get(slot as usize).and_then(Option::as_ref)
  }
}

pub(super) struct PlanExprView<'a> {
  pub(super) plan: &'a ExprPlan,
}

impl ExprSource for PlanExprView<'_> {
  fn node(&self, id: ExprId) -> Option<&ExprNode> {
    self.plan.node_li().get(id.index())
  }

  fn args(&self, range: &Range<u32>) -> Option<&[ExprId]> {
    self
      .plan
      .arg_li()
      .get(range.start as usize..range.end as usize)
  }

  fn column_id(&self, slot: u32) -> Option<ColId> {
    self.plan.referenced_col_li().get(slot as usize).copied()
  }

  fn param(&self, slot: u32) -> Option<&OwnedDatum> {
    self.plan.param_li().get(slot as usize)
  }
}

const MAX_EXPR_DEPTH: u32 = 128;

pub(super) fn expr_equal<A: ExprSource, B: ExprSource>(
  left: &A,
  left_id: ExprId,
  right: &B,
  right_id: ExprId,
  depth: u32,
) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let (Some(ln), Some(rn)) = (left.node(left_id), right.node(right_id)) else {
    return false;
  };
  match (ln, rn) {
    (ExprNode::Null, ExprNode::Null) => true,
    (ExprNode::Bool(a), ExprNode::Bool(b)) => a == b,
    (ExprNode::Int1(a), ExprNode::Int1(b)) => a == b,
    (ExprNode::Uint1(a), ExprNode::Uint1(b)) => a == b,
    (ExprNode::Int2(a), ExprNode::Int2(b)) => a == b,
    (ExprNode::Uint2(a), ExprNode::Uint2(b)) => a == b,
    (ExprNode::Int4(a), ExprNode::Int4(b)) => a == b,
    (ExprNode::Uint4(a), ExprNode::Uint4(b)) => a == b,
    (ExprNode::Int8(a), ExprNode::Int8(b)) => a == b,
    (ExprNode::Uint8(a), ExprNode::Uint8(b)) => a == b,
    (ExprNode::Int128(a), ExprNode::Int128(b)) => a == b,
    (ExprNode::Uint128(a), ExprNode::Uint128(b)) => a == b,
    (ExprNode::Float4(a), ExprNode::Float4(b)) => a == b,
    (ExprNode::Float8(a), ExprNode::Float8(b)) => a == b,
    (ExprNode::Text(a), ExprNode::Text(b)) => a == b,
    (ExprNode::Bytea(a), ExprNode::Bytea(b)) => a == b,
    (ExprNode::Uuid(a), ExprNode::Uuid(b)) => a == b,
    (ExprNode::Param(a), ExprNode::Param(b)) => match (left.param(*a), right.param(*b)) {
      (Some(a), Some(b)) => a == b,
      _ => false,
    },
    (ExprNode::Param(slot), other) => left
      .param(*slot)
      .is_some_and(|datum| datum_matches_node(datum, other)),
    (other, ExprNode::Param(slot)) => right
      .param(*slot)
      .is_some_and(|datum| datum_matches_node(datum, other)),
    (ExprNode::Column(a), ExprNode::Column(b)) => {
      left.column_id(*a).is_some() && left.column_id(*a) == right.column_id(*b)
    }
    (ExprNode::Unary { op: ao, arg: aa }, ExprNode::Unary { op: bo, arg: ba }) => {
      ao == bo && expr_equal(left, *aa, right, *ba, depth + 1)
    }
    (
      ExprNode::Binary {
        op: ao,
        left: al,
        right: ar,
      },
      ExprNode::Binary {
        op: bo,
        left: bl,
        right: br,
      },
    ) => {
      ao == bo
        && expr_equal(left, *al, right, *bl, depth + 1)
        && expr_equal(left, *ar, right, *br, depth + 1)
    }
    (ExprNode::And(al, ar), ExprNode::And(bl, br))
    | (ExprNode::Or(al, ar), ExprNode::Or(bl, br)) => {
      expr_equal(left, *al, right, *bl, depth + 1) && expr_equal(left, *ar, right, *br, depth + 1)
    }
    (ExprNode::Not(a), ExprNode::Not(b)) => expr_equal(left, *a, right, *b, depth + 1),
    (
      ExprNode::IsDistinct {
        left: al,
        right: ar,
        negated: an,
      },
      ExprNode::IsDistinct {
        left: bl,
        right: br,
        negated: bn,
      },
    ) => {
      an == bn
        && expr_equal(left, *al, right, *bl, depth + 1)
        && expr_equal(left, *ar, right, *br, depth + 1)
    }
    (
      ExprNode::Case {
        when_li: aw,
        default: ad,
      },
      ExprNode::Case {
        when_li: bw,
        default: bd,
      },
    ) => arg_equal(left, aw, right, bw, depth + 1) && expr_equal(left, *ad, right, *bd, depth + 1),
    (ExprNode::Coalesce(ar), ExprNode::Coalesce(br)) => arg_equal(left, ar, right, br, depth + 1),
    (ExprNode::NullIf(al, ar), ExprNode::NullIf(bl, br)) => {
      expr_equal(left, *al, right, *bl, depth + 1) && expr_equal(left, *ar, right, *br, depth + 1)
    }
    (
      ExprNode::Cast {
        arg: aa,
        to: at,
        type_mod: am,
      },
      ExprNode::Cast {
        arg: ba,
        to: bt,
        type_mod: bm,
      },
    ) => am == bm && at == bt && expr_equal(left, *aa, right, *ba, depth + 1),
    (ExprNode::FuncCall { id: af, arg_li: ar }, ExprNode::FuncCall { id: bf, arg_li: br }) => {
      af == bf && arg_equal(left, ar, right, br, depth + 1)
    }
    _ => false,
  }
}

fn arg_equal<A: ExprSource, B: ExprSource>(
  left: &A,
  left_range: &Range<u32>,
  right: &B,
  right_range: &Range<u32>,
  depth: u32,
) -> bool {
  let (Some(la), Some(ra)) = (left.args(left_range), right.args(right_range)) else {
    return false;
  };
  la.len() == ra.len()
    && la
      .iter()
      .zip(ra)
      .all(|(l, r)| expr_equal(left, *l, right, *r, depth))
}

fn datum_matches_node(datum: &OwnedDatum, node: &ExprNode) -> bool {
  match (datum, node) {
    (OwnedDatum::Null, ExprNode::Null) => true,
    (OwnedDatum::Bool(a), ExprNode::Bool(b)) => a == b,
    (OwnedDatum::Int1(a), ExprNode::Int1(b)) => a == b,
    (OwnedDatum::Uint1(a), ExprNode::Uint1(b)) => a == b,
    (OwnedDatum::Int2(a), ExprNode::Int2(b)) => a == b,
    (OwnedDatum::Uint2(a), ExprNode::Uint2(b)) => a == b,
    (OwnedDatum::Int4(a), ExprNode::Int4(b)) => a == b,
    (OwnedDatum::Uint4(a), ExprNode::Uint4(b)) => a == b,
    (OwnedDatum::Int8(a), ExprNode::Int8(b)) => a == b,
    (OwnedDatum::Uint8(a), ExprNode::Uint8(b)) => a == b,
    (OwnedDatum::Float4(a), ExprNode::Float4(b)) => a == b,
    (OwnedDatum::Float8(a), ExprNode::Float8(b)) => a == b,
    (OwnedDatum::Text(a), ExprNode::Text(b)) => a.as_str() == *b,
    (OwnedDatum::Bytea(a), ExprNode::Bytea(b)) => a.as_slice() == *b,
    _ => false,
  }
}

/// Splits a predicate into conjuncts and requires every one to be entailed.
pub(super) fn query_entails_pred(pred_plan: &ExprPlan, conj_li: &[ExprProbe<'_>]) -> bool {
  let view = PlanExprView { plan: pred_plan };
  pred_conjuncts_entailed(&view, pred_plan.root(), conj_li, 0)
}

fn pred_conjuncts_entailed(
  view: &PlanExprView<'_>,
  root: ExprId,
  conj_li: &[ExprProbe<'_>],
  depth: u32,
) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  if let Some(ExprNode::And(left, right)) = view.node(root) {
    return pred_conjuncts_entailed(view, *left, conj_li, depth + 1)
      && pred_conjuncts_entailed(view, *right, conj_li, depth + 1);
  }
  if conj_li
    .iter()
    .any(|term| expr_equal(view, root, term, term.root, 0))
  {
    return true;
  }
  let pred_col = bool_true_column(view, root, 0);
  pred_col.is_some()
    && conj_li
      .iter()
      .any(|term| bool_true_column(term, term.root, 0) == pred_col)
}

fn bool_true_column<V: ExprSource>(view: &V, id: ExprId, depth: u32) -> Option<ColId> {
  if depth >= MAX_EXPR_DEPTH {
    return None;
  }
  match view.node(id)? {
    ExprNode::Column(slot) => view.column_id(*slot),
    ExprNode::Unary {
      op: UnaryOp::IsTrue,
      arg,
    } => bool_true_column(view, *arg, depth + 1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    } => {
      let left_true = matches!(view.node(*left), Some(ExprNode::Bool(true)));
      let right_true = matches!(view.node(*right), Some(ExprNode::Bool(true)));
      if right_true {
        bool_true_column(view, *left, depth + 1)
      } else if left_true {
        bool_true_column(view, *right, depth + 1)
      } else {
        None
      }
    }
    _ => None,
  }
}
