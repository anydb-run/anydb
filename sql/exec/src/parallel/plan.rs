//! Send-safe aggregate plans that can be rebuilt on a peer core.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{AggFunc, ExprTy, ParamInfo, PlanId, PlanIr, Slot};

use crate::{
  aggregate::AggSpec,
  error::{Error, Result},
  eval::{EvalScratch, SlotValue},
  expr::{BoundScalar, Predicate, ScalarExpr},
  parallel::{
    bus::ParallelError,
    wire::{decode_datum_li, decode_datum_wire, encode_datum_li, encode_datum_wire},
  },
};

/// Maximum expression tree depth accepted for cross-core evaluation.
const MAX_SEND_DEPTH: usize = 128;

/// Core-local aggregate inputs rebuilt from one cross-core descriptor.
type LocalAggDesc = (Vec<AggSpec>, Vec<usize>, usize, i64, Option<String>);

/// One aggregate invocation described without core-local handles.
#[derive(Debug, Clone)]
pub(crate) struct SendAggSpec {
  /// Aggregate function.
  pub(crate) func: AggFunc,
  /// Argument scalar expression.
  pub(crate) arg: Option<SendScalar>,
}

/// Scalar expression that owns no core-local plan or slot handle.
#[derive(Debug, Clone)]
pub(crate) enum SendScalar {
  /// Constant value encoded into a `Send` datum buffer.
  Const(Vec<u8>),
  /// Input column.
  Col(usize),
  /// Bound expression with its own minimal plan and slot values.
  Bound(SendBound),
  /// Bound expression evaluated with a right-side offset.
  ColOffset {
    /// Inner expression.
    inner: Box<Self>,
    /// Column offset.
    offset: usize,
  },
}

/// Send-safe bound expression.
#[derive(Debug, Clone)]
pub(crate) struct SendBound {
  /// Minimal expression plan without core-local names.
  pub(crate) plan: SendPlan,
  /// Expression identifier.
  pub(crate) expr: ExprId,
  /// Runtime slot values.
  pub(crate) slot: SendSlot,
}

/// Send-safe subset of a join residual predicate.
#[derive(Debug, Clone)]
pub(crate) enum SendPredicate {
  /// Constant true or false.
  Always(bool),
  /// `expr IS NULL`.
  IsNull(SendScalar),
  /// `expr IS NOT NULL`.
  IsNotNull(SendScalar),
  /// Binary comparison predicate.
  Cmp {
    /// Predicate tag matching the operator variant.
    op: u8,
    /// Left operand.
    left: SendScalar,
    /// Right operand.
    right: SendScalar,
  },
  /// `expr [NOT] IN (list)`.
  In {
    /// Left operand.
    expr: SendScalar,
    /// Candidate list.
    value_li: Vec<SendScalar>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// Conjunction.
  And(Vec<SendPredicate>),
  /// Disjunction.
  Or(Vec<SendPredicate>),
  /// Negation.
  Not(Box<SendPredicate>),
  /// Bound boolean expression.
  Bound(SendScalar),
}

/// Minimal expression plan rebuilt into a full `PlanIr` on the worker core.
#[derive(Debug, Clone)]
pub(crate) struct SendPlan {
  /// Flat expression nodes.
  pub(crate) expr_node_li: Vec<ExprNode>,
  /// Flat argument slice.
  pub(crate) expr_arg_li: Vec<ExprId>,
  /// Inferred expression types.
  pub(crate) expr_ty_li: Vec<ExprTy>,
  /// Explicit expression references.
  pub(crate) expr_ref_li: Vec<ExprId>,
  /// Runtime slot values.
  pub(crate) slot_li: Vec<Slot>,
  /// Parameter metadata.
  pub(crate) param_li: Vec<ParamInfo>,
  /// Plan root.
  pub(crate) root: PlanId,
}

impl SendPlan {
  /// Copies only the fields needed by pure expression evaluation.
  fn from_plan(plan: &PlanIr) -> Self {
    Self {
      expr_node_li: plan.expr_node_li.clone(),
      expr_arg_li: plan.expr_arg_li.clone(),
      expr_ty_li: plan.expr_ty_li.clone(),
      expr_ref_li: plan.expr_ref_li.clone(),
      slot_li: plan.slot_li.clone(),
      param_li: plan.param_li.clone(),
      root: plan.root,
    }
  }

  /// Rebuilds a full `PlanIr` on the destination core.
  fn into_local(self) -> PlanIr {
    PlanIr {
      expr_node_li: self.expr_node_li,
      expr_arg_li: self.expr_arg_li,
      expr_ty_li: self.expr_ty_li,
      expr_ref_li: self.expr_ref_li,
      slot_li: self.slot_li,
      param_li: self.param_li,
      root: self.root,
      ..PlanIr::default()
    }
  }
}

/// Send-safe subset of `SlotValue` used by pure aggregate arguments.
#[derive(Debug, Clone)]
pub(crate) struct SendSlot {
  /// Encoded query parameter lane.
  pub(crate) param_bytes: Vec<u8>,
  /// Optional compact column mapping.
  pub(crate) col_map: Option<Vec<u32>>,
  /// Plan identity used for scratch reuse.
  pub(crate) plan_seq: u64,
}

/// Description of one parallelizable hash aggregate.
#[derive(Debug, Clone)]
pub(crate) struct ParallelAggDesc {
  /// Grouping columns in group-key order.
  pub(crate) set: Vec<usize>,
  /// Aggregate invocations.
  pub(crate) agg_li: Vec<SendAggSpec>,
  /// Statement wall-clock timestamp.
  pub(crate) now_micro: i64,
  /// Memory budget assigned to one peer core.
  pub(crate) budget: usize,
  /// Session time zone spelling used by timezone-sensitive casts.
  pub(crate) time_zone: Option<String>,
}

impl ParallelAggDesc {
  /// Rebuilds core-local aggregate specs and grouping columns on a peer core.
  pub(crate) fn into_local(self) -> Result<LocalAggDesc> {
    let agg_li = self
      .agg_li
      .into_iter()
      .map(SendAggSpec::into_local)
      .collect::<Result<Vec<_>>>()?;
    Ok((
      agg_li,
      self.set,
      self.budget,
      self.now_micro,
      self.time_zone,
    ))
  }
}

impl SendAggSpec {
  /// Rebuilds one core-local aggregate specification.
  pub(crate) fn into_local(self) -> Result<AggSpec> {
    Ok(AggSpec {
      func: self.func,
      arg: self.arg.map(SendScalar::into_local).transpose()?,
      delim: None,
      order_li: Vec::new(),
      distinct: false,
      filter: None,
      within_group_dir: None,
      partial: None,
    })
  }
}

impl SendScalar {
  /// Rebuilds one core-local scalar expression.
  pub(crate) fn into_local(self) -> Result<ScalarExpr> {
    Ok(match self {
      Self::Const(bytes) => ScalarExpr::Const(decode_datum_wire(&bytes)?),
      Self::Col(col) => ScalarExpr::Col(col),
      Self::ColOffset { inner, offset } => ScalarExpr::ColOffset {
        inner: Box::new(inner.into_local()?),
        offset,
      },
      Self::Bound(bound) => {
        let SendBound {
          plan,
          expr,
          slot: send_slot,
        } = bound;
        let plan = Rc::new(plan.into_local());
        let plan_ref = PlanIr::as_ref(&plan);
        let scratch = EvalScratch::with_owner(&plan_ref, send_slot.plan_seq);
        let param_li = decode_datum_li(&send_slot.param_bytes)?;
        let slot = Rc::new(SlotValue {
          param_li,
          col_map: send_slot.col_map.map(Rc::new),
          scratch: Some(Rc::new(RefCell::new(scratch))),
          plan_seq: send_slot.plan_seq,
          ..SlotValue::default()
        });
        ScalarExpr::Bound(Box::new(BoundScalar { plan, expr, slot }))
      }
    })
  }
}

impl SendPredicate {
  /// Rebuilds one core-local predicate.
  pub(crate) fn into_local(self) -> Result<Predicate> {
    Ok(match self {
      Self::Always(value) => Predicate::Always(value),
      Self::IsNull(expr) => Predicate::IsNull(expr.into_local()?),
      Self::IsNotNull(expr) => Predicate::IsNotNull(expr.into_local()?),
      Self::Cmp { op, left, right } => {
        let left = left.into_local()?;
        let right = right.into_local()?;
        match op {
          0 => Predicate::Eq(left, right),
          1 => Predicate::Ne(left, right),
          2 => Predicate::Lt(left, right),
          3 => Predicate::Le(left, right),
          4 => Predicate::Gt(left, right),
          _ => Predicate::Ge(left, right),
        }
      }
      Self::In {
        expr,
        value_li,
        negated,
      } => Predicate::In {
        expr: expr.into_local()?,
        value_li: value_li
          .into_iter()
          .map(SendScalar::into_local)
          .collect::<Result<Vec<_>>>()?,
        negated,
      },
      Self::And(pred_li) => Predicate::And(
        pred_li
          .into_iter()
          .map(SendPredicate::into_local)
          .collect::<Result<Vec<_>>>()?,
      ),
      Self::Or(pred_li) => Predicate::Or(
        pred_li
          .into_iter()
          .map(SendPredicate::into_local)
          .collect::<Result<Vec<_>>>()?,
      ),
      Self::Not(pred) => Predicate::Not(Box::new(pred.into_local()?)),
      Self::Bound(expr) => Predicate::Bound(expr.into_local()?),
    })
  }
}

/// Converts a pure predicate into a send-safe descriptor.
pub(crate) fn build_predicate(pred: &Predicate, depth: usize) -> Option<SendPredicate> {
  if depth > MAX_SEND_DEPTH {
    return None;
  }
  let next = depth.saturating_add(1);
  Some(match pred {
    Predicate::Always(value) => SendPredicate::Always(*value),
    Predicate::IsNull(expr) => SendPredicate::IsNull(build_scalar(expr, next)?),
    Predicate::IsNotNull(expr) => SendPredicate::IsNotNull(build_scalar(expr, next)?),
    Predicate::Eq(left, right) => SendPredicate::Cmp {
      op: 0,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::Ne(left, right) => SendPredicate::Cmp {
      op: 1,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::Lt(left, right) => SendPredicate::Cmp {
      op: 2,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::Le(left, right) => SendPredicate::Cmp {
      op: 3,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::Gt(left, right) => SendPredicate::Cmp {
      op: 4,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::Ge(left, right) => SendPredicate::Cmp {
      op: 5,
      left: build_scalar(left, next)?,
      right: build_scalar(right, next)?,
    },
    Predicate::In {
      expr,
      value_li,
      negated,
    } => SendPredicate::In {
      expr: build_scalar(expr, next)?,
      value_li: value_li
        .iter()
        .map(|value| build_scalar(value, next))
        .collect::<Option<Vec<_>>>()?,
      negated: *negated,
    },
    Predicate::And(pred_li) => SendPredicate::And(
      pred_li
        .iter()
        .map(|pred| build_predicate(pred, next))
        .collect::<Option<Vec<_>>>()?,
    ),
    Predicate::Or(pred_li) => SendPredicate::Or(
      pred_li
        .iter()
        .map(|pred| build_predicate(pred, next))
        .collect::<Option<Vec<_>>>()?,
    ),
    Predicate::Not(pred) => SendPredicate::Not(Box::new(build_predicate(pred, next)?)),
    Predicate::Bound(expr) => SendPredicate::Bound(build_scalar(expr, next)?),
  })
}

/// Builds a parallel aggregate description when every aggregate is mergeable.
pub(crate) fn build_desc(
  agg_li: &[AggSpec],
  set: &[usize],
  now_micro: i64,
  budget: usize,
  time_zone: Option<String>,
) -> Option<ParallelAggDesc> {
  if set.is_empty() {
    return None;
  }
  let mut send_agg_li = Vec::with_capacity(agg_li.len());
  for agg in agg_li {
    send_agg_li.push(build_agg(agg)?);
  }
  Some(ParallelAggDesc {
    set: set.to_vec(),
    agg_li: send_agg_li,
    now_micro,
    budget: budget.max(1),
    time_zone,
  })
}

/// Converts one aggregate invocation when its shape is mergeable and pure.
fn build_agg(agg: &AggSpec) -> Option<SendAggSpec> {
  if agg.distinct
    || agg.delim.is_some()
    || !agg.order_li.is_empty()
    || agg.filter.is_some()
    || agg.partial.is_some()
    || agg.within_group_dir.is_some()
    || !is_mergeable_func(agg.func)
  {
    return None;
  }
  let arg = match &agg.arg {
    Some(expr) => Some(build_scalar(expr, 0)?),
    None => None,
  };
  Some(SendAggSpec {
    func: agg.func,
    arg,
  })
}

/// Aggregate functions whose states merge without preserving row order.
fn is_mergeable_func(func: AggFunc) -> bool {
  matches!(
    func,
    AggFunc::Count
      | AggFunc::Sum
      | AggFunc::Avg
      | AggFunc::Min
      | AggFunc::Max
      | AggFunc::BoolAnd
      | AggFunc::BoolOr
      | AggFunc::Every
      | AggFunc::BitAnd
      | AggFunc::BitOr
      | AggFunc::BitXor
      | AggFunc::VarPop
      | AggFunc::VarSamp
  )
}

/// Converts one scalar expression when it needs no core-local state.
pub(crate) fn build_scalar(expr: &ScalarExpr, depth: usize) -> Option<SendScalar> {
  if depth > MAX_SEND_DEPTH {
    return None;
  }
  match expr {
    ScalarExpr::Const(value) => Some(SendScalar::Const(encode_datum_wire(value).ok()?)),
    ScalarExpr::Col(col) => Some(SendScalar::Col(*col)),
    ScalarExpr::ColOffset { inner, offset } => Some(SendScalar::ColOffset {
      inner: Box::new(build_scalar(inner, depth.saturating_add(1))?),
      offset: *offset,
    }),
    ScalarExpr::Bound(bound) => {
      if !expr_is_pure(&bound.plan, bound.expr, 0) {
        return None;
      }
      Some(SendScalar::Bound(SendBound {
        plan: SendPlan::from_plan(&bound.plan),
        expr: bound.expr,
        slot: SendSlot {
          param_bytes: encode_datum_li(&bound.slot.param_li).ok()?,
          col_map: bound.slot.col_map.as_deref().cloned(),
          plan_seq: bound.slot.plan_seq,
        },
      }))
    }
    ScalarExpr::LaneBound(_) | ScalarExpr::Unnest(_) => None,
  }
}

/// Whether an expression tree contains only pure, slot-resolvable nodes.
fn expr_is_pure(plan: &PlanIr, id: ExprId, depth: usize) -> bool {
  if depth > MAX_SEND_DEPTH {
    return false;
  }
  let ir = plan.expr_ir();
  let Some(node) = ir.node(id) else {
    return false;
  };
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
      Some(Slot::Literal(_) | Slot::Param(_))
    ),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) => {
      expr_is_pure(plan, *arg, depth.saturating_add(1))
    }
    ExprNode::Cast { arg, .. } => expr_is_pure(plan, *arg, depth.saturating_add(1)),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::NullIf(left, right)
    | ExprNode::IsDistinct { left, right, .. } => {
      expr_is_pure(plan, *left, depth.saturating_add(1))
        && expr_is_pure(plan, *right, depth.saturating_add(1))
    }
    ExprNode::Case { when_li, default } => {
      let Some(pair_li) = ir.arg_slice(when_li.clone()) else {
        return false;
      };
      pair_li
        .iter()
        .all(|id| expr_is_pure(plan, *id, depth.saturating_add(1)))
        && expr_is_pure(plan, *default, depth.saturating_add(1))
    }
    ExprNode::Coalesce(range) => {
      let Some(arg_li) = ir.arg_slice(range.clone()) else {
        return false;
      };
      arg_li
        .iter()
        .all(|id| expr_is_pure(plan, *id, depth.saturating_add(1)))
    }
    ExprNode::FuncCall { .. } | ExprNode::SqlUdf(_) => false,
  }
}

/// Converts an execution failure into the compact cross-core error kind.
pub(crate) fn map_error(err: Error) -> ParallelError {
  match err {
    Error::Canceled => ParallelError::Canceled,
    Error::WorkMemExceeded => ParallelError::WorkMemExceeded,
    Error::RowWidth => ParallelError::RowWidth,
    _ => ParallelError::Invalid,
  }
}
