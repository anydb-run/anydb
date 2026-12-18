//! Conservative SQL three-valued null-rejection proof for expressions.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};

use crate::ir::{PlanRef, Slot};

/// Three-valued logic proof for an expression with a nullified column range.
#[derive(Debug, Clone, Copy, Default)]
struct NullProof {
  /// Guaranteed not to evaluate to `TRUE` (`FALSE` or `NULL`).
  non_true: bool,
  /// Guaranteed to evaluate to SQL `NULL`.
  must_null: bool,
  /// May raise a runtime error even when nullable columns are `NULL`.
  may_throw: bool,
}

/// Reusable memoized null-rejection evaluator.
#[derive(Default)]
pub(super) struct NullChecker {
  memo: Vec<Option<NullProof>>,
  touched: Vec<usize>,
}

impl NullChecker {
  pub(super) fn is_null_rejected(
    &mut self,
    plan: &PlanRef<'_>,
    expr: ExprId,
    nullable_range: Range<u32>,
  ) -> bool {
    let proof = self.prove(plan, expr, &nullable_range);
    proof.non_true && !proof.may_throw
  }

  fn prove(&mut self, plan: &PlanRef<'_>, root: ExprId, nullable_range: &Range<u32>) -> NullProof {
    let node_len = plan.expr.node_li().len();
    if root.index() >= node_len {
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    }
    if self.memo.len() < node_len {
      self.memo.resize(node_len, None);
    }

    let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
    while let Some((id, ready)) = stack.pop() {
      if self.memo.get(id.index()).is_some_and(Option::is_some) {
        continue;
      }
      let Some(node) = plan.expr.node(id) else {
        continue;
      };
      if ready {
        let proof = self.eval_node(plan, node, nullable_range);
        self.memo[id.index()] = Some(proof);
        self.touched.push(id.index());
        continue;
      }
      self.touched.push(id.index());
      stack.push((id, true));
      push_children(plan, node, &mut stack);
    }

    let out = self
      .memo
      .get(root.index())
      .copied()
      .flatten()
      .unwrap_or(NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      });
    for idx in self.touched.drain(..) {
      if let Some(slot) = self.memo.get_mut(idx) {
        *slot = None;
      }
    }
    out
  }

  #[inline]
  fn child(&self, id: ExprId) -> NullProof {
    self
      .memo
      .get(id.index())
      .copied()
      .flatten()
      .unwrap_or(NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      })
  }

  fn eval_node(
    &self,
    plan: &PlanRef<'_>,
    node: &ExprNode,
    nullable_range: &Range<u32>,
  ) -> NullProof {
    match node {
      ExprNode::Null => NullProof {
        non_true: true,
        must_null: true,
        may_throw: false,
      },
      ExprNode::Bool(false) => NullProof {
        non_true: true,
        must_null: false,
        may_throw: false,
      },
      ExprNode::Bool(true)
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
      | ExprNode::Uuid(_) => NullProof::default(),
      ExprNode::Column(slot) => {
        if nullable_range.contains(slot) {
          NullProof {
            non_true: true,
            must_null: true,
            may_throw: false,
          }
        } else {
          NullProof::default()
        }
      }
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
        Some(Slot::Literal(_) | Slot::Param(_) | Slot::OuterRef(_)) => NullProof::default(),
        _ => NullProof {
          non_true: false,
          must_null: false,
          may_throw: true,
        },
      },
      ExprNode::SqlUdf(_) => NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      },
      ExprNode::Unary { op, arg } => self.eval_unary(plan, *op, *arg),
      ExprNode::Not(arg) => self.eval_not(plan, *arg),
      ExprNode::And(left, right) => {
        let l = self.child(*left);
        let r = self.child(*right);
        // Require `!r.may_throw` even when `l` proves `FALSE`, because downstream
        // filter splitting can separate `AND` conjuncts and push `rhs` to a scan.
        if l.may_throw || r.may_throw {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        NullProof {
          non_true: l.non_true || r.non_true,
          must_null: l.must_null && r.must_null,
          may_throw: false,
        }
      }
      ExprNode::Or(left, right) => {
        let l = self.child(*left);
        let r = self.child(*right);
        if l.may_throw || r.may_throw {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        NullProof {
          non_true: l.non_true && r.non_true,
          must_null: l.must_null && r.must_null,
          may_throw: false,
        }
      }
      ExprNode::Binary { op, left, right } => {
        let l = self.child(*left);
        let r = self.child(*right);
        if l.may_throw || r.may_throw || *op == BinaryOp::Concat {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        if l.must_null || r.must_null {
          return NullProof {
            non_true: true,
            must_null: true,
            may_throw: false,
          };
        }
        let op_may_throw = !matches!(
          op,
          BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge
            | BinaryOp::BitAnd
            | BinaryOp::BitOr
            | BinaryOp::BitXor
        );
        NullProof {
          non_true: false,
          must_null: false,
          may_throw: op_may_throw,
        }
      }
      ExprNode::Cast { arg, to, .. } => {
        let c = self.child(*arg);
        if c.may_throw {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        if c.must_null {
          return NullProof {
            non_true: true,
            must_null: true,
            may_throw: false,
          };
        }
        let safe_cast = is_lossless_cast(plan.expr_ty(*arg).sql_type, *to);
        NullProof {
          non_true: false,
          must_null: false,
          may_throw: !safe_cast,
        }
      }
      ExprNode::IsDistinct { left, right, .. } => {
        let l = self.child(*left);
        let r = self.child(*right);
        NullProof {
          non_true: false,
          must_null: false,
          may_throw: l.may_throw || r.may_throw,
        }
      }
      ExprNode::NullIf(left, right) => {
        let l = self.child(*left);
        let r = self.child(*right);
        if l.may_throw || r.may_throw {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        NullProof {
          non_true: l.must_null,
          must_null: l.must_null,
          may_throw: false,
        }
      }
      ExprNode::Coalesce(range) => {
        let Some(args) = plan.expr.arg_slice(range.clone()) else {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        };
        if args.iter().any(|&a| self.child(a).may_throw) {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        let all_null = !args.is_empty() && args.iter().all(|&a| self.child(a).must_null);
        NullProof {
          non_true: all_null,
          must_null: all_null,
          may_throw: false,
        }
      }
      ExprNode::Case { when_li, default } => {
        let Some(when_args) = plan.expr.arg_slice(when_li.clone()) else {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        };
        let def = self.child(*default);
        if def.may_throw || when_args.iter().any(|&a| self.child(a).may_throw) {
          return NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          };
        }
        // Conservative on CASE/IF: only must_null when every result branch is must_null.
        let all_then_null = when_args
          .as_chunks::<2>()
          .0
          .iter()
          .all(|pair| self.child(pair[1]).must_null);
        let all_null = def.must_null && all_then_null;
        NullProof {
          non_true: all_null,
          must_null: all_null,
          may_throw: false,
        }
      }
      ExprNode::FuncCall { id, arg_li } => self.eval_func(plan, *id, arg_li.clone()),
    }
  }

  fn eval_unary(&self, plan: &PlanRef<'_>, op: UnaryOp, arg: ExprId) -> NullProof {
    let c = self.child(arg);
    match op {
      UnaryOp::IsNull | UnaryOp::IsUnknown => NullProof {
        non_true: false,
        must_null: false,
        may_throw: c.may_throw,
      },
      UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsFalse => {
        if !c.may_throw && c.must_null {
          NullProof {
            non_true: true,
            must_null: false,
            may_throw: false,
          }
        } else {
          NullProof {
            non_true: false,
            must_null: false,
            may_throw: c.may_throw,
          }
        }
      }
      UnaryOp::Not => self.eval_not(plan, arg),
      UnaryOp::BitNot => {
        if c.may_throw {
          NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          }
        } else if c.must_null {
          NullProof {
            non_true: true,
            must_null: true,
            may_throw: false,
          }
        } else {
          NullProof::default()
        }
      }
      UnaryOp::Neg | UnaryOp::Abs => {
        if !c.may_throw && c.must_null {
          NullProof {
            non_true: true,
            must_null: true,
            may_throw: false,
          }
        } else {
          NullProof {
            non_true: false,
            must_null: false,
            may_throw: true,
          }
        }
      }
    }
  }

  fn eval_not(&self, plan: &PlanRef<'_>, arg: ExprId) -> NullProof {
    let c = self.child(arg);
    if c.may_throw {
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    }
    // `NOT (x IS NULL)` or `NOT (x IS UNKNOWN)` becomes `FALSE` when `x` is `must_null`.
    if let Some(ExprNode::Unary {
      op: UnaryOp::IsNull | UnaryOp::IsUnknown,
      arg: inner,
    }) = plan.expr.node(arg)
    {
      let inner_proof = self.child(*inner);
      if !inner_proof.may_throw && inner_proof.must_null {
        return NullProof {
          non_true: true,
          must_null: false,
          may_throw: false,
        };
      }
    }
    // General `NOT(x)`: only `NOT(NULL) = NULL` is `non_true`; `NOT(FALSE) = TRUE`.
    if c.must_null {
      NullProof {
        non_true: true,
        must_null: true,
        may_throw: false,
      }
    } else {
      NullProof::default()
    }
  }

  fn eval_func(&self, plan: &PlanRef<'_>, id: FuncId, arg_li: Range<u32>) -> NullProof {
    if id.is_volatile()
      || matches!(id, FuncId::SqlUdf(_) | FuncId::ExtFunc)
      || id.row_cmp_op().is_some()
    {
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    }
    let Some(args) = plan.expr.arg_slice(arg_li) else {
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    };
    let any_throw = args.iter().any(|&a| self.child(a).may_throw);
    if matches!(id, FuncId::ArrayAnyOp | FuncId::ArrayAnyEq) {
      let elem_null = args.first().is_some_and(|&e| self.child(e).must_null);
      if !any_throw && elem_null {
        return NullProof {
          non_true: true,
          must_null: false,
          may_throw: false,
        };
      }
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    }
    if id == FuncId::ArrayMake {
      let has_nested_array = args.iter().any(|&a| {
        plan.expr_ty(a).sql_type.is_array() || plan.expr_ty(a).sql_type == SqlType::AnyArray
      });
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: any_throw || has_nested_array,
      };
    }
    if id == FuncId::Nvl {
      if any_throw {
        return NullProof {
          non_true: false,
          must_null: false,
          may_throw: true,
        };
      }
      let all_null = args.len() == 2 && args.iter().all(|&a| self.child(a).must_null);
      return NullProof {
        non_true: all_null,
        must_null: all_null,
        may_throw: false,
      };
    }
    if is_tolerant_func(id) {
      return NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      };
    }
    // Strict built-in function returns `NULL` whenever any argument is `NULL`.
    let any_null = args.iter().any(|&a| self.child(a).must_null);
    if !any_throw && any_null {
      NullProof {
        non_true: true,
        must_null: true,
        may_throw: false,
      }
    } else {
      NullProof {
        non_true: false,
        must_null: false,
        may_throw: true,
      }
    }
  }
}

fn push_children(plan: &PlanRef<'_>, node: &ExprNode, stack: &mut Vec<(ExprId, bool)>) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      stack.push((*arg, false));
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      stack.push((*left, false));
      stack.push((*right, false));
    }
    ExprNode::Case { when_li, default } => {
      stack.push((*default, false));
      if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
      }
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
      }
    }
    _ => {}
  }
}

const fn is_tolerant_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Concat
      | FuncId::ConcatWs
      | FuncId::Format
      | FuncId::ArrayAnyEq
      | FuncId::ArrayAllOp
      | FuncId::ArrayPosition
      | FuncId::ArrayMake
      | FuncId::ArraySlice
      | FuncId::StringToArray
      | FuncId::ArrayToString
      | FuncId::ArrayPositions
      | FuncId::ArrayRemove
      | FuncId::ArrayAppend
      | FuncId::JsonbBuildObject
      | FuncId::JsonBuildObject
      | FuncId::JsonbBuildArray
      | FuncId::JsonBuildArray
      | FuncId::JsonbSet
      | FuncId::JsonbInsert
      | FuncId::Greatest
      | FuncId::Least
      | FuncId::Nvl
      | FuncId::Nvl2
      | FuncId::Coalesce
      | FuncId::OracleDecode
      | FuncId::OracleRegexpLike
      | FuncId::RegexpSubstr
      | FuncId::OracleRegexpReplace
  )
}

pub(crate) fn is_lossless_cast(from: SqlType, to: SqlType) -> bool {
  if from == to && from != SqlType::Unknown {
    return true;
  }
  matches!(
    (from, to),
    (
      SqlType::Int1,
      SqlType::Int2
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Int128
        | SqlType::Numeric
        | SqlType::Float8
    ) | (
      SqlType::Int2,
      SqlType::Int4 | SqlType::Int8 | SqlType::Int128 | SqlType::Numeric | SqlType::Float8
    ) | (
      SqlType::Int4,
      SqlType::Int8 | SqlType::Int128 | SqlType::Numeric | SqlType::Float8
    ) | (SqlType::Int8, SqlType::Int128 | SqlType::Numeric)
      | (
        SqlType::Uint1,
        SqlType::Uint2
          | SqlType::Uint4
          | SqlType::Uint8
          | SqlType::Int2
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Numeric
      )
      | (
        SqlType::Uint2,
        SqlType::Uint4 | SqlType::Uint8 | SqlType::Int4 | SqlType::Int8 | SqlType::Numeric
      )
      | (
        SqlType::Uint4,
        SqlType::Uint8 | SqlType::Int8 | SqlType::Numeric
      )
      | (SqlType::Float4, SqlType::Float8)
      | (
        SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name,
        SqlType::Text
      )
  )
}
