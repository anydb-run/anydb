//! Iterative single-row evaluator.

use core::ops::Range;

use anydb_base::Datum;
use anydb_spi_type::SqlType;
use smallvec::SmallVec;
use uuid::Uuid;

use super::{EvalCtx, MAX_FRAME, func_call, normalize, op};
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
  ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp},
};

/// Strategy for widening or casting a value in [`ExprNode::Cast`].
#[derive(Clone, Copy)]
enum CastSource {
  /// Standard scalar or `{...}` array cast.
  Standard,
  /// Upstream node is an explicit `int2vector`/`oidvector` cast.
  ExplicitVector(SqlType),
  /// Non-literal, non-param upstream expression (`Column`, `Coalesce`, ...)
  /// targeting `int2[]` or `oid[]` where sysview columns emit space-separated text.
  CompatVectorFallback(SqlType),
}

/// Determines how [`ExprNode::Cast`] handles catalog vectors vs strict array literals.
fn cast_source(ir: &ExprIr<'_>, arg: ExprId, to: SqlType) -> CastSource {
  if !to.is_array() || matches!(to, SqlType::Int2Vector | SqlType::OidVector) {
    return CastSource::Standard;
  }
  match ir.node(arg) {
    Some(ExprNode::Cast { to: vec_ty, .. })
      if matches!(vec_ty, SqlType::Int2Vector | SqlType::OidVector) =>
    {
      CastSource::ExplicitVector(*vec_ty)
    }
    Some(ExprNode::Text(_) | ExprNode::Param(_)) => CastSource::Standard,
    Some(_) if matches!(to, SqlType::Int2Array | SqlType::OidArray) => {
      let vec_ty = if to == SqlType::Int2Array {
        SqlType::Int2Vector
      } else {
        SqlType::OidVector
      };
      CastSource::CompatVectorFallback(vec_ty)
    }
    _ => CastSource::Standard,
  }
}

/// Executes a cast according to its resolved [`CastSource`].
fn eval_cast_value<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  source: CastSource,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match source {
    CastSource::Standard => op::cast_value_mod(value, to, type_mod, ctx),
    CastSource::ExplicitVector(vec_ty) => {
      op::cast_catalog_vector_to_array(value, vec_ty, to, type_mod, ctx)
    }
    CastSource::CompatVectorFallback(vec_ty) => match value {
      Datum::Text(raw) if !raw.trim_start().starts_with('{') => {
        op::cast_catalog_vector_to_array(value, vec_ty, to, type_mod, ctx)
      }
      _ => op::cast_value_mod(value, to, type_mod, ctx),
    },
  }
}

/// One pending action on the evaluation work stack.
enum Task {
  /// Evaluate a node.
  Eval(ExprId),
  /// Apply a unary operator to the top value.
  Unary(UnaryOp),
  /// Apply a binary operator to the top two values.
  Binary(BinaryOp),
  /// Cast the top value, carrying the target type modifier.
  Cast {
    /// Target type.
    to: SqlType,
    /// Type modifier such as `bit(8)`, or `-1` when unspecified.
    type_mod: i32,
    /// Catalog-vector handling mode for this cast.
    source: CastSource,
  },
  /// Apply a built-in to the top `arg_len` values.
  Func {
    /// Function id.
    id: FuncId,
    /// Argument count.
    arg_len: u32,
  },
  /// Compare one `(left, right)` pair of a lexicographic row comparison.
  RowCmp {
    /// Ordering operator.
    op: BinaryOp,
    /// Operand-pair range in the argument slice.
    arg_li: Range<u32>,
    /// Zero-based pair just evaluated.
    pos: u32,
  },
  /// Inspect the left `AND` operand and schedule the right one when needed.
  AndTest(ExprId),
  /// Combine the right operand with a left operand that was `TRUE` or `NULL`.
  AndCombine {
    /// Whether the left operand was `NULL`.
    left_null: bool,
  },
  /// Inspect the left `OR` operand.
  OrTest(ExprId),
  /// Combine the right operand with a left operand that was `FALSE` or `NULL`.
  OrCombine {
    /// Whether the left operand was `NULL`.
    left_null: bool,
  },
  /// Finish `IS [NOT] DISTINCT FROM`.
  IsDistinct(bool),
  /// Finish `NULLIF`.
  NullIf,
  /// Continue a `CASE` after one condition.
  CaseTest {
    /// Pair range in the argument slice.
    when_li: Range<u32>,
    /// Fallback result.
    default: ExprId,
    /// Index of the condition just evaluated.
    pos: u32,
  },
  /// Continue `COALESCE` after one argument.
  Coalesce {
    /// Argument range.
    arg_li: Range<u32>,
    /// Index of the argument just evaluated.
    pos: u32,
  },
}

/// Evaluates a flat expression for one row.
pub fn eval_row<'a>(ir: &ExprIr<'_>, root: ExprId, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if let Some(node) = ir.node(root)
    && let Some(value) = eval_leaf(node, ctx)
  {
    return Ok(normalize(ctx, value?));
  }
  let mut task_li: SmallVec<[Task; 24]> = SmallVec::new();
  let mut val_li: SmallVec<[Datum<'a>; 16]> = SmallVec::new();
  // A cyclic IR can make a `CASE` arm jump to the next arm without growing the
  // task stack, so the frame bound alone cannot stop it. Count those tail
  // jumps and reject a chain longer than the frame budget.
  let mut case_tail_cnt = 0_usize;
  task_li.push(Task::Eval(root));
  while let Some(task) = task_li.pop() {
    if task_li.len() > MAX_FRAME {
      return Err(Error::StackOverflow(MAX_FRAME));
    }
    match task {
      Task::Eval(id) => eval_node(ir, id, ctx, &mut task_li, &mut val_li, &mut case_tail_cnt)?,
      Task::Unary(op) => {
        let value = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(normalize(ctx, op::eval_unary(op, value, ctx)?));
      }
      Task::Binary(op) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(normalize(ctx, op::eval_binary(op, left, right, ctx)?));
      }
      Task::Cast {
        to,
        type_mod,
        source,
      } => {
        let value = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(normalize(
          ctx,
          eval_cast_value(value, to, type_mod, source, ctx)?,
        ));
      }
      Task::Func { id, arg_len } => {
        let len = arg_len as usize;
        let start = val_li
          .len()
          .checked_sub(len)
          .ok_or(Error::InvalidArgument("missing function arguments"))?;
        let value = func_call::call(id, &val_li[start..], ctx)?;
        val_li.truncate(start);
        val_li.push(normalize(ctx, value));
      }
      Task::RowCmp { op, arg_li, pos } => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing row operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing row operand"))?;
        match op::row_cmp_step(op, left, right)? {
          Some(value) => val_li.push(value),
          None => {
            let next = pos + 1;
            let next_start = arg_li.start + next * 2;
            if next_start < arg_li.end {
              task_li.push(Task::RowCmp {
                op,
                arg_li: arg_li.clone(),
                pos: next,
              });
              task_li.push(Task::Eval(arg_at(ir, next_start + 1)?));
              task_li.push(Task::Eval(arg_at(ir, next_start)?));
            } else {
              val_li.push(Datum::Bool(op::row_cmp_equal(op)));
            }
          }
        }
      }
      Task::AndTest(right) => {
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        match left {
          Datum::Bool(false) => val_li.push(Datum::Bool(false)),
          Datum::Bool(true) => {
            task_li.push(Task::AndCombine { left_null: false });
            task_li.push(Task::Eval(right));
          }
          Datum::Null => {
            task_li.push(Task::AndCombine { left_null: true });
            task_li.push(Task::Eval(right));
          }
          other => {
            return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
              expected: "bool",
              actual: op::type_name(other),
            })));
          }
        }
      }
      Task::AndCombine { left_null } => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(and_checked(
          if left_null {
            Datum::Null
          } else {
            Datum::Bool(true)
          },
          right,
        )?);
      }
      Task::OrTest(right) => {
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        match left {
          Datum::Bool(true) => val_li.push(Datum::Bool(true)),
          Datum::Bool(false) => {
            task_li.push(Task::OrCombine { left_null: false });
            task_li.push(Task::Eval(right));
          }
          Datum::Null => {
            task_li.push(Task::OrCombine { left_null: true });
            task_li.push(Task::Eval(right));
          }
          other => {
            return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
              expected: "bool",
              actual: op::type_name(other),
            })));
          }
        }
      }
      Task::OrCombine { left_null } => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(or_checked(
          if left_null {
            Datum::Null
          } else {
            Datum::Bool(false)
          },
          right,
        )?);
      }
      Task::IsDistinct(negated) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let distinct = !op::value_equal(left, right, ctx)?;
        val_li.push(Datum::Bool(distinct != negated));
      }
      Task::NullIf => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let equal = op::value_equal(left, right, ctx)?;
        val_li.push(if equal { Datum::Null } else { left });
      }
      Task::CaseTest {
        when_li,
        default,
        pos,
      } => {
        let condition = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing condition"))?;
        // A `CASE` arm is a boolean predicate; any other value is a binder bug
        // and must not be silently treated as false.
        match condition {
          Datum::Bool(_) | Datum::Null => {}
          other => {
            return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
              expected: "bool",
              actual: op::type_name(other),
            })));
          }
        }
        case_tail_cnt = case_tail_cnt.saturating_add(1);
        if case_tail_cnt > MAX_FRAME {
          return Err(Error::StackOverflow(MAX_FRAME));
        }
        if matches!(condition, Datum::Bool(true)) {
          let then_id = arg_at(ir, when_li.start + pos * 2 + 1)?;
          task_li.push(Task::Eval(then_id));
        } else if when_li.start + (pos + 1) * 2 < when_li.end {
          task_li.push(Task::CaseTest {
            when_li: when_li.clone(),
            default,
            pos: pos + 1,
          });
          let next = arg_at(ir, when_li.start + (pos + 1) * 2)?;
          task_li.push(Task::Eval(next));
        } else {
          task_li.push(Task::Eval(default));
        }
      }
      Task::Coalesce { arg_li, pos } => {
        let value = normalize(
          ctx,
          val_li
            .pop()
            .ok_or(Error::InvalidArgument("missing argument"))?,
        );
        if !value.is_null() {
          val_li.push(value);
        } else if pos + 1 < arg_li.end - arg_li.start {
          task_li.push(Task::Coalesce {
            arg_li: arg_li.clone(),
            pos: pos + 1,
          });
          let next = arg_at(ir, arg_li.start + pos + 1)?;
          task_li.push(Task::Eval(next));
        } else {
          val_li.push(Datum::Null);
        }
      }
    }
  }
  if val_li.len() != 1 {
    return Err(Error::InvalidArgument(
      "expression did not produce one value",
    ));
  }
  let value = val_li
    .pop()
    .ok_or(Error::InvalidArgument("empty expression"))?;
  // Oracle collapses every empty text result, not only literals.
  if ctx.policy().empty_str_is_null && matches!(value, Datum::Text("")) {
    return Ok(Datum::Null);
  }
  Ok(value)
}

/// Reads an argument slot, reporting the numeric index on failure.
#[inline]
fn arg_at(ir: &ExprIr<'_>, index: u32) -> Result<ExprId> {
  ir.arg(index).ok_or(Error::BadExprId(index))
}

/// Evaluates one leaf node without touching the task or value stacks.
#[inline]
fn eval_leaf<'a>(node: &ExprNode, ctx: &'a EvalCtx<'a>) -> Option<Result<Datum<'a>>> {
  Some(Ok(match node {
    ExprNode::Null => Datum::Null,
    ExprNode::Bool(value) => Datum::Bool(*value),
    ExprNode::Int1(value) => Datum::Int1(*value),
    ExprNode::Uint1(value) => Datum::Uint1(*value),
    ExprNode::Int2(value) => Datum::Int2(*value),
    ExprNode::Uint2(value) => Datum::Uint2(*value),
    ExprNode::Int4(value) => Datum::Int4(*value),
    ExprNode::Uint4(value) => Datum::Uint4(*value),
    ExprNode::Int8(value) => Datum::Int8(*value),
    ExprNode::Uint8(value) => Datum::Uint8(*value),
    ExprNode::Int128(value) => Datum::Int128(*value),
    ExprNode::Uint128(value) => Datum::Uint128(*value),
    ExprNode::Float4(value) => Datum::Float4(*value),
    ExprNode::Float8(value) => Datum::Float8(*value),
    ExprNode::Text(text) => normalize(ctx, Datum::Text(text)),
    ExprNode::Bytea(raw) => Datum::Bytea(raw),
    ExprNode::Uuid(raw) => Datum::Uuid(Uuid::from_bytes(*raw)),
    ExprNode::Column(slot) => match ctx.column(*slot) {
      Ok(value) => normalize(ctx, value),
      Err(error) => return Some(Err(error)),
    },
    ExprNode::Param(slot) => match ctx.param(*slot) {
      Ok(value) => normalize(ctx, value),
      Err(error) => return Some(Err(error)),
    },
    _ => return None,
  }))
}

/// Evaluates a child node directly when it is a leaf, skipping task frames.
#[inline]
fn eval_leaf_id<'a>(
  ir: &ExprIr<'_>,
  id: ExprId,
  ctx: &'a EvalCtx<'a>,
) -> Option<Result<Datum<'a>>> {
  ir.node(id).and_then(|node| eval_leaf(node, ctx))
}

/// Schedules work for one node.
fn eval_node<'a>(
  ir: &ExprIr<'_>,
  id: ExprId,
  ctx: &'a EvalCtx<'a>,
  task_li: &mut SmallVec<[Task; 24]>,
  val_li: &mut SmallVec<[Datum<'a>; 16]>,
  case_tail_cnt: &mut usize,
) -> Result<()> {
  let node = ir.node(id).ok_or(Error::BadExprId(id.0))?;
  if let Some(value) = eval_leaf(node, ctx) {
    val_li.push(value?);
    return Ok(());
  }
  match node {
    ExprNode::Unary { op, arg } => {
      if let Some(value) = eval_leaf_id(ir, *arg, ctx) {
        val_li.push(normalize(ctx, op::eval_unary(*op, value?, ctx)?));
        return Ok(());
      }
      task_li.push(Task::Unary(*op));
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::Binary { op, left, right } => {
      if let Some(left_value) = eval_leaf_id(ir, *left, ctx) {
        let left_value = left_value?;
        if let Some(right_value) = eval_leaf_id(ir, *right, ctx) {
          let right_value = right_value?;
          val_li.push(normalize(
            ctx,
            op::eval_binary(*op, left_value, right_value, ctx)?,
          ));
          return Ok(());
        }
      }
      task_li.push(Task::Binary(*op));
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::And(left, right) => {
      task_li.push(Task::AndTest(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Or(left, right) => {
      task_li.push(Task::OrTest(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Not(arg) => {
      if let Some(value) = eval_leaf_id(ir, *arg, ctx) {
        val_li.push(normalize(ctx, op::eval_unary(UnaryOp::Not, value?, ctx)?));
        return Ok(());
      }
      task_li.push(Task::Unary(UnaryOp::Not));
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      task_li.push(Task::IsDistinct(*negated));
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Case { when_li, default } => {
      if when_li.start > when_li.end {
        return Err(Error::InvalidArgument("CASE range is inverted"));
      }
      if when_li.len() % 2 != 0 {
        return Err(Error::InvalidArgument("CASE arms must be pairs"));
      }
      if when_li.is_empty() {
        // An empty arm list tail-jumps to `default` without growing the task
        // stack, so a cyclic IR could loop forever without this budget.
        *case_tail_cnt = case_tail_cnt.saturating_add(1);
        if *case_tail_cnt > MAX_FRAME {
          return Err(Error::StackOverflow(MAX_FRAME));
        }
        task_li.push(Task::Eval(*default));
      } else {
        task_li.push(Task::CaseTest {
          when_li: when_li.clone(),
          default: *default,
          pos: 0,
        });
        task_li.push(Task::Eval(arg_at(ir, when_li.start)?));
      }
    }
    ExprNode::Coalesce(arg_li) => {
      if arg_li.start > arg_li.end {
        return Err(Error::InvalidArgument("COALESCE range is inverted"));
      }
      if arg_li.is_empty() {
        val_li.push(Datum::Null);
      } else {
        task_li.push(Task::Coalesce {
          arg_li: arg_li.clone(),
          pos: 0,
        });
        task_li.push(Task::Eval(arg_at(ir, arg_li.start)?));
      }
    }
    ExprNode::NullIf(left, right) => {
      task_li.push(Task::NullIf);
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let source = cast_source(ir, *arg, *to);
      if let Some(value) = eval_leaf_id(ir, *arg, ctx) {
        val_li.push(normalize(
          ctx,
          eval_cast_value(value?, *to, *type_mod, source, ctx)?,
        ));
        return Ok(());
      }
      task_li.push(Task::Cast {
        to: *to,
        type_mod: *type_mod,
        source,
      });
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::SqlUdf(id) => val_li.push(ctx.call_udf(*id, &[])?),
    ExprNode::FuncCall { id, arg_li } => {
      if arg_li.start > arg_li.end {
        return Err(Error::InvalidArgument("function range is inverted"));
      }
      if let Some(op) = id.row_cmp_op() {
        if arg_li.is_empty() || (arg_li.end - arg_li.start) % 2 != 0 {
          return Err(Error::InvalidArgument(
            "row comparison requires operand pairs",
          ));
        }
        task_li.push(Task::RowCmp {
          op,
          arg_li: arg_li.clone(),
          pos: 0,
        });
        task_li.push(Task::Eval(arg_at(ir, arg_li.start + 1)?));
        task_li.push(Task::Eval(arg_at(ir, arg_li.start)?));
        return Ok(());
      }
      let arg_len = arg_li.end - arg_li.start;
      if arg_len == 0 {
        let value = func_call::call(*id, &[], ctx)?;
        val_li.push(normalize(ctx, value));
      } else {
        // Reject an argument list that would blow the fixed frame budget
        // before any of it is pushed, so a hostile plan cannot OOM the stack.
        if task_li.len().saturating_add(arg_len as usize) > MAX_FRAME {
          return Err(Error::StackOverflow(MAX_FRAME));
        }
        task_li.push(Task::Func { id: *id, arg_len });
        let mut index = arg_li.end;
        while index > arg_li.start {
          index -= 1;
          task_li.push(Task::Eval(arg_at(ir, index)?));
        }
      }
    }
    _ => {}
  }
  Ok(())
}

/// Three-valued `AND`.
fn and_value<'a>(left: Datum<'a>, right: Datum<'a>) -> Datum<'a> {
  match (left, right) {
    (Datum::Bool(false), _) | (_, Datum::Bool(false)) => Datum::Bool(false),
    (Datum::Bool(true), Datum::Bool(true)) => Datum::Bool(true),
    _ => Datum::Null,
  }
}

/// Validates the right operand before combining an `AND`.
fn and_checked<'a>(left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  match right {
    Datum::Bool(_) | Datum::Null => Ok(and_value(left, right)),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "bool",
      actual: op::type_name(other),
    }))),
  }
}

/// Validates the right operand before combining an `OR`.
fn or_checked<'a>(left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  match right {
    Datum::Bool(_) | Datum::Null => Ok(or_value(left, right)),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "bool",
      actual: op::type_name(other),
    }))),
  }
}

/// Three-valued `OR`.
fn or_value<'a>(left: Datum<'a>, right: Datum<'a>) -> Datum<'a> {
  match (left, right) {
    (Datum::Bool(true), _) | (_, Datum::Bool(true)) => Datum::Bool(true),
    (Datum::Bool(false), Datum::Bool(false)) => Datum::Bool(false),
    _ => Datum::Null,
  }
}
