//! Expression binding, PostgreSQL coercion and overload resolution.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_parser::{AstArena, Expr, ExprAstId, NodeId, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, Slot, SubqueryKind, SubqueryRef},
};
use phf::phf_map;

use super::Binder;

mod agg;
mod agg_util;
mod array_concat;
mod catalog_help;
mod enum_range;
mod func;
mod literal;
mod operator;
mod predicate;
mod record_field;
mod scalar;
mod subquery;
mod time_func;

pub(in crate::binder) use agg::agg_result_type;
pub(crate) use scalar::order_named_arg;

/// `BETWEEN` modifiers.
#[derive(Debug, Clone, Copy)]
struct BetweenFlag {
  negated: bool,
  symmetric: bool,
}

/// One statically known operator overload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperatorSpec {
  /// Builtin implementing the operator.
  pub func: FuncId,
  /// Result type.
  pub result: SqlType,
}

/// Modifiers attached to one function call.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CallMod {
  distinct: bool,
  order_li: NodeList,
  filter: Option<ExprAstId>,
  over: Option<NodeId>,
}

/// Pre-bound left-hand side of a row constructor comparison or `IN` list.
enum BoundRowLhs {
  Scalar(ExprId),
  Nested(Vec<BoundRowLhs>),
}

/// Static vector and numeric operator overloads.
///
/// Comparison, arithmetic and text operators are resolved structurally because
/// their result type depends on the operand pair.
pub(crate) static OPERATOR_MAP: phf::Map<&'static str, OperatorSpec> = phf_map! {
  "<->" => OperatorSpec { func: FuncId::VecL2Distance, result: SqlType::Float8 },
  "<=>" => OperatorSpec { func: FuncId::VecCosineDistance, result: SqlType::Float8 },
  "<#>" => OperatorSpec { func: FuncId::VecNegativeInnerProduct, result: SqlType::Float8 },
  "<+>" => OperatorSpec { func: FuncId::VecL1Distance, result: SqlType::Float8 },
};

impl<C: CatalogView> Binder<'_, C> {
  /// Binds one AST expression.
  pub(crate) fn bind_expr(&mut self, arena: &AstArena<'_>, id: ExprAstId) -> Result<ExprId> {
    self.check_stack()?;
    match arena.expr(id) {
      Expr::ColumnRef { field_li, .. } => self.bind_column_ref(arena, *field_li),
      Expr::Literal { lit, .. } => self.bind_literal(lit),
      Expr::Param { id, .. } => {
        let slot = self.positional_param(*id)?;
        let ty = self
          .param_type_of_slot(slot)
          .map_or(ExprTy::UNKNOWN, |sql_type| ExprTy {
            sql_type,
            nullable: true,
          });
        self.make_expr(ExprNode::Param(slot), ty)
      }
      Expr::NamedParam { name, .. } => {
        let slot = self.named_param(name.as_str())?;
        let ty = self
          .param_type_of_slot(slot)
          .map_or(ExprTy::UNKNOWN, |sql_type| ExprTy {
            sql_type,
            nullable: true,
          });
        self.make_expr(ExprNode::Param(slot), ty)
      }
      Expr::Unary { op, expr, .. } => self.bind_unary(arena, op, *expr),
      Expr::Binary {
        op, left, right, ..
      } => self.bind_binary(arena, op.as_str(), *left, *right),
      Expr::IsNull { expr, negated, .. } => {
        let arg = self.bind_expr(arena, *expr)?;
        let op = if *negated {
          UnaryOp::IsNotNull
        } else {
          UnaryOp::IsNull
        };
        self.make_expr(
          ExprNode::Unary { op, arg },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: false,
          },
        )
      }
      Expr::IsBool {
        expr,
        value,
        negated,
        ..
      } => self.bind_is_bool(arena, *expr, *value, *negated),
      Expr::IsDistinct {
        expr,
        other,
        negated,
        ..
      } => {
        let left = self.bind_expr(arena, *expr)?;
        let right = self.bind_expr(arena, *other)?;
        let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
        self.make_expr(
          ExprNode::IsDistinct {
            left,
            right,
            negated: *negated,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: false,
          },
        )
      }
      Expr::Between {
        expr,
        low,
        high,
        negated,
        symmetric,
        ..
      } => self.bind_between(
        arena,
        *expr,
        *low,
        *high,
        BetweenFlag {
          negated: *negated,
          symmetric: *symmetric,
        },
      ),
      Expr::InList {
        expr,
        value_li,
        negated,
        ..
      } => self.bind_in_list(arena, *expr, *value_li, *negated),
      Expr::Like {
        expr,
        pattern,
        negated,
        case_insensitive,
        escape,
        ..
      } => {
        let left = self.bind_expr(arena, *expr)?;
        let right = self.bind_expr(arena, *pattern)?;
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let ty = self.ty_of(left);
        let other = self.ty_of(right);
        let nullable = ty.nullable || other.nullable;
        let node = if let Some(escape) = *escape {
          // `LIKE ... ESCAPE c` carries the escape character as a third
          // argument; the binary form keeps the default backslash escape.
          let escape = self.bind_expr(arena, escape)?;
          let escape = self.cast_expr(escape, SqlType::Text, CastContext::Assignment)?;
          let func = if *case_insensitive {
            FuncId::LikeInsensitive
          } else {
            FuncId::Like
          };
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(left);
          self.plan.expr_arg_li.push(right);
          self.plan.expr_arg_li.push(escape);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          self.make_expr(
            ExprNode::FuncCall { id: func, arg_li },
            ExprTy {
              sql_type: SqlType::Bool,
              nullable,
            },
          )?
        } else {
          let op = if *case_insensitive {
            BinaryOp::LikeInsensitive
          } else {
            BinaryOp::Like
          };
          self.make_expr(
            ExprNode::Binary { op, left, right },
            ExprTy {
              sql_type: SqlType::Bool,
              nullable,
            },
          )?
        };
        self.canonicalize(node, "pg_catalog.like")?;
        if *negated {
          self.make_expr(
            ExprNode::Not(node),
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: ty.nullable || other.nullable,
            },
          )
        } else {
          Ok(node)
        }
      }
      Expr::Cast {
        expr, type_name, ..
      } => {
        let (to, type_mod) = self.type_name_of(arena, *type_name)?;
        let value = self.bind_expr(arena, *expr)?;
        // A `reg*` cast on a bare parameter maps the client-supplied catalog
        // name to its OID, so the parameter stays `text` and the session host
        // resolves it at evaluation time.
        if matches!(
          to,
          SqlType::Regclass
            | SqlType::Regtype
            | SqlType::Regproc
            | SqlType::Regnamespace
            | SqlType::Regrole
        ) && let Some(index) = self.param_of(value)
        {
          self.constrain_param(index, SqlType::Text);
          if let Some(ty) = self.plan.expr_ty_li.get_mut(value.index()) {
            ty.sql_type = SqlType::Text;
          }
          let nullable = self.ty_of(value).nullable;
          return self.make_expr(
            ExprNode::Cast {
              arg: value,
              to,
              type_mod,
            },
            ExprTy {
              sql_type: to,
              nullable,
            },
          );
        }
        // A `reg*[]` cast maps each client-supplied catalog name to its OID,
        // so the parameter stays a `text[]` and the session host resolves the
        // names at evaluation time.
        if matches!(
          to,
          SqlType::RegclassArray
            | SqlType::RegtypeArray
            | SqlType::RegprocArray
            | SqlType::RegnamespaceArray
            | SqlType::RegroleArray
        ) && let Some(index) = self.param_of(value)
        {
          self.constrain_param(index, SqlType::TextArray);
          if let Some(ty) = self.plan.expr_ty_li.get_mut(value.index()) {
            ty.sql_type = SqlType::TextArray;
          }
          let nullable = self.ty_of(value).nullable;
          return self.make_expr(
            ExprNode::Cast {
              arg: value,
              to,
              type_mod,
            },
            ExprTy {
              sql_type: to,
              nullable,
            },
          );
        }
        // An explicit array cast on a bare parameter fixes that parameter's
        // type so later occurrences such as `UNNEST($1)` see the element type.
        // Scalar casts stay open, matching PostgreSQL's inference, where a
        // `$1::jsonb` occurrence does not force a `$1 != ''` comparison.
        if to.is_array()
          && let Some(index) = self.param_of(value)
        {
          self.constrain_param(index, to);
        }
        self.cast_expr_mod(value, to, type_mod, CastContext::Explicit)
      }
      Expr::Func {
        name,
        arg_li,
        distinct,
        order_li,
        filter,
        over,
        ..
      } => self.bind_func(
        arena,
        *name,
        *arg_li,
        CallMod {
          distinct: *distinct,
          order_li: *order_li,
          filter: *filter,
          over: *over,
        },
      ),
      Expr::Case {
        operand,
        when_li,
        else_expr,
        ..
      } => self.bind_case(arena, *operand, *when_li, *else_expr),
      Expr::Subquery { query, .. } => self.bind_scalar_subquery(arena, *query),
      Expr::Quantified {
        expr,
        op,
        all,
        array,
        ..
      } => self.bind_quantified(arena, *expr, op.as_str(), *all, *array),
      Expr::Exists { query, negated, .. } => {
        let out = self.bind_query_stmt(arena, *query)?;
        let slot = self.make_slot(Slot::Subquery(SubqueryRef {
          plan: out.plan,
          kind: SubqueryKind::Exists,
          left_li: 0..0,
          elem_ty: SqlType::Unknown,
        }))?;
        let node = self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: false,
          },
        )?;
        if *negated {
          self.make_expr(
            ExprNode::Not(node),
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: false,
            },
          )
        } else {
          Ok(node)
        }
      }
      Expr::InSubquery {
        expr,
        query,
        negated,
        ..
      } => self.bind_in_subquery(arena, *expr, *query, *negated),
      Expr::Collate { expr, .. } => self.bind_expr(arena, *expr),
      Expr::Default { .. } => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        },
      ),
      Expr::Subscript {
        expr,
        lower,
        upper,
        is_slice,
        ..
      } => self.bind_subscript(arena, *expr, *lower, *upper, *is_slice),
      Expr::AtTimeZone { expr, zone, .. } => self.bind_at_time_zone(arena, *expr, *zone),
      Expr::Similar {
        expr,
        pattern,
        negated,
        ..
      } => {
        let left = self.bind_expr(arena, *expr)?;
        let right = self.bind_expr(arena, *pattern)?;
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let ty = self.ty_of(left);
        let other = self.ty_of(right);
        let nullable = ty.nullable || other.nullable;
        let node = self.make_expr(
          ExprNode::Binary {
            op: BinaryOp::SimilarTo,
            left,
            right,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.similar")?;
        self.negate_if(*negated, node, nullable)
      }
      Expr::IsPredicate { .. } => Err(Error::Unsupported("IS predicate")),
      Expr::Field {
        expr, field, star, ..
      } => {
        let record = self.bind_expr(arena, *expr)?;
        if *star {
          return Err(Error::Unsupported("star in a scalar expression"));
        }
        self.bind_record_field(record, field.as_str())
      }
      Expr::Array {
        element_li, query, ..
      } => match query {
        Some(query) => self.bind_array_subquery(arena, *query),
        None => self.bind_array_ctor(arena, *element_li),
      },
      Expr::Row { element_li, .. } => self.bind_row(arena, *element_li),
    }
  }

  fn canonicalize(&mut self, expr: ExprId, name: &str) -> Result<()> {
    self.plan.set_func_name(expr, name)
  }

  /// Wraps one boolean predicate in `NOT` when `negated` is set.
  fn negate_if(&mut self, negated: bool, expr: ExprId, nullable: bool) -> Result<ExprId> {
    if negated {
      self.make_expr(
        ExprNode::Not(expr),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )
    } else {
      Ok(expr)
    }
  }
}
