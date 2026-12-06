//! Expression binding, PostgreSQL coercion and overload resolution.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp, can_cast};
use anydb_parser::{
  AstArena, Expr, ExprAstId, FrameBound, FrameClause, Literal, Node, NodeId, NodeList, NumKind,
  OrderByItem, StrKind, TypeName, UnaryOp as AstUnaryOp, WindowDef,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{
    AggFunc, AggItem, BoundValue, ExprTy, FrameBoundKind, OuterRef, Slot, SortKey, SubqueryKind,
    SubqueryRef, WindowFrame, WindowFunc, WindowItem,
  },
};
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef};
use phf::phf_map;

use super::{Binder, name_text, select::common_type, sys_func::PgSysFunc};
use crate::resolve_type_text;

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
        self.make_expr(ExprNode::Param(slot), ExprTy::UNKNOWN)
      }
      Expr::NamedParam { name, .. } => {
        let slot = self.named_param(name.as_str())?;
        self.make_expr(ExprNode::Param(slot), ExprTy::UNKNOWN)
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
        let value = self.bind_expr(arena, *expr)?;
        let to = self.type_name_of(arena, *type_name)?;
        self.cast_expr(value, to, CastContext::Explicit)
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
          left: None,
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
      Expr::Field { .. } => Err(Error::Unsupported("field selection")),
      Expr::Array {
        element_li, query, ..
      } => match query {
        Some(query) => self.bind_array_subquery(arena, *query),
        None => self.bind_array_ctor(arena, *element_li),
      },
      Expr::Row { .. } => Err(Error::Unsupported("row constructor")),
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

  /// Binds `expr AT TIME ZONE zone` and `AT LOCAL`.
  fn bind_at_time_zone(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    zone: Option<ExprAstId>,
  ) -> Result<ExprId> {
    let raw_value = self.bind_expr(arena, expr)?;
    let value_ty = self.ty_of(raw_value);
    let (value, func_id, result_ty) = if value_ty.sql_type == SqlType::TimestampTz {
      (raw_value, FuncId::Timezone, SqlType::Timestamp)
    } else {
      let cast = self.cast_expr(raw_value, SqlType::Timestamp, CastContext::Implicit)?;
      (cast, FuncId::TimestampToTz, SqlType::TimestampTz)
    };
    let zone = match zone {
      Some(zone) => {
        let zone = self.bind_expr(arena, zone)?;
        self.cast_expr(zone, SqlType::Text, CastContext::Assignment)?
      }
      None => {
        let tz = if self.ctx.time_zone.is_empty() {
          String::from("UTC")
        } else {
          self.ctx.time_zone.as_str().to_owned()
        };
        let slot = self.make_slot(Slot::Literal(BoundValue::Text(tz)))?;
        self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Text,
            nullable: false,
          },
        )?
      }
    };
    let zone_nullable = self.ty_of(zone).nullable;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(zone);
    self.plan.expr_arg_li.push(value);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      },
      ExprTy {
        sql_type: result_ty,
        nullable: value_ty.nullable || zone_nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func_id.sql_name()))?;
    Ok(node)
  }

  /// Binds array or JSONB subscripting, including slice form.
  fn bind_subscript(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    lower: Option<ExprAstId>,
    upper: Option<ExprAstId>,
    is_slice: bool,
  ) -> Result<ExprId> {
    let base = self.bind_expr(arena, expr)?;
    let base_ty = self.ty_of(base).sql_type;
    if is_slice {
      let lower = self.bind_optional_bound(arena, lower)?;
      let upper = self.bind_optional_bound(arena, upper)?;
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(base);
      self.plan.expr_arg_li.push(lower);
      self.plan.expr_arg_li.push(upper);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      return self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::ArraySlice,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::AnyArray,
          nullable: true,
        },
      );
    }
    let lower = lower.ok_or(Error::Unsupported("empty subscript"))?;
    let key = self.bind_expr(arena, lower)?;
    if matches!(base_ty, SqlType::Jsonb | SqlType::Json) {
      let key = self.cast_expr(key, SqlType::Text, CastContext::Assignment)?;
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(base);
      self.plan.expr_arg_li.push(key);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      return self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::JsonbGet,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::Jsonb,
          nullable: true,
        },
      );
    }
    let key = self.cast_expr(key, SqlType::Int4, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(base);
    self.plan.expr_arg_li.push(key);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayGet,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::AnyElement,
        nullable: true,
      },
    )
  }

  fn bind_optional_bound(
    &mut self,
    arena: &AstArena<'_>,
    bound: Option<ExprAstId>,
  ) -> Result<ExprId> {
    match bound {
      Some(bound) => {
        let value = self.bind_expr(arena, bound)?;
        self.cast_expr(value, SqlType::Int4, CastContext::Implicit)
      }
      None => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Int4,
          nullable: true,
        },
      ),
    }
  }

  fn bind_array_ctor(&mut self, arena: &AstArena<'_>, element_li: NodeList) -> Result<ExprId> {
    let mut elem_li = Vec::new();
    for &item_id in arena.list_slice(element_li) {
      if let Node::Expr(_) = arena.node(item_id) {
        elem_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?);
      }
    }
    let mut common = SqlType::Unknown;
    for &elem in &elem_li {
      let ty = self.ty_of(elem).sql_type;
      if ty != SqlType::Unknown {
        common = common_type(common, ty)?;
      }
    }
    if common != SqlType::Unknown {
      for elem in &mut elem_li {
        *elem = self.cast_expr(*elem, common, CastContext::Implicit)?;
      }
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(elem_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayMake,
        arg_li,
      },
      ExprTy {
        // A literal constructor reports the concrete array type of its common
        // element type, so `RowDescription` carries `int4[]` (1007) instead of
        // the polymorphic `anyarray` (2277).
        sql_type: common.array_of(),
        nullable: false,
      },
    )
  }

  /// Binds `ARRAY(SELECT ...)`, which collects the first output column.
  fn bind_array_subquery(
    &mut self,
    arena: &AstArena<'_>,
    query: anydb_parser::StmtId,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let elem_ty = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?
      .sql_type;
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::Array,
      left: None,
      elem_ty,
    }))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        // PostgreSQL returns an empty array rather than NULL for zero rows.
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )
  }

  /// Binds `expr = ANY(array)` and `expr <> ALL(array)`.
  ///
  /// Both forms lower to the three-valued [`FuncId::ArrayAnyEq`] probe, which
  /// reproduces PostgreSQL's NULL handling. Other quantifier/operator pairs
  /// stay unsupported instead of silently changing their meaning.
  fn bind_quantified(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    op: &str,
    all: bool,
    array: ExprAstId,
  ) -> Result<ExprId> {
    let op = op.trim();
    let supported = matches!((op, all), ("=", false) | ("<>", true) | ("!=", true));
    if !supported {
      return Err(Error::Unsupported("quantified comparison"));
    }
    let left = self.bind_expr(arena, expr)?;
    let mut array = self.bind_expr(arena, array)?;
    let left_ty = self.ty_of(left).sql_type;
    let mut arr_ty = self.ty_of(array).sql_type;
    // PostgreSQL infers an untyped `'{a,b}'` operand from the left comparison
    // type; without that coercion `name = ANY('{x}')` fails to resolve.
    if arr_ty == SqlType::Unknown || arr_ty == SqlType::Text {
      let target = if left_ty == SqlType::Unknown {
        SqlType::TextArray
      } else {
        left_ty.array_of()
      };
      array = self.cast_expr(array, target, CastContext::Explicit)?;
      arr_ty = target;
    }
    if !arr_ty.is_array() && arr_ty != SqlType::AnyArray {
      return Err(Error::TypeMismatch {
        from: arr_ty.name(),
        to: "anyarray",
      });
    }
    let elem_ty = arr_ty.array_element().unwrap_or(SqlType::Unknown);
    let left = if elem_ty == SqlType::Unknown {
      left
    } else {
      self.cast_expr(left, elem_ty, CastContext::Implicit)?
    };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(array);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let eq = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayAnyEq,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;
    if all {
      self.make_expr(
        ExprNode::Not(eq),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )
    } else {
      Ok(eq)
    }
  }

  fn bind_column_ref(&mut self, arena: &AstArena<'_>, field_li: NodeList) -> Result<ExprId> {
    if self.deny_excluded {
      let text_li = name_text(arena, field_li);
      let qualified = text_li.len() >= 2 && text_li.get(text_li.len() - 2) == Some(&"excluded");
      let bare = text_li.len() == 1 && text_li.last() == Some(&"excluded");
      if qualified || bare {
        return Err(Error::ExcludedInReturning);
      }
    }
    let has_star = arena
      .list_slice(field_li)
      .iter()
      .any(|&id| matches!(arena.node(id), Node::Star(_)));
    if has_star {
      return Err(Error::Unsupported("star in a scalar expression"));
    }
    let col = match self.resolve_column(arena, field_li) {
      Ok(col) => col,
      Err(err @ Error::UndefinedColumn { .. }) => {
        let text_li = name_text(arena, field_li);
        if text_li.len() == 1 {
          if let Some(func) = niladic_sys_func(text_li[0]) {
            let sig = func.signature();
            let start = self.plan.expr_arg_li.len();
            let arg_li = self.plan.range_to(start, start)?;
            let node = self.make_expr(
              ExprNode::FuncCall { id: func, arg_li },
              ExprTy {
                sql_type: sig.ret,
                nullable: false,
              },
            )?;
            self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
            return Ok(node);
          }
          let lower = text_li[0].to_ascii_lowercase();
          if let Some(func) = PgSysFunc::from_name(&lower)
            && func.is_niladic()
          {
            if let Some(expr) = self.bind_sys_niladic_const(func)? {
              return Ok(expr);
            }
            return self.make_pg_sys_call(func, Vec::new());
          }
        }
        // DML `RETURNING` scopes expose only the declared columns. PostgreSQL
        // still accepts implicit system columns there; River reads `xmax` to
        // tell whether an `ON CONFLICT` path updated an existing row.
        if text_li.len() == 1
          && let Some((node, ty)) = system_column_const(text_li[0])
        {
          return self.make_expr(node, ty);
        }
        return Err(err);
      }
      Err(err) => return Err(err),
    };
    if col.depth == 0 {
      return self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      );
    }
    self.uses_outer = true;
    let slot = self.make_slot(Slot::OuterRef(OuterRef {
      depth: col.depth,
      col_slot: col.slot,
    }))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      },
    )
  }

  /// Strips a `pg_catalog.` qualifier from a literal text-search configuration.
  ///
  /// The engine-neutral expression kernel only knows bare configuration names,
  /// so the PostgreSQL schema spelling is resolved here.
  fn strip_fts_config(&mut self, func: FuncId, arg_id_li: &[ExprId]) -> Result<()> {
    if arg_id_li.len() != 2
      || !matches!(
        func,
        FuncId::ToTsvector
          | FuncId::ToTsquery
          | FuncId::PlaintoTsquery
          | FuncId::PhrasetoTsquery
          | FuncId::WebsearchToTsquery
      )
    {
      return Ok(());
    }
    let slot = match self.plan.expr_node_li.get(arg_id_li[0].index()) {
      Some(ExprNode::Param(slot)) => *slot,
      _ => return Ok(()),
    };
    let Some(Slot::Literal(BoundValue::Text(raw))) = self.plan.slot_li.get_mut(slot as usize)
    else {
      return Ok(());
    };
    let Some(text) = strip_pg_catalog(raw).map(str::to_owned) else {
      return Ok(());
    };
    *raw = text;
    Ok(())
  }

  fn bind_literal(&mut self, lit: &Literal<'_>) -> Result<ExprId> {
    match lit {
      Literal::Bool(value) => self.make_expr(
        ExprNode::Bool(*value),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      ),
      Literal::Null => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        },
      ),
      Literal::String { value, kind } => {
        // Bit-string literals carry an integer bit pattern. Without a BIT
        // datum type, map them to an exact unsigned integer so the bitwise
        // operators stay well-typed instead of failing with a text shift.
        if matches!(kind, StrKind::Bit | StrKind::Hex)
          && let Some(bits) = bit_literal_int(value.as_str(), *kind)
        {
          return self.make_expr(
            ExprNode::Uint128(bits.into()),
            ExprTy {
              sql_type: SqlType::Uint128,
              nullable: false,
            },
          );
        }
        let slot = self.make_slot(Slot::Literal(BoundValue::Text(value.as_str().to_owned())))?;
        self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Text,
            nullable: false,
          },
        )
      }
      Literal::Number { text, kind } => self.bind_number(text, *kind),
    }
  }

  /// Folds a session-constant niladic function into a plan literal.
  ///
  /// Aggregate and window arguments are evaluated without a system-view host,
  /// so functions such as `pg_backend_pid()` must not survive binding inside
  /// those expressions.
  fn bind_sys_niladic_const(&mut self, func: PgSysFunc) -> Result<Option<ExprId>> {
    let text_value = |binder: &mut Self, text: String, ty: SqlType| -> Result<ExprId> {
      let slot = binder.make_slot(Slot::Literal(BoundValue::Text(text)))?;
      binder.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: ty,
          nullable: false,
        },
      )
    };
    let expr = match func {
      // `pg_backend_pid()` must resolve the live session PID at runtime, so it
      // deliberately falls through to the system-function call path.
      PgSysFunc::Version => self.make_expr(
        ExprNode::Text("PostgreSQL 19.0 on anydb 0.1"),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )?,
      PgSysFunc::CurrentDatabase | PgSysFunc::CurrentCatalog => {
        let text = self.ctx.current_db_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentUser | PgSysFunc::SessionUser | PgSysFunc::CurrentRole => {
        let text = self.ctx.user_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentSchema => {
        let schema = self.ctx.search_path.iter().find_map(|entry| {
          let name = if entry == "$user" || entry == "\"$user\"" {
            self.ctx.user_name.as_str()
          } else {
            entry.as_str()
          };
          self
            .catalog
            .schema_by_name(self.ctx.db_id, name)
            .map(|_| name.to_owned())
        });
        let Some(schema) = schema else {
          return Ok(None);
        };
        text_value(self, schema, SqlType::Name)?
      }
      PgSysFunc::PgIsInRecovery | PgSysFunc::PgIsOtherTempSchema => self.make_expr(
        ExprNode::Bool(false),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )?,
      _ => return Ok(None),
    };
    Ok(Some(expr))
  }

  /// Builds one dialect system-function call as an extension node.
  fn make_pg_sys_call(&mut self, func: PgSysFunc, arg_id_li: Vec<ExprId>) -> Result<ExprId> {
    let signature = func.signature();
    let ret = if func == PgSysFunc::CurrentSchemas {
      // PostgreSQL returns `name[]`; the runtime packs the visible schemas into
      // a real array so subscripts behave like any other array.
      SqlType::AnyArray
    } else if is_any(signature.ret) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      signature.ret
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.plan.set_func_name(node, func.sql_name())?;
    Ok(node)
  }

  /// Binds one dialect system function with PostgreSQL coercion rules.
  fn bind_pg_sys_func(
    &mut self,
    arena: &AstArena<'_>,
    func: PgSysFunc,
    arg_li: NodeList,
  ) -> Result<ExprId> {
    let signature = func.signature();
    let mut arg_id_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    let arg_cnt = arg_id_li.len();
    if arg_cnt == 0
      && let Some(expr) = self.bind_sys_niladic_const(func)?
    {
      return Ok(expr);
    }
    let fixed = signature.arg_li.len();
    if (arg_cnt < fixed && !signature.variadic)
      || (arg_cnt > fixed && !signature.variadic)
      || !func.variadic_arg_count_valid(arg_cnt)
    {
      return Err(Error::UndefinedFunction {
        name: String::from(func.sql_name()),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    for (index, expr) in arg_id_li.iter_mut().enumerate() {
      if let Some(target) = func.arg_target(index, arg_cnt)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    self.make_pg_sys_call(func, arg_id_li)
  }

  fn bind_number(&mut self, text: &str, kind: NumKind) -> Result<ExprId> {
    if kind == NumKind::Float {
      let value = text.replace('_', "");
      let value = value
        .parse::<f64>()
        .map_err(|_| Error::InvalidParameter("invalid floating-point literal"))?;
      return self.make_expr(
        ExprNode::Float8(value),
        ExprTy {
          sql_type: SqlType::Float8,
          nullable: false,
        },
      );
    }
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if let Ok(value) = i128::from_str_radix(digits, radix) {
      if value >= i32::MIN as i128 && value <= i32::MAX as i128 {
        return self.make_expr(
          ExprNode::Int4(value as i32),
          ExprTy {
            sql_type: SqlType::Int4,
            nullable: false,
          },
        );
      }
      if value >= i64::MIN as i128 && value <= i64::MAX as i128 {
        return self.make_expr(
          ExprNode::Int8(value as i64),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        );
      }
      return self.make_expr(
        ExprNode::Int128(value.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      );
    }
    if let Ok(value) = u128::from_str_radix(digits, radix) {
      return self.make_expr(
        ExprNode::Uint128(value.into()),
        ExprTy {
          sql_type: SqlType::Uint128,
          nullable: false,
        },
      );
    }
    let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(cleaned)))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable: false,
      },
    )
  }

  fn try_bind_negated_large_int(&mut self, text: &str) -> Result<Option<ExprId>> {
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if i128::from_str_radix(digits, radix).is_ok() {
      return Ok(None);
    }
    if u128::from_str_radix(digits, radix) == Ok(i128::MIN.unsigned_abs()) {
      return Ok(Some(self.make_expr(
        ExprNode::Int128(i128::MIN.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      )?));
    }
    if radix == 10 {
      let neg_text = format!("-{cleaned}");
      let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(neg_text)))?;
      return Ok(Some(self.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: SqlType::Numeric,
          nullable: false,
        },
      )?));
    }
    Ok(None)
  }

  fn bind_unary(
    &mut self,
    arena: &AstArena<'_>,
    op: &AstUnaryOp<'_>,
    expr: ExprAstId,
  ) -> Result<ExprId> {
    let arg = self.bind_expr(arena, expr)?;
    match op {
      AstUnaryOp::Plus => Ok(arg),
      AstUnaryOp::Minus => {
        if let Expr::Literal {
          lit: Literal::Number { text, kind },
          ..
        } = arena.expr(expr)
          && *kind != NumKind::Float
          && let Some(folded) = self.try_bind_negated_large_int(text)?
        {
          return Ok(folded);
        }
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown && !ty.sql_type.is_numeric() {
          return Err(Error::TypeMismatch {
            from: ty.sql_type.name(),
            to: SqlType::Numeric.name(),
          });
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::Neg,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Not => {
        let arg = self.coerce_bool(arg)?;
        let ty = self.ty_of(arg);
        self.make_expr(
          ExprNode::Not(arg),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: ty.nullable,
          },
        )
      }
      AstUnaryOp::BitNot => {
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown && !ty.sql_type.is_integer() {
          return Err(Error::TypeMismatch {
            from: ty.sql_type.name(),
            to: SqlType::Int8.name(),
          });
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::BitNot,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Other(sym) => {
        let arg_ty = self.ty_of(arg);
        if let Some(op_def) = self.catalog.plugin_op(sym, None, arg_ty.sql_type) {
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(arg);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::ExtFunc,
              arg_li,
            },
            ExprTy {
              sql_type: op_def.ret_ty,
              nullable: arg_ty.nullable,
            },
          )?;
          self.canonicalize(node, &op_def.func_name)?;
          return Ok(node);
        }
        Err(Error::Unsupported("prefix operator"))
      }
    }
  }

  fn bind_binary(
    &mut self,
    arena: &AstArena<'_>,
    op: &str,
    left: ExprAstId,
    right: ExprAstId,
  ) -> Result<ExprId> {
    let lower = op.to_ascii_lowercase();
    if matches!(lower.as_str(), "=" | "<>" | "!=")
      && (matches!(arena.expr(left), Expr::Row { .. })
        || matches!(arena.expr(right), Expr::Row { .. }))
    {
      return self.bind_row_cmp(arena, left, right, lower != "=");
    }
    let left = self.bind_expr(arena, left)?;
    let right = self.bind_expr(arena, right)?;
    let left_sql_ty = self.ty_of(left).sql_type;
    let right_sql_ty = self.ty_of(right).sql_type;
    if let Some(spec) = OPERATOR_MAP.get(lower.as_str()) {
      let prefers_vector = left_sql_ty == SqlType::Vector || right_sql_ty == SqlType::Vector;
      if !prefers_vector
        && let Some(op_def) = self
          .catalog
          .plugin_op(&lower, Some(left_sql_ty), right_sql_ty)
      {
        return self.emit_plugin_binary_op(left, right, op_def);
      }
      let left = self.cast_expr(left, SqlType::Vector, CastContext::Implicit)?;
      let right = self.cast_expr(right, SqlType::Vector, CastContext::Implicit)?;
      let left_ty = self.ty_of(left);
      let right_ty = self.ty_of(right);
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(left);
      self.plan.expr_arg_li.push(right);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall {
          id: spec.func,
          arg_li,
        },
        ExprTy {
          sql_type: spec.result,
          nullable: left_ty.nullable || right_ty.nullable,
        },
      )?;
      self.canonicalize(node, &format!("pg_catalog.{}", spec.func.sql_name()))?;
      return Ok(node);
    }
    match lower.as_str() {
      "and" | "or" => {
        let left = self.coerce_bool(left)?;
        let right = self.coerce_bool(right)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let node = if lower == "and" {
          ExprNode::And(left, right)
        } else {
          ExprNode::Or(left, right)
        };
        self.make_expr(
          node,
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )
      }
      "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" => {
        let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower.as_str() {
          "=" => BinaryOp::Eq,
          "<>" | "!=" => BinaryOp::Ne,
          "<" => BinaryOp::Lt,
          "<=" => BinaryOp::Le,
          ">" => BinaryOp::Gt,
          _ => BinaryOp::Ge,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "%" if !left_sql_ty.is_numeric() && !right_sql_ty.is_numeric() => {
        if let Some(op_def) = self.catalog.plugin_op("%", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("modulo on non-numeric operands"))
      }
      "+" | "-"
        if let Some(result) = temporal_binary_type(lower.as_str(), left_sql_ty, right_sql_ty) =>
      {
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = if lower == "+" {
          BinaryOp::Add
        } else {
          BinaryOp::Sub
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "+" | "-" | "*" | "/" | "%" => {
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Numeric))?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower.as_str() {
          "+" => BinaryOp::Add,
          "-" => BinaryOp::Sub,
          "*" => BinaryOp::Mul,
          "/" => BinaryOp::Div,
          _ => BinaryOp::Mod,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "&" | "|" | "#" => {
        if !self.ty_of(left).sql_type.is_integer() && self.ty_of(left).sql_type != SqlType::Unknown
        {
          return Err(Error::TypeMismatch {
            from: self.ty_of(left).sql_type.name(),
            to: SqlType::Int8.name(),
          });
        }
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = match lower.as_str() {
          "&" => BinaryOp::BitAnd,
          "|" => BinaryOp::BitOr,
          _ => BinaryOp::BitXor,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "<<" | ">>" => {
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = if lower == "<<" {
          BinaryOp::Shl
        } else {
          BinaryOp::Shr
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "^" => {
        let left = self.cast_expr(left, SqlType::Float8, CastContext::Implicit)?;
        let right = self.cast_expr(right, SqlType::Float8, CastContext::Implicit)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::Power,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Float8,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.power")?;
        Ok(node)
      }
      "||" => {
        if self.ty_of(left).sql_type == SqlType::Jsonb
          || self.ty_of(right).sql_type == SqlType::Jsonb
        {
          // `jsonb || jsonb` merges objects instead of concatenating text.
          let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
          let right = self.cast_expr(right, SqlType::Jsonb, CastContext::Assignment)?;
          let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(left);
          self.plan.expr_arg_li.push(right);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::JsonbConcat,
              arg_li,
            },
            ExprTy {
              sql_type: SqlType::Jsonb,
              nullable,
            },
          )?;
          self.canonicalize(node, "pg_catalog.jsonb_concat")?;
          return Ok(node);
        }
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        self.make_expr(
          ExprNode::Binary {
            op: BinaryOp::Concat,
            left,
            right,
          },
          ExprTy {
            sql_type: SqlType::Text,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "@@" => {
        // PostgreSQL's text-search match; the kernel takes two text operands.
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::TsvectorMatch,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.tsvector_match")?;
        Ok(node)
      }
      "~" | "~*" | "!~" | "!~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::RegexMatchInsensitive
        } else {
          BinaryOp::RegexMatch
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.regex_match")?;
        self.negate_if(negated, node, nullable)
      }
      "~~" | "~~*" | "!~~" | "!~~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::LikeInsensitive
        } else {
          BinaryOp::Like
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.like")?;
        self.negate_if(negated, node, nullable)
      }
      "?" => {
        // Extensions may declare their own `?` (for example `hstore`); their
        // operator definition wins over the built-in JSONB one.
        if let Some(op_def) = self.catalog.plugin_op("?", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        // PostgreSQL's JSONB key-existence operator.
        let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::JsonbExists,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.jsonb_exists")?;
        Ok(node)
      }
      _ => {
        if let Some(op_def) = self
          .catalog
          .plugin_op(&lower, Some(left_sql_ty), right_sql_ty)
        {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("binary operator"))
      }
    }
  }

  fn emit_plugin_binary_op(
    &mut self,
    left: ExprId,
    right: ExprId,
    op_def: PluginOpDef,
  ) -> Result<ExprId> {
    let left = match op_def.left_ty {
      Some(ty)
        if !matches!(
          ty,
          SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
        ) =>
      {
        self.cast_expr(left, ty, CastContext::Implicit)?
      }
      _ => left,
    };
    let right = if !matches!(
      op_def.right_ty,
      SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
    ) {
      self.cast_expr(right, op_def.right_ty, CastContext::Implicit)?
    } else {
      right
    };
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: op_def.ret_ty,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )?;
    self.canonicalize(node, &op_def.func_name)?;
    Ok(node)
  }

  fn bind_is_bool(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    value: Option<bool>,
    negated: bool,
  ) -> Result<ExprId> {
    let arg = self.bind_expr(arena, expr)?;
    let arg = self.coerce_bool(arg)?;
    let op = match value {
      Some(true) => UnaryOp::IsTrue,
      Some(false) => UnaryOp::IsFalse,
      None => UnaryOp::IsUnknown,
    };
    let node = self.make_expr(
      ExprNode::Unary { op, arg },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    )?;
    if negated {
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

  fn bind_between(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    low: ExprAstId,
    high: ExprAstId,
    flag: BetweenFlag,
  ) -> Result<ExprId> {
    let BetweenFlag { negated, symmetric } = flag;
    let value = self.bind_expr(arena, expr)?;
    let low = self.bind_expr(arena, low)?;
    let high = self.bind_expr(arena, high)?;
    let (value_low, low, _) = self.unify_pair(value, low, CastContext::Implicit, None)?;
    let (value_high, high, _) = self.unify_pair(value, high, CastContext::Implicit, None)?;
    let (lo_op, hi_op) = if negated {
      (BinaryOp::Lt, BinaryOp::Gt)
    } else {
      (BinaryOp::Ge, BinaryOp::Le)
    };
    let lower = self.make_bool_binary(lo_op, value_low, low)?;
    let upper = self.make_bool_binary(hi_op, value_high, high)?;
    if !symmetric {
      return if negated {
        self.make_bool_or(lower, upper)
      } else {
        self.make_bool_and(lower, upper)
      };
    }
    // `BETWEEN SYMMETRIC` also accepts the bounds in reverse order.
    let ge_high = self.make_bool_binary(BinaryOp::Ge, value_high, high)?;
    let le_low = self.make_bool_binary(BinaryOp::Le, value_low, low)?;
    let lt_low = self.make_bool_binary(BinaryOp::Lt, value_low, low)?;
    let gt_high = self.make_bool_binary(BinaryOp::Gt, value_high, high)?;
    let lt_high = self.make_bool_binary(BinaryOp::Lt, value_high, high)?;
    let gt_low = self.make_bool_binary(BinaryOp::Gt, value_low, low)?;
    if negated {
      let first = self.make_bool_or(lt_low, gt_high)?;
      let second = self.make_bool_or(lt_high, gt_low)?;
      self.make_bool_and(first, second)
    } else {
      let first = self.make_bool_and(lower, upper)?;
      let second = self.make_bool_and(ge_high, le_low)?;
      self.make_bool_or(first, second)
    }
  }

  fn make_bool_binary(&mut self, op: BinaryOp, left: ExprId, right: ExprId) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  fn make_bool_and(&mut self, left: ExprId, right: ExprId) -> Result<ExprId> {
    self.make_expr(
      ExprNode::And(left, right),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  fn make_bool_or(&mut self, left: ExprId, right: ExprId) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Or(left, right),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  fn bind_in_list(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    value_li: NodeList,
    negated: bool,
  ) -> Result<ExprId> {
    let item_ast_li: Vec<ExprAstId> = arena
      .list_slice(value_li)
      .iter()
      .filter(|&&item_id| matches!(arena.node(item_id), Node::Expr(_)))
      .map(|&item_id| ExprAstId(item_id.0))
      .collect();
    let node = if matches!(arena.expr(expr), Expr::Row { .. }) {
      let lhs = self.bind_row_lhs(arena, expr)?;
      let mut eq_li = Vec::with_capacity(item_ast_li.len());
      for item_id in item_ast_li {
        eq_li.push(self.bind_row_item(arena, &lhs, item_id, false)?);
      }
      self.fold_bool_slice(&eq_li, true, false)?
    } else {
      let value = self.bind_expr(arena, expr)?;
      let mut eq_li = Vec::with_capacity(item_ast_li.len());
      for item_id in item_ast_li {
        let item = self.bind_expr(arena, item_id)?;
        eq_li.push(self.bind_eq_pair(value, item, BinaryOp::Eq)?);
      }
      self.fold_bool_slice(&eq_li, true, false)?
    };
    if negated {
      let nullable = self.ty_of(node).nullable;
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )
    } else {
      Ok(node)
    }
  }

  fn row_elem_li(arena: &AstArena<'_>, expr: ExprAstId) -> Option<Vec<ExprAstId>> {
    let Expr::Row { element_li, .. } = arena.expr(expr) else {
      return None;
    };
    Some(
      arena
        .list_slice(*element_li)
        .iter()
        .filter(|&&id| matches!(arena.node(id), Node::Expr(_)))
        .map(|&id| ExprAstId(id.0))
        .collect(),
    )
  }

  fn bind_row_lhs(&mut self, arena: &AstArena<'_>, expr: ExprAstId) -> Result<Vec<BoundRowLhs>> {
    let elem_li = Self::row_elem_li(arena, expr).ok_or(Error::Unsupported("row constructor"))?;
    if elem_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let mut bound_li = Vec::with_capacity(elem_li.len());
    for elem in elem_li {
      if matches!(arena.expr(elem), Expr::Row { .. }) {
        bound_li.push(BoundRowLhs::Nested(self.bind_row_lhs(arena, elem)?));
      } else {
        bound_li.push(BoundRowLhs::Scalar(self.bind_expr(arena, elem)?));
      }
    }
    Ok(bound_li)
  }

  fn bind_row_cmp(
    &mut self,
    arena: &AstArena<'_>,
    left: ExprAstId,
    right: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    let lhs = self.bind_row_lhs(arena, left)?;
    self.bind_row_item(arena, &lhs, right, negated)
  }

  fn bind_row_item(
    &mut self,
    arena: &AstArena<'_>,
    lhs_li: &[BoundRowLhs],
    rhs: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    let rhs_li = Self::row_elem_li(arena, rhs).ok_or(Error::Unsupported("row constructor"))?;
    if lhs_li.len() != rhs_li.len() {
      return Err(Error::ColumnCount {
        expected: lhs_li.len(),
        found: rhs_li.len(),
      });
    }
    if lhs_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let op = if negated { BinaryOp::Ne } else { BinaryOp::Eq };
    let mut pair_li = Vec::with_capacity(lhs_li.len());
    for (l_item, r_id) in lhs_li.iter().zip(rhs_li) {
      let expr = match l_item {
        BoundRowLhs::Nested(sub_lhs) => self.bind_row_item(arena, sub_lhs, r_id, negated)?,
        BoundRowLhs::Scalar(l_expr) => {
          if matches!(arena.expr(r_id), Expr::Row { .. }) {
            return Err(Error::Unsupported("row constructor"));
          }
          let r_expr = self.bind_expr(arena, r_id)?;
          self.bind_eq_pair(*l_expr, r_expr, op)?
        }
      };
      pair_li.push(expr);
    }
    self.fold_bool_slice(&pair_li, negated, !negated)
  }

  fn bind_eq_pair(&mut self, left: ExprId, right: ExprId, op: BinaryOp) -> Result<ExprId> {
    let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )
  }

  fn fold_bool_slice(
    &mut self,
    expr_li: &[ExprId],
    is_or: bool,
    empty_value: bool,
  ) -> Result<ExprId> {
    let mut acc: Option<ExprId> = None;
    for &expr in expr_li {
      let nullable = self.ty_of(expr).nullable;
      acc = Some(match acc {
        Some(prev) => {
          let prev_nullable = self.ty_of(prev).nullable;
          let node = if is_or {
            ExprNode::Or(prev, expr)
          } else {
            ExprNode::And(prev, expr)
          };
          self.make_expr(
            node,
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: prev_nullable || nullable,
            },
          )?
        }
        None => expr,
      });
    }
    match acc {
      Some(expr) => Ok(expr),
      None => self.make_expr(
        ExprNode::Bool(empty_value),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      ),
    }
  }

  fn bind_in_subquery(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    query: anydb_parser::StmtId,
    negated: bool,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let target = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?;
    let left = self.bind_expr(arena, expr)?;
    let left_ty = self.ty_of(left).sql_type;
    // PostgreSQL resolves `left IN (subquery)` to a common comparison type
    // instead of forcing the left operand down to the subquery output type.
    // Keep the left width when the subquery type widens into it; the runtime
    // comparison handles the remaining numeric width pairs.
    let left =
      if left_ty == SqlType::Unknown || can_cast(left_ty, target.sql_type, CastContext::Implicit) {
        self.cast_expr(left, target.sql_type, CastContext::Implicit)?
      } else if can_cast(target.sql_type, left_ty, CastContext::Implicit) {
        left
      } else {
        return Err(Error::TypeMismatch {
          from: left_ty.name(),
          to: target.sql_type.name(),
        });
      };
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::In,
      left: Some(left),
      elem_ty: SqlType::Unknown,
    }))?;
    let node = self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;
    if negated {
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )
    } else {
      Ok(node)
    }
  }

  fn bind_scalar_subquery(
    &mut self,
    arena: &AstArena<'_>,
    query: anydb_parser::StmtId,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let target = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?;
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::Scalar,
      left: None,
      elem_ty: SqlType::Unknown,
    }))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: target.sql_type,
        nullable: true,
      },
    )
  }

  fn bind_case(
    &mut self,
    arena: &AstArena<'_>,
    operand: Option<ExprAstId>,
    when_li: NodeList,
    else_expr: Option<ExprAstId>,
  ) -> Result<ExprId> {
    let operand = match operand {
      Some(id) => Some(self.bind_expr(arena, id)?),
      None => None,
    };
    let mut arm_li = Vec::new();
    for &when_id in arena.list_slice(when_li) {
      let Node::When(when) = arena.node(when_id) else {
        continue;
      };
      let condition = self.bind_expr(arena, when.when)?;
      let condition = match operand {
        Some(operand) => {
          let (left, right, _) =
            self.unify_pair(operand, condition, CastContext::Implicit, None)?;
          self.make_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left,
              right,
            },
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: true,
            },
          )?
        }
        None => self.coerce_bool(condition)?,
      };
      let value = self.bind_expr(arena, when.then)?;
      arm_li.push((condition, value));
    }
    let default = match else_expr {
      Some(id) => self.bind_expr(arena, id)?,
      None => self.make_expr(ExprNode::Null, ExprTy::UNKNOWN)?,
    };
    let mut result = self.ty_of(default).sql_type;
    for (_, value) in &arm_li {
      result = common_type(result, self.ty_of(*value).sql_type)?;
    }
    for (_, value) in &mut arm_li {
      *value = self.cast_expr(*value, result, CastContext::Implicit)?;
    }
    let default = self.cast_expr(default, result, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    for (condition, value) in &arm_li {
      self.plan.expr_arg_li.push(*condition);
      self.plan.expr_arg_li.push(*value);
    }
    let when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Case { when_li, default },
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }

  fn type_name_of(&self, arena: &AstArena<'_>, node_id: NodeId) -> Result<SqlType> {
    let Node::Type(TypeName {
      builtin,
      name,
      array_dim,
      ..
    }) = arena.node(node_id)
    else {
      return Err(Error::Internal("type name node expected"));
    };
    let base = match builtin {
      Some(builtin) => *builtin,
      None => {
        let part_li = name_text(arena, *name);
        if self.is_enum_type(&part_li) {
          // User-defined enums keep the `text` wire representation.
          return Ok(if *array_dim > 0 {
            SqlType::Text.array_of()
          } else {
            SqlType::Text
          });
        }
        let text = part_li.join(" ");
        resolve_type_text(&text)
          .or_else(|| self.catalog.plugin_type(&text).map(|t| t.base_ty))
          .ok_or(Error::Unsupported("unresolved type name"))?
      }
    };
    if *array_dim > 0 {
      return Ok(match base {
        SqlType::AclItem => SqlType::Text,
        _ => base.array_of(),
      });
    }
    Ok(base)
  }

  /// Resolves a (possibly qualified) type name through `search_path` to a
  /// user-defined enum type.
  fn is_enum_type(&self, part_li: &[&str]) -> bool {
    match part_li {
      [name] => {
        for entry in &self.ctx.search_path {
          let raw = entry.as_str();
          let schema_name = if raw == "\"$user\"" || raw == "$user" {
            self.ctx.user_name.as_str()
          } else {
            raw
          };
          let Some(schema) = self.catalog.schema_by_name(self.ctx.db_id, schema_name) else {
            continue;
          };
          if self.catalog.enum_by_name(schema.schema_id, name).is_some() {
            return true;
          }
        }
        false
      }
      [schema_name, name] => self
        .catalog
        .schema_by_name(self.ctx.db_id, schema_name)
        .is_some_and(|schema| self.catalog.enum_by_name(schema.schema_id, name).is_some()),
      [_db, _schema, _name] => false,
      _ => false,
    }
  }

  fn bind_func(
    &mut self,
    arena: &AstArena<'_>,
    name: NodeList,
    arg_li: NodeList,
    modifier: CallMod,
  ) -> Result<ExprId> {
    let name_li = name_text(arena, name);
    let func_name = name_li
      .last()
      .map(|name| name.to_ascii_lowercase())
      .unwrap_or_default();
    let schema_name = if name_li.len() == 2 {
      Some(name_li[0].to_ascii_lowercase())
    } else {
      None
    };
    if name_li.len() > 2 {
      return Err(Error::UndefinedFunction {
        name: name_li.join("."),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    if let Some(schema) = &schema_name
      && !schema.eq_ignore_ascii_case("pg_catalog")
      && !schema.eq_ignore_ascii_case("public")
      && self
        .catalog
        .schema_by_name(self.ctx.db_id, schema)
        .is_none()
    {
      return Err(Error::UndefinedFunction {
        name: name_li.join("."),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    let allow_builtin = schema_name
      .as_deref()
      .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("public"));
    if let Some(over) = modifier.over {
      return self.bind_window(arena, &func_name, arg_li, modifier, over);
    }
    if allow_builtin && func_name == "coalesce" {
      return self.bind_coalesce(arena, arg_li);
    }
    if allow_builtin && func_name == "nullif" {
      return self.bind_nullif(arena, arg_li);
    }
    if allow_builtin && let Some(func) = AggFunc::from_name(&func_name) {
      return self.bind_aggregate(arena, func, arg_li, modifier);
    }
    // PostgreSQL spells a few engine-neutral built-ins with a `pg_` prefix or
    // a different name; JSON and JSONB object builders share one
    // implementation, and every AnyDB JSON value is already binary JSONB.
    let builtin_name = match func_name.as_str() {
      "json_build_object" => "jsonb_build_object",
      "pg_sleep" => "sleep",
      "pg_notify" => "notify",
      other => other,
    };
    if allow_builtin && let Some(mut func) = FuncId::from_name(builtin_name) {
      let mut signature = func.signature();
      let mut arg_id_li = Vec::new();
      for &item_id in arena.list_slice(arg_li) {
        match arena.node(item_id) {
          Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
          Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
          _ => {}
        }
      }
      let arg_cnt = arg_id_li.len();
      let fixed = signature.arg_li.len();
      if (arg_cnt < fixed && !signature.variadic)
        || (arg_cnt > fixed && !signature.variadic)
        || !variadic_arg_count_valid(func, arg_cnt)
      {
        let arg_li = self.arg_name_li(arena, arg_li);
        return Err(Error::UndefinedFunction {
          name: func_name,
          arg_li,
        });
      }
      if func == FuncId::DateBin
        && arg_id_li.len() >= 3
        && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
        && self.ty_of(arg_id_li[2]).sql_type != SqlType::TimestampTz
      {
        func = FuncId::DateBinTs;
        signature = func.signature();
      } else if func == FuncId::Timezone
        && arg_id_li.len() == 2
        && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
      {
        func = FuncId::TimestampToTz;
        signature = func.signature();
      }
      // PostgreSQL resolves every `greatest`/`least` argument to one common
      // supertype before comparing, so the runtime never mixes widths.
      let mut extremum_ty = SqlType::Unknown;
      match func {
        FuncId::Greatest | FuncId::Least if !arg_id_li.is_empty() => {
          let mut common = SqlType::Unknown;
          let mut merged = true;
          for &expr in &arg_id_li {
            match common_type(common, self.ty_of(expr).sql_type) {
              Ok(next) => common = next,
              Err(_) => {
                merged = false;
                break;
              }
            }
          }
          if !merged {
            // A text literal can only join the other side through an explicit
            // cast, which `unify_pair` already applies.
            let mut acc = arg_id_li[0];
            for slot in arg_id_li.iter_mut().skip(1) {
              let (left, right, ty) = self.unify_pair(acc, *slot, CastContext::Implicit, None)?;
              *slot = right;
              acc = left;
              common = ty;
            }
            arg_id_li[0] = acc;
          }
          // PostgreSQL types an unadorned decimal literal as `numeric`, while
          // our parser tags it `float8`. When such a literal meets an integer
          // or numeric argument, keep PostgreSQL's `numeric` common type so
          // the later explicit cast truncates instead of rounding.
          if common == SqlType::Float8
            && arg_id_li.iter().any(|expr| self.is_float_literal(*expr))
            && arg_id_li.iter().any(|expr| {
              let ty = self.ty_of(*expr).sql_type;
              ty != SqlType::Unknown && !matches!(ty, SqlType::Float4 | SqlType::Float8)
            })
            && arg_id_li.iter().all(|expr| {
              !matches!(
                self.ty_of(*expr).sql_type,
                SqlType::Float4 | SqlType::Float8
              ) || self.is_float_literal(*expr)
            })
          {
            common = SqlType::Numeric;
          }
          if common != SqlType::Unknown {
            for expr in &mut arg_id_li {
              let context = if self.is_text_literal(*expr) {
                CastContext::Explicit
              } else if common == SqlType::Numeric && self.is_float_literal(*expr) {
                CastContext::Assignment
              } else {
                CastContext::Implicit
              };
              *expr = self.cast_expr(*expr, common, context)?;
            }
          }
          extremum_ty = common;
        }
        FuncId::Abs => {
          if let Some(arg) = arg_id_li.first_mut() {
            *arg = self.coerce_numeric(*arg)?;
          }
        }
        FuncId::Mod if arg_id_li.len() >= 2 => {
          let (left, right, common) = self.unify_pair(
            arg_id_li[0],
            arg_id_li[1],
            CastContext::Implicit,
            Some(SqlType::Numeric),
          )?;
          if common != SqlType::Unknown && !common.is_numeric() {
            return Err(Error::TypeMismatch {
              from: common.name(),
              to: SqlType::Numeric.name(),
            });
          }
          arg_id_li[0] = left;
          arg_id_li[1] = right;
        }
        _ => {}
      }
      self.strip_fts_config(func, &arg_id_li)?;
      for (index, &target) in signature.arg_li.iter().enumerate() {
        if let Some(expr) = arg_id_li.get_mut(index)
          && !is_any(target)
          && !(matches!(func, FuncId::OctetLength | FuncId::BitLength)
            && self.ty_of(*expr).sql_type == SqlType::Bytea)
        {
          *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
        }
      }
      if signature.variadic
        && let Some(&target) = signature.arg_li.last()
        && !is_any(target)
      {
        let var_target = if matches!(func, FuncId::TsRank | FuncId::TsRankCd) {
          SqlType::Int4
        } else if matches!(func, FuncId::JsonbSet | FuncId::JsonbInsert) {
          SqlType::Bool
        } else if matches!(func, FuncId::Lpad | FuncId::Rpad) {
          SqlType::Text
        } else {
          target
        };
        for expr in arg_id_li.iter_mut().skip(fixed) {
          *expr = self.cast_expr(*expr, var_target, CastContext::Implicit)?;
        }
      }
      let ret = if func == FuncId::StringToArray {
        // The result array always has text elements, not the first argument's
        // type.
        SqlType::TextArray
      } else if func == FuncId::Unnest {
        // `unnest` is a set-returning function whose result type is the array
        // element type. The projection executor expands the rows.
        arg_id_li
          .first()
          .and_then(|expr| self.ty_of(*expr).sql_type.array_element())
          .unwrap_or(SqlType::Text)
      } else if matches!(func, FuncId::Greatest | FuncId::Least) {
        // The result follows the common supertype of every argument.
        if extremum_ty != SqlType::Unknown {
          extremum_ty
        } else {
          arg_id_li
            .iter()
            .map(|expr| self.ty_of(*expr).sql_type)
            .find(|ty| *ty != SqlType::Unknown)
            .unwrap_or(SqlType::Text)
        }
      } else if is_any(signature.ret) {
        arg_id_li
          .first()
          .map(|expr| self.ty_of(*expr).sql_type)
          .unwrap_or(SqlType::Text)
      } else {
        signature.ret
      };
      let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.extend(arg_id_li);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall { id: func, arg_li },
        ExprTy {
          sql_type: ret,
          nullable,
        },
      )?;
      self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
      return Ok(node);
    }
    if allow_builtin && let Some(func) = PgSysFunc::from_name(&func_name) {
      return self.bind_pg_sys_func(arena, func, arg_li);
    }

    let mut arg_id_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    let arg_ty_li: Vec<SqlType> = arg_id_li
      .iter()
      .map(|expr| self.ty_of(*expr).sql_type)
      .collect();
    let Some(plugin_fn) = self.resolve_plugin_func(schema_name.as_deref(), &func_name, &arg_ty_li)
    else {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction {
        name: if schema_name.is_some() {
          name_li.join(".")
        } else {
          func_name
        },
        arg_li: arg_str,
      });
    };
    let fixed = plugin_fn.arg_ty_li.len();
    if arg_id_li.len() < fixed || (!plugin_fn.variadic && arg_id_li.len() > fixed) {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction {
        name: func_name,
        arg_li: arg_str,
      });
    }
    for (index, &target) in plugin_fn.arg_ty_li.iter().enumerate() {
      if let Some(expr) = arg_id_li.get_mut(index)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    let ret = if is_any(plugin_fn.ret_ty) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      plugin_fn.ret_ty
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: range,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.canonicalize(node, &plugin_fn.name)?;
    Ok(node)
  }

  /// Resolves a plugin or user SQL function respecting `schema` and `search_path`.
  pub(crate) fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    if let Some(schema) = schema {
      return self
        .catalog
        .resolve_plugin_func(Some(schema), name, arg_ty_li);
    }
    for entry in &self.ctx.search_path {
      let raw = entry.as_str();
      let candidate = if raw == "\"$user\"" || raw == "$user" {
        self.ctx.user_name.as_str()
      } else {
        raw
      };
      if let Some(found) = self
        .catalog
        .resolve_plugin_func(Some(candidate), name, arg_ty_li)
      {
        return Some(found);
      }
    }
    self.catalog.resolve_plugin_func(None, name, arg_ty_li)
  }

  fn bind_coalesce(&mut self, arena: &AstArena<'_>, arg_li: NodeList) -> Result<ExprId> {
    let mut value_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        value_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?);
      }
    }
    if value_li.is_empty() {
      return Err(Error::UndefinedFunction {
        name: String::from("coalesce"),
        arg_li: String::new(),
      });
    }
    let mut result = SqlType::Unknown;
    for expr in &value_li {
      result = common_type(result, self.ty_of(*expr).sql_type)?;
    }
    for expr in &mut value_li {
      *expr = self.cast_expr(*expr, result, CastContext::Implicit)?;
    }
    let nullable = value_li.iter().all(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(value_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(range),
      ExprTy {
        sql_type: result,
        nullable,
      },
    )
  }

  fn bind_nullif(&mut self, arena: &AstArena<'_>, arg_li: NodeList) -> Result<ExprId> {
    let mut value_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        value_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?);
      }
    }
    if value_li.len() != 2 {
      return Err(Error::UndefinedFunction {
        name: String::from("nullif"),
        arg_li: String::new(),
      });
    }
    let left = value_li
      .first()
      .copied()
      .ok_or(Error::Internal("nullif left"))?;
    let right = value_li
      .get(1)
      .copied()
      .ok_or(Error::Internal("nullif right"))?;
    let (left, right, result) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    self.make_expr(
      ExprNode::NullIf(left, right),
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }

  fn bind_aggregate(
    &mut self,
    arena: &AstArena<'_>,
    func: AggFunc,
    arg_li: NodeList,
    modifier: CallMod,
  ) -> Result<ExprId> {
    if self.agg_scope_li.is_empty() {
      return Err(Error::Grouping {
        name: String::from("aggregate"),
      });
    }
    let mut arg_item_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => arg_item_li.push(Some(self.bind_expr(arena, ExprAstId(item_id.0))?)),
        Node::Star(_) => arg_item_li.push(None),
        _ => {}
      }
    }
    let (min_arg, max_arg) = match func {
      AggFunc::Count => (0, 1),
      AggFunc::StringAgg | AggFunc::JsonbObjectAgg => (2, 2),
      _ => (1, 1),
    };
    if arg_item_li.len() < min_arg || arg_item_li.len() > max_arg {
      return Err(self.aggregate_arg_error(arena, arg_li, func));
    }
    if arg_item_li
      .iter()
      .flatten()
      .any(|expr| self.contains_aggregate(*expr))
    {
      return Err(Error::Grouping {
        name: String::from("aggregate"),
      });
    }
    let (arg, delim) = match func {
      AggFunc::Count => (arg_item_li.first().copied().flatten(), None),
      AggFunc::StringAgg => {
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let value = self.cast_expr(value, SqlType::Text, CastContext::Assignment)?;
        let delim = self.aggregate_value(arena, arg_li, &arg_item_li, 1, func)?;
        let delim = self.cast_expr(delim, SqlType::Text, CastContext::Assignment)?;
        (Some(value), Some(delim))
      }
      AggFunc::JsonbObjectAgg => {
        let key = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let key = self.cast_expr(key, SqlType::Text, CastContext::Assignment)?;
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 1, func)?;
        (Some(key), Some(value))
      }
      _ => {
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let value = match func {
          AggFunc::Sum | AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => {
            self.coerce_numeric(value)?
          }
          AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => self.coerce_bool(value)?,
          AggFunc::BitAnd | AggFunc::BitOr => {
            let ty = self.ty_of(value).sql_type;
            if ty != SqlType::Unknown && !ty.is_integer() {
              return Err(Error::TypeMismatch {
                from: ty.name(),
                to: SqlType::Int8.name(),
              });
            }
            value
          }
          _ => value,
        };
        (Some(value), None)
      }
    };
    let filter = match modifier.filter {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let arg_ty = arg.map(|expr| self.ty_of(expr)).unwrap_or(ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    });
    let result = match func {
      AggFunc::Count => SqlType::Int8,
      AggFunc::Sum => sum_result_type(arg_ty.sql_type),
      AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => match arg_ty.sql_type {
        SqlType::Float4 | SqlType::Float8 => SqlType::Float8,
        _ => SqlType::Numeric,
      },
      AggFunc::Min | AggFunc::Max | AggFunc::ArrayAgg => {
        if arg_ty.sql_type == SqlType::Unknown {
          SqlType::Text
        } else {
          arg_ty.sql_type
        }
      }
      AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
      AggFunc::BitAnd | AggFunc::BitOr => {
        if arg_ty.sql_type == SqlType::Unknown {
          SqlType::Int8
        } else {
          arg_ty.sql_type
        }
      }
      AggFunc::StringAgg => SqlType::Text,
      AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
    };
    let order_start = self.plan.mark_sort_key();
    for &item_id in arena.list_slice(modifier.order_li) {
      let Node::OrderBy(item) = arena.node(item_id) else {
        continue;
      };
      let key = self.bind_order_item(arena, item)?;
      self.plan.push_sort_key(key)?;
    }
    let order_li = self.plan.sort_range_tail(order_start)?;
    let item = AggItem {
      func,
      arg,
      delim,
      distinct: modifier.distinct,
      filter,
      order_li,
    };
    let index = self.plan.push_agg_item(item)?;
    self.record_agg(index)?;
    let slot = self.make_slot(Slot::Aggregate(index))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: result,
        nullable: !matches!(func, AggFunc::Count),
      },
    )
  }

  fn bind_window(
    &mut self,
    arena: &AstArena<'_>,
    func_name: &str,
    arg_li: NodeList,
    modifier: CallMod,
    over: NodeId,
  ) -> Result<ExprId> {
    if modifier.filter.is_some() {
      return Err(Error::Unsupported("window FILTER"));
    }
    let distinct = modifier.distinct;
    let Node::Window(window) = arena.node(over) else {
      return Err(Error::Internal("window specification expected"));
    };
    let func = window_func(func_name).ok_or_else(|| Error::UndefinedFunction {
      name: String::from(func_name),
      arg_li: String::new(),
    })?;
    let mut arg = None;
    let mut offset = None;
    let mut default = None;
    let mut arg_cnt = 0;
    for &item_id in arena.list_slice(arg_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        arg_cnt += 1;
        let bound = self.bind_expr(arena, ExprAstId(item_id.0))?;
        match arg_cnt {
          1 => arg = Some(bound),
          2 => offset = Some(bound),
          3 => {
            default = Some(
              if matches!(func, WindowFunc::Lag | WindowFunc::Lead)
                && let Some(first) = arg
              {
                let target = self.ty_of(first).sql_type;
                if target != SqlType::Unknown {
                  self.cast_expr(bound, target, CastContext::Assignment)?
                } else {
                  bound
                }
              } else {
                bound
              },
            );
          }
          _ => {}
        }
      }
    }
    match func {
      WindowFunc::RowNumber
      | WindowFunc::Rank
      | WindowFunc::DenseRank
      | WindowFunc::PercentRank
      | WindowFunc::CumeDist => {
        if arg_cnt != 0 {
          return Err(Error::UndefinedFunction {
            name: String::from(func_name),
            arg_li: self.arg_name_li(arena, arg_li),
          });
        }
      }
      WindowFunc::Ntile => {
        if arg_cnt != 1 {
          return Err(Error::UndefinedFunction {
            name: String::from(func_name),
            arg_li: self.arg_name_li(arena, arg_li),
          });
        }
      }
      WindowFunc::Lag | WindowFunc::Lead => {
        if !(1..=3).contains(&arg_cnt) {
          return Err(Error::UndefinedFunction {
            name: String::from(func_name),
            arg_li: self.arg_name_li(arena, arg_li),
          });
        }
      }
      WindowFunc::Aggregate(agg) => {
        let (min_arg, max_arg) = match agg {
          AggFunc::Count => (0, 1),
          AggFunc::StringAgg | AggFunc::JsonbObjectAgg => (2, 2),
          _ => (1, 1),
        };
        if arg_cnt < min_arg || arg_cnt > max_arg {
          return Err(Error::UndefinedFunction {
            name: String::from(func_name),
            arg_li: self.arg_name_li(arena, arg_li),
          });
        }
        match agg {
          AggFunc::StringAgg => {
            if let Some(first) = arg.as_mut() {
              *first = self.cast_expr(*first, SqlType::Text, CastContext::Assignment)?;
            }
            if let Some(second) = offset.as_mut() {
              *second = self.cast_expr(*second, SqlType::Text, CastContext::Assignment)?;
            }
          }
          AggFunc::JsonbObjectAgg => {
            if let Some(first) = arg.as_mut() {
              *first = self.cast_expr(*first, SqlType::Text, CastContext::Assignment)?;
            }
          }
          _ => {}
        }
      }
    }
    if distinct && !matches!(func, WindowFunc::Aggregate(_)) {
      return Err(Error::Unsupported("DISTINCT window function"));
    }
    let partition_li = self.bind_window_partition(arena, window)?;
    let order_range = self.bind_window_order(arena, window)?;
    let frame = self.bind_frame(arena, window.frame)?;
    let _ = modifier.order_li;
    let result = match func {
      WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank | WindowFunc::Ntile => {
        SqlType::Int8
      }
      WindowFunc::PercentRank | WindowFunc::CumeDist => SqlType::Float8,
      WindowFunc::Lag | WindowFunc::Lead => arg
        .map(|expr| self.ty_of(expr).sql_type)
        .unwrap_or(SqlType::Text),
      WindowFunc::Aggregate(agg) => match agg {
        AggFunc::Count => SqlType::Int8,
        AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => SqlType::Numeric,
        AggFunc::Sum => sum_result_type(
          arg
            .map(|expr| self.ty_of(expr).sql_type)
            .unwrap_or(SqlType::Numeric),
        ),
        AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
        AggFunc::StringAgg => SqlType::Text,
        AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
        _ => arg
          .map(|expr| self.ty_of(expr).sql_type)
          .unwrap_or(SqlType::Text),
      },
    };
    let item = WindowItem {
      func,
      arg,
      offset,
      default,
      partition_li,
      order_li: order_range,
      frame,
    };
    let index = self.plan.push_window_item(item)?;
    self.record_window(index)?;
    let slot = self.make_slot(Slot::Window(index))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }

  fn bind_window_partition(
    &mut self,
    arena: &AstArena<'_>,
    window: &WindowDef<'_>,
  ) -> Result<Range<u32>> {
    let start = self.plan.mark_expr_ref();
    for &item_id in arena.list_slice(window.partition_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        let expr = self.bind_expr(arena, ExprAstId(item_id.0))?;
        self.plan.push_expr_ref(expr)?;
      }
    }
    self.plan.range_tail(start)
  }

  fn bind_window_order(
    &mut self,
    arena: &AstArena<'_>,
    window: &WindowDef<'_>,
  ) -> Result<Range<u32>> {
    let start = self.plan.mark_sort_key();
    for &item_id in arena.list_slice(window.order_li) {
      let Node::OrderBy(item) = arena.node(item_id) else {
        continue;
      };
      let expr = self.bind_order_item(arena, item)?;
      self.plan.push_sort_key(expr)?;
    }
    self.plan.sort_range_tail(start)
  }

  fn bind_order_item(&mut self, arena: &AstArena<'_>, item: &OrderByItem<'_>) -> Result<SortKey> {
    let expr = self.bind_expr(arena, item.expr)?;
    Ok(SortKey {
      expr,
      dir: item.dir,
      null_order: item.nulls,
    })
  }

  fn bind_frame(
    &mut self,
    arena: &AstArena<'_>,
    frame: Option<FrameClause>,
  ) -> Result<Option<WindowFrame>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    let start = self.bind_frame_bound(arena, frame.start)?;
    let end = match frame.end {
      Some(bound) => Some(self.bind_frame_bound(arena, bound)?),
      None => None,
    };
    Ok(Some(WindowFrame {
      unit: frame.unit,
      start,
      end,
      exclusion: frame.exclusion,
    }))
  }

  fn bind_frame_bound(
    &mut self,
    arena: &AstArena<'_>,
    bound: FrameBound,
  ) -> Result<FrameBoundKind> {
    Ok(match bound {
      FrameBound::UnboundedPreceding => FrameBoundKind::UnboundedPreceding,
      FrameBound::Preceding(expr) => FrameBoundKind::Preceding(match expr {
        Some(expr) => Some(self.bind_expr(arena, expr)?),
        None => None,
      }),
      FrameBound::CurrentRow => FrameBoundKind::CurrentRow,
      FrameBound::Following(expr) => FrameBoundKind::Following(match expr {
        Some(expr) => Some(self.bind_expr(arena, expr)?),
        None => None,
      }),
      FrameBound::UnboundedFollowing => FrameBoundKind::UnboundedFollowing,
    })
  }

  /// Builds the error reported when an aggregate gets the wrong argument count.
  fn aggregate_arg_error(&self, arena: &AstArena<'_>, arg_li: NodeList, func: AggFunc) -> Error {
    Error::UndefinedFunction {
      name: String::from(func.name()),
      arg_li: self.arg_name_li(arena, arg_li),
    }
  }

  /// Returns the bound argument at `index`, or an undefined-function error.
  fn aggregate_value(
    &self,
    arena: &AstArena<'_>,
    arg_li: NodeList,
    arg_item_li: &[Option<ExprId>],
    index: usize,
    func: AggFunc,
  ) -> Result<ExprId> {
    arg_item_li
      .get(index)
      .copied()
      .flatten()
      .ok_or_else(|| self.aggregate_arg_error(arena, arg_li, func))
  }

  /// Coerces an aggregate argument to a numeric type.
  fn coerce_numeric(&mut self, expr: ExprId) -> Result<ExprId> {
    let ty = self.ty_of(expr);
    if ty.sql_type == SqlType::Unknown {
      return self.cast_expr(expr, SqlType::Numeric, CastContext::Implicit);
    }
    if !ty.sql_type.is_numeric() {
      return Err(Error::TypeMismatch {
        from: ty.sql_type.name(),
        to: SqlType::Numeric.name(),
      });
    }
    Ok(expr)
  }

  fn contains_aggregate(&self, id: ExprId) -> bool {
    let Some(node) = self.plan.expr_node_li.get(id.index()) else {
      return false;
    };
    match node {
      ExprNode::Param(slot) => matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Aggregate(_))
      ),
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.contains_aggregate(*arg)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.contains_aggregate(*left) || self.contains_aggregate(*right)
      }
      ExprNode::Case { when_li, default } => {
        (when_li.start..when_li.end).any(|index| {
          self
            .plan
            .expr_arg_li
            .get(index as usize)
            .is_some_and(|arg| self.contains_aggregate(*arg))
        }) || self.contains_aggregate(*default)
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        (range.start..range.end).any(|index| {
          self
            .plan
            .expr_arg_li
            .get(index as usize)
            .is_some_and(|arg| self.contains_aggregate(*arg))
        })
      }
      _ => false,
    }
  }

  fn arg_name_li(&self, arena: &AstArena<'_>, arg_li: NodeList) -> String {
    let mut name_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      if let Node::Expr(expr) = arena.node(item_id) {
        let name = match expr {
          Expr::Cast { type_name, .. } => match arena.node(*type_name) {
            Node::Type(ty) => ty
              .builtin
              .map(|ty| ty.name().to_owned())
              .unwrap_or_else(|| String::from("?")),
            _ => String::from("?"),
          },
          Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
            .last()
            .map(|name| String::from(*name))
            .unwrap_or_else(|| String::from("?")),
          Expr::Literal { lit, .. } => match lit {
            Literal::Number { .. } => String::from("integer"),
            Literal::String { .. } => String::from("text"),
            Literal::Bool(_) => String::from("bool"),
            Literal::Null => String::from("unknown"),
          },
          _ => String::from("?"),
        };
        name_li.push(name);
      }
    }
    name_li.join(", ")
  }
}

/// Strips the `pg_catalog.` schema qualifier, ignoring its case.
fn strip_pg_catalog(name: &str) -> Option<&str> {
  let name = name.trim();
  let prefix = name.as_bytes().get(..11)?;
  prefix
    .eq_ignore_ascii_case(b"pg_catalog.")
    .then(|| &name[11..])
}

/// Parses one bit-string literal into its exact integer bit pattern.
fn bit_literal_int(value: &str, kind: StrKind) -> Option<u128> {
  let radix = match kind {
    StrKind::Bit => 2,
    StrKind::Hex => 16,
    _ => return None,
  };
  let mut out = 0_u128;
  for ch in value.chars() {
    let digit = ch.to_digit(radix)?;
    out = out
      .checked_mul(u128::from(radix))?
      .checked_add(u128::from(digit))?;
  }
  Some(out)
}

/// Resolves a window function name.
fn window_func(name: &str) -> Option<WindowFunc> {
  Some(match name {
    "row_number" => WindowFunc::RowNumber,
    "rank" => WindowFunc::Rank,
    "dense_rank" => WindowFunc::DenseRank,
    "percent_rank" => WindowFunc::PercentRank,
    "cume_dist" => WindowFunc::CumeDist,
    "ntile" => WindowFunc::Ntile,
    "lag" => WindowFunc::Lag,
    "lead" => WindowFunc::Lead,
    other => WindowFunc::Aggregate(AggFunc::from_name(other)?),
  })
}

/// PostgreSQL result type of `sum`: integer inputs widen to `int8`, and
/// `int8`/`uint8`/`int128` inputs use exact `numeric`.
fn sum_result_type(arg: SqlType) -> SqlType {
  match arg {
    SqlType::Int1
    | SqlType::Uint1
    | SqlType::Int2
    | SqlType::Uint2
    | SqlType::Int4
    | SqlType::Uint4 => SqlType::Int8,
    SqlType::Float4 => SqlType::Float4,
    SqlType::Float8 => SqlType::Float8,
    _ => SqlType::Numeric,
  }
}

fn is_any(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
  )
}

/// Resolves the result type of PostgreSQL calendar arithmetic.
///
/// Only `+` and `-` reach here; unsupported pairs fall through to the numeric
/// coercion path so the usual type error is reported.
fn temporal_binary_type(op: &str, left: SqlType, right: SqlType) -> Option<SqlType> {
  let add = op == "+";
  let sub = op == "-";
  match (left, right) {
    (SqlType::Date, SqlType::Date) if sub => Some(SqlType::Int4),
    (SqlType::Time, SqlType::Time) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Date) if sub => Some(SqlType::Interval),
    (SqlType::Date, other) if other.is_integer() => Some(SqlType::Date),
    (other, SqlType::Date) if add && other.is_integer() => Some(SqlType::Date),
    (SqlType::Date, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Timestamp, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Timestamp) if add => Some(SqlType::Timestamp),
    (SqlType::TimestampTz, SqlType::Interval) => Some(SqlType::TimestampTz),
    (SqlType::Interval, SqlType::TimestampTz) if add => Some(SqlType::TimestampTz),
    (SqlType::Time, SqlType::Interval) => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Time) if add => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Interval) => Some(SqlType::Interval),
    _ => None,
  }
}

/// Constant value for one implicit system column outside a scan scope.
fn system_column_const(name: &str) -> Option<(ExprNode, ExprTy)> {
  match name {
    "xmax" | "xmin" | "cmin" | "cmax" => Some((
      ExprNode::Int8(0),
      ExprTy {
        sql_type: SqlType::Xid,
        nullable: false,
      },
    )),
    "tableoid" => Some((
      ExprNode::Int8(0),
      ExprTy {
        sql_type: SqlType::Oid,
        nullable: false,
      },
    )),
    "ctid" => Some((
      ExprNode::Text("(0,0)"),
      ExprTy {
        sql_type: SqlType::Tid,
        nullable: false,
      },
    )),
    _ => None,
  }
}

fn niladic_sys_func(name: &str) -> Option<FuncId> {
  match name.to_ascii_lowercase().as_str() {
    "current_date" => Some(FuncId::CurrentDate),
    "current_time" => Some(FuncId::CurrentTime),
    "current_timestamp" => Some(FuncId::CurrentTimestamp),
    "localtime" => Some(FuncId::LocalTime),
    "localtimestamp" => Some(FuncId::LocalTimestamp),
    _ => None,
  }
}

fn variadic_arg_count_valid(func_id: FuncId, arg_cnt: usize) -> bool {
  match func_id {
    FuncId::ToTsvector
    | FuncId::ToTsquery
    | FuncId::PlaintoTsquery
    | FuncId::PhrasetoTsquery
    | FuncId::WebsearchToTsquery => (1..=2).contains(&arg_cnt),
    FuncId::TsRank | FuncId::TsRankCd => (2..=3).contains(&arg_cnt),
    FuncId::JsonbSet | FuncId::JsonbInsert => (3..=4).contains(&arg_cnt),
    FuncId::WidthBucket => (2..=4).contains(&arg_cnt),
    FuncId::JsonbBuildObject => arg_cnt % 2 == 0,
    FuncId::StringToArray | FuncId::ArrayToString => (2..=3).contains(&arg_cnt),
    FuncId::Substr | FuncId::Substring => (2..=3).contains(&arg_cnt),
    FuncId::Lpad | FuncId::Rpad => (2..=3).contains(&arg_cnt),
    FuncId::Btrim | FuncId::Ltrim | FuncId::Rtrim => (1..=2).contains(&arg_cnt),
    FuncId::Like | FuncId::LikeInsensitive => (2..=3).contains(&arg_cnt),
    FuncId::Age => (1..=2).contains(&arg_cnt),
    FuncId::Greatest | FuncId::Least => arg_cnt >= 1,
    _ => true,
  }
}
