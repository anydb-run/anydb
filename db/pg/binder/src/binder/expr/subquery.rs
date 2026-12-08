//! Subquery, array and subscript binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, Slot, SubqueryKind, SubqueryRef},
};

use super::Binder;
use crate::binder::select::common_type;

impl<C: CatalogView> Binder<'_, C> {
  /// Binds `expr AT TIME ZONE zone` and `AT LOCAL`.
  pub(super) fn bind_at_time_zone(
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
  pub(super) fn bind_subscript(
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
          // A slice of a concrete array keeps that array type.
          sql_type: if base_ty.is_array() {
            base_ty
          } else {
            SqlType::AnyArray
          },
          nullable: true,
        },
      );
    }
    let lower = lower.ok_or(Error::Unsupported("empty subscript"))?;
    let key = self.bind_expr(arena, lower)?;
    // Only `jsonb` supports subscripting; `json` keeps its textual form and
    // raises PostgreSQL's "cannot subscript type json" error.
    if base_ty == SqlType::Json {
      return Err(Error::Unsupported("cannot subscript type json"));
    }
    if base_ty == SqlType::Jsonb {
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
        // Subscripting a concrete array yields its element type.
        sql_type: base_ty.array_element().unwrap_or(SqlType::AnyElement),
        nullable: true,
      },
    )
  }

  pub(super) fn bind_optional_bound(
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

  pub(super) fn bind_array_ctor(
    &mut self,
    arena: &AstArena<'_>,
    element_li: NodeList,
  ) -> Result<ExprId> {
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
    // An all-untyped constructor such as `ARRAY['a', 'b']` takes PostgreSQL's
    // `text[]` fallback instead of the polymorphic `anyarray`.
    let elem_ty = if common == SqlType::Unknown {
      SqlType::Text
    } else {
      common
    };
    for elem in &mut elem_li {
      *elem = self.cast_expr(*elem, elem_ty, CastContext::Implicit)?;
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
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )
  }

  /// Binds `ARRAY(SELECT ...)`, which collects the first output column.
  pub(super) fn bind_array_subquery(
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

  /// Binds `expr op ANY(array|subquery)` and `expr op ALL(array|subquery)`.
  ///
  /// The comparison operator travels as a small integer so one builtin folds
  /// every quantifier pair with PostgreSQL's three-valued NULL handling, which
  /// also covers `LIKE ANY`, `= ALL`, `< ANY` and `> ALL`.
  pub(super) fn bind_quantified(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    op: &str,
    all: bool,
    array: ExprAstId,
  ) -> Result<ExprId> {
    // `NOT LIKE ANY` arrives as `!~~` / `!~~*`, so the evaluator negates
    // each element comparison instead of negating the whole quantifier.
    let code = match op.trim() {
      "=" => 0,
      "<>" | "!=" => 1,
      "<" => 2,
      "<=" => 3,
      ">" => 4,
      ">=" => 5,
      "~~" => 6,
      "~~*" => 7,
      "!~~" => 8,
      "!~~*" => 9,
      _ => return Err(Error::Unsupported("quantified comparison")),
    };
    let left = self.bind_expr(arena, expr)?;
    let array = match arena.expr(array) {
      Expr::Subquery { query, .. } => self.bind_array_subquery(arena, *query)?,
      _ => self.bind_expr(arena, array)?,
    };
    let left_ty = self.ty_of(left).sql_type;
    let arr_ty = self.ty_of(array).sql_type;
    let (left, array) = if (6..=9).contains(&code) {
      let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
      let array = self.cast_expr(array, SqlType::TextArray, CastContext::Assignment)?;
      (left, array)
    } else {
      if arr_ty != SqlType::Unknown
        && arr_ty != SqlType::Text
        && !arr_ty.is_array()
        && arr_ty != SqlType::AnyArray
      {
        return Err(Error::TypeMismatch {
          from: arr_ty.name(),
          to: "anyarray",
        });
      }
      let elem_ty = arr_ty.array_element().unwrap_or(SqlType::Unknown);
      let common = if left_ty != SqlType::Unknown && elem_ty != SqlType::Unknown {
        common_type(left_ty, elem_ty)?
      } else if left_ty != SqlType::Unknown {
        left_ty
      } else if elem_ty != SqlType::Unknown {
        elem_ty
      } else {
        SqlType::Text
      };
      let left = self.cast_expr(left, common, CastContext::Implicit)?;
      let context = if arr_ty == SqlType::Unknown || arr_ty == SqlType::Text {
        CastContext::Explicit
      } else {
        CastContext::Assignment
      };
      let array = self.cast_expr(array, common.array_of(), context)?;
      (left, array)
    };
    let code = self.make_expr(
      ExprNode::Int4(code),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(array);
    self.plan.expr_arg_li.push(code);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let func = if all {
      FuncId::ArrayAllOp
    } else {
      FuncId::ArrayAnyOp
    };
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }

  pub(super) fn bind_scalar_subquery(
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
}
