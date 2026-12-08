//! Subquery, array and subscript binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_parser::{AstArena, ExprAstId, Node, NodeList};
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
          sql_type: SqlType::AnyArray,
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
        sql_type: SqlType::AnyElement,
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

  /// Binds `expr = ANY(array)` and `expr <> ALL(array)`.
  ///
  /// Both forms lower to the three-valued [`FuncId::ArrayAnyEq`] probe, which
  /// reproduces PostgreSQL's NULL handling. Other quantifier/operator pairs
  /// stay unsupported instead of silently changing their meaning.
  pub(super) fn bind_quantified(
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
