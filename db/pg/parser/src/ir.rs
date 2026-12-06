//! PostgreSQL AST to shared IR lowering used by the generic binder.
//!
//! Only the statement subset the shared planner models is converted. Any
//! construct outside that subset returns [`anydb_sql_ir::Error::Unsupported`]
//! instead of silently dropping clauses.

use std::{borrow::Cow, num::NonZeroU32};

use anydb_base::SqlType;
use anydb_sql_ir as ir;
use anydb_sql_ir::{
  Assignment, Cte, DeleteStmt, FromItem, FuncCall, InsertSource, InsertStmt, IrExpr, IrStmt,
  JoinCondition, JoinKind, ObjectName, ParamRef, QueryStmt, SelectCore, SelectItem, SetExpr,
  SetOpKind, SortDir, TypeMod, UpdateStmt, WithClause,
};
use hipstr::LocalHipStr;
use ir::{BinaryOp, Error, UnaryOp as IrUnaryOp};

use crate::{
  DeleteStmt as AstDeleteStmt, Distinct, Expr, ExprAstId, FromItem as AstFromItem, FromKind,
  InsertSource as AstInsertSource, InsertStmt as AstInsertStmt, Join, Limit, Literal, Node, NodeId,
  NodeList, NumKind, OrderByItem, Parsed, SelectCore as AstSelectCore, SelectStmt as AstSelectStmt,
  SelectTarget, SetExpr as AstSetExpr, SetOp, SortDir as AstSortDir, Stmt, StmtId,
  TypeName as AstTypeName, UnaryOp, UpdateStmt as AstUpdateStmt, parse,
};

/// PostgreSQL front end implementing the shared parse contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PgParser;

impl ir::SqlParserSpi for PgParser {
  type ParseOpt = ();

  fn parse_sql_with(sql: &str, _opt: &Self::ParseOpt) -> ir::Result<Vec<IrStmt>> {
    let parsed = parse(sql).map_err(syntax_error)?;
    let mut out = Vec::with_capacity(parsed.stmt_li.len());
    for &stmt_id in &parsed.stmt_li {
      out.push(convert_stmt(&parsed, stmt_id)?);
    }
    if out.is_empty() {
      return Err(Error::EmptyInput);
    }
    Ok(out)
  }
}

/// Converts one parser diagnostic into the shared IR error.
fn syntax_error(err: crate::Error) -> ir::Error {
  Error::Syntax {
    offset: err.pos as usize,
    message: err.message,
  }
}

fn unsupported(what: &'static str) -> ir::Error {
  Error::Unsupported(Cow::Borrowed(what))
}

fn numeric_literal(text: &str) -> ir::Error {
  Error::InvalidLiteral(String::from(text))
}

/// Converts one statement node.
fn convert_stmt(parsed: &Parsed<'_>, stmt_id: StmtId) -> ir::Result<IrStmt> {
  match parsed.arena.stmt(stmt_id) {
    Stmt::Select(select) => Ok(IrStmt::Select(Box::new(convert_select(parsed, select)?))),
    Stmt::Insert(insert) => Ok(IrStmt::Insert(Box::new(convert_insert(parsed, insert)?))),
    Stmt::Update(update) => Ok(IrStmt::Update(Box::new(convert_update(parsed, update)?))),
    Stmt::Delete(delete) => Ok(IrStmt::Delete(Box::new(convert_delete(parsed, delete)?))),
    _ => Err(unsupported("statement family")),
  }
}

// --- SELECT ---------------------------------------------------------------

fn convert_with(parsed: &Parsed<'_>, with: &crate::WithClause) -> ir::Result<WithClause> {
  let mut cte_li = Vec::with_capacity(with.cte_li.len());
  for &cte_id in parsed.arena.list_slice(with.cte_li) {
    let Node::Cte(cte) = parsed.arena.node(cte_id) else {
      continue;
    };
    cte_li.push(Cte {
      name: convert_ident(cte.name.as_str(), cte.name.quoted),
      column_li: convert_ident_li(parsed, cte.column_li),
      query: Box::new(convert_stmt(parsed, cte.query)?),
      materialized: cte.materialized,
    });
  }
  Ok(WithClause {
    recursive: with.recursive,
    cte_li,
  })
}

fn convert_select(parsed: &Parsed<'_>, select: &AstSelectStmt) -> ir::Result<QueryStmt> {
  let with = match &select.with {
    Some(with) => Some(Box::new(convert_with(parsed, with)?)),
    None => None,
  };
  let body = convert_set_expr(parsed, select.body)?;
  let order_by_li = convert_order_li(parsed, select.order_li)?;
  let limit = match select.limit {
    None | Some(Limit::All) => None,
    Some(Limit::Expr(expr)) => Some(Box::new(convert_expr(parsed, expr)?)),
  };
  let offset = match select.offset {
    Some(expr) => Some(Box::new(convert_expr(parsed, expr)?)),
    None => None,
  };
  if select.fetch.is_some() {
    return Err(unsupported("FETCH clause"));
  }
  if !select.locking_li.is_empty() {
    return Err(unsupported("row locking"));
  }
  Ok(QueryStmt {
    with,
    body,
    order_by_li,
    limit,
    offset,
    locking_li: Vec::new(),
  })
}

fn convert_stmt_query(parsed: &Parsed<'_>, stmt_id: StmtId) -> ir::Result<QueryStmt> {
  let Stmt::Select(select) = parsed.arena.stmt(stmt_id) else {
    return Err(unsupported("non-SELECT CTE body"));
  };
  convert_select(parsed, select)
}

fn convert_set_expr(parsed: &Parsed<'_>, node: NodeId) -> ir::Result<SetExpr> {
  match parsed.arena.node(node) {
    Node::SetExpr(AstSetExpr::Select(core)) => {
      Ok(SetExpr::Select(Box::new(convert_core(parsed, core)?)))
    }
    Node::SetExpr(AstSetExpr::SetOp {
      op,
      all,
      left,
      right,
      ..
    }) => Ok(SetExpr::SetOp {
      op: match op {
        SetOp::Union => SetOpKind::Union,
        SetOp::Intersect => SetOpKind::Intersect,
        SetOp::Except => SetOpKind::Except,
      },
      all: *all,
      left: Box::new(convert_set_expr(parsed, *left)?),
      right: Box::new(convert_set_expr(parsed, *right)?),
    }),
    Node::SetExpr(AstSetExpr::Paren { query, .. }) => {
      let query = convert_stmt_query(parsed, *query)?;
      if query.with.is_some()
        || !query.order_by_li.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
        || !query.locking_li.is_empty()
      {
        return Err(unsupported("parenthesized query with outer clauses"));
      }
      Ok(query.body)
    }
    Node::SetExpr(AstSetExpr::Values { .. }) => Err(unsupported("VALUES query body")),
    _ => Err(unsupported("set expression")),
  }
}

fn convert_core(parsed: &Parsed<'_>, core: &AstSelectCore) -> ir::Result<SelectCore> {
  if core.into.is_some() {
    return Err(unsupported("SELECT INTO"));
  }
  if matches!(core.distinct, Distinct::On(_)) {
    return Err(unsupported("DISTINCT ON"));
  }
  if !core.group_li.is_empty() || core.having.is_some() {
    return Err(unsupported("GROUP BY"));
  }
  if core.qualify.is_some() || !core.window_li.is_empty() {
    return Err(unsupported("window clause"));
  }
  let mut item_li = Vec::with_capacity(core.target_li.len());
  for &target_id in parsed.arena.list_slice(core.target_li) {
    let Node::Target(target) = parsed.arena.node(target_id) else {
      continue;
    };
    item_li.push(convert_target(parsed, target)?);
  }
  let mut from_li = Vec::with_capacity(core.from_li.len());
  for &from_id in parsed.arena.list_slice(core.from_li) {
    let Node::From(item) = parsed.arena.node(from_id) else {
      continue;
    };
    from_li.push(convert_from(parsed, item)?);
  }
  Ok(SelectCore {
    distinct: matches!(core.distinct, Distinct::Distinct),
    item_li,
    from_li,
    where_clause: match core.where_clause {
      Some(expr) => Some(Box::new(convert_expr(parsed, expr)?)),
      None => None,
    },
    group_by_li: Vec::new(),
    having: None,
  })
}

fn convert_target(parsed: &Parsed<'_>, target: &SelectTarget<'_>) -> ir::Result<SelectItem> {
  Ok(SelectItem {
    expr: convert_expr(parsed, target.expr)?,
    alias: target
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.as_str(), alias.quoted)),
  })
}

fn convert_from(parsed: &Parsed<'_>, item: &AstFromItem<'_>) -> ir::Result<FromItem> {
  if item.lateral || item.with_ordinality {
    return Err(unsupported("LATERAL or WITH ORDINALITY FROM item"));
  }
  match &item.kind {
    FromKind::Relation(part_li) => Ok(FromItem::Table {
      name: convert_name(parsed, *part_li)?,
      alias: item
        .alias
        .as_ref()
        .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    }),
    FromKind::Subquery(stmt_id) => Ok(FromItem::Subquery {
      query: Box::new(convert_stmt_query(parsed, *stmt_id)?),
      alias: item
        .alias
        .as_ref()
        .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    }),
    FromKind::Join(node) => {
      let Node::Join(join) = parsed.arena.node(*node) else {
        return Err(unsupported("join node"));
      };
      convert_join(parsed, join)
    }
    FromKind::Paren(node) => {
      let Node::From(inner) = parsed.arena.node(*node) else {
        return Err(unsupported("parenthesized FROM item"));
      };
      convert_from(parsed, inner)
    }
    FromKind::Function(_) | FromKind::Values(_) | FromKind::RowsFrom(_) => {
      Err(unsupported("FROM source"))
    }
  }
}

fn convert_join(parsed: &Parsed<'_>, join: &Join) -> ir::Result<FromItem> {
  let Node::From(left_item) = parsed.arena.node(join.left) else {
    return Err(unsupported("join left input"));
  };
  let Node::From(right_item) = parsed.arena.node(join.right) else {
    return Err(unsupported("join right input"));
  };
  let condition = if join.natural {
    JoinCondition::Natural
  } else if let Some(expr) = join.on {
    JoinCondition::On(Box::new(convert_expr(parsed, expr)?))
  } else if !join.using_li.is_empty() {
    JoinCondition::Using(convert_ident_li(parsed, join.using_li))
  } else {
    JoinCondition::None
  };
  Ok(FromItem::Join {
    kind: match join.kind {
      JoinKind::Inner => JoinKind::Inner,
      JoinKind::Left => JoinKind::Left,
      JoinKind::Right => JoinKind::Right,
      JoinKind::Full => JoinKind::Full,
      JoinKind::Cross => JoinKind::Cross,
    },
    left: Box::new(convert_from(parsed, left_item)?),
    right: Box::new(convert_from(parsed, right_item)?),
    condition,
  })
}

fn convert_order_li(parsed: &Parsed<'_>, list: NodeList) -> ir::Result<Vec<ir::OrderByItem>> {
  let mut out = Vec::with_capacity(list.len());
  for &item_id in parsed.arena.list_slice(list) {
    let Node::OrderBy(item) = parsed.arena.node(item_id) else {
      continue;
    };
    out.push(convert_order(parsed, item)?);
  }
  Ok(out)
}

fn convert_order(parsed: &Parsed<'_>, item: &OrderByItem<'_>) -> ir::Result<ir::OrderByItem> {
  Ok(ir::OrderByItem {
    expr: convert_expr(parsed, item.expr)?,
    direction: match item.dir {
      AstSortDir::Default => SortDir::Default,
      AstSortDir::Asc => SortDir::Asc,
      AstSortDir::Desc => SortDir::Desc,
    },
    null_order: item.nulls,
  })
}

// --- DML ------------------------------------------------------------------

fn convert_insert(parsed: &Parsed<'_>, insert: &AstInsertStmt<'_>) -> ir::Result<InsertStmt> {
  if insert.with.is_some() {
    return Err(unsupported("WITH clause"));
  }
  if insert.on_conflict.is_some() {
    return Err(unsupported("ON CONFLICT"));
  }
  if insert.returning.is_some() {
    return Err(unsupported("RETURNING WITH"));
  }
  let source = match &insert.source {
    AstInsertSource::Values(row_li) => {
      let mut row_out_li = Vec::with_capacity(row_li.len());
      for &row_id in parsed.arena.list_slice(*row_li) {
        let Node::Expr(Expr::Row { element_li, .. }) = parsed.arena.node(row_id) else {
          return Err(unsupported("VALUES row"));
        };
        let mut row = Vec::with_capacity(element_li.len());
        for &expr in parsed.arena.list_slice(*element_li) {
          let Node::Expr(expr) = parsed.arena.node(expr) else {
            continue;
          };
          row.push(convert_ast_expr(parsed, expr)?);
        }
        row_out_li.push(row);
      }
      InsertSource::RowList(row_out_li)
    }
    AstInsertSource::Query(stmt_id) => {
      InsertSource::Query(Box::new(convert_stmt_query(parsed, *stmt_id)?))
    }
    AstInsertSource::DefaultValues => InsertSource::DefaultRow,
  };
  Ok(InsertStmt {
    with: None,
    table: convert_name(parsed, insert.relation)?,
    alias: insert
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    column_li: convert_insert_column_li(parsed, insert.column_li)?,
    source,
    on_conflict: None,
    returning_li: convert_returning(parsed, insert.returning_li)?,
  })
}

fn convert_update(parsed: &Parsed<'_>, update: &AstUpdateStmt<'_>) -> ir::Result<UpdateStmt> {
  if update.with.is_some() {
    return Err(unsupported("WITH clause"));
  }
  if !update.from_li.is_empty() {
    return Err(unsupported("UPDATE ... FROM"));
  }
  if update.returning.is_some() {
    return Err(unsupported("RETURNING WITH"));
  }
  let mut set_li = Vec::with_capacity(update.set_li.len());
  for &assign_id in parsed.arena.list_slice(update.set_li) {
    let Node::Assign(assign) = parsed.arena.node(assign_id) else {
      continue;
    };
    let Expr::ColumnRef { field_li, .. } = parsed.arena.expr(assign.target) else {
      return Err(unsupported("assignment target"));
    };
    let Some(name) = convert_ident_li(parsed, *field_li).pop() else {
      return Err(unsupported("assignment target"));
    };
    set_li.push(Assignment {
      target: name,
      value: convert_expr(parsed, assign.value)?,
    });
  }
  Ok(UpdateStmt {
    with: None,
    table: convert_name(parsed, update.relation)?,
    alias: update
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    set_li,
    from_li: Vec::new(),
    where_clause: match update.where_clause {
      Some(expr) => Some(Box::new(convert_expr(parsed, expr)?)),
      None => None,
    },
    returning_li: convert_returning(parsed, update.returning_li)?,
  })
}

fn convert_delete(parsed: &Parsed<'_>, delete: &AstDeleteStmt<'_>) -> ir::Result<DeleteStmt> {
  if delete.with.is_some() {
    return Err(unsupported("WITH clause"));
  }
  if !delete.using_li.is_empty() {
    return Err(unsupported("DELETE USING"));
  }
  if delete.returning.is_some() {
    return Err(unsupported("RETURNING WITH"));
  }
  Ok(DeleteStmt {
    with: None,
    table: convert_name(parsed, delete.relation)?,
    alias: delete
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    using_li: Vec::new(),
    where_clause: match delete.where_clause {
      Some(expr) => Some(Box::new(convert_expr(parsed, expr)?)),
      None => None,
    },
    returning_li: convert_returning(parsed, delete.returning_li)?,
  })
}

fn convert_returning(parsed: &Parsed<'_>, list: NodeList) -> ir::Result<Vec<SelectItem>> {
  let mut out = Vec::with_capacity(list.len());
  for &target_id in parsed.arena.list_slice(list) {
    let Node::Target(target) = parsed.arena.node(target_id) else {
      continue;
    };
    out.push(convert_target(parsed, target)?);
  }
  Ok(out)
}

// --- expressions ----------------------------------------------------------

fn convert_expr(parsed: &Parsed<'_>, id: ExprAstId) -> ir::Result<IrExpr> {
  convert_ast_expr(parsed, parsed.arena.expr(id))
}

fn convert_ast_expr(parsed: &Parsed<'_>, expr: &Expr<'_>) -> ir::Result<IrExpr> {
  match expr {
    Expr::ColumnRef { field_li, .. } => convert_column_ref(parsed, *field_li),
    Expr::Literal { lit, .. } => convert_literal(lit),
    Expr::Param { id, .. } => {
      let position = NonZeroU32::new(*id).ok_or_else(|| numeric_literal("$0"))?;
      Ok(IrExpr::Param(ParamRef::Positional(position)))
    }
    Expr::NamedParam { name, .. } => Ok(IrExpr::Param(ParamRef::Named(LocalHipStr::from(
      name.as_str().to_owned(),
    )))),
    Expr::Unary { op, expr, .. } => Ok(IrExpr::Unary {
      op: match op {
        UnaryOp::Plus => IrUnaryOp::Plus,
        UnaryOp::Minus => IrUnaryOp::Minus,
        UnaryOp::Not => IrUnaryOp::Not,
        UnaryOp::BitNot => IrUnaryOp::BitNot,
        UnaryOp::Other(_) => return Err(unsupported("prefix operator")),
      },
      expr: Box::new(convert_expr(parsed, *expr)?),
    }),
    Expr::Binary {
      op, left, right, ..
    } => Ok(IrExpr::Binary {
      op: convert_binary_op(op.as_str())?,
      left: Box::new(convert_expr(parsed, *left)?),
      right: Box::new(convert_expr(parsed, *right)?),
    }),
    Expr::IsNull { expr, negated, .. } => Ok(IrExpr::IsNull {
      expr: Box::new(convert_expr(parsed, *expr)?),
      negated: *negated,
    }),
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => Ok(IrExpr::Binary {
      op: if *negated {
        BinaryOp::IsNotDistinctFrom
      } else {
        BinaryOp::IsDistinctFrom
      },
      left: Box::new(convert_expr(parsed, *expr)?),
      right: Box::new(convert_expr(parsed, *other)?),
    }),
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => Ok(IrExpr::Between {
      expr: Box::new(convert_expr(parsed, *expr)?),
      low: Box::new(convert_expr(parsed, *low)?),
      high: Box::new(convert_expr(parsed, *high)?),
      negated: *negated,
      symmetric: *symmetric,
    }),
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      let mut item_li = Vec::with_capacity(value_li.len());
      for &item in parsed.arena.list_slice(*value_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        item_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::InList {
        expr: Box::new(convert_expr(parsed, *expr)?),
        item_li,
        negated: *negated,
      })
    }
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => Ok(IrExpr::Like {
      expr: Box::new(convert_expr(parsed, *expr)?),
      pattern: Box::new(convert_expr(parsed, *pattern)?),
      escape: match escape {
        Some(escape) => Some(Box::new(convert_expr(parsed, *escape)?)),
        None => None,
      },
      negated: *negated,
      case_insensitive: *case_insensitive,
    }),
    Expr::Cast {
      expr, type_name, ..
    } => {
      let Node::Type(ty) = parsed.arena.node(*type_name) else {
        return Err(unsupported("cast type"));
      };
      Ok(IrExpr::Cast {
        expr: Box::new(convert_expr(parsed, *expr)?),
        to: Box::new(convert_type(parsed, ty)),
        implicit: false,
      })
    }
    Expr::Func {
      name,
      arg_li,
      distinct,
      variadic,
      order_li,
      filter,
      over,
      ..
    } => {
      if *variadic || over.is_some() {
        return Err(unsupported("function modifier"));
      }
      let mut arg_li_out = Vec::with_capacity(arg_li.len());
      for &arg in parsed.arena.list_slice(*arg_li) {
        match parsed.arena.node(arg) {
          Node::Expr(arg) => arg_li_out.push(convert_ast_expr(parsed, arg)?),
          Node::Star(_) => arg_li_out.push(IrExpr::Star),
          _ => {}
        }
      }
      Ok(IrExpr::FuncCall(Box::new(FuncCall {
        name: convert_name(parsed, *name)?,
        arg_li: arg_li_out,
        distinct: *distinct,
        filter: match filter {
          Some(filter) => Some(Box::new(convert_expr(parsed, *filter)?)),
          None => None,
        },
        order_by_li: convert_order_li(parsed, *order_li)?,
        over: None,
      })))
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      let mut out_li = Vec::with_capacity(when_li.len());
      for &when_id in parsed.arena.list_slice(*when_li) {
        let Node::When(when) = parsed.arena.node(when_id) else {
          continue;
        };
        out_li.push(ir::WhenClause {
          when: convert_expr(parsed, when.when)?,
          then: convert_expr(parsed, when.then)?,
        });
      }
      Ok(IrExpr::Case {
        operand: match operand {
          Some(expr) => Some(Box::new(convert_expr(parsed, *expr)?)),
          None => None,
        },
        when_li: out_li,
        else_expr: match else_expr {
          Some(expr) => Some(Box::new(convert_expr(parsed, *expr)?)),
          None => None,
        },
      })
    }
    Expr::Array {
      element_li, query, ..
    } => {
      if query.is_some() {
        return Err(unsupported("ARRAY subquery"));
      }
      let mut elem_li = Vec::with_capacity(element_li.len());
      for &item in parsed.arena.list_slice(*element_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        elem_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::Array { elem_li })
    }
    Expr::Row { element_li, .. } => {
      let mut field_li = Vec::with_capacity(element_li.len());
      for &item in parsed.arena.list_slice(*element_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        field_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::Row { field_li })
    }
    Expr::Subquery { query, .. } => Ok(IrExpr::Subquery(Box::new(convert_stmt_query(
      parsed, *query,
    )?))),
    Expr::InSubquery {
      expr,
      query,
      negated,
      ..
    } => Ok(IrExpr::InSubquery {
      expr: Box::new(convert_expr(parsed, *expr)?),
      query: Box::new(convert_stmt_query(parsed, *query)?),
      negated: *negated,
    }),
    Expr::Exists { query, negated, .. } => Ok(IrExpr::Exists {
      query: Box::new(convert_stmt_query(parsed, *query)?),
      negated: *negated,
    }),
    Expr::Collate { .. } => Err(unsupported("COLLATE")),
    _ => Err(unsupported("expression")),
  }
}

fn convert_column_ref(parsed: &Parsed<'_>, field_li: NodeList) -> ir::Result<IrExpr> {
  let mut part_li = Vec::with_capacity(field_li.len());
  let mut star = false;
  for &id in parsed.arena.list_slice(field_li) {
    match parsed.arena.node(id) {
      Node::Ident(ident) => part_li.push(convert_ident(ident.as_str(), ident.quoted)),
      Node::Star(_) => star = true,
      _ => {}
    }
  }
  if star {
    if part_li.is_empty() {
      return Ok(IrExpr::Star);
    }
    return Ok(IrExpr::QualifiedStar {
      qualifier_li: part_li,
    });
  }
  let Some(name) = part_li.pop() else {
    return Err(unsupported("column reference"));
  };
  Ok(IrExpr::Column {
    qualifier_li: part_li,
    name,
  })
}

fn convert_literal(lit: &Literal<'_>) -> ir::Result<IrExpr> {
  match lit {
    Literal::Bool(value) => Ok(IrExpr::Bool(*value)),
    Literal::Null => Ok(IrExpr::Null),
    Literal::String { value, .. } => Ok(IrExpr::Text(LocalHipStr::from(value.as_str().to_owned()))),
    Literal::Number { text, kind } => {
      let cleaned = text.replace('_', "");
      let (radix, digits) = match cleaned.get(..2) {
        Some("0x") | Some("0X") => (16, &cleaned[2..]),
        Some("0o") | Some("0O") => (8, &cleaned[2..]),
        Some("0b") | Some("0B") => (2, &cleaned[2..]),
        _ => (10, cleaned.as_str()),
      };
      if *kind == NumKind::Float {
        // PostgreSQL and MariaDB treat fractional literals as exact NUMERIC
        // values; keeping the source text avoids any binary float rounding.
        return Ok(IrExpr::Numeric(LocalHipStr::from(cleaned)));
      }
      if let Ok(value) = i128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Int(value));
      }
      if let Ok(value) = u128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Uint(value));
      }
      Err(numeric_literal(text))
    }
  }
}

/// Maps a parsed operator spelling to the shared infix operator.
fn convert_binary_op(op: &str) -> ir::Result<ir::BinaryOp> {
  Ok(match op {
    "+" => BinaryOp::Add,
    "-" => BinaryOp::Sub,
    "*" => BinaryOp::Mul,
    "/" => BinaryOp::Div,
    "%" => BinaryOp::Rem,
    "||" => BinaryOp::Concat,
    "=" => BinaryOp::Eq,
    "<>" | "!=" => BinaryOp::NotEq,
    "<" => BinaryOp::Lt,
    "<=" => BinaryOp::LtEq,
    ">" => BinaryOp::Gt,
    ">=" => BinaryOp::GtEq,
    "AND" | "and" => BinaryOp::And,
    "OR" | "or" => BinaryOp::Or,
    "&" => BinaryOp::BitAnd,
    "|" => BinaryOp::BitOr,
    "#" => BinaryOp::BitXor,
    _ => return Err(unsupported("infix operator")),
  })
}

// --- names ----------------------------------------------------------------

fn convert_ident(text: &str, quoted: bool) -> ir::Ident {
  ir::Ident {
    text: LocalHipStr::from(text.to_owned()),
    quoted,
  }
}

fn convert_ident_li(parsed: &Parsed<'_>, list: NodeList) -> Vec<ir::Ident> {
  let mut out = Vec::with_capacity(list.len());
  for &id in parsed.arena.list_slice(list) {
    if let Node::Ident(ident) = parsed.arena.node(id) {
      out.push(convert_ident(ident.as_str(), ident.quoted));
    }
  }
  out
}

/// Converts an INSERT target column list.
///
/// The parser stores each target as an `Expr::ColumnRef`; a subscripted or
/// field-qualified target cannot be represented by the shared IR.
fn convert_insert_column_li(parsed: &Parsed<'_>, list: NodeList) -> ir::Result<Vec<ir::Ident>> {
  let mut out = Vec::with_capacity(list.len());
  for &id in parsed.arena.list_slice(list) {
    match parsed.arena.node(id) {
      Node::Ident(ident) => out.push(convert_ident(ident.as_str(), ident.quoted)),
      Node::Expr(Expr::ColumnRef { field_li, .. }) => {
        let [part] = parsed.arena.list_slice(*field_li) else {
          return Err(unsupported("INSERT target column"));
        };
        let Node::Ident(ident) = parsed.arena.node(*part) else {
          return Err(unsupported("INSERT target column"));
        };
        out.push(convert_ident(ident.as_str(), ident.quoted));
      }
      _ => return Err(unsupported("INSERT target column")),
    }
  }
  Ok(out)
}

fn convert_name(parsed: &Parsed<'_>, list: NodeList) -> ir::Result<ObjectName> {
  let part_li = convert_ident_li(parsed, list);
  if part_li.is_empty() {
    return Err(unsupported("empty object name"));
  }
  Ok(ObjectName::new(part_li))
}

fn convert_type(parsed: &Parsed<'_>, ty: &AstTypeName) -> ir::TypeName {
  let array_dim = u8::try_from(ty.array_dim).unwrap_or(u8::MAX);
  let sql_type = if array_dim > 0 {
    SqlType::AnyArray
  } else {
    ty.builtin.unwrap_or(SqlType::Text)
  };
  let name = {
    let mut text = String::new();
    for ident in convert_ident_li(parsed, ty.name) {
      if !text.is_empty() {
        text.push(' ');
      }
      text.push_str(ident.as_str());
    }
    (!text.is_empty()).then(|| LocalHipStr::from(text))
  };
  ir::TypeName {
    sql_type,
    name,
    typmod: TypeMod::None,
    array_dim,
  }
}

/// Converts a parsed statement list, retaining only the shared subset.
pub fn parse_ir(sql: &str) -> ir::Result<Vec<IrStmt>> {
  <PgParser as ir::SqlParserSpi>::parse_sql(sql)
}
