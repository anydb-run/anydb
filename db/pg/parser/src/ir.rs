//! PostgreSQL AST to shared IR lowering used by the generic binder.
//!
//! Only the statement subset the shared planner models is converted. Any
//! construct outside that subset returns [`anydb_sql_ir::Error::Unsupported`]
//! instead of silently dropping clauses.

use anydb_base::SqlType;
use anydb_sql_ir as ir;
use anydb_sql_ir::{
  Assignment, Cte, DeleteStmt, FromItem, InsertSource, InsertStmt, IrExpr, IrStmt, JoinKind,
  NullOrder, ObjectName, SelectItem, SelectStmt, SetOpClause, SetOperator, SortDir, UpdateStmt,
};

use crate::{
  DeleteStmt as AstDeleteStmt, Distinct, Expr, ExprAstId, FromItem as AstFromItem, FromKind,
  InsertSource as AstInsertSource, InsertStmt as AstInsertStmt, Join, Limit, Literal, Node, NodeId,
  NodeList, OrderByItem, Parsed, SelectCore, SelectStmt as AstSelectStmt, SelectTarget, SetExpr,
  SetOp, SortDir as AstSortDir, Stmt, StmtId, TypeName as AstTypeName, UpdateStmt as AstUpdateStmt,
  parse,
};

/// PostgreSQL front end implementing the shared parse contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PgParser;

impl ir::SqlParserSpi for PgParser {
  fn parse_sql(sql: &str) -> ir::Result<Vec<IrStmt>> {
    let parsed = parse(sql).map_err(syntax_error)?;
    let mut out = Vec::with_capacity(parsed.stmt_li.len());
    for &stmt_id in &parsed.stmt_li {
      out.push(convert_stmt(&parsed, stmt_id)?);
    }
    if out.is_empty() {
      return Err(ir::Error::EmptyInput);
    }
    Ok(out)
  }
}

/// Converts one parser diagnostic into the shared IR error.
fn syntax_error(err: crate::Error) -> ir::Error {
  ir::Error::Syntax {
    offset: err.pos as usize,
    message: err.message,
  }
}

fn unsupported(what: &'static str) -> ir::Error {
  ir::Error::Unsupported(String::from(what))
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

fn convert_select(parsed: &Parsed<'_>, select: &AstSelectStmt) -> ir::Result<SelectStmt> {
  let with_li = match &select.with {
    Some(with) => {
      let mut out = Vec::with_capacity(with.cte_li.len());
      for &cte_id in parsed.arena.list_slice(with.cte_li) {
        let Node::Cte(cte) = parsed.arena.node(cte_id) else {
          continue;
        };
        out.push(Cte {
          name: convert_ident(cte.name.as_str(), cte.name.quoted),
          column_li: convert_ident_li(parsed, cte.column_li),
          query: Box::new(convert_stmt_select(parsed, cte.query)?),
          materialized: cte.materialized,
        });
      }
      out
    }
    None => Vec::new(),
  };
  let mut body = convert_set_expr(parsed, select.body)?;
  body.with_li = with_li;
  body.order_by_li = convert_order_li(parsed, select.order_li)?;
  body.limit = match select.limit {
    None | Some(Limit::All) => None,
    Some(Limit::Expr(expr)) => Some(convert_expr(parsed, expr)?),
  };
  body.offset = match select.offset {
    Some(expr) => Some(convert_expr(parsed, expr)?),
    None => None,
  };
  if select.fetch.is_some() {
    return Err(unsupported("FETCH clause"));
  }
  if !select.locking_li.is_empty() {
    return Err(unsupported("row locking"));
  }
  Ok(body)
}

fn convert_stmt_select(parsed: &Parsed<'_>, stmt_id: StmtId) -> ir::Result<SelectStmt> {
  let Stmt::Select(select) = parsed.arena.stmt(stmt_id) else {
    return Err(unsupported("non-SELECT CTE body"));
  };
  convert_select(parsed, select)
}

fn convert_set_expr(parsed: &Parsed<'_>, node: NodeId) -> ir::Result<SelectStmt> {
  match parsed.arena.node(node) {
    Node::SetExpr(SetExpr::Select(core)) => convert_core(parsed, core),
    Node::SetExpr(SetExpr::SetOp {
      op,
      all,
      left,
      right,
      ..
    }) => {
      let mut left_select = convert_set_expr(parsed, *left)?;
      if left_select.set_op.is_some() {
        return Err(unsupported("nested set operation"));
      }
      left_select.set_op = Some(SetOpClause {
        op: match op {
          SetOp::Union => SetOperator::Union,
          SetOp::Intersect => SetOperator::Intersect,
          SetOp::Except => SetOperator::Except,
        },
        all: *all,
        query: Box::new(convert_set_expr(parsed, *right)?),
      });
      Ok(left_select)
    }
    Node::SetExpr(SetExpr::Paren { query, .. }) => convert_stmt_select(parsed, *query),
    Node::SetExpr(SetExpr::Values { .. }) => Err(unsupported("VALUES query body")),
    _ => Err(unsupported("set expression")),
  }
}

fn convert_core(parsed: &Parsed<'_>, core: &SelectCore) -> ir::Result<SelectStmt> {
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
  Ok(SelectStmt {
    with_li: Vec::new(),
    distinct: matches!(core.distinct, Distinct::Distinct),
    item_li,
    from_li,
    where_clause: match core.where_clause {
      Some(expr) => Some(convert_expr(parsed, expr)?),
      None => None,
    },
    group_by_li: Vec::new(),
    having: None,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    set_op: None,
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
      query: Box::new(convert_stmt_select(parsed, *stmt_id)?),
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
  if join.natural {
    return Err(unsupported("NATURAL JOIN"));
  }
  let Node::From(left_item) = parsed.arena.node(join.left) else {
    return Err(unsupported("join left input"));
  };
  let Node::From(right_item) = parsed.arena.node(join.right) else {
    return Err(unsupported("join right input"));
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
    on: match join.on {
      Some(expr) => Some(convert_expr(parsed, expr)?),
      None => None,
    },
    using_li: convert_ident_li(parsed, join.using_li),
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
    nulls: match item.nulls {
      NullOrder::Default => None,
      NullOrder::First => Some(NullOrder::First),
      NullOrder::Last => Some(NullOrder::Last),
    },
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
      InsertSource::Query(Box::new(convert_stmt_select(parsed, *stmt_id)?))
    }
    AstInsertSource::DefaultValues => InsertSource::DefaultRow,
  };
  Ok(InsertStmt {
    with_li: Vec::new(),
    table: convert_name(parsed, insert.relation)?,
    alias: insert
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    column_li: convert_ident_li(parsed, insert.column_li),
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
    with_li: Vec::new(),
    table: convert_name(parsed, update.relation)?,
    alias: update
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    set_li,
    from_li: Vec::new(),
    where_clause: match update.where_clause {
      Some(expr) => Some(convert_expr(parsed, expr)?),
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
    with_li: Vec::new(),
    table: convert_name(parsed, delete.relation)?,
    alias: delete
      .alias
      .as_ref()
      .map(|alias| convert_ident(alias.name.as_str(), alias.name.quoted)),
    using_li: Vec::new(),
    where_clause: match delete.where_clause {
      Some(expr) => Some(convert_expr(parsed, expr)?),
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
    Expr::Param { id, .. } => Ok(IrExpr::Parameter(*id)),
    Expr::NamedParam { .. } => Err(unsupported("named parameter")),
    Expr::Unary { op, expr, .. } => Ok(IrExpr::Unary {
      op: match op {
        crate::UnaryOp::Plus => ir::UnaryOp::Plus,
        crate::UnaryOp::Minus => ir::UnaryOp::Minus,
        crate::UnaryOp::Not => ir::UnaryOp::Not,
        crate::UnaryOp::BitNot => ir::UnaryOp::BitNot,
        crate::UnaryOp::Other(_) => return Err(unsupported("prefix operator")),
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
        ir::BinaryOp::IsNotDistinctFrom
      } else {
        ir::BinaryOp::IsDistinctFrom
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
    } => {
      if *symmetric {
        return Err(unsupported("BETWEEN SYMMETRIC"));
      }
      Ok(IrExpr::Between {
        expr: Box::new(convert_expr(parsed, *expr)?),
        low: Box::new(convert_expr(parsed, *low)?),
        high: Box::new(convert_expr(parsed, *high)?),
        negated: *negated,
      })
    }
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
    } => {
      if escape.is_some() {
        return Err(unsupported("LIKE ESCAPE"));
      }
      if *case_insensitive {
        return Err(unsupported("ILIKE"));
      }
      Ok(IrExpr::Binary {
        op: if *negated {
          ir::BinaryOp::NotLike
        } else {
          ir::BinaryOp::Like
        },
        left: Box::new(convert_expr(parsed, *expr)?),
        right: Box::new(convert_expr(parsed, *pattern)?),
      })
    }
    Expr::Cast {
      expr, type_name, ..
    } => {
      let Node::Type(ty) = parsed.arena.node(*type_name) else {
        return Err(unsupported("cast type"));
      };
      Ok(IrExpr::Cast {
        expr: Box::new(convert_expr(parsed, *expr)?),
        to: convert_type(parsed, ty),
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
      if *variadic || !order_li.is_empty() || filter.is_some() || over.is_some() {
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
      Ok(IrExpr::FuncCall {
        name: convert_name(parsed, *name)?,
        arg_li: arg_li_out,
        distinct: *distinct,
      })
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
    Expr::Subquery { query, .. } => Ok(IrExpr::Subquery(Box::new(convert_stmt_select(
      parsed, *query,
    )?))),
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
    Literal::String { value, .. } => Ok(IrExpr::Text(value.as_str().to_owned())),
    Literal::Number { text, kind } => {
      let cleaned = text.replace('_', "");
      let (radix, digits) = match cleaned.get(..2) {
        Some("0x") | Some("0X") => (16, &cleaned[2..]),
        Some("0o") | Some("0O") => (8, &cleaned[2..]),
        Some("0b") | Some("0B") => (2, &cleaned[2..]),
        _ => (10, cleaned.as_str()),
      };
      if *kind == crate::NumKind::Float {
        return cleaned
          .parse::<f64>()
          .map(IrExpr::Float)
          .map_err(|_| ir::Error::InvalidIdent(String::from("bad float literal")));
      }
      if let Ok(value) = i128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Int(value));
      }
      if let Ok(value) = u128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Uint(value));
      }
      Err(ir::Error::InvalidIdent(String::from("bad numeric literal")))
    }
  }
}

/// Maps a parsed operator spelling to the shared infix operator.
fn convert_binary_op(op: &str) -> ir::Result<ir::BinaryOp> {
  Ok(match op {
    "+" => ir::BinaryOp::Add,
    "-" => ir::BinaryOp::Sub,
    "*" => ir::BinaryOp::Mul,
    "/" => ir::BinaryOp::Div,
    "%" => ir::BinaryOp::Rem,
    "||" => ir::BinaryOp::Concat,
    "=" => ir::BinaryOp::Eq,
    "<>" | "!=" => ir::BinaryOp::NotEq,
    "<" => ir::BinaryOp::Lt,
    "<=" => ir::BinaryOp::LtEq,
    ">" => ir::BinaryOp::Gt,
    ">=" => ir::BinaryOp::GtEq,
    "AND" | "and" => ir::BinaryOp::And,
    "OR" | "or" => ir::BinaryOp::Or,
    "&" => ir::BinaryOp::BitAnd,
    "|" => ir::BinaryOp::BitOr,
    "#" => ir::BinaryOp::BitXor,
    _ => return Err(unsupported("infix operator")),
  })
}

// --- names ----------------------------------------------------------------

fn convert_ident(text: &str, quoted: bool) -> ir::Ident {
  ir::Ident {
    text: String::from(text),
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

fn convert_name(parsed: &Parsed<'_>, list: NodeList) -> ir::Result<ObjectName> {
  let part_li = convert_ident_li(parsed, list);
  if part_li.is_empty() {
    return Err(unsupported("empty object name"));
  }
  Ok(ObjectName::new(part_li))
}

fn convert_type(parsed: &Parsed<'_>, ty: &AstTypeName) -> ir::TypeName {
  let sql_type = if ty.array_dim > 0 {
    SqlType::AnyArray
  } else {
    ty.builtin.unwrap_or(SqlType::Text)
  };
  let mut name = String::new();
  for ident in convert_ident_li(parsed, ty.name) {
    if !name.is_empty() {
      name.push(' ');
    }
    name.push_str(ident.as_str());
  }
  if ty.array_dim > 0 {
    for _ in 0..ty.array_dim {
      name.push_str("[]");
    }
  }
  ir::TypeName {
    sql_type,
    name: (!name.is_empty()).then_some(name),
    typmod: None,
  }
}

/// Converts a parsed statement list, retaining only the shared subset.
pub fn parse_ir(sql: &str) -> ir::Result<Vec<IrStmt>> {
  <PgParser as ir::SqlParserSpi>::parse_sql(sql)
}
