//! Compile-time SQL rendering for statements embedded in a routine body.
//!
//! The shared IR has no printer because the planner consumes the tree
//! directly. A routine statement must instead reach the host through the
//! [`anydb_sql_vm::SqlSource`] seam, so this module renders the executable
//! statements once while the routine is compiled. It never parses text back.

use anydb_sql_ir::{
  Assignment, BinaryOp, ConflictAction, ConflictTarget, DeleteStmt, FromItem, InsertSource,
  InsertStmt, IrExpr, IrStmt, JoinCondition, JoinKind, ObjectName, QueryStmt, SelectCore, SetExpr,
  SetOpKind, SortDir, UnaryOp, UpdateStmt, WhenClause,
};

use crate::{Error, Result};

/// Renders one executable statement as MariaDB SQL text.
pub(crate) fn render_stmt(stmt: &IrStmt) -> Result<String> {
  let mut out = String::new();
  match stmt {
    IrStmt::Select(query) => render_query(&mut out, query)?,
    IrStmt::Insert(insert) => render_insert(&mut out, insert)?,
    IrStmt::Update(update) => render_update(&mut out, update)?,
    IrStmt::Delete(delete) => render_delete(&mut out, delete)?,
    _ => return Err(Error::Unsupported("statement outside DML")),
  }
  Ok(out)
}

/// Renders a `CALL` of a stored procedure.
pub(crate) fn render_call(name: &ObjectName, arg_li: &[IrExpr]) -> Result<String> {
  let mut out = String::from("CALL ");
  render_name(&mut out, name);
  out.push('(');
  render_expr_li(&mut out, arg_li)?;
  out.push(')');
  Ok(out)
}

fn render_query(out: &mut String, query: &QueryStmt) -> Result<()> {
  if let Some(with) = &query.with {
    out.push_str("WITH ");
    if with.recursive {
      out.push_str("RECURSIVE ");
    }
    for (index, cte) in with.cte_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      out.push_str(cte.name.as_str());
      if !cte.column_li.is_empty() {
        out.push('(');
        for (pos, name) in cte.column_li.iter().enumerate() {
          if pos != 0 {
            out.push_str(", ");
          }
          out.push_str(name.as_str());
        }
        out.push(')');
      }
      out.push_str(" AS (");
      let body = match cte.query.as_ref() {
        IrStmt::Select(inner) => inner,
        _ => return Err(Error::Unsupported("CTE body")),
      };
      render_query(out, body)?;
      out.push(')');
    }
    out.push(' ');
  }
  render_set_expr(out, &query.body)?;
  if !query.order_by_li.is_empty() {
    out.push_str(" ORDER BY ");
    for (index, item) in query.order_by_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      render_expr(out, &item.expr)?;
      match item.direction {
        SortDir::Asc => out.push_str(" ASC"),
        SortDir::Desc => out.push_str(" DESC"),
        SortDir::Default => {}
      }
    }
  }
  if let Some(limit) = &query.limit {
    out.push_str(" LIMIT ");
    render_expr(out, limit)?;
  }
  if let Some(offset) = &query.offset {
    out.push_str(" OFFSET ");
    render_expr(out, offset)?;
  }
  Ok(())
}

fn render_set_expr(out: &mut String, body: &SetExpr) -> Result<()> {
  match body {
    SetExpr::Select(core) => render_select_core(out, core),
    SetExpr::SetOp {
      op,
      all,
      left,
      right,
    } => {
      render_set_expr(out, left)?;
      out.push(' ');
      out.push_str(match op {
        SetOpKind::Union => "UNION",
        SetOpKind::Except => "EXCEPT",
        SetOpKind::Intersect => "INTERSECT",
      });
      if *all {
        out.push_str(" ALL");
      }
      out.push(' ');
      render_set_expr(out, right)
    }
    SetExpr::Values(row_li) => {
      out.push_str("VALUES ");
      for (index, row) in row_li.iter().enumerate() {
        if index != 0 {
          out.push_str(", ");
        }
        out.push('(');
        render_expr_li(out, row)?;
        out.push(')');
      }
      Ok(())
    }
  }
}

fn render_select_core(out: &mut String, core: &SelectCore) -> Result<()> {
  out.push_str("SELECT ");
  if core.distinct {
    out.push_str("DISTINCT ");
  }
  if core.item_li.is_empty() {
    out.push('*');
  } else {
    for (index, item) in core.item_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      render_expr(out, &item.expr)?;
      if let Some(alias) = &item.alias {
        out.push_str(" AS ");
        out.push_str(alias.as_str());
      }
    }
  }
  if !core.from_li.is_empty() {
    out.push_str(" FROM ");
    for (index, item) in core.from_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      render_from(out, item)?;
    }
  }
  if let Some(predicate) = &core.where_clause {
    out.push_str(" WHERE ");
    render_expr(out, predicate)?;
  }
  if !core.group_by_li.is_empty() {
    out.push_str(" GROUP BY ");
    render_expr_li(out, &core.group_by_li)?;
  }
  if let Some(having) = &core.having {
    out.push_str(" HAVING ");
    render_expr(out, having)?;
  }
  Ok(())
}

fn render_from(out: &mut String, item: &FromItem) -> Result<()> {
  match item {
    FromItem::Table { name, alias } => {
      render_name(out, name);
      if let Some(alias) = alias {
        out.push_str(" AS ");
        out.push_str(alias.as_str());
      }
      Ok(())
    }
    FromItem::Subquery { query, alias } => {
      out.push('(');
      render_query(out, query)?;
      out.push(')');
      if let Some(alias) = alias {
        out.push_str(" AS ");
        out.push_str(alias.as_str());
      }
      Ok(())
    }
    FromItem::FuncCall {
      name,
      arg_li,
      alias,
    } => {
      render_name(out, name);
      out.push('(');
      render_expr_li(out, arg_li)?;
      out.push(')');
      if let Some(alias) = alias {
        out.push_str(" AS ");
        out.push_str(alias.as_str());
      }
      Ok(())
    }
    FromItem::Join {
      kind,
      left,
      right,
      condition,
    } => {
      render_from(out, left)?;
      out.push(' ');
      out.push_str(match kind {
        JoinKind::Inner => "JOIN",
        JoinKind::Left => "LEFT JOIN",
        JoinKind::Right => "RIGHT JOIN",
        JoinKind::Full => "FULL JOIN",
        JoinKind::Cross => "CROSS JOIN",
      });
      out.push(' ');
      render_from(out, right)?;
      match condition {
        JoinCondition::On(expr) => {
          out.push_str(" ON ");
          render_expr(out, expr)?;
        }
        JoinCondition::Using(name_li) => {
          out.push_str(" USING (");
          for (index, name) in name_li.iter().enumerate() {
            if index != 0 {
              out.push_str(", ");
            }
            out.push_str(name.as_str());
          }
          out.push(')');
        }
        JoinCondition::None | JoinCondition::Natural => {}
      }
      Ok(())
    }
  }
}

fn render_insert(out: &mut String, insert: &InsertStmt) -> Result<()> {
  out.push_str("INSERT INTO ");
  render_name(out, &insert.table);
  if !insert.column_li.is_empty() {
    out.push_str(" (");
    for (index, name) in insert.column_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      out.push_str(name.as_str());
    }
    out.push(')');
  }
  out.push(' ');
  match &insert.source {
    InsertSource::RowList(row_li) => {
      out.push_str("VALUES ");
      for (index, row) in row_li.iter().enumerate() {
        if index != 0 {
          out.push_str(", ");
        }
        out.push('(');
        render_expr_li(out, row)?;
        out.push(')');
      }
    }
    InsertSource::Query(query) => render_query(out, query)?,
    InsertSource::DefaultRow => out.push_str("() VALUES ()"),
  }
  if let Some(conflict) = &insert.on_conflict {
    out.push_str(" ON DUPLICATE KEY UPDATE ");
    match &conflict.target {
      ConflictTarget::Any => {}
      ConflictTarget::ColumnList { column_li, .. } => {
        for (index, name) in column_li.iter().enumerate() {
          if index != 0 {
            out.push_str(", ");
          }
          out.push_str(name.as_str());
          out.push_str(" = VALUES(");
          out.push_str(name.as_str());
          out.push(')');
        }
        return Ok(());
      }
      ConflictTarget::Constraint(name) => out.push_str(name.as_str()),
    }
    match &conflict.action {
      ConflictAction::DoNothing => out.push_str("id = id"),
      ConflictAction::DoUpdate { set_li, .. } => render_assignment_li(out, set_li)?,
    }
  }
  Ok(())
}

fn render_update(out: &mut String, update: &UpdateStmt) -> Result<()> {
  out.push_str("UPDATE ");
  render_name(out, &update.table);
  out.push_str(" SET ");
  render_assignment_li(out, &update.set_li)?;
  if !update.from_li.is_empty() {
    out.push_str(" FROM ");
    for (index, item) in update.from_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      render_from(out, item)?;
    }
  }
  if let Some(predicate) = &update.where_clause {
    out.push_str(" WHERE ");
    render_expr(out, predicate)?;
  }
  Ok(())
}

fn render_delete(out: &mut String, delete: &DeleteStmt) -> Result<()> {
  out.push_str("DELETE FROM ");
  render_name(out, &delete.table);
  if !delete.using_li.is_empty() {
    out.push_str(" USING ");
    for (index, item) in delete.using_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      render_from(out, item)?;
    }
  }
  if let Some(predicate) = &delete.where_clause {
    out.push_str(" WHERE ");
    render_expr(out, predicate)?;
  }
  Ok(())
}

fn render_assignment_li(out: &mut String, set_li: &[Assignment]) -> Result<()> {
  for (index, assignment) in set_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    out.push_str(assignment.target.as_str());
    out.push_str(" = ");
    render_expr(out, &assignment.value)?;
  }
  Ok(())
}

fn render_name(out: &mut String, name: &ObjectName) {
  for (index, part) in name.part_li.iter().enumerate() {
    if index != 0 {
      out.push('.');
    }
    out.push_str(part.as_str());
  }
}

fn render_expr_li(out: &mut String, expr_li: &[IrExpr]) -> Result<()> {
  for (index, expr) in expr_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    render_expr(out, expr)?;
  }
  Ok(())
}

/// Renders one scalar expression.
pub(crate) fn render_expr(out: &mut String, expr: &IrExpr) -> Result<()> {
  match expr {
    IrExpr::Null => out.push_str("NULL"),
    IrExpr::Bool(true) => out.push_str("TRUE"),
    IrExpr::Bool(false) => out.push_str("FALSE"),
    IrExpr::Int(value) => out.push_str(&value.to_string()),
    IrExpr::Uint(value) => out.push_str(&value.to_string()),
    IrExpr::Float(value) => out.push_str(&value.to_string()),
    IrExpr::Numeric(text) | IrExpr::Text(text) => render_text(out, text.as_str()),
    IrExpr::Column { qualifier_li, name } => {
      for part in qualifier_li {
        out.push_str(part.as_str());
        out.push('.');
      }
      out.push_str(name.as_str());
    }
    IrExpr::Param(_) => out.push('?'),
    IrExpr::Unary { op, expr } => {
      out.push_str(match op {
        UnaryOp::Plus => "+",
        UnaryOp::Minus => "-",
        UnaryOp::Not => "NOT ",
        UnaryOp::BitNot => "~",
      });
      render_expr(out, expr)?;
    }
    IrExpr::Binary { op, left, right } => {
      if *op == BinaryOp::Concat {
        out.push_str("CONCAT(");
        render_expr(out, left)?;
        out.push_str(", ");
        render_expr(out, right)?;
        out.push(')');
      } else {
        out.push('(');
        render_expr(out, left)?;
        out.push(' ');
        out.push_str(binary_symbol(*op));
        out.push(' ');
        render_expr(out, right)?;
        out.push(')');
      }
    }
    IrExpr::FuncCall(call) => {
      render_name(out, &call.name);
      out.push('(');
      if call.distinct {
        out.push_str("DISTINCT ");
      }
      render_expr_li(out, &call.arg_li)?;
      out.push(')');
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      negated,
      case_insensitive,
    } => {
      render_expr(out, expr)?;
      out.push_str(if *negated { " NOT" } else { "" });
      out.push_str(if *case_insensitive {
        " ILIKE "
      } else {
        " LIKE "
      });
      render_expr(out, pattern)?;
      if let Some(escape) = escape {
        out.push_str(" ESCAPE ");
        render_expr(out, escape)?;
      }
    }
    IrExpr::Cast { expr, to, implicit } => {
      if *implicit {
        render_expr(out, expr)?;
      } else {
        out.push_str("CAST(");
        render_expr(out, expr)?;
        out.push_str(" AS ");
        out.push_str(to.name.as_ref().map_or("", |name| name.as_str()));
        out.push(')');
      }
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      out.push_str("CASE");
      if let Some(operand) = operand {
        out.push(' ');
        render_expr(out, operand)?;
      }
      for WhenClause { when, then } in when_li {
        out.push_str(" WHEN ");
        render_expr(out, when)?;
        out.push_str(" THEN ");
        render_expr(out, then)?;
      }
      if let Some(else_expr) = else_expr {
        out.push_str(" ELSE ");
        render_expr(out, else_expr)?;
      }
      out.push_str(" END");
    }
    IrExpr::IsNull { expr, negated } => {
      render_expr(out, expr)?;
      out.push_str(if *negated { " IS NOT NULL" } else { " IS NULL" });
    }
    IrExpr::Between {
      expr,
      low,
      high,
      negated,
      ..
    } => {
      render_expr(out, expr)?;
      out.push_str(if *negated {
        " NOT BETWEEN "
      } else {
        " BETWEEN "
      });
      render_expr(out, low)?;
      out.push_str(" AND ");
      render_expr(out, high)?;
    }
    IrExpr::InList {
      expr,
      item_li,
      negated,
    } => {
      render_expr(out, expr)?;
      out.push_str(if *negated { " NOT IN (" } else { " IN (" });
      render_expr_li(out, item_li)?;
      out.push(')');
    }
    IrExpr::InSubquery {
      expr,
      query,
      negated,
    } => {
      render_expr(out, expr)?;
      out.push_str(if *negated { " NOT IN (" } else { " IN (" });
      render_query(out, query)?;
      out.push(')');
    }
    IrExpr::Exists { query, negated } => {
      if *negated {
        out.push_str("NOT ");
      }
      out.push_str("EXISTS (");
      render_query(out, query)?;
      out.push(')');
    }
    IrExpr::Row { field_li } => {
      out.push('(');
      render_expr_li(out, field_li)?;
      out.push(')');
    }
    IrExpr::Subquery(query) => {
      out.push('(');
      render_query(out, query)?;
      out.push(')');
    }
    IrExpr::Star => out.push('*'),
    IrExpr::QualifiedStar { qualifier_li } => {
      for part in qualifier_li {
        out.push_str(part.as_str());
        out.push('.');
      }
      out.push('*');
    }
    IrExpr::UserVar(name) => {
      out.push('@');
      out.push_str(name.as_str());
    }
    _ => return Err(Error::Unsupported("expression in embedded SQL")),
  }
  Ok(())
}

fn render_text(out: &mut String, text: &str) {
  out.push('\'');
  for ch in text.chars() {
    if ch == '\'' {
      out.push('\'');
    }
    out.push(ch);
  }
  out.push('\'');
}

fn binary_symbol(op: BinaryOp) -> &'static str {
  match op {
    BinaryOp::Add => "+",
    BinaryOp::Sub => "-",
    BinaryOp::Mul => "*",
    BinaryOp::Div => "/",
    BinaryOp::Rem => "%",
    BinaryOp::Concat => "||",
    BinaryOp::Eq => "=",
    BinaryOp::NotEq => "<>",
    BinaryOp::Lt => "<",
    BinaryOp::LtEq => "<=",
    BinaryOp::Gt => ">",
    BinaryOp::GtEq => ">=",
    BinaryOp::And => "AND",
    BinaryOp::Or => "OR",
    BinaryOp::BitAnd => "&",
    BinaryOp::BitOr => "|",
    BinaryOp::BitXor => "^",
    BinaryOp::IsDistinctFrom => "IS NOT",
    BinaryOp::IsNotDistinctFrom => "IS",
  }
}
