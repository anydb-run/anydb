use core::mem;

use super::*;
use crate::{
  ddl::{DdlAction, PsmBlock, PsmStmt},
  stmt::{FromItem, IrStmt, QueryStmt, SetExpr},
};

enum IrDropItem {
  Expr(IrExpr),
  Query(QueryStmt),
  SetExpr(SetExpr),
  FromItem(FromItem),
  Stmt(IrStmt),
  Window(WindowSpec),
  PsmBlock(PsmBlock),
  PsmStmt(PsmStmt),
}

impl Drop for IrExpr {
  fn drop(&mut self) {
    if is_trivial_expr(self) {
      return;
    }
    let mut stack = Vec::new();
    drain_expr(self, &mut stack);
    while let Some(item) = stack.pop() {
      match item {
        IrDropItem::Expr(mut expr) => drain_expr(&mut expr, &mut stack),
        IrDropItem::Query(query) => drain_query(query, &mut stack),
        IrDropItem::SetExpr(set_expr) => drain_set_expr(set_expr, &mut stack),
        IrDropItem::FromItem(from) => drain_from_item(from, &mut stack),
        IrDropItem::Stmt(stmt) => drain_stmt(stmt, &mut stack),
        IrDropItem::Window(spec) => drain_window(spec, &mut stack),
        IrDropItem::PsmBlock(block) => drain_psm_block(block, &mut stack),
        IrDropItem::PsmStmt(stmt) => drain_psm_stmt(stmt, &mut stack),
      }
    }
  }
}

fn empty_query() -> QueryStmt {
  QueryStmt {
    with: None,
    body: SetExpr::Values(Vec::new()),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }
}

fn is_empty_query(query: &QueryStmt) -> bool {
  query.with.is_none()
    && matches!(&query.body, SetExpr::Values(row_li) if row_li.is_empty())
    && query.hierarchy.is_none()
    && query.order_by_li.is_empty()
    && query.limit.is_none()
    && query.offset.is_none()
    && query.locking_li.is_empty()
}

fn is_trivial_expr(expr: &IrExpr) -> bool {
  match expr {
    IrExpr::Null
    | IrExpr::Bool(_)
    | IrExpr::Int(_)
    | IrExpr::Uint(_)
    | IrExpr::Float(_)
    | IrExpr::Numeric(_)
    | IrExpr::Text(_)
    | IrExpr::Bytea(_)
    | IrExpr::Column { .. }
    | IrExpr::Param(_)
    | IrExpr::Star
    | IrExpr::QualifiedStar { .. }
    | IrExpr::SystemVar { .. }
    | IrExpr::UserVar(_) => true,
    IrExpr::Unary { expr, .. }
    | IrExpr::IsNull { expr, .. }
    | IrExpr::Cast { expr, .. }
    | IrExpr::Prior { expr }
    | IrExpr::OuterMark { expr } => matches!(**expr, IrExpr::Null),
    IrExpr::Binary { left, right, .. } => {
      matches!(**left, IrExpr::Null) && matches!(**right, IrExpr::Null)
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => matches!(**expr, IrExpr::Null) && matches!(**pattern, IrExpr::Null) && escape.is_none(),
    IrExpr::Between {
      expr, low, high, ..
    } => {
      matches!(**expr, IrExpr::Null)
        && matches!(**low, IrExpr::Null)
        && matches!(**high, IrExpr::Null)
    }
    IrExpr::InList { expr, item_li, .. } => matches!(**expr, IrExpr::Null) && item_li.is_empty(),
    IrExpr::Array { elem_li } => elem_li.is_empty(),
    IrExpr::Row { field_li } => field_li.is_empty(),
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => operand.is_none() && when_li.is_empty() && else_expr.is_none(),
    IrExpr::FuncCall(call) => {
      call.arg_li.is_empty()
        && call.filter.is_none()
        && call.order_by_li.is_empty()
        && call.over.is_none()
    }
    IrExpr::Subquery(query) | IrExpr::Exists { query, .. } => is_empty_query(query),
    IrExpr::InSubquery { expr, query, .. } => {
      matches!(**expr, IrExpr::Null) && is_empty_query(query)
    }
  }
}

fn push_boxed_expr(box_expr: &mut IrExpr, stack: &mut Vec<IrDropItem>) {
  if !matches!(box_expr, IrExpr::Null) {
    stack.push(IrDropItem::Expr(mem::replace(box_expr, IrExpr::Null)));
  }
}

fn drain_expr(expr: &mut IrExpr, stack: &mut Vec<IrDropItem>) {
  match expr {
    IrExpr::Null
    | IrExpr::Bool(_)
    | IrExpr::Int(_)
    | IrExpr::Uint(_)
    | IrExpr::Float(_)
    | IrExpr::Numeric(_)
    | IrExpr::Text(_)
    | IrExpr::Bytea(_)
    | IrExpr::Column { .. }
    | IrExpr::Param(_)
    | IrExpr::Star
    | IrExpr::QualifiedStar { .. }
    | IrExpr::SystemVar { .. }
    | IrExpr::UserVar(_) => {}
    IrExpr::Unary { expr, .. }
    | IrExpr::IsNull { expr, .. }
    | IrExpr::Cast { expr, .. }
    | IrExpr::Prior { expr }
    | IrExpr::OuterMark { expr } => {
      push_boxed_expr(expr.as_mut(), stack);
    }
    IrExpr::Binary { left, right, .. } => {
      push_boxed_expr(right.as_mut(), stack);
      push_boxed_expr(left.as_mut(), stack);
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      if let Some(esc) = escape.take() {
        stack.push(IrDropItem::Expr(*esc));
      }
      push_boxed_expr(pattern.as_mut(), stack);
      push_boxed_expr(expr.as_mut(), stack);
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      push_boxed_expr(high.as_mut(), stack);
      push_boxed_expr(low.as_mut(), stack);
      push_boxed_expr(expr.as_mut(), stack);
    }
    IrExpr::InList { expr, item_li, .. } => {
      for item in mem::take(item_li) {
        stack.push(IrDropItem::Expr(item));
      }
      push_boxed_expr(expr.as_mut(), stack);
    }
    IrExpr::Array { elem_li } => {
      for elem in mem::take(elem_li) {
        stack.push(IrDropItem::Expr(elem));
      }
    }
    IrExpr::Row { field_li } => {
      for field in mem::take(field_li) {
        stack.push(IrDropItem::Expr(field));
      }
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(else_expr) = else_expr.take() {
        stack.push(IrDropItem::Expr(*else_expr));
      }
      for clause in mem::take(when_li) {
        stack.push(IrDropItem::Expr(clause.then));
        stack.push(IrDropItem::Expr(clause.when));
      }
      if let Some(operand) = operand.take() {
        stack.push(IrDropItem::Expr(*operand));
      }
    }
    IrExpr::FuncCall(call) => {
      for arg in mem::take(&mut call.arg_li) {
        stack.push(IrDropItem::Expr(arg));
      }
      if let Some(filter) = call.filter.take() {
        stack.push(IrDropItem::Expr(*filter));
      }
      for item in mem::take(&mut call.order_by_li) {
        stack.push(IrDropItem::Expr(item.expr));
      }
      if let Some(over) = call.over.take() {
        stack.push(IrDropItem::Window(*over));
      }
    }
    IrExpr::Subquery(query) | IrExpr::Exists { query, .. } => {
      if !is_empty_query(query) {
        stack.push(IrDropItem::Query(mem::replace(
          query.as_mut(),
          empty_query(),
        )));
      }
    }
    IrExpr::InSubquery { expr, query, .. } => {
      if !is_empty_query(query) {
        stack.push(IrDropItem::Query(mem::replace(
          query.as_mut(),
          empty_query(),
        )));
      }
      push_boxed_expr(expr.as_mut(), stack);
    }
  }
}

fn drain_window(spec: WindowSpec, stack: &mut Vec<IrDropItem>) {
  for expr in spec.partition_by_li {
    stack.push(IrDropItem::Expr(expr));
  }
  for item in spec.order_by_li {
    stack.push(IrDropItem::Expr(item.expr));
  }
  if let Some(WindowFrameBound::Preceding(expr) | WindowFrameBound::Following(expr)) = spec.start {
    stack.push(IrDropItem::Expr(*expr));
  }
  if let Some(WindowFrameBound::Preceding(expr) | WindowFrameBound::Following(expr)) = spec.end {
    stack.push(IrDropItem::Expr(*expr));
  }
}

fn drain_query(query: QueryStmt, stack: &mut Vec<IrDropItem>) {
  if let Some(with) = query.with {
    for cte in with.cte_li {
      stack.push(IrDropItem::Stmt(*cte.query));
    }
  }
  stack.push(IrDropItem::SetExpr(query.body));
  if let Some(hier) = query.hierarchy {
    let HierarchyQuery {
      start_with,
      connect_by,
      ..
    } = *hier;
    if let Some(start) = start_with {
      stack.push(IrDropItem::Expr(*start));
    }
    stack.push(IrDropItem::Expr(*connect_by));
  }
  for item in query.order_by_li {
    stack.push(IrDropItem::Expr(item.expr));
  }
  if let Some(limit) = query.limit {
    stack.push(IrDropItem::Expr(*limit));
  }
  if let Some(offset) = query.offset {
    stack.push(IrDropItem::Expr(*offset));
  }
}

fn drain_set_expr(set_expr: SetExpr, stack: &mut Vec<IrDropItem>) {
  match set_expr {
    SetExpr::Select(core) => {
      for item in core.item_li {
        stack.push(IrDropItem::Expr(item.expr));
      }
      for from in core.from_li {
        stack.push(IrDropItem::FromItem(from));
      }
      if let Some(where_clause) = core.where_clause {
        stack.push(IrDropItem::Expr(*where_clause));
      }
      for expr in core.group_by_li {
        stack.push(IrDropItem::Expr(expr));
      }
      if let Some(having) = core.having {
        stack.push(IrDropItem::Expr(*having));
      }
    }
    SetExpr::SetOp { left, right, .. } => {
      stack.push(IrDropItem::SetExpr(*right));
      stack.push(IrDropItem::SetExpr(*left));
    }
    SetExpr::Values(row_li) => {
      for row in row_li {
        for expr in row {
          stack.push(IrDropItem::Expr(expr));
        }
      }
    }
  }
}

fn drain_from_item(from: FromItem, stack: &mut Vec<IrDropItem>) {
  match from {
    FromItem::Table { .. } => {}
    FromItem::Subquery { query, .. } => stack.push(IrDropItem::Query(*query)),
    FromItem::FuncCall { arg_li, .. } => {
      for arg in arg_li {
        stack.push(IrDropItem::Expr(arg));
      }
    }
    FromItem::Join {
      left,
      right,
      condition,
      ..
    } => {
      stack.push(IrDropItem::FromItem(*right));
      stack.push(IrDropItem::FromItem(*left));
      if let JoinCondition::On(expr) = condition {
        stack.push(IrDropItem::Expr(*expr));
      }
    }
  }
}

fn drain_stmt(stmt: IrStmt, stack: &mut Vec<IrDropItem>) {
  match stmt {
    IrStmt::Select(query) => stack.push(IrDropItem::Query(*query)),
    IrStmt::Insert(insert) => {
      if let Some(with) = insert.with {
        for cte in with.cte_li {
          stack.push(IrDropItem::Stmt(*cte.query));
        }
      }
      match insert.source {
        InsertSource::RowList(row_li) => {
          for row in row_li {
            for expr in row {
              stack.push(IrDropItem::Expr(expr));
            }
          }
        }
        InsertSource::Query(query) => stack.push(IrDropItem::Query(*query)),
        InsertSource::DefaultRow => {}
      }
      if let Some(conflict) = insert.on_conflict {
        if let ConflictTarget::ColumnList {
          where_clause: Some(expr),
          ..
        } = conflict.target
        {
          stack.push(IrDropItem::Expr(*expr));
        }
        if let ConflictAction::DoUpdate {
          set_li,
          where_clause,
        } = conflict.action
        {
          for assign in set_li {
            stack.push(IrDropItem::Expr(assign.value));
          }
          if let Some(expr) = where_clause {
            stack.push(IrDropItem::Expr(*expr));
          }
        }
      }
      for item in insert.returning_li {
        stack.push(IrDropItem::Expr(item.expr));
      }
    }
    IrStmt::Update(update) => {
      if let Some(with) = update.with {
        for cte in with.cte_li {
          stack.push(IrDropItem::Stmt(*cte.query));
        }
      }
      for assign in update.set_li {
        stack.push(IrDropItem::Expr(assign.value));
      }
      for from in update.from_li {
        stack.push(IrDropItem::FromItem(from));
      }
      if let Some(where_clause) = update.where_clause {
        stack.push(IrDropItem::Expr(*where_clause));
      }
      for item in update.returning_li {
        stack.push(IrDropItem::Expr(item.expr));
      }
    }
    IrStmt::Delete(delete) => {
      if let Some(with) = delete.with {
        for cte in with.cte_li {
          stack.push(IrDropItem::Stmt(*cte.query));
        }
      }
      for from in delete.using_li {
        stack.push(IrDropItem::FromItem(from));
      }
      if let Some(where_clause) = delete.where_clause {
        stack.push(IrDropItem::Expr(*where_clause));
      }
      for item in delete.returning_li {
        stack.push(IrDropItem::Expr(item.expr));
      }
    }
    IrStmt::Merge(merge) => {
      if let Some(with) = merge.with {
        for cte in with.cte_li {
          stack.push(IrDropItem::Stmt(*cte.query));
        }
      }
      if let MergeSource::Subquery { query, .. } = merge.source {
        stack.push(IrDropItem::Query(*query));
      }
      stack.push(IrDropItem::Expr(merge.on));
      for when in merge.when_li {
        if let Some(cond) = when.condition {
          stack.push(IrDropItem::Expr(*cond));
        }
        match when.action {
          MergeAction::Update {
            set_li,
            delete_where,
          } => {
            for assign in set_li {
              stack.push(IrDropItem::Expr(assign.value));
            }
            if let Some(expr) = delete_where {
              stack.push(IrDropItem::Expr(*expr));
            }
          }
          MergeAction::Insert { value_li, .. } => {
            for expr in value_li {
              stack.push(IrDropItem::Expr(expr));
            }
          }
          MergeAction::Delete | MergeAction::DoNothing => {}
        }
      }
      for item in merge.returning_li {
        stack.push(IrDropItem::Expr(item.expr));
      }
    }
    IrStmt::Ddl(ddl) => match ddl.action {
      DdlAction::CreateTable { def, .. } => {
        for col in def.column_li {
          if let Some(default) = col.default {
            stack.push(IrDropItem::Expr(default));
          }
        }
        for constraint in def.constraint_li {
          if let ConstraintKind::Check(expr) = constraint.kind {
            stack.push(IrDropItem::Expr(expr));
          }
        }
      }
      DdlAction::AlterTable { action_li, .. } => {
        for action in action_li {
          match action {
            AlterTableAction::AddColumn(col) => {
              if let Some(default) = col.default {
                stack.push(IrDropItem::Expr(default));
              }
            }
            AlterTableAction::SetDefault { value, .. } => {
              stack.push(IrDropItem::Expr(value));
            }
            AlterTableAction::AddConstraint(constraint) => {
              if let ConstraintKind::Check(expr) = constraint.kind {
                stack.push(IrDropItem::Expr(expr));
              }
            }
            _ => {}
          }
        }
      }
      DdlAction::CreateIndex { def, .. } => {
        for col in def.column_li {
          stack.push(IrDropItem::Expr(col.expr));
        }
      }
      DdlAction::CreateView { def, .. } => {
        stack.push(IrDropItem::Query(*def.query));
      }
      _ => {}
    },
    IrStmt::Show(show) => {
      if let Some(expr) = show.where_clause {
        stack.push(IrDropItem::Expr(*expr));
      }
    }
    IrStmt::Set(set) => {
      for assign in set.assignment_li {
        if let SetValue::Expr(expr) = assign.value {
          stack.push(IrDropItem::Expr(expr));
        }
      }
    }
    IrStmt::CreateRoutine(def) => stack.push(IrDropItem::PsmBlock(def.body)),
    IrStmt::Call(call) => {
      for arg in call.arg_li {
        stack.push(IrDropItem::Expr(arg));
      }
    }
    IrStmt::CreateTrigger(def) => stack.push(IrDropItem::PsmBlock(def.body)),
    IrStmt::Comment(_)
    | IrStmt::Synonym(_)
    | IrStmt::Use(_)
    | IrStmt::Transaction(_)
    | IrStmt::DropRoutine { .. }
    | IrStmt::DropTrigger { .. } => {}
  }
}

fn drain_psm_block(block: PsmBlock, stack: &mut Vec<IrDropItem>) {
  for decl in block.decl_li {
    match decl {
      PsmDecl::Var {
        default: Some(expr),
        ..
      } => stack.push(IrDropItem::Expr(expr)),
      PsmDecl::Cursor { query, .. } => stack.push(IrDropItem::Query(*query)),
      PsmDecl::Handler { body, .. } => stack.push(IrDropItem::PsmBlock(*body)),
      _ => {}
    }
  }
  for stmt in block.stmt_li {
    stack.push(IrDropItem::PsmStmt(stmt));
  }
}

fn drain_psm_stmt(stmt: PsmStmt, stack: &mut Vec<IrDropItem>) {
  match stmt {
    PsmStmt::Assign { value, .. } => stack.push(IrDropItem::Expr(value)),
    PsmStmt::If { branch_li, else_li } => {
      for branch in branch_li {
        stack.push(IrDropItem::Expr(branch.when));
        for inner in branch.body {
          stack.push(IrDropItem::PsmStmt(inner));
        }
      }
      for inner in else_li {
        stack.push(IrDropItem::PsmStmt(inner));
      }
    }
    PsmStmt::Case {
      operand,
      branch_li,
      else_li,
    } => {
      if let Some(operand) = operand {
        stack.push(IrDropItem::Expr(operand));
      }
      for branch in branch_li {
        stack.push(IrDropItem::Expr(branch.when));
        for inner in branch.body {
          stack.push(IrDropItem::PsmStmt(inner));
        }
      }
      for inner in else_li {
        stack.push(IrDropItem::PsmStmt(inner));
      }
    }
    PsmStmt::While {
      condition, body, ..
    } => {
      stack.push(IrDropItem::Expr(condition));
      stack.push(IrDropItem::PsmBlock(*body));
    }
    PsmStmt::Repeat { body, until, .. } => {
      stack.push(IrDropItem::PsmBlock(*body));
      stack.push(IrDropItem::Expr(until));
    }
    PsmStmt::Loop { body, .. } | PsmStmt::Block(body) => {
      stack.push(IrDropItem::PsmBlock(*body));
    }
    PsmStmt::Return(Some(expr)) => stack.push(IrDropItem::Expr(expr)),
    PsmStmt::SelectInto { query, .. } => stack.push(IrDropItem::Query(*query)),
    PsmStmt::Call { arg_li, .. } => {
      for arg in arg_li {
        stack.push(IrDropItem::Expr(arg));
      }
    }
    PsmStmt::Dml(stmt) => stack.push(IrDropItem::Stmt(*stmt)),
    PsmStmt::Leave(_)
    | PsmStmt::Iterate(_)
    | PsmStmt::Return(None)
    | PsmStmt::Open(_)
    | PsmStmt::Fetch { .. }
    | PsmStmt::Close(_)
    | PsmStmt::GetDiagnostics { .. }
    | PsmStmt::Signal { .. } => {}
  }
}
