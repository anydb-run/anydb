//! Static collection of implicit table-lock requests from statement ASTs.

use anydb_pg_parser::{
  AlterActionDetail, AlterActionKind, AlterObject, AstArena, ConflictAction, Constraint,
  CopyDirection, CreateObject, DropKind, Expr, ExprAstId, FromKind, GroupingSet, InsertSource,
  Limit, MergeAction, MergeSource, Node, NodeId, NodeList, SetExpr, Stmt, StmtId, TableLockMode,
  TablePartition, WithClause,
};

mod pullup;

use pullup::from_subquery_pullup;

use super::exec::{lock_parts, node_list_parts};

/// Kind of physical target an implicit lock request resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LockTargetKind {
  Relation,
  MaterializedView,
  Index,
}
type ImplicitLockReq = (Vec<String>, TableLockMode, LockTargetKind);

fn push_relation_req(out_li: &mut Vec<ImplicitLockReq>, parts: Vec<String>, mode: TableLockMode) {
  out_li.push((parts, mode, LockTargetKind::Relation));
}

/// Locks the parent relation named by a `REFERENCES` constraint so a
/// concurrent `DROP INDEX`/DDL cannot remove the candidate key before the
/// descriptor publish.
fn collect_reference_lock(
  arena: &AstArena<'_>,
  constraint: &Constraint,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  if let Constraint::References { table, .. } = constraint {
    let parts = node_list_parts(arena, *table);
    if !parts.is_empty() {
      push_relation_req(out_li, parts, TableLockMode::ShareRowExclusive);
    }
  }
}

/// Collects parent relation locks from one inline column constraint list.
fn collect_column_reference_locks(
  arena: &AstArena<'_>,
  constraint_li: NodeList,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &constraint_id in arena.list_slice(constraint_li) {
    if let Node::Constraint { node, .. } = arena.node(constraint_id) {
      collect_reference_lock(arena, node, out_li);
    }
  }
}

/// Collects parent relation locks from one `CREATE TABLE` element list.
fn collect_table_element_reference_locks(
  arena: &AstArena<'_>,
  element_li: NodeList,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &id in arena.list_slice(element_li) {
    match arena.node(id) {
      Node::Column(column) => {
        collect_column_reference_locks(arena, column.constraint_li, out_li);
      }
      Node::TableConstraint(constraint) => {
        collect_reference_lock(arena, &constraint.constraint, out_li);
      }
      _ => {}
    }
  }
}

/// Extracts the savepoint name of a `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` statement.
pub(in crate::sql) fn lock_savepoint_name(
  arena: &AstArena<'_>,
  txn: &anydb_pg_parser::TransactionStmt,
) -> Option<String> {
  let list = txn.savepoint?;
  let first = *arena.list_slice(list).first()?;
  match arena.node(first) {
    Node::Ident(ident) if !ident.as_str().is_empty() => Some(ident.as_str().to_owned()),
    _ => None,
  }
}

/// Collects relation references from one join node.
fn collect_join(
  arena: &AstArena<'_>,
  join: &anydb_pg_parser::Join,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_from(arena, join.left, mode, out_li);
  collect_from(arena, join.right, mode, out_li);
  if let Some(on) = join.on {
    collect_expr(arena, on, TableLockMode::AccessShare, out_li);
  }
}

/// Collects relation references from one `FROM` item.
fn collect_from(
  arena: &AstArena<'_>,
  node_id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(node_id) {
    Node::From(item) => match &item.kind {
      FromKind::Relation(list) => {
        let parts = node_list_parts(arena, *list);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, mode);
        }
      }
      FromKind::Function(expr) => collect_expr(arena, *expr, TableLockMode::AccessShare, out_li),
      FromKind::Join(join) => {
        if let Node::Join(join) = arena.node(*join) {
          collect_join(arena, join, mode, out_li);
        }
      }
      FromKind::Subquery(stmt_id) => {
        let sub_mode = if from_subquery_pullup(arena, *stmt_id) {
          mode
        } else {
          TableLockMode::AccessShare
        };
        collect_subquery(arena, *stmt_id, sub_mode, out_li);
      }
      FromKind::Values(node) => collect_node(arena, *node, mode, out_li),
      FromKind::RowsFrom(list) => collect_node_list(arena, *list, mode, out_li),
      FromKind::Paren(inner) => collect_from(arena, *inner, mode, out_li),
    },
    Node::Join(join) => collect_join(arena, join, mode, out_li),
    _ => {}
  }
}

/// Collects relation references from a list of `FROM` items.
fn collect_from_list(
  arena: &AstArena<'_>,
  list: NodeList,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &id in arena.list_slice(list) {
    collect_from(arena, id, mode, out_li);
  }
}

/// Collects relation references from a `WITH` clause.
fn collect_with(
  arena: &AstArena<'_>,
  with: Option<&WithClause>,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  let Some(with) = with else {
    return;
  };
  for &id in arena.list_slice(with.cte_li) {
    if let Node::Cte(cte) = arena.node(id) {
      collect_subquery(arena, cte.query, mode, out_li);
    }
  }
}

/// Collects relation references from one set expression node.
fn collect_set_expr(
  arena: &AstArena<'_>,
  node_id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(node_id) {
    Node::SetExpr(SetExpr::Select(core)) => {
      collect_from_list(arena, core.from_li, mode, out_li);
      collect_node_list(arena, core.target_li, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, core.group_li, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, core.window_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = core.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = core.having {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = core.qualify {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
    }
    Node::SetExpr(SetExpr::SetOp { left, right, .. }) => {
      collect_set_expr(arena, *left, mode, out_li);
      collect_set_expr(arena, *right, mode, out_li);
    }
    Node::SetExpr(SetExpr::Paren { query, .. }) => {
      collect_subquery(arena, *query, mode, out_li);
    }
    Node::SetExpr(SetExpr::Values { row_li, .. }) => {
      collect_node_list(arena, *row_li, TableLockMode::AccessShare, out_li);
    }
    _ => {}
  }
}

/// Collects relation references from one `SELECT` statement.
fn collect_select(
  arena: &AstArena<'_>,
  select: &anydb_pg_parser::SelectStmt,
  base_mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_with(arena, select.with.as_ref(), base_mode, out_li);
  let mode = if !select.locking_li.is_empty() {
    TableLockMode::RowShare
  } else {
    base_mode
  };
  collect_set_expr(arena, select.body, mode, out_li);
  collect_node_list(arena, select.order_li, TableLockMode::AccessShare, out_li);
  if let Some(Limit::Expr(expr)) = select.limit {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
  if let Some(expr) = select.offset {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
  if let Some(fetch) = select.fetch
    && let Some(expr) = fetch.count
  {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
}

/// Collects relation references from a nested query statement.
fn collect_subquery(
  arena: &AstArena<'_>,
  stmt_id: StmtId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.stmt(stmt_id) {
    Stmt::Select(select) => collect_select(arena, select, mode, out_li),
    stmt => collect_stmt(arena, stmt, out_li),
  }
}

/// Collects relation references from nodes stored inside expression and clause lists.
fn collect_node(
  arena: &AstArena<'_>,
  id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(id) {
    Node::Expr(_) => collect_expr(arena, ExprAstId(id.0), mode, out_li),
    Node::Stmt(_) => collect_subquery(arena, StmtId(id.0), mode, out_li),
    Node::SetExpr(_) => collect_set_expr(arena, id, mode, out_li),
    Node::From(_) | Node::Join(_) => collect_from(arena, id, mode, out_li),
    Node::Target(target) => collect_expr(arena, target.expr, mode, out_li),
    Node::OrderBy(item) => collect_expr(arena, item.expr, mode, out_li),
    Node::When(when) => {
      collect_expr(arena, when.when, mode, out_li);
      collect_expr(arena, when.then, mode, out_li);
    }
    Node::Window(window) => {
      collect_node_list(arena, window.partition_li, mode, out_li);
      collect_node_list(arena, window.order_li, mode, out_li);
    }
    Node::Grouping(grouping) => match grouping {
      GroupingSet::Expr { expr, .. } => collect_expr(arena, *expr, mode, out_li),
      GroupingSet::Rollup { item_li, .. }
      | GroupingSet::Cube { item_li, .. }
      | GroupingSet::SetList { item_li, .. } => collect_node_list(arena, *item_li, mode, out_li),
      GroupingSet::Empty(_) => {}
    },
    Node::NamedArg(arg) => collect_expr(arena, arg.value, mode, out_li),
    Node::Assign(assign) => {
      collect_expr(arena, assign.target, mode, out_li);
      collect_expr(arena, assign.value, mode, out_li);
    }
    Node::FuncArg(arg) => {
      if let Some(default) = arg.default {
        collect_expr(arena, default, mode, out_li);
      }
    }
    Node::Cte(cte) => collect_subquery(arena, cte.query, mode, out_li),
    Node::MergeWhen(when) => {
      if let Some(condition) = when.condition {
        collect_expr(arena, condition, mode, out_li);
      }
      match &when.action {
        MergeAction::Update(set_li) => collect_node_list(arena, *set_li, mode, out_li),
        MergeAction::Insert { value_li, .. } => {
          collect_node_list(arena, *value_li, mode, out_li);
        }
        MergeAction::Delete | MergeAction::DoNothing => {}
      }
    }
    Node::Locking(locking) => collect_node_list(arena, locking.of_li, mode, out_li),
    _ => {}
  }
}

/// Collects relation references from a node list.
fn collect_node_list(
  arena: &AstArena<'_>,
  list: NodeList,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &id in arena.list_slice(list) {
    collect_node(arena, id, mode, out_li);
  }
}

/// Collects relation references from one expression node.
fn collect_expr(
  arena: &AstArena<'_>,
  id: ExprAstId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.expr(id) {
    Expr::ColumnRef { .. }
    | Expr::Literal { .. }
    | Expr::Param { .. }
    | Expr::NamedParam { .. }
    | Expr::Default { .. } => {}
    Expr::Unary { expr, .. }
    | Expr::IsNull { expr, .. }
    | Expr::IsBool { expr, .. }
    | Expr::IsPredicate { expr, .. }
    | Expr::Cast { expr, .. }
    | Expr::Field { expr, .. }
    | Expr::Collate { expr, .. } => collect_expr(arena, *expr, mode, out_li),
    Expr::Binary { left, right, .. } => {
      collect_expr(arena, *left, mode, out_li);
      collect_expr(arena, *right, mode, out_li);
    }
    Expr::IsDistinct { expr, other, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *other, mode, out_li);
    }
    Expr::Between {
      expr, low, high, ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *low, mode, out_li);
      collect_expr(arena, *high, mode, out_li);
    }
    Expr::InList { expr, value_li, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_node_list(arena, *value_li, mode, out_li);
    }
    Expr::InSubquery { expr, query, .. } => {
      collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
      collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
    }
    Expr::Quantified { expr, array, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *array, mode, out_li);
    }
    Expr::Like {
      expr,
      pattern,
      escape,
      ..
    }
    | Expr::Similar {
      expr,
      pattern,
      escape,
      ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *pattern, mode, out_li);
      if let Some(escape) = escape {
        collect_expr(arena, *escape, mode, out_li);
      }
    }
    Expr::Subscript {
      expr, lower, upper, ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      if let Some(lower) = lower {
        collect_expr(arena, *lower, mode, out_li);
      }
      if let Some(upper) = upper {
        collect_expr(arena, *upper, mode, out_li);
      }
    }
    Expr::Func {
      arg_li,
      order_li,
      filter,
      over,
      ..
    } => {
      collect_node_list(arena, *arg_li, mode, out_li);
      collect_node_list(arena, *order_li, mode, out_li);
      if let Some(filter) = filter {
        collect_expr(arena, *filter, mode, out_li);
      }
      if let Some(over) = over {
        collect_node(arena, *over, mode, out_li);
      }
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      if let Some(operand) = operand {
        collect_expr(arena, *operand, mode, out_li);
      }
      collect_node_list(arena, *when_li, mode, out_li);
      if let Some(else_expr) = else_expr {
        collect_expr(arena, *else_expr, mode, out_li);
      }
    }
    Expr::Array {
      element_li, query, ..
    } => {
      collect_node_list(arena, *element_li, mode, out_li);
      if let Some(query) = query {
        collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
      }
    }
    Expr::Row { element_li, .. } => collect_node_list(arena, *element_li, mode, out_li),
    Expr::Subquery { query, .. } | Expr::Exists { query, .. } => {
      collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
    }
    Expr::AtTimeZone { expr, zone, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      if let Some(zone) = zone {
        collect_expr(arena, *zone, mode, out_li);
      }
    }
  }
}

/// Collects implicit table locks required by one statement node.
fn collect_stmt(arena: &AstArena<'_>, stmt: &Stmt<'_>, out_li: &mut Vec<ImplicitLockReq>) {
  match stmt {
    Stmt::Select(select) => collect_select(arena, select, TableLockMode::AccessShare, out_li),
    Stmt::Insert(insert) => {
      collect_with(
        arena,
        insert.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, insert.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      match &insert.source {
        InsertSource::Values(list) => {
          collect_node_list(arena, *list, TableLockMode::AccessShare, out_li);
        }
        InsertSource::Query(query) => {
          collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
        }
        InsertSource::DefaultValues => {}
      }
      if let Some(on_conflict) = &insert.on_conflict {
        if let Some(expr) = on_conflict.where_clause {
          collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
        }
        match &on_conflict.action {
          ConflictAction::Nothing => {}
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            collect_node_list(arena, *set_li, TableLockMode::AccessShare, out_li);
            if let Some(expr) = where_clause {
              collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
            }
          }
          ConflictAction::Select { where_clause, .. } => {
            if let Some(expr) = where_clause {
              collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
            }
          }
        }
      }
      collect_node_list(
        arena,
        insert.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Update(update) => {
      collect_with(
        arena,
        update.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, update.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      collect_node_list(arena, update.set_li, TableLockMode::AccessShare, out_li);
      collect_from_list(arena, update.from_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = update.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      collect_node_list(
        arena,
        update.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Delete(delete) => {
      collect_with(
        arena,
        delete.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, delete.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      collect_from_list(arena, delete.using_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = delete.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      collect_node_list(
        arena,
        delete.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Merge(merge) => {
      collect_with(
        arena,
        merge.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, merge.target);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      match &merge.source {
        MergeSource::Relation(list) => {
          let parts = node_list_parts(arena, *list);
          if !parts.is_empty() {
            push_relation_req(out_li, parts, TableLockMode::AccessShare);
          }
        }
        MergeSource::Item(item) => {
          collect_from(arena, *item, TableLockMode::AccessShare, out_li);
        }
        MergeSource::Query(query) => {
          collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
        }
      }
      collect_expr(arena, merge.on, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, merge.when_li, TableLockMode::AccessShare, out_li);
      collect_node_list(
        arena,
        merge.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Copy(copy) => {
      if let Some(list) = copy.relation {
        let parts = node_list_parts(arena, list);
        if !parts.is_empty() {
          let mode = if matches!(copy.direction, CopyDirection::From) {
            TableLockMode::RowExclusive
          } else {
            TableLockMode::AccessShare
          };
          push_relation_req(out_li, parts, mode);
        }
      }
      if let Some(query) = copy.query {
        collect_subquery(arena, query, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = copy.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
    }
    Stmt::Truncate(truncate) => {
      for &id in arena.list_slice(truncate.table_li) {
        let parts = lock_parts(arena, id);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
      }
    }
    Stmt::RefreshMaterializedView(refresh) => {
      let parts = node_list_parts(arena, refresh.name);
      if !parts.is_empty() {
        // A concurrent refresh only changes row contents, while a full
        // refresh swaps the physical backing table and needs full exclusion.
        let mode = if refresh.concurrently {
          TableLockMode::ShareUpdateExclusive
        } else {
          TableLockMode::AccessExclusive
        };
        out_li.push((parts, mode, LockTargetKind::MaterializedView));
      }
    }
    Stmt::Create(create) => match &create.object {
      CreateObject::Table(def) => {
        collect_table_element_reference_locks(arena, def.element_li, out_li);
        if let Some(TablePartition::Of(of)) = &def.partition {
          let parts = node_list_parts(arena, of.parent);
          if !parts.is_empty() {
            push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
          }
        }
        if let Some(query) = def.query {
          collect_subquery(arena, query, TableLockMode::AccessShare, out_li);
        }
      }
      CreateObject::Index(def) => {
        let parts = node_list_parts(arena, def.table);
        if !parts.is_empty() {
          let mode = if def.concurrently {
            TableLockMode::ShareUpdateExclusive
          } else {
            TableLockMode::Share
          };
          push_relation_req(out_li, parts, mode);
        }
      }
      _ => {}
    },
    Stmt::Alter(alter) => match &alter.object {
      AlterObject::Table(t)
      | AlterObject::Index(t)
      | AlterObject::View(t)
      | AlterObject::Sequence(t)
      | AlterObject::Type(t) => {
        let parts = node_list_parts(arena, t.name);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
        // Lock the candidate before ATTACH scans its rows, and keep it locked
        // until its foreign keys and the routing change are committed together.
        if matches!(&alter.object, AlterObject::Table(_)) {
          for &id in arena.list_slice(t.action_li) {
            let Node::AlterAction(action) = arena.node(id) else {
              continue;
            };
            if let AlterActionDetail::AttachPartition { child, .. }
            | AlterActionDetail::DetachPartition { child } = &action.detail
            {
              push_relation_req(
                out_li,
                node_list_parts(arena, *child),
                TableLockMode::AccessExclusive,
              );
            }
            // `ADD COLUMN ... REFERENCES` and `ADD CONSTRAINT ... REFERENCES`
            // must hold the referenced parent through descriptor publication.
            if matches!(
              action.kind,
              AlterActionKind::AddColumn | AlterActionKind::AddConstraint
            ) && let Some(definition) = action.definition
            {
              match arena.node(definition) {
                Node::Column(column) => {
                  collect_column_reference_locks(arena, column.constraint_li, out_li);
                }
                Node::TableConstraint(constraint) => {
                  collect_reference_lock(arena, &constraint.constraint, out_li);
                }
                _ => {}
              }
            }
          }
        }
      }
      AlterObject::Trigger(trigger) => {
        let parts = node_list_parts(arena, trigger.table);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
      }
      _ => {}
    },
    Stmt::Drop(drop) => {
      let target = match drop.kind {
        DropKind::Table | DropKind::View => Some(LockTargetKind::Relation),
        DropKind::MaterializedView => Some(LockTargetKind::MaterializedView),
        DropKind::Index => Some(LockTargetKind::Index),
        _ => None,
      };
      if let Some(target) = target {
        for &id in arena.list_slice(drop.name_li) {
          let parts = lock_parts(arena, id);
          if !parts.is_empty() {
            out_li.push((parts, TableLockMode::AccessExclusive, target));
          }
        }
      }
    }
    _ => {}
  }
}

/// Collects implicit table locks required by one statement.
pub(super) fn statement_lock_reqs(
  arena: &AstArena<'_>,
  stmt_id: StmtId,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_stmt(arena, arena.stmt(stmt_id), out_li);
}
