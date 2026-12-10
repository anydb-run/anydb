//! Privilege checks for every statement that names a database object.
//!
//! Targets are resolved from the parsed statement, never from the session's
//! selected database alone, so `SELECT * FROM other_db.t`, a qualified `INSERT`
//! or `CREATE TABLE other_db.t` cannot slip past `check_priv` with an empty or
//! unrelated current schema. Read-only access to the synthesized system schemas
//! stays allowed; their renderer already clamps rows to the caller.

use anydb_base::PrivFlag;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::MariaDbSysView;
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_sql_ir::{
  DdlAction, FromItem, InsertSource, IrExpr, IrStmt, JoinCondition, ObjectName, QueryStmt, SetExpr,
};

use crate::{
  acl::{PrivTarget, is_admin},
  engine::{MariaDbEngine, SqlErr},
  error::{Error, Result},
  session::MariaDbSession,
};

/// One resolved `(database, table)` privilege target.
struct Target {
  /// Database name; empty only when the statement has no selected database.
  db_name: String,
  /// Table name, or `None` for database-level checks.
  table_name: Option<String>,
}

/// Rejects a DML or query statement that lacks `need` on any target table.
pub(crate) fn require_stmt<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  stmt: &IrStmt,
  need: PrivFlag,
) -> Result<()> {
  let current_db = session.database();
  let mut target_li = Vec::new();
  match stmt {
    IrStmt::Select(query) => collect_query(query, current_db, &[], &mut target_li),
    IrStmt::Insert(insert) => {
      push_table(&insert.table, current_db, &[], &mut target_li);
      if let InsertSource::Query(query) = &insert.source {
        let mut source_li = Vec::new();
        collect_query(query, current_db, &[], &mut source_li);
        for target in &source_li {
          require_target(session, engine, target, PrivFlag::SELECT)?;
        }
      }
    }
    IrStmt::Update(update) => {
      push_table(&update.table, current_db, &[], &mut target_li);
      let mut read_li = Vec::new();
      for item in &update.from_li {
        collect_from(item, current_db, &[], &mut read_li);
      }
      for assignment in &update.set_li {
        collect_expr(&assignment.value, current_db, &[], &mut read_li);
      }
      if let Some(predicate) = &update.where_clause {
        collect_expr(predicate, current_db, &[], &mut read_li);
      }
      drop_primary(&mut read_li, &update.table, current_db);
      for target in &read_li {
        require_target(session, engine, target, PrivFlag::SELECT)?;
      }
    }
    IrStmt::Delete(delete) => {
      push_table(&delete.table, current_db, &[], &mut target_li);
      let mut read_li = Vec::new();
      for item in &delete.using_li {
        collect_from(item, current_db, &[], &mut read_li);
      }
      if let Some(predicate) = &delete.where_clause {
        collect_expr(predicate, current_db, &[], &mut read_li);
      }
      drop_primary(&mut read_li, &delete.table, current_db);
      for target in &read_li {
        require_target(session, engine, target, PrivFlag::SELECT)?;
      }
    }
    _ => return Ok(()),
  }
  for target in &target_li {
    require_target(session, engine, target, need)?;
  }
  Ok(())
}

/// Removes the statement's own target from its read-only source list.
fn drop_primary(target_li: &mut Vec<Target>, name: &ObjectName, current_db: &str) {
  let mut primary_li = Vec::new();
  push_table(name, current_db, &[], &mut primary_li);
  let Some(primary) = primary_li.first() else {
    return;
  };
  target_li.retain(|target| {
    !(target.db_name.eq_ignore_ascii_case(&primary.db_name)
      && target.table_name.as_deref().map(str::to_ascii_lowercase)
        == primary.table_name.as_deref().map(str::to_ascii_lowercase))
  });
}

/// Rejects a DDL action that lacks the privilege its object requires.
pub(crate) fn require_ddl<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  action: &DdlAction,
) -> Result<()> {
  let current_db = session.database();
  match action {
    DdlAction::CreateTable { table, .. } | DdlAction::AlterTable { table, .. } => {
      require_table(session, engine, table, current_db, PrivFlag::CREATE)
    }
    DdlAction::CreateView { name, .. } | DdlAction::CreateSequence { name, .. } => {
      require_table(session, engine, name, current_db, PrivFlag::CREATE)
    }
    DdlAction::CreateIndex { def, .. } => {
      require_table(session, engine, &def.table, current_db, PrivFlag::CREATE)
    }
    DdlAction::DropTable { table_li, .. }
    | DdlAction::DropView {
      view_li: table_li, ..
    }
    | DdlAction::DropSequence {
      sequence_li: table_li,
      ..
    }
    | DdlAction::Truncate { table_li, .. } => {
      for table in table_li {
        require_table(session, engine, table, current_db, PrivFlag::TRUNCATE)?;
      }
      Ok(())
    }
    DdlAction::CreateSchema { name, .. } => {
      require_database(session, engine, name, PrivFlag::CREATE)
    }
    DdlAction::DropSchema { name, .. } => {
      require_database(session, engine, name, PrivFlag::TRUNCATE)
    }
    DdlAction::DropIndex { index_li, .. } => {
      for index in index_li {
        require_index(session, engine, index, current_db)?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Requires `need` on one resolved target.
fn require_target<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  target: &Target,
  need: PrivFlag,
) -> Result<()> {
  if is_admin(&session.identity) {
    return Ok(());
  }
  if MariaDbSysView::is_system_schema(&target.db_name) {
    return if need == PrivFlag::SELECT {
      Ok(())
    } else {
      Err(access_denied(session, &target.db_name))
    };
  }
  if target.db_name.is_empty() {
    return Ok(());
  }
  let host = session.peer_host.as_deref().unwrap_or("%");
  if engine.acl().has_priv(
    session.identity.tenant_id,
    session.identity.role_name.as_str(),
    host,
    PrivTarget {
      db_name: &target.db_name,
      table_name: target.table_name.as_deref(),
    },
    need,
  ) {
    return Ok(());
  }
  Err(access_denied(session, &target.db_name))
}

/// Requires `need` on one table named by an object name.
fn require_table<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  name: &ObjectName,
  current_db: &str,
  need: PrivFlag,
) -> Result<()> {
  let mut target_li = Vec::new();
  push_table(name, current_db, &[], &mut target_li);
  for target in &target_li {
    require_target(session, engine, target, need)?;
  }
  Ok(())
}

/// Requires `need` on one schema named by an object name.
fn require_database<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  name: &ObjectName,
  need: PrivFlag,
) -> Result<()> {
  let db_name = name
    .part_li
    .last()
    .map_or_else(String::new, |part| part.as_str().to_owned());
  let target = Target {
    db_name,
    table_name: None,
  };
  require_target(session, engine, &target, need)
}

/// Requires `need` on the current or qualified database of one index name.
fn require_index<B: KvClient>(
  session: &MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  name: &ObjectName,
  current_db: &str,
) -> Result<()> {
  let db_name = if name.part_li.len() > 1 {
    name
      .part_li
      .get(name.part_li.len() - 2)
      .map_or_else(String::new, |part| part.as_str().to_owned())
  } else {
    current_db.to_owned()
  };
  let target = Target {
    db_name,
    table_name: None,
  };
  require_target(session, engine, &target, PrivFlag::TRUNCATE)
}

/// Native `1142` diagnostic of one denied database.
fn access_denied<B: KvClient>(session: &MariaDbSession<B>, db_name: &str) -> Error {
  Error::from(SqlErr::new(
    1142,
    "42000",
    format!(
      "Access denied for user '{}'@'{}' to database '{db_name}'",
      session.identity.role_name.as_str(),
      session.peer_host.as_deref().unwrap_or("%")
    ),
  ))
}

/// Collects the targets of one query, including its CTE bodies.
fn collect_query(
  query: &QueryStmt,
  current_db: &str,
  outer_cte_li: &[String],
  out: &mut Vec<Target>,
) {
  let mut cte_name_li = outer_cte_li.to_vec();
  if let Some(with) = &query.with {
    for cte in &with.cte_li {
      cte_name_li.push(cte.name.as_str().to_ascii_lowercase());
      collect_stmt(&cte.query, current_db, &cte_name_li, out);
    }
  }
  collect_body(&query.body, current_db, &cte_name_li, out);
  for item in &query.order_by_li {
    collect_expr(&item.expr, current_db, &cte_name_li, out);
  }
  if let Some(limit) = &query.limit {
    collect_expr(limit, current_db, &cte_name_li, out);
  }
  if let Some(offset) = &query.offset {
    collect_expr(offset, current_db, &cte_name_li, out);
  }
}

/// Collects the targets of one nested statement, such as a CTE body.
fn collect_stmt(stmt: &IrStmt, current_db: &str, cte_name_li: &[String], out: &mut Vec<Target>) {
  match stmt {
    IrStmt::Select(query) => collect_query(query, current_db, cte_name_li, out),
    IrStmt::Insert(insert) => {
      push_table(&insert.table, current_db, cte_name_li, out);
      if let InsertSource::Query(query) = &insert.source {
        collect_query(query, current_db, cte_name_li, out);
      }
    }
    IrStmt::Update(update) => {
      push_table(&update.table, current_db, cte_name_li, out);
    }
    IrStmt::Delete(delete) => {
      push_table(&delete.table, current_db, cte_name_li, out);
    }
    _ => {}
  }
}

/// Collects the targets of one query body.
fn collect_body(body: &SetExpr, current_db: &str, cte_name_li: &[String], out: &mut Vec<Target>) {
  match body {
    SetExpr::Select(core) => {
      for item in &core.item_li {
        collect_expr(&item.expr, current_db, cte_name_li, out);
      }
      for from in &core.from_li {
        collect_from(from, current_db, cte_name_li, out);
      }
      for expr in &core.group_by_li {
        collect_expr(expr, current_db, cte_name_li, out);
      }
      if let Some(predicate) = &core.where_clause {
        collect_expr(predicate, current_db, cte_name_li, out);
      }
      if let Some(predicate) = &core.having {
        collect_expr(predicate, current_db, cte_name_li, out);
      }
    }
    SetExpr::SetOp { left, right, .. } => {
      collect_body(left, current_db, cte_name_li, out);
      collect_body(right, current_db, cte_name_li, out);
    }
    SetExpr::Values(row_li) => {
      for row in row_li {
        for expr in row {
          collect_expr(expr, current_db, cte_name_li, out);
        }
      }
    }
  }
}

/// Collects the targets reachable through one `FROM` item.
fn collect_from(item: &FromItem, current_db: &str, cte_name_li: &[String], out: &mut Vec<Target>) {
  match item {
    FromItem::Table { name, .. } => push_table(name, current_db, cte_name_li, out),
    FromItem::Subquery { query, .. } => collect_query(query, current_db, cte_name_li, out),
    FromItem::FuncCall { arg_li, .. } => {
      for arg in arg_li {
        collect_expr(arg, current_db, cte_name_li, out);
      }
    }
    FromItem::Join {
      left,
      right,
      condition,
      ..
    } => {
      collect_from(left, current_db, cte_name_li, out);
      collect_from(right, current_db, cte_name_li, out);
      if let JoinCondition::On(expr) = condition {
        collect_expr(expr, current_db, cte_name_li, out);
      }
    }
  }
}

/// Collects the targets reachable through one scalar expression.
fn collect_expr(expr: &IrExpr, current_db: &str, cte_name_li: &[String], out: &mut Vec<Target>) {
  match expr {
    IrExpr::Unary { expr, .. } | IrExpr::Cast { expr, .. } | IrExpr::IsNull { expr, .. } => {
      collect_expr(expr, current_db, cte_name_li, out);
    }
    IrExpr::Binary { left, right, .. } => {
      collect_expr(left, current_db, cte_name_li, out);
      collect_expr(right, current_db, cte_name_li, out);
    }
    IrExpr::FuncCall(call) => {
      for arg in &call.arg_li {
        collect_expr(arg, current_db, cte_name_li, out);
      }
      if let Some(predicate) = &call.filter {
        collect_expr(predicate, current_db, cte_name_li, out);
      }
      for item in &call.order_by_li {
        collect_expr(&item.expr, current_db, cte_name_li, out);
      }
      if let Some(window) = &call.over {
        for expr in &window.partition_by_li {
          collect_expr(expr, current_db, cte_name_li, out);
        }
        for item in &window.order_by_li {
          collect_expr(&item.expr, current_db, cte_name_li, out);
        }
      }
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      collect_expr(expr, current_db, cte_name_li, out);
      collect_expr(pattern, current_db, cte_name_li, out);
      if let Some(escape) = escape {
        collect_expr(escape, current_db, cte_name_li, out);
      }
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(operand) = operand {
        collect_expr(operand, current_db, cte_name_li, out);
      }
      for arm in when_li {
        collect_expr(&arm.when, current_db, cte_name_li, out);
        collect_expr(&arm.then, current_db, cte_name_li, out);
      }
      if let Some(expr) = else_expr {
        collect_expr(expr, current_db, cte_name_li, out);
      }
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      collect_expr(expr, current_db, cte_name_li, out);
      collect_expr(low, current_db, cte_name_li, out);
      collect_expr(high, current_db, cte_name_li, out);
    }
    IrExpr::InList { expr, item_li, .. } => {
      collect_expr(expr, current_db, cte_name_li, out);
      for item in item_li {
        collect_expr(item, current_db, cte_name_li, out);
      }
    }
    IrExpr::InSubquery { expr, query, .. } => {
      collect_expr(expr, current_db, cte_name_li, out);
      collect_query(query, current_db, cte_name_li, out);
    }
    IrExpr::Exists { query, .. } | IrExpr::Subquery(query) => {
      collect_query(query, current_db, cte_name_li, out);
    }
    IrExpr::Array { elem_li } => {
      for elem in elem_li {
        collect_expr(elem, current_db, cte_name_li, out);
      }
    }
    IrExpr::Row { field_li } => {
      for field in field_li {
        collect_expr(field, current_db, cte_name_li, out);
      }
    }
    _ => {}
  }
}

/// Pushes one table reference unless it names a visible CTE.
fn push_table(name: &ObjectName, current_db: &str, cte_name_li: &[String], out: &mut Vec<Target>) {
  let table_name = name
    .part_li
    .last()
    .map_or_else(String::new, |part| part.as_str().to_owned());
  if name.part_li.len() == 1
    && cte_name_li
      .iter()
      .any(|cte| cte.eq_ignore_ascii_case(&table_name))
  {
    return;
  }
  let db_name = if name.part_li.len() > 1 {
    name
      .part_li
      .get(name.part_li.len() - 2)
      .map_or_else(|| current_db.to_owned(), |part| part.as_str().to_owned())
  } else {
    current_db.to_owned()
  };
  out.push(Target {
    db_name,
    table_name: Some(table_name),
  });
}
