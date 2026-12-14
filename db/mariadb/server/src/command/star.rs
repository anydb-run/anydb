//! Prepare-time `*` expansion counts over the resolved catalog.

use anydb_base::SchemaId;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{MariaDbSysView, relation};
use anydb_sql_ir::{FromItem, IrExpr, SelectCore, SetExpr};

use crate::{
  engine::SqlErr,
  error::{Error, Result},
  session::MariaDbSession,
};

/// Number of result columns a `SELECT` body advertises at prepare time.
pub(super) fn result_column_cnt<B: KvClient>(
  session: &MariaDbSession<B>,
  body: &SetExpr,
) -> Result<usize> {
  Ok(match body {
    SetExpr::Select(core) => {
      let mut cnt = 0;
      for item in &core.item_li {
        cnt += match item.expr {
          IrExpr::Star | IrExpr::QualifiedStar { .. } => star_column_cnt(session, core)?,
          _ => 1,
        };
      }
      cnt
    }
    SetExpr::Values(row_li) => row_li.first().map_or(0, Vec::len),
    SetExpr::SetOp { left, .. } => result_column_cnt(session, left)?,
  })
}

/// Number of columns a `*` expansion of the first target table produces.
fn star_column_cnt<B: KvClient>(session: &MariaDbSession<B>, core: &SelectCore) -> Result<usize> {
  let Some(FromItem::Table { name, .. }) = core.from_li.first() else {
    return Err(Error::from(SqlErr::new(
      1064,
      "42000",
      "SELECT * requires a FROM table",
    )));
  };
  let table_name = name.part_li.last().map_or("", |ident| ident.as_str());
  let db_name = if name.part_li.len() > 1 {
    name.part_li[0].as_str()
  } else {
    session.database()
  };
  if MariaDbSysView::is_system_schema(db_name) {
    return relation(db_name, table_name)
      .map(|rel| rel.col_li.len())
      .ok_or_else(|| {
        Error::from(SqlErr::new(
          1146,
          "42S02",
          format!("Table '{db_name}.{table_name}' doesn't exist"),
        ))
      });
  }
  let engine = session
    .engine
    .as_ref()
    .ok_or_else(|| Error::from(SqlErr::internal("storage engine is unavailable")))?;
  let db = engine
    .database(session.identity.tenant_id, db_name)
    .ok_or_else(|| {
      Error::from(SqlErr::new(
        1049,
        "42000",
        format!("Unknown database '{db_name}'"),
      ))
    })?;
  let dir = engine.directory_snapshot();
  dir
    .table(SchemaId::new(db.db_id.get()), table_name)
    .map(|table| table.active_col_li().count())
    .ok_or_else(|| {
      Error::from(SqlErr::new(
        1146,
        "42S02",
        format!("Table '{db_name}.{table_name}' doesn't exist"),
      ))
    })
}
