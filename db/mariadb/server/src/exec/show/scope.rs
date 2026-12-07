//! Database and relation resolution shared by the `SHOW` handlers.

use anydb_catalog::DatabaseMeta;
use anydb_sql_ir::{Ident, ObjectName};

use crate::{
  acl::is_admin,
  engine::{Directory, SqlErr},
  error::{Error, Result},
  session::MariaDbSession,
};

/// Rejects inspection of a database outside the caller's scope.
pub(super) fn ensure_db_visible(session: &MariaDbSession, db: &DatabaseMeta) -> Result<()> {
  if is_admin(&session.identity) || db.name.as_str() == session.database() {
    return Ok(());
  }
  Err(Error::from(SqlErr::new(
    1142,
    "42000",
    format!(
      "Access denied for user '{}'@'{}' to database '{}'",
      session.identity.role_name.as_str(),
      session.peer_host.as_deref().unwrap_or("%"),
      db.name.as_str()
    ),
  )))
}

/// Resolves the database named `name` inside the caller's tenant.
pub(super) fn find_database(
  session: &MariaDbSession,
  dir: &Directory,
  name: &str,
) -> Option<DatabaseMeta> {
  dir
    .database_li()
    .iter()
    .find(|(tenant_id, database)| {
      *tenant_id == session.identity.tenant_id && database.name.as_str() == name
    })
    .map(|(_, database)| database.clone())
}

/// Splits one relation reference into schema and relation name.
pub(super) fn split_relation(
  name: &ObjectName,
  schema: Option<&Ident>,
  session: &MariaDbSession,
) -> (String, String) {
  let relation_name = name
    .part_li
    .last()
    .map_or_else(String::new, |ident| ident.as_str().to_owned());
  let schema_name = schema
    .map(|ident| ident.as_str().to_owned())
    .or_else(|| {
      (name.part_li.len() > 1)
        .then(|| name.part_li.first().map(|ident| ident.as_str().to_owned()))
        .flatten()
    })
    .unwrap_or_else(|| session.database().to_owned());
  (schema_name, relation_name)
}

/// Native `1049` diagnostic of one unknown database.
pub(super) fn unknown_database(name: &str) -> Error {
  if name.is_empty() {
    return Error::from(SqlErr::new(1046, "3D000", "No database selected"));
  }
  Error::from(SqlErr::new(
    1049,
    "42000",
    format!("Unknown database '{name}'"),
  ))
}

/// Native `1146` diagnostic of one unknown relation.
pub(super) fn unknown_table(schema: &str, name: &str) -> Error {
  Error::from(SqlErr::new(
    1146,
    "42S02",
    format!("Table '{schema}.{name}' doesn't exist"),
  ))
}
