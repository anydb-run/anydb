//! `SHOW TRIGGERS`, `SHOW PROCEDURE STATUS` and `SHOW FUNCTION STATUS` over
//! the shared stored-program directory.
//!
//! Every row re-reads the persisted catalog through `exec::program`, so the
//! `SHOW` surface, `information_schema.ROUTINES` / `.TRIGGERS` and the
//! `CALL`/trigger runtime all answer from the same directory truth.

use anydb_catalog::DatabaseMeta;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{
  DEFAULT_SQL_MODE, default_charset_name, default_collation_name, render_ms,
};
use anydb_sql_ir::Ident;

use super::{ShowTable, scope};
use crate::{
  acl::is_admin,
  engine::Directory,
  error::Result,
  exec::program,
  session::{MariaDbSession, store},
};

/// Databases whose program directory the caller may inspect.
///
/// Administrators read the whole tenant directory; every other account reads
/// the directory of the selected database, matching the clamp the dictionary
/// views apply to `information_schema.ROUTINES` and `.TRIGGERS`.
pub(super) fn routine_db_li<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  schema: Option<&Ident>,
) -> Result<Vec<DatabaseMeta>> {
  if let Some(ident) = schema {
    let Some(db) = scope::find_database(session, dir, ident.as_str()) else {
      return Err(scope::unknown_database(ident.as_str()));
    };
    scope::ensure_db_visible(session, &db)?;
    return Ok(vec![db]);
  }
  let admin = is_admin(&session.identity);
  Ok(
    dir
      .database_li()
      .iter()
      .filter(|(tenant, _)| *tenant == session.identity.tenant_id)
      .filter(|(_, db)| admin || db.db_id == session.identity.db_id)
      .map(|(_, db)| db.clone())
      .collect(),
  )
}

/// `SQL_MODE` spelling shared by the `SHOW` and dictionary renders.
pub(super) fn routine_sql_mode<B: KvClient>(session: &MariaDbSession<B>) -> String {
  store::var_text(&session.var, "sql_mode").unwrap_or_else(|| String::from(DEFAULT_SQL_MODE))
}

/// Renders `SHOW TRIGGERS` from the shared trigger directory.
pub(super) async fn show_trigger_list<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  schema: Option<&Ident>,
) -> Result<ShowTable> {
  let mut table = ShowTable::new(&[
    "Trigger",
    "Event",
    "Table",
    "Statement",
    "Timing",
    "Created",
    "sql_mode",
    "Definer",
    "character_set_client",
    "collation_connection",
    "Database Collation",
  ]);
  let mode = routine_sql_mode(session);
  let charset = String::from(default_charset_name());
  let collation = String::from(default_collation_name());
  for db in routine_db_li(session, dir, schema)? {
    for trigger in program::list_in_db(
      session,
      session.identity.tenant_id,
      &db,
      program::ProgramKind::Trigger,
    )
    .await?
    {
      let Some(entry) = trigger.to_dict(session.identity.tenant_id.get(), db.name.as_str()) else {
        continue;
      };
      table.push(vec![
        Some(entry.name.clone()),
        Some(String::from(entry.event())),
        Some(entry.table_name()),
        Some(entry.body().to_owned()),
        Some(String::from(entry.timing())),
        Some(entry.created_text()),
        Some(mode.clone()),
        Some(entry.definer.clone()),
        Some(charset.clone()),
        Some(collation.clone()),
        Some(collation.clone()),
      ]);
    }
  }
  Ok(table)
}

/// Renders `SHOW PROCEDURE STATUS` / `SHOW FUNCTION STATUS` from the shared
/// routine directory, mirroring `information_schema.ROUTINES`.
pub(super) async fn show_routine_status<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  is_function: bool,
) -> Result<ShowTable> {
  let mut table = ShowTable::new(&[
    "Db",
    "Name",
    "Type",
    "Definer",
    "Modified",
    "Created",
    "Security_type",
    "Comment",
    "character_set_client",
    "collation_connection",
    "Database Collation",
  ]);
  let kind = if is_function {
    program::ProgramKind::Function
  } else {
    program::ProgramKind::Procedure
  };
  let type_text = if is_function { "FUNCTION" } else { "PROCEDURE" };
  let charset = String::from(default_charset_name());
  let collation = String::from(default_collation_name());
  for db in routine_db_li(session, dir, None)? {
    for routine in program::list_in_db(session, session.identity.tenant_id, &db, kind).await? {
      let created = render_ms(routine.created_ms);
      table.push(vec![
        Some(db.name.as_str().to_owned()),
        Some(routine.name),
        Some(String::from(type_text)),
        Some(routine.definer),
        Some(created.clone()),
        Some(created),
        Some(String::from("DEFINER")),
        Some(String::new()),
        Some(charset.clone()),
        Some(collation.clone()),
        Some(collation.clone()),
      ]);
    }
  }
  Ok(table)
}
