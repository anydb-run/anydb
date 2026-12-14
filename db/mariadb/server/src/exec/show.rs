//! MariaDB `SHOW` introspection.
//!
//! Every handler renders its result locally from the listener directory and the
//! tenant account store; no statement reaches the storage layer.

use anydb_base::{ColId, PrivFlag, SchemaId};
use anydb_catalog::{IndexState, TableMeta};
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{
  CHARSET_SPEC_LI, COLLATION_SPEC_LI, ENGINE_SPEC_LI, MYSQL_SCHEMA, MariaDbSysView, RELATION_LI,
  SYSTEM_SCHEMA_LI, VirtualColumn, relation,
};
use anydb_sql_ir::{Ident, ObjectName, ShowScope, ShowStmt, ShowTarget};

mod ddl;
mod filter;
mod process;
mod routine;
mod scope;
mod status;

use ddl::{column_type, create_table_sql, datum_text, is_character, primary_col_li};
use filter::{eval_where, like_match};
use process::show_processlist;
use scope::{ensure_db_visible, find_database, split_relation, unknown_database, unknown_table};
use status::show_status;

use crate::{
  acl::{PrivTarget, is_admin},
  engine::{Directory, MariaDbEngine, SqlErr},
  error::{Error, Result},
  exec::Outcome,
  host::host_match,
  module::repl,
  session::{MariaDbSession, VAR_NAME_LI, binlog, store},
};
/// One fully rendered `SHOW` result.
struct ShowTable {
  /// Result column names.
  col_li: Vec<String>,
  /// Result rows; `None` is SQL `NULL`.
  row_li: Vec<Vec<Option<String>>>,
}
impl ShowTable {
  /// Builds one result with the supplied column names.
  fn new(col_li: &[&str]) -> Self {
    Self {
      col_li: col_li.iter().map(|name| (*name).to_owned()).collect(),
      row_li: Vec::new(),
    }
  }
  /// Appends one row.
  fn push(&mut self, row: Vec<Option<String>>) {
    self.row_li.push(row);
  }
  /// Wraps a table rendered by another module.
  fn from_parts(col_li: Vec<String>, row_li: Vec<Vec<Option<String>>>) -> Self {
    Self { col_li, row_li }
  }
}

impl binlog::BinlogTable {
  /// Converts the rendered binlog table into the shared `SHOW` shape.
  fn into_show(self) -> ShowTable {
    ShowTable::from_parts(self.col_li, self.row_li)
  }
}

/// Executes one `SHOW` statement.
pub(crate) async fn run<B: KvClient>(
  session: &MariaDbSession<B>,
  show: &ShowStmt,
) -> Result<Outcome> {
  let engine = session.engine()?;
  engine.status().record_select();
  let dir = engine.directory_snapshot();
  let host = session.peer_host.as_deref().unwrap_or("%");
  engine.acl_mut().ensure_login(&session.identity, host);
  let mut table = match &show.target {
    ShowTarget::Variable(name) => show_variable(session, name, show.filter.as_deref())?,
    ShowTarget::VariableList { scope } => {
      show_variable_list(session, *scope, show.filter.as_deref())
    }
    ShowTarget::StatusList { .. } => show_status(&engine, show.filter.as_deref()),
    ShowTarget::DatabaseList | ShowTarget::SchemaList => show_database_list(session, &dir)?,
    ShowTarget::TableList { schema, full } => {
      show_table_list(session, &dir, schema.as_ref(), *full)?
    }
    ShowTarget::ColumnList {
      table,
      schema,
      full,
    } => show_column_list(session, &dir, table, schema.as_ref(), *full)?,
    ShowTarget::IndexList { table, schema } => show_index(session, &dir, table, schema.as_ref())?,
    ShowTarget::TableStatus { schema } => show_table_status(session, &dir, schema.as_ref())?,
    ShowTarget::CreateTable(name) => show_create_table(session, &dir, name)?,
    ShowTarget::CreateDatabase(name) => {
      if !MariaDbSysView::is_system_schema(name.as_str())
        && find_database(session, &dir, name.as_str()).is_none()
      {
        return Err(unknown_database(name.as_str()));
      }
      show_create_database(name)
    }
    ShowTarget::EngineList => show_engine_list(),
    ShowTarget::CharsetList { pattern } => show_charset_list(pattern.as_deref()),
    ShowTarget::CollationList { pattern } => show_collation_list(pattern.as_deref()),
    ShowTarget::MasterStatus => binlog::show_master_status(session).await?.into_show(),
    ShowTarget::SlaveStatus => {
      let (col_li, row_li) = repl::show_slave_status(session).await?;
      ShowTable::from_parts(col_li, row_li)
    }
    ShowTarget::BinaryLogs => binlog::show_binary_logs(session).await?.into_show(),
    ShowTarget::BinlogEvents {
      log_name,
      from_pos,
      limit,
      ..
    } => binlog::show_binlog_events(session, log_name.as_deref(), *from_pos, *limit)
      .await?
      .into_show(),
    ShowTarget::TriggerList { schema } => {
      routine::show_trigger_list(session, &dir, schema.as_ref()).await?
    }
    ShowTarget::ProcedureStatus | ShowTarget::FunctionStatus => {
      routine::show_routine_status(
        session,
        &dir,
        matches!(show.target, ShowTarget::FunctionStatus),
      )
      .await?
    }
    ShowTarget::EventList { .. } => {
      // The event directory stays empty by design: the engine has no
      // `CREATE EVENT` parser, persistence or scheduler yet, so `SHOW
      // EVENTS` keeps only its column layout, mirroring
      // `information_schema.EVENTS`.
      ShowTable::new(&[
        "Db",
        "Name",
        "Definer",
        "Time zone",
        "Type",
        "Execute at",
        "Interval value",
        "Interval field",
        "Starts",
        "Ends",
        "Status",
        "Originator",
        "character_set_client",
        "collation_connection",
        "Database Collation",
      ])
    }
    ShowTarget::ProcessList { full } => show_processlist(session, *full)?,
    ShowTarget::GrantList { user, host } => show_grant_list(&engine, session, user, host)?,
    ShowTarget::WarningList | ShowTarget::ErrorList => {
      ShowTable::new(&["Level", "Code", "Message"])
    }
  };
  if let Some(pattern) = &show.filter {
    let col_idx = match show.target {
      ShowTarget::TableList { .. }
      | ShowTarget::ColumnList { .. }
      | ShowTarget::DatabaseList
      | ShowTarget::SchemaList => Some(0usize),
      ShowTarget::ProcedureStatus | ShowTarget::FunctionStatus | ShowTarget::EventList { .. } => {
        Some(1usize)
      }
      // `SHOW TRIGGERS LIKE` narrows by the triggered table.
      ShowTarget::TriggerList { .. } => Some(2usize),
      _ => None,
    };
    if let Some(idx) = col_idx {
      table.row_li.retain(|row| {
        row
          .get(idx)
          .and_then(Option::as_deref)
          .is_some_and(|value| like_match(pattern, value))
      });
    }
  }
  if let Some(predicate) = &show.where_clause {
    table
      .row_li
      .retain(|row| eval_where(predicate, &table.col_li, row));
  }
  Ok(Outcome {
    col_name_li: table.col_li,
    col_type_li: Vec::new(),
    row_li: table
      .row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|value| value.map(String::into_bytes))
          .collect()
      })
      .collect(),
    has_row_set: true,
    affected_row_cnt: 0,
    last_insert_id: 0,
  })
}

/// Renders `SHOW DATABASES` / `SHOW SCHEMAS`.
fn show_database_list<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
) -> Result<ShowTable> {
  let mut table = ShowTable::new(&["Database"]);
  for schema in SYSTEM_SCHEMA_LI {
    table.push(vec![Some(schema.to_owned())]);
  }
  let admin = is_admin(&session.identity);
  let host = session.peer_host.as_deref().unwrap_or("%");
  let engine = session.engine()?;
  let acl = engine.acl();
  for (tenant_id, database) in dir.database_li() {
    if *tenant_id != session.identity.tenant_id
      || MariaDbSysView::is_system_schema(database.name.as_str())
    {
      continue;
    }
    if admin
      || acl.has_priv(
        session.identity.tenant_id,
        session.identity.role_name.as_str(),
        host,
        PrivTarget {
          db_name: database.name.as_str(),
          table_name: None,
        },
        PrivFlag::NONE,
      )
    {
      table.push(vec![Some(database.name.as_str().to_owned())]);
    }
  }
  Ok(table)
}

/// Renders `SHOW [FULL] TABLES`.
fn show_table_list<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  schema: Option<&Ident>,
  full: bool,
) -> Result<ShowTable> {
  let name = schema.map_or_else(
    || session.database().to_owned(),
    |ident| ident.as_str().to_owned(),
  );
  if MariaDbSysView::is_system_schema(&name) {
    return Ok(show_system_table_list(&name, full));
  }
  let Some(db) = find_database(session, dir, &name) else {
    return Err(unknown_database(&name));
  };
  ensure_db_visible(session, &db)?;
  let mut col_li = vec![format!("Tables_in_{}", db.name.as_str())];
  if full {
    col_li.push(String::from("Table_type"));
  }
  let mut table = ShowTable {
    col_li,
    row_li: Vec::new(),
  };
  for snapshot in dir.table_snapshot_li() {
    if snapshot.meta.tenant_id != session.identity.tenant_id || snapshot.meta.db_id != db.db_id {
      continue;
    }
    let mut row = vec![Some(snapshot.meta.name.as_str().to_owned())];
    if full {
      row.push(Some(String::from("BASE TABLE")));
    }
    table.push(row);
  }
  Ok(table)
}

/// Renders the tables of one synthesized system schema.
fn show_system_table_list(schema: &str, full: bool) -> ShowTable {
  let mut col_li = vec![format!("Tables_in_{schema}")];
  if full {
    col_li.push(String::from("Table_type"));
  }
  let mut table = ShowTable {
    col_li,
    row_li: Vec::new(),
  };
  for item in RELATION_LI {
    if !item.schema.eq_ignore_ascii_case(schema) {
      continue;
    }
    let mut row = vec![Some(item.name.to_owned())];
    if full {
      row.push(Some(String::from("SYSTEM VIEW")));
    }
    table.push(row);
  }
  table
}

/// Renders `SHOW [FULL] COLUMNS`.
fn show_column_list<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  name: &ObjectName,
  schema: Option<&Ident>,
  full: bool,
) -> Result<ShowTable> {
  let (schema_name, relation_name) = split_relation(name, schema, session);
  if MariaDbSysView::is_system_schema(&schema_name) {
    let Some(view) = relation(&schema_name, &relation_name) else {
      return Err(unknown_table(&schema_name, &relation_name));
    };
    return Ok(view_column_table(view.col_li, full));
  }
  let Some(db) = find_database(session, dir, &schema_name) else {
    return Err(unknown_database(&schema_name));
  };
  ensure_db_visible(session, &db)?;
  let Some(snapshot) = dir.table(SchemaId::new(db.db_id.get()), &relation_name) else {
    return Err(unknown_table(&schema_name, &relation_name));
  };
  Ok(table_column_table(&snapshot.meta, full))
}

/// Builds the column rows of one virtual relation.
fn view_column_table(col_li: &[VirtualColumn], full: bool) -> ShowTable {
  let mut table = ShowTable::new(if full {
    &[
      "Field",
      "Type",
      "Null",
      "Key",
      "Default",
      "Extra",
      "Collation",
      "Privileges",
      "Comment",
    ]
  } else {
    &["Field", "Type", "Null", "Key", "Default", "Extra"]
  });
  for column in col_li {
    let mut row = vec![
      Some(column.name.to_owned()),
      Some(column.sql_type.name().to_owned()),
      Some(if column.nullable { "YES" } else { "NO" }.to_owned()),
      Some(String::new()),
      None,
      Some(String::new()),
    ];
    if full {
      row.push(None);
      row.push(Some(String::from("select")));
      row.push(Some(String::new()));
    }
    table.push(row);
  }
  table
}

/// Builds the column rows of one stored table.
fn table_column_table(table_meta: &TableMeta, full: bool) -> ShowTable {
  let mut table = ShowTable::new(if full {
    &[
      "Field",
      "Type",
      "Null",
      "Key",
      "Default",
      "Extra",
      "Collation",
      "Privileges",
      "Comment",
    ]
  } else {
    &["Field", "Type", "Null", "Key", "Default", "Extra"]
  });
  let pk_col_li = primary_col_li(table_meta);
  for column in table_meta
    .column_li
    .iter()
    .filter(|column| !column.dropped && column.state.is_public())
  {
    let key = if pk_col_li.contains(&column.col_id) {
      "PRI"
    } else {
      ""
    };
    let mut row = vec![
      Some(column.name.as_str().to_owned()),
      Some(column_type(column.pg_type).to_owned()),
      Some(if column.not_null { "NO" } else { "YES" }.to_owned()),
      Some(key.to_owned()),
      column.default_val.as_ref().and_then(datum_text),
      Some(String::new()),
    ];
    if full {
      row.push(is_character(column.pg_type).then(|| String::from("utf8mb4_general_ci")));
      row.push(Some(String::from("select,insert,update,references")));
      row.push(Some(String::new()));
    }
    table.push(row);
  }
  table
}

/// Renders `SHOW INDEX`.
fn show_index<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  name: &ObjectName,
  schema: Option<&Ident>,
) -> Result<ShowTable> {
  let (schema_name, relation_name) = split_relation(name, schema, session);
  if MariaDbSysView::is_system_schema(&schema_name) {
    return Ok(ShowTable::new(&[
      "Table",
      "Non_unique",
      "Key_name",
      "Seq_in_index",
      "Column_name",
      "Collation",
      "Cardinality",
      "Sub_part",
      "Packed",
      "Null",
      "Index_type",
      "Comment",
      "Index_comment",
      "Ignored",
    ]));
  }
  let Some(db) = find_database(session, dir, &schema_name) else {
    return Err(unknown_database(&schema_name));
  };
  ensure_db_visible(session, &db)?;
  let Some(snapshot) = dir.table(SchemaId::new(db.db_id.get()), &relation_name) else {
    return Err(unknown_table(&schema_name, &relation_name));
  };
  let meta = &snapshot.meta;
  let mut table = ShowTable::new(&[
    "Table",
    "Non_unique",
    "Key_name",
    "Seq_in_index",
    "Column_name",
    "Collation",
    "Cardinality",
    "Sub_part",
    "Packed",
    "Null",
    "Index_type",
    "Comment",
    "Index_comment",
    "Ignored",
  ]);
  let pk_col_li = primary_col_li(meta);
  if !pk_col_li.is_empty() {
    push_index_row_li(&mut table, meta, "PRIMARY", &pk_col_li, 0);
  }
  for index in &meta.index_li {
    if index.state == IndexState::Public {
      push_index_row_li(
        &mut table,
        meta,
        index.name.as_str(),
        &index.key_col_li,
        i32::from(!index.unique),
      );
    }
  }
  Ok(table)
}

/// Appends the `SHOW INDEX` rows of one index.
fn push_index_row_li(
  table: &mut ShowTable,
  meta: &TableMeta,
  name: &str,
  key_col_li: &[ColId],
  non_unique: i32,
) {
  for (seq, col_id) in key_col_li.iter().enumerate() {
    let column = meta
      .column(*col_id)
      .map_or("", |column| column.name.as_str());
    table.push(vec![
      Some(meta.name.as_str().to_owned()),
      Some(non_unique.to_string()),
      Some(name.to_owned()),
      Some((seq + 1).to_string()),
      Some(column.to_owned()),
      Some(String::from("A")),
      Some(String::from("0")),
      None,
      None,
      Some(String::new()),
      Some(String::from("BTREE")),
      Some(String::new()),
      Some(String::new()),
      Some(String::from("NO")),
    ]);
  }
}

/// Appends one `SHOW TABLE STATUS` row.
fn push_table_status_row(table: &mut ShowTable, name: &str, engine: &str) {
  table.push(vec![
    Some(name.to_owned()),
    Some(engine.to_owned()),
    Some(String::from("10")),
    Some(String::from("Dynamic")),
    Some(String::from("0")),
    Some(String::from("0")),
    Some(String::from("0")),
    Some(String::from("0")),
    Some(String::from("0")),
    Some(String::from("0")),
    None,
    None,
    None,
    None,
    Some(String::from("utf8mb4_general_ci")),
    None,
    Some(String::new()),
    Some(String::new()),
  ]);
}

/// Renders `SHOW TABLE STATUS`.
fn show_table_status<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  schema: Option<&Ident>,
) -> Result<ShowTable> {
  let name = schema.map_or_else(
    || session.database().to_owned(),
    |ident| ident.as_str().to_owned(),
  );
  let mut table = ShowTable::new(&[
    "Name",
    "Engine",
    "Version",
    "Row_format",
    "Rows",
    "Avg_row_length",
    "Data_length",
    "Max_data_length",
    "Index_length",
    "Data_free",
    "Auto_increment",
    "Create_time",
    "Update_time",
    "Check_time",
    "Collation",
    "Checksum",
    "Create_options",
    "Comment",
  ]);
  if MariaDbSysView::is_system_schema(&name) {
    let engine_name = if name.eq_ignore_ascii_case(MYSQL_SCHEMA) {
      "InnoDB"
    } else {
      "MEMORY"
    };
    for rel in RELATION_LI {
      if rel.schema.eq_ignore_ascii_case(&name) {
        push_table_status_row(&mut table, rel.name, engine_name);
      }
    }
    return Ok(table);
  }
  let Some(db) = find_database(session, dir, &name) else {
    return Err(unknown_database(&name));
  };
  ensure_db_visible(session, &db)?;
  for snapshot in dir.table_snapshot_li() {
    if snapshot.meta.tenant_id != session.identity.tenant_id || snapshot.meta.db_id != db.db_id {
      continue;
    }
    push_table_status_row(&mut table, snapshot.meta.name.as_str(), "InnoDB");
  }
  Ok(table)
}

/// Renders `SHOW CREATE TABLE`.
fn show_create_table<B: KvClient>(
  session: &MariaDbSession<B>,
  dir: &Directory,
  name: &ObjectName,
) -> Result<ShowTable> {
  let (schema_name, relation_name) = split_relation(name, None, session);
  let Some(db) = find_database(session, dir, &schema_name) else {
    return Err(unknown_database(&schema_name));
  };
  ensure_db_visible(session, &db)?;
  let Some(snapshot) = dir.table(SchemaId::new(db.db_id.get()), &relation_name) else {
    return Err(unknown_table(&schema_name, &relation_name));
  };
  let mut table = ShowTable::new(&["Table", "Create Table"]);
  table.push(vec![
    Some(snapshot.meta.name.as_str().to_owned()),
    Some(create_table_sql(&snapshot.meta)),
  ]);
  Ok(table)
}

/// Renders `SHOW CREATE DATABASE`.
fn show_create_database(name: &Ident) -> ShowTable {
  let mut table = ShowTable::new(&["Database", "Create Database"]);
  table.push(vec![
    Some(name.as_str().to_owned()),
    Some(format!(
      "CREATE DATABASE `{}` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci */",
      name.as_str()
    )),
  ]);
  table
}

/// Renders one `SHOW <variable>`.
fn show_variable<B: KvClient>(
  session: &MariaDbSession<B>,
  name: &Ident,
  _filter: Option<&str>,
) -> Result<ShowTable> {
  let key = name.as_str().trim_start_matches('@');
  let value = store::var_text_or_empty(&session.var, key);
  let mut table = ShowTable::new(&[key]);
  table.push(vec![Some(value)]);
  Ok(table)
}

/// Renders `SHOW [GLOBAL|SESSION] VARIABLES`.
fn show_variable_list<B: KvClient>(
  session: &MariaDbSession<B>,
  _scope: ShowScope,
  filter: Option<&str>,
) -> ShowTable {
  let mut table = ShowTable::new(&["Variable_name", "Value"]);
  for name in VAR_NAME_LI.into_iter().chain(["license"]) {
    if let Some(pattern) = filter
      && !like_match(pattern, name)
    {
      continue;
    }
    let value = store::var_text_or_empty(&session.var, name);
    table.push(vec![Some(name.to_owned()), Some(value)]);
  }
  table
}

/// Renders `SHOW ENGINES`.
fn show_engine_list() -> ShowTable {
  let mut table = ShowTable::new(&[
    "Engine",
    "Support",
    "Comment",
    "Transactions",
    "XA",
    "Savepoints",
  ]);
  for spec in ENGINE_SPEC_LI {
    let tx = if spec.transactions { "YES" } else { "NO" };
    table.push(vec![
      Some(spec.name.to_owned()),
      Some(spec.support.to_owned()),
      Some(spec.comment.to_owned()),
      Some(tx.to_owned()),
      Some(tx.to_owned()),
      Some(tx.to_owned()),
    ]);
  }
  table
}

/// Renders `SHOW CHARACTER SET`.
fn show_charset_list(filter: Option<&str>) -> ShowTable {
  let mut table = ShowTable::new(&["Charset", "Description", "Default collation", "Maxlen"]);
  for spec in CHARSET_SPEC_LI {
    if let Some(pattern) = filter
      && !like_match(pattern, spec.name)
    {
      continue;
    }
    table.push(vec![
      Some(spec.name.to_owned()),
      Some(spec.description.to_owned()),
      Some(spec.default_collation.to_owned()),
      Some(spec.maxlen.to_string()),
    ]);
  }
  table
}

/// Renders `SHOW COLLATION`.
fn show_collation_list(filter: Option<&str>) -> ShowTable {
  let mut table = ShowTable::new(&[
    "Collation",
    "Charset",
    "Id",
    "Default",
    "Compiled",
    "Sortlen",
  ]);
  for spec in COLLATION_SPEC_LI {
    if let Some(pattern) = filter
      && !like_match(pattern, spec.name)
    {
      continue;
    }
    table.push(vec![
      Some(spec.name.to_owned()),
      Some(spec.charset.to_owned()),
      Some(spec.id.to_string()),
      Some(if spec.is_default { "Yes" } else { "" }.to_owned()),
      Some(String::from("Yes")),
      Some(spec.sortlen.to_string()),
    ]);
  }
  table
}

/// Renders `SHOW GRANTS [FOR user]`.
fn show_grant_list<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  user: &Option<Ident>,
  host: &Option<String>,
) -> Result<ShowTable> {
  let name = user.as_ref().map_or_else(
    || session.identity.role_name.as_str().to_owned(),
    |ident| ident.as_str().to_owned(),
  );
  let host = host.clone().unwrap_or_else(|| {
    if user.is_some() {
      String::from("%")
    } else {
      session.peer_host.as_deref().unwrap_or("%").to_owned()
    }
  });
  let self_host = session.peer_host.as_deref().unwrap_or("%");
  let admin = is_admin(&session.identity);
  if user.is_some()
    && !admin
    && (name != session.identity.role_name.as_str() || !host_match(&host, self_host))
  {
    return Err(Error::from(SqlErr::new(
      1142,
      "42000",
      "Access denied; you need the SELECT privilege on mysql.* for this operation",
    )));
  }
  let acl = engine.acl();
  // A caller inspecting its own account may spell the host as the stored
  // pattern (`%` or a CIDR range) or as the real peer address; resolve to
  // whichever record actually matched. Only an administrator naming another
  // account keeps exact identifier lookup so `'user'@'other-host'` still
  // reports `1141`.
  let account_host = if user.is_none() || !admin {
    acl.matched_host(session.identity.tenant_id, &name, self_host)
  } else {
    acl
      .has_account(session.identity.tenant_id, &name, &host)
      .then(|| host.clone())
  };
  let Some(account_host) = account_host else {
    return Err(Error::from(SqlErr::new(
      1141,
      "42000",
      format!("There is no such grant defined for user '{name}' on host '{host}'"),
    )));
  };
  let sql_li = acl.grant_sql_li(session.identity.tenant_id, &name, &account_host);
  drop(acl);
  let column = format!("Grants for {name}@{host}");
  let mut table = ShowTable::new(&[column.as_str()]);
  for sql in sql_li {
    table.push(vec![Some(sql)]);
  }
  Ok(table)
}
