//! Persisted views, stored routines and triggers.
//!
//! Object descriptors live in the shared catalog tables (`view`, `trigger` and
//! `extension`), so a routine created on one node is visible on every other
//! node and after a restart. The payload keeps the submitted definition text
//! exactly once; `CALL` re-parses that definition into the same IR the parser
//! produces, and the shared PSM front end lowers it onto the routine VM.

use std::time::Instant;

use anydb_autoid::{AutoIdCfg, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget, now_ms};
use anydb_catalog::{
  Catalog, DatabaseMeta, Error as CatalogError, MetaKind, MetaObject,
  wire::{Reader, Writer},
};
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{DictProgram, DictProgramKind, set_program_row_li};
use anydb_sql_ir::{ObjectName, RoutineDef, RoutineKind, TriggerDef};
use hipstr::LocalHipStr;

use crate::{
  engine::{MariaDbEngine, SqlErr, object_name_tail},
  error::{Error, Result},
  session::MariaDbSession,
};

mod host;

pub(crate) use host::run_call;

/// Magic header of the legacy persisted program payload.
const PROGRAM_MAGIC_V1: &[u8; 4] = b"PRG1";

/// Magic header of the current persisted program payload.
const PROGRAM_MAGIC_V2: &[u8; 4] = b"PRG2";

/// Kind of one persisted program object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProgramKind {
  /// `CREATE VIEW`.
  View,
  /// `CREATE PROCEDURE`.
  Procedure,
  /// `CREATE FUNCTION`.
  Function,
  /// `CREATE TRIGGER`.
  Trigger,
}

impl ProgramKind {
  /// Catalog table holding this kind.
  const fn meta_kind(self) -> MetaKind {
    match self {
      Self::View => MetaKind::View,
      Self::Procedure | Self::Function => MetaKind::Extension,
      Self::Trigger => MetaKind::Trigger,
    }
  }

  /// Payload tag of this kind.
  const fn tag(self) -> u8 {
    match self {
      Self::View => 0,
      Self::Procedure => 1,
      Self::Function => 2,
      Self::Trigger => 3,
    }
  }

  /// Parses one payload tag.
  const fn from_tag(tag: u8) -> Option<Self> {
    Some(match tag {
      0 => Self::View,
      1 => Self::Procedure,
      2 => Self::Function,
      3 => Self::Trigger,
      _ => return None,
    })
  }

  /// MariaDB object keyword used by diagnostics.
  const fn keyword(self) -> &'static str {
    match self {
      Self::View => "VIEW",
      Self::Procedure => "PROCEDURE",
      Self::Function => "FUNCTION",
      Self::Trigger => "TRIGGER",
    }
  }
}

/// One persisted program object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Program {
  /// Object class.
  pub kind: ProgramKind,
  /// Unqualified object name.
  pub name: String,
  /// Submitted `CREATE` text.
  pub raw: String,
  /// Triggered table, empty for other kinds.
  pub table: String,
  /// `DEFINER` account as `user@host`, empty for legacy payloads.
  pub definer: String,
  /// Creation instant in Unix milliseconds, `0` for legacy payloads.
  pub created_ms: u64,
}

impl Program {
  /// Encodes the payload stored in the catalog row.
  fn encode(&self) -> Result<Vec<u8>> {
    let mut w = Writer::new(PROGRAM_MAGIC_V2);
    w.u8(self.kind.tag());
    w.text(&self.name)
      .and_then(|()| w.opt_raw(Some(self.raw.as_bytes())))
      .and_then(|()| w.text(&self.table))
      .and_then(|()| w.text(&self.definer))
      .map_err(|err| catalog_err(err.into()))?;
    w.u64(self.created_ms);
    Ok(w.buf)
  }

  /// Decodes one catalog payload, or `None` for a foreign extension row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Option<Self>> {
    // `PRG2` appends the definer account and creation instant; `PRG1` rows
    // written before that format keep decoding with both fields unknown.
    let (body, has_stamp) = if let Some(body) = raw.strip_prefix(PROGRAM_MAGIC_V2.as_slice()) {
      (body, true)
    } else if let Some(body) = raw.strip_prefix(PROGRAM_MAGIC_V1.as_slice()) {
      (body, false)
    } else {
      return Ok(None);
    };
    let mut r = Reader::new(body);
    let tag = r.u8().map_err(|err| catalog_err(err.into()))?;
    let Some(kind) = ProgramKind::from_tag(tag) else {
      return Err(Error::from(SqlErr::internal(
        "unknown program payload kind",
      )));
    };
    let name = r.text().map_err(catalog_err)?.to_string();
    let raw = r.opt_raw().map_err(catalog_err)?.unwrap_or_default();
    let table = r.text().map_err(catalog_err)?.to_string();
    let (definer, created_ms) = if has_stamp {
      let definer = r.text().map_err(catalog_err)?.to_string();
      let created_ms = r.u64().map_err(|err| catalog_err(err.into()))?;
      (definer, created_ms)
    } else {
      (String::new(), 0)
    };
    if !r.is_empty() {
      return Err(Error::from(SqlErr::internal("trailing program payload")));
    }
    let raw = String::from_utf8(raw)
      .map_err(|_| Error::from(SqlErr::internal("program definition is not UTF-8")))?;
    Ok(Some(Self {
      kind,
      name,
      raw,
      table,
      definer,
      created_ms,
    }))
  }

  /// Maps one persisted program onto its dictionary directory entry.
  ///
  /// Views are catalogued through the ordinary `TABLES` path, so they publish
  /// no program entry.
  pub(crate) fn to_dict(&self, tenant: u64, db: &str) -> Option<DictProgram> {
    let kind = match self.kind {
      ProgramKind::Procedure => DictProgramKind::Procedure,
      ProgramKind::Function => DictProgramKind::Function,
      ProgramKind::Trigger => DictProgramKind::Trigger,
      ProgramKind::View => return None,
    };
    Some(DictProgram {
      tenant,
      kind,
      db: db.to_owned(),
      name: self.name.clone(),
      raw: self.raw.clone(),
      table: self.table.clone(),
      definer: self.definer.clone(),
      created_ms: self.created_ms,
    })
  }
}

/// Builds a catalog client over the listener backend.
pub(crate) fn catalog<B: KvClient>(engine: &MariaDbEngine<B>) -> Result<Catalog<B>> {
  Catalog::new(engine.backend().clone())
    .map_err(|err| Error::from(SqlErr::internal(format!("catalog unavailable: {err}"))))
}

/// Allocates one catalog object identifier.
async fn next_object_id<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<u64> {
  let store = TiKvAutoIdStore::new(engine.backend().clone());
  let alloc = SysIdAllocator::new(store, AutoIdCfg::default())
    .map_err(|err| Error::from(SqlErr::internal(format!("id allocator failed: {err}"))))?;
  let oid = alloc
    .next_oid(session.identity.tenant_id, db_id, now_ms(), budget)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("id allocation failed: {err}"))))?;
  Ok(u64::from(oid))
}

/// Resolves the database named by `name`, or the selected database.
async fn target_db<B: KvClient>(
  session: &MariaDbSession<B>,
  name: &ObjectName,
) -> Result<DatabaseMeta> {
  let engine = session.engine()?;
  let db_name = if name.part_li.len() > 1 {
    name.part_li.get(name.part_li.len() - 2).map_or_else(
      || session.database().to_owned(),
      |part| part.as_str().to_owned(),
    )
  } else {
    session.database().to_owned()
  };
  if db_name.is_empty() {
    return Err(Error::from(SqlErr::new(
      1046,
      "3D000",
      "No database selected",
    )));
  }
  if name.part_li.len() <= 1 {
    return engine
      .ensure_database(session.identity.tenant_id, &db_name, budget(session))
      .await
      .map_err(Error::from);
  }
  engine
    .database(session.identity.tenant_id, &db_name)
    .ok_or_else(|| {
      Error::from(SqlErr::new(
        1049,
        "42000",
        format!("Unknown database '{db_name}'"),
      ))
    })
}

/// Resolves the currently selected database.
async fn current_db<B: KvClient>(session: &MariaDbSession<B>) -> Result<DatabaseMeta> {
  target_db(session, &ObjectName::new(Vec::new())).await
}

/// Lists every program of one kind in the selected database.
pub(super) async fn list<B: KvClient>(
  session: &MariaDbSession<B>,
  kind: ProgramKind,
) -> Result<Vec<Program>> {
  let db = current_db(session).await?;
  list_in_db(session, session.identity.tenant_id, &db, kind).await
}

/// Lists every program of one kind inside `db` owned by `tenant_id`.
///
/// The tenant is spelled separately from the session so the dictionary
/// publisher can walk every tenant of the listener, not only the caller's.
pub(super) async fn list_in_db<B: KvClient>(
  session: &MariaDbSession<B>,
  tenant_id: TenantId,
  db: &DatabaseMeta,
  kind: ProgramKind,
) -> Result<Vec<Program>> {
  let engine = session.engine()?;
  let cat = catalog(&engine)?;
  let budget = budget(session);
  let schema_id = SchemaId::new(db.db_id.get());
  let meta_li = match kind.meta_kind() {
    MetaKind::View => {
      cat
        .list_view_li(tenant_id, db.db_id, schema_id, budget)
        .await
    }
    MetaKind::Trigger => {
      cat
        .list_trigger_li(tenant_id, db.db_id, schema_id, budget)
        .await
    }
    MetaKind::Extension => {
      cat
        .list_extension_li(tenant_id, db.db_id, schema_id, budget)
        .await
    }
    _ => return Err(Error::from(SqlErr::internal("unsupported program kind"))),
  }
  .map_err(catalog_err)?;
  let mut out = Vec::new();
  for meta in meta_li {
    if let Some(program) = Program::decode(&meta.payload)?
      && program.kind == kind
    {
      out.push(program);
    }
  }
  out.sort_by(|left, right| left.name.cmp(&right.name));
  Ok(out)
}

/// Finds one program by name, case-insensitively.
pub(super) async fn find<B: KvClient>(
  session: &MariaDbSession<B>,
  kind: ProgramKind,
  name: &str,
) -> Result<Option<Program>> {
  Ok(
    list(session, kind)
      .await?
      .into_iter()
      .find(|program| program.name.eq_ignore_ascii_case(name)),
  )
}

/// Replacement rules of one `CREATE` statement.
#[derive(Debug, Clone, Copy)]
struct CreateMode {
  /// Whether `OR REPLACE` was present.
  replace: bool,
  /// Whether `IF NOT EXISTS` was present.
  if_not_exists: bool,
}

/// Persists one `CREATE` definition.
async fn put<B: KvClient>(
  session: &MariaDbSession<B>,
  kind: ProgramKind,
  name: &ObjectName,
  raw: &str,
  table: &str,
  mode: CreateMode,
) -> Result<()> {
  let db = target_db(session, name).await?;
  let plain = object_name_tail(name);
  let existing = list_in_db(session, session.identity.tenant_id, &db, kind).await?;
  let found = existing
    .iter()
    .find(|program| program.name.eq_ignore_ascii_case(plain));
  if found.is_some() && !mode.replace {
    if mode.if_not_exists {
      return Ok(());
    }
    return Err(Error::from(SqlErr::new(
      1050,
      "42S01",
      format!("Table '{plain}' already exists"),
    )));
  }
  let engine = session.engine()?;
  let budget = budget(session);
  let cat = catalog(&engine)?;
  let schema_id = SchemaId::new(db.db_id.get());
  let (object_id, version) = match found {
    Some(program) => (
      old_object_id(&cat, session, &db, kind, &program.name, budget).await?,
      2,
    ),
    None => (next_object_id(&engine, session, db.db_id, budget).await?, 1),
  };
  let program = Program {
    kind,
    name: plain.to_owned(),
    raw: raw.to_owned(),
    table: table.to_owned(),
    definer: session_definer(session),
    created_ms: now_ms(),
  };
  let meta = MetaObject {
    tenant_id: session.identity.tenant_id,
    db_id: db.db_id,
    schema_id,
    object_id,
    name: LocalHipStr::from(plain.to_owned()),
    pg_oid: u32::try_from(object_id).unwrap_or(0),
    version,
    payload: program.encode()?,
  };
  match kind.meta_kind() {
    MetaKind::View => cat.put_view(&meta, budget).await,
    MetaKind::Trigger => cat.put_trigger(&meta, budget).await,
    MetaKind::Extension => cat.put_extension(&meta, budget).await,
    _ => return Err(Error::from(SqlErr::internal("unsupported program kind"))),
  }
  .map_err(catalog_err)?;
  publish_dict(session).await
}

/// Resolves the identifier of one existing catalog row.
async fn old_object_id<B: KvClient>(
  cat: &Catalog<B>,
  session: &MariaDbSession<B>,
  db: &DatabaseMeta,
  kind: ProgramKind,
  name: &str,
  budget: TimeoutBudget,
) -> Result<u64> {
  let schema_id = SchemaId::new(db.db_id.get());
  let meta_li = match kind.meta_kind() {
    MetaKind::View => {
      cat
        .list_view_li(session.identity.tenant_id, db.db_id, schema_id, budget)
        .await
    }
    MetaKind::Trigger => {
      cat
        .list_trigger_li(session.identity.tenant_id, db.db_id, schema_id, budget)
        .await
    }
    _ => {
      cat
        .list_extension_li(session.identity.tenant_id, db.db_id, schema_id, budget)
        .await
    }
  }
  .map_err(catalog_err)?;
  meta_li
    .into_iter()
    .find(|meta| meta.name.as_str().eq_ignore_ascii_case(name))
    .map_or(
      Err(Error::from(SqlErr::internal(
        "existing program row vanished",
      ))),
      |meta| Ok(meta.object_id),
    )
}

/// Drops one program by name.
async fn drop_one<B: KvClient>(
  session: &MariaDbSession<B>,
  kind: ProgramKind,
  name: &ObjectName,
  if_exists: bool,
) -> Result<()> {
  let db = target_db(session, name).await?;
  let plain = object_name_tail(name);
  let engine = session.engine()?;
  let budget = budget(session);
  let cat = catalog(&engine)?;
  let schema_id = SchemaId::new(db.db_id.get());
  let Ok(object_id) = old_object_id(&cat, session, &db, kind, plain, budget).await else {
    if if_exists {
      return Ok(());
    }
    return Err(unknown_program(kind, plain));
  };
  match kind.meta_kind() {
    MetaKind::View => {
      cat
        .delete_view(
          session.identity.tenant_id,
          db.db_id,
          schema_id,
          object_id,
          budget,
        )
        .await
    }
    MetaKind::Trigger => {
      cat
        .delete_trigger(
          session.identity.tenant_id,
          db.db_id,
          schema_id,
          object_id,
          budget,
        )
        .await
    }
    MetaKind::Extension => {
      cat
        .delete_extension(
          session.identity.tenant_id,
          db.db_id,
          schema_id,
          object_id,
          budget,
        )
        .await
    }
    _ => return Err(Error::from(SqlErr::internal("unsupported program kind"))),
  }
  .map_err(catalog_err)?;
  publish_dict(session).await
}

/// Persists one `CREATE TRIGGER`, then refreshes the dictionary snapshot.
pub(crate) async fn create_trigger<B: KvClient>(
  session: &MariaDbSession<B>,
  def: &TriggerDef,
  raw: &str,
) -> Result<()> {
  host::create_trigger(session, def, raw).await?;
  publish_dict(session).await
}

/// Drops triggers, then refreshes the dictionary snapshot.
pub(crate) async fn drop_trigger<B: KvClient>(
  session: &MariaDbSession<B>,
  name_li: &[ObjectName],
  if_exists: bool,
) -> Result<()> {
  host::drop_trigger(session, name_li, if_exists).await?;
  publish_dict(session).await
}

/// Builds the native diagnostic of a missing stored program.
fn unknown_program(kind: ProgramKind, name: &str) -> Error {
  Error::from(SqlErr::new(
    1305,
    "42000",
    format!("{} {} does not exist", kind.keyword(), name),
  ))
}

/// Budget of one metadata statement.
fn budget<B: KvClient>(session: &MariaDbSession<B>) -> TimeoutBudget {
  session.statement_budget(Instant::now())
}

/// `DEFINER` account of the calling session as `user@host`.
fn session_definer<B: KvClient>(session: &MariaDbSession<B>) -> String {
  format!(
    "{}@{}",
    session.identity.role_name,
    session.peer_host.as_deref().unwrap_or("%")
  )
}

/// Refreshes the dictionary snapshot the routine views render from.
///
/// The snapshot covers every routine and trigger of every tenant served by
/// this listener; `INFORMATION_SCHEMA.ROUTINES`, `TRIGGERS` and `PARAMETERS`
/// clamp it to the caller at render time. Publishing runs after each catalog
/// mutation on the core that later renders the views, so the read never
/// crosses threads.
async fn publish_dict<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  let engine = session.engine()?;
  let dir = engine.directory_snapshot();
  let mut row_li = Vec::new();
  for (tenant_id, db) in dir.database_li() {
    let db_name = db.name.as_str().to_owned();
    let tenant = tenant_id.get();
    for kind in [
      ProgramKind::Procedure,
      ProgramKind::Function,
      ProgramKind::Trigger,
    ] {
      for program in list_in_db(session, *tenant_id, db, kind).await? {
        if let Some(row) = program.to_dict(tenant, &db_name) {
          row_li.push(row);
        }
      }
    }
  }
  set_program_row_li(row_li);
  Ok(())
}

/// Maps one catalog failure onto the server diagnostic.
fn catalog_err(err: CatalogError) -> Error {
  Error::from(SqlErr::internal(format!("catalog failure: {err}")))
}

/// Persists one `CREATE PROCEDURE` or `CREATE FUNCTION`.
pub(crate) async fn create_routine<B: KvClient>(
  session: &MariaDbSession<B>,
  def: &RoutineDef,
  raw: &str,
) -> Result<()> {
  let kind = match def.kind {
    RoutineKind::Procedure => ProgramKind::Procedure,
    RoutineKind::Function => ProgramKind::Function,
  };
  put(
    session,
    kind,
    &def.name,
    raw,
    "",
    CreateMode {
      replace: false,
      if_not_exists: false,
    },
  )
  .await
}

/// Drops stored routines of one kind.
pub(crate) async fn drop_routine<B: KvClient>(
  session: &MariaDbSession<B>,
  kind: RoutineKind,
  name_li: &[ObjectName],
  if_exists: bool,
) -> Result<()> {
  let kind = match kind {
    RoutineKind::Procedure => ProgramKind::Procedure,
    RoutineKind::Function => ProgramKind::Function,
  };
  for name in name_li {
    drop_one(session, kind, name, if_exists).await?;
  }
  Ok(())
}

/// Persists one `CREATE VIEW`.
pub(crate) async fn create_view<B: KvClient>(
  session: &MariaDbSession<B>,
  name: &ObjectName,
  raw: &str,
  replace: bool,
  if_not_exists: bool,
) -> Result<()> {
  put(
    session,
    ProgramKind::View,
    name,
    raw,
    "",
    CreateMode {
      replace,
      if_not_exists,
    },
  )
  .await
}

/// Drops views by name.
pub(crate) async fn drop_view<B: KvClient>(
  session: &MariaDbSession<B>,
  view_li: &[ObjectName],
  if_exists: bool,
) -> Result<()> {
  for name in view_li {
    drop_one(session, ProgramKind::View, name, if_exists).await?;
  }
  Ok(())
}

/// Parses one client statement, keeping a stored-program body in one chunk.
///
/// MariaDB clients send `CREATE PROCEDURE`, `CREATE FUNCTION` and
/// `CREATE TRIGGER` as one command even though the body contains semicolons.
/// The shared splitter honors `DELIMITER` directives, so a stored-program
/// command is wrapped in one before parsing while the stored definition keeps
/// its original text.
pub(crate) fn parse_statement(sql: &str) -> Result<Vec<anydb_sql_ir::IrStmt>> {
  if !is_stored_program(sql) {
    return anydb_mariadb_parser::parse_native(sql).map_err(Error::Parse);
  }
  let wrapped = format!("DELIMITER $$\n{sql}\n$$");
  anydb_mariadb_parser::parse_native(&wrapped).map_err(Error::Parse)
}

/// Whether `sql` defines a stored routine or trigger.
fn is_stored_program(sql: &str) -> bool {
  let word_li: Vec<String> = sql
    .split_whitespace()
    .take(6)
    .map(|word| {
      word
        .trim_matches(|ch: char| !ch.is_ascii_alphanumeric())
        .to_ascii_uppercase()
    })
    .collect();
  word_li.first().is_some_and(|word| word == "CREATE")
    && word_li
      .iter()
      .any(|word| matches!(word.as_str(), "PROCEDURE" | "FUNCTION" | "TRIGGER"))
}
