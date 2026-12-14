//! Planner-facing view of the MariaDB virtual catalog.
//!
//! The sysview crate owns the relation schemas and the row renderer; this
//! module injects them into the shared planner and converts the rendered values
//! into executor rows.

use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, PrivFlag, RoleId, SchemaId, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_exec::{DataRow, Error as ExecError, Result as ExecResult, RowChunkSource};
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{
  DictCursor, DictGrant, DictScanSession, DictScope, DictSnapshot, DictUsage, DictUser, DictValue,
  DictVar, MariaDbSysView, VirtualRelation, program_row_li, relation,
};
use anydb_plan::{SysCatalogProvider, TableSnapshot};
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_usage::UsageCounter;
use hipstr::LocalHipStr;

use crate::{
  exec::QueryCtx,
  host::host_match,
  session::{VAR_NAME_LI, store},
};

/// First logical table identifier reserved for synthesized relations.
const VIRTUAL_TABLE_BASE: u64 = 9_000_000;

/// Zero-cost provider injected into the shared planner for MariaDB.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MariaDbSysCatalog;

impl SysViewProviderSpi for MariaDbSysCatalog {
  fn is_system_schema(schema: &str) -> bool {
    MariaDbSysView::is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    MariaDbSysView::implicit_system_schema()
  }

  fn system_schema_id() -> SchemaId {
    MariaDbSysView::system_schema_id()
  }

  fn system_schema_name() -> &'static str {
    MariaDbSysView::system_schema_name()
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    MariaDbSysView::system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    MariaDbSysView::system_schema_name_of(schema)
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    MariaDbSysView::system_schema_name_of_id(schema_id)
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    MariaDbSysView::is_system_relation(schema, name)
  }

  fn is_billing_view(view_id: u32) -> bool {
    MariaDbSysView::is_billing_view(view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    MariaDbSysView::is_tenant_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    MariaDbSysView::is_readonly_system_id(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    MariaDbSysView::is_typeof_fn(name)
  }
}

impl SysCatalogProvider for MariaDbSysCatalog {
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot> {
    relation(schema, name).map(|view| virtual_relation(view, name))
  }
}

/// Builds one detached table snapshot preserving the caller's relation name spelling.
fn virtual_relation(view: &VirtualRelation, name: &str) -> TableSnapshot {
  let mut column_li = Vec::with_capacity(view.col_li.len());
  for (index, column) in view.col_li.iter().enumerate() {
    let Some(col_id) = u32::try_from(index + 1).ok() else {
      continue;
    };
    let mut meta = ColumnMeta::new(ColId::new(col_id), column.name, column.sql_type);
    meta.not_null = !column.nullable;
    column_li.push(meta);
  }
  let table_id = TableId::new(VIRTUAL_TABLE_BASE.saturating_add(u64::from(view.view_id)));
  let meta = TableMeta {
    tenant_id: TenantId::default(),
    db_id: DatabaseId::default(),
    schema_id: schema_id(view.schema),
    table_id,
    name: LocalHipStr::from(name),
    pg_oid: view.view_id,
    phys_table_id: i64::try_from(table_id.get()).unwrap_or(i64::MAX),
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

/// Maps one synthesized schema name onto its identifier.
#[must_use]
pub fn schema_id(schema: &str) -> SchemaId {
  MariaDbSysView::system_schema_of(schema).unwrap_or(MariaDbSysView::system_schema_id())
}

/// Builds the owned metadata snapshot and caller session of one scan.
///
/// Building the snapshot copies descriptors, not rendered rows: the cursor
/// later renders one bounded batch at a time from it.
#[must_use]
pub fn scan_inputs<B: KvClient>(ctx: &QueryCtx<'_, B>) -> (Rc<DictSnapshot>, DictScanSession) {
  let dir = ctx.dir;
  let database_li = dir.database_li().to_vec();
  let table_li = dir
    .table_snapshot_li()
    .iter()
    .map(|snapshot| snapshot.meta.clone())
    .collect();
  let acl = ctx.engine.acl();
  let user_li = acl.dict_user_li();
  let grant_li = acl.grant_li().to_vec();
  drop(acl);
  let priv_flag = caller_priv_flag(&user_li, &grant_li, ctx);
  let usage_li = vec![DictUsage {
    tenant_id: ctx.tenant_id,
    db_id: ctx.db.db_id,
    db_name: ctx.db.name.as_str().to_owned(),
    engine: String::from("MariaDB"),
    window_start_ms: ctx.usage.window_start_ms,
    counter: UsageCounter::from_slice(ctx.usage),
  }];
  let program_li = program_row_li();
  let var_li = session_var_li(ctx);
  let session = DictScanSession {
    tenant_id: ctx.tenant_id,
    db_id: ctx.db.db_id,
    db_name: ctx.db.name.as_str().to_owned(),
    user: ctx.user.to_owned(),
    host: ctx.host.to_owned(),
    role_id: ctx.role_id,
    priv_flag,
    is_admin: ctx.is_admin,
    connection_id: ctx.connection_id,
    var_li,
  };
  (
    Rc::new(DictSnapshot::new(
      database_li,
      table_li,
      user_li,
      grant_li,
      usage_li,
      program_li,
    )),
    session,
  )
}

/// Chunked row source of one virtual relation.
pub struct SysViewSource {
  snapshot: Rc<DictSnapshot>,
  session: DictScanSession,
  view_id: u32,
  cursor: Option<DictCursor>,
}

impl SysViewSource {
  /// Opens a cursor over one relation.
  #[must_use]
  pub fn new(snapshot: Rc<DictSnapshot>, session: DictScanSession, view_id: u32) -> Self {
    let cursor = snapshot.cursor(session.clone(), view_id);
    Self {
      snapshot,
      session,
      view_id,
      cursor,
    }
  }
}

impl RowChunkSource for SysViewSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    let Some(cursor) = self.cursor.as_mut() else {
      return Ok(None);
    };
    let Some(row_li) = cursor
      .next_chunk()
      .map_err(|_| ExecError::Invalid("virtual relation render failed"))?
    else {
      self.cursor = None;
      return Ok(None);
    };
    Ok(Some(
      row_li
        .into_iter()
        .map(|row| row.into_iter().map(datum).collect())
        .collect(),
    ))
  }

  fn reset(&mut self) {
    self.cursor = self.snapshot.cursor(self.session.clone(), self.view_id);
  }
}

/// Global privileges of the caller from the tenant account snapshot.
fn caller_priv_flag<B: KvClient>(
  user_li: &[DictUser],
  grant_li: &[DictGrant],
  ctx: &QueryCtx<'_, B>,
) -> PrivFlag {
  for user in user_li {
    if user.tenant_id == ctx.tenant_id && user.name == ctx.user && host_match(&user.host, ctx.host)
    {
      return user.global_priv;
    }
  }
  let mut flag = PrivFlag::NONE;
  for grant in grant_li {
    if grant.tenant_id == ctx.tenant_id
      && grant.user == ctx.user
      && host_match(&grant.host, ctx.host)
      && matches!(grant.scope, DictScope::Global)
    {
      flag |= grant.priv_flag;
    }
  }
  flag
}

/// Session variables visible through `performance_schema`.
fn session_var_li<B: KvClient>(ctx: &QueryCtx<'_, B>) -> Vec<DictVar> {
  var_name_li()
    .into_iter()
    .filter_map(|name| {
      store::var_text(ctx.var, name).map(|value| DictVar {
        name: name.to_owned(),
        value,
      })
    })
    .collect()
}

/// Every session variable name, including the license scalar.
fn var_name_li() -> Vec<&'static str> {
  let mut out = Vec::with_capacity(VAR_NAME_LI.len().saturating_add(1));
  out.extend(VAR_NAME_LI);
  out.push("license");
  out
}

/// Converts one rendered value into its executor datum.
fn datum(value: DictValue) -> OwnedDatum {
  match value {
    DictValue::Null => OwnedDatum::Null,
    DictValue::Text(text) => OwnedDatum::Text(LocalHipStr::from(text)),
    DictValue::Int(int) => OwnedDatum::Int8(int),
    DictValue::Uint(int) => OwnedDatum::Uint8(int),
    DictValue::Bool(flag) => OwnedDatum::Bool(flag),
  }
}
