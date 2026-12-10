//! Planner-facing view of the MariaDB virtual catalog.
//!
//! The sysview crate owns the relation schemas and the row renderer; this
//! module injects them into the shared planner and converts the rendered values
//! into executor rows.

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, PrivFlag, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_exec::DataRow;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::{
  DictCatalog, DictDatabase, DictSession, DictUsage, DictValue, DictVar, MariaDbSysView,
  VirtualRelation, relation, relation_by_id,
};
use anydb_plan::{SysCatalogProvider, TableSnapshot};
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_usage::UsageCounter;
use hipstr::LocalHipStr;

use crate::{exec::QueryCtx, session::VAR_NAME_LI};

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
    relation(schema, name).map(virtual_relation)
  }
}

/// Builds one detached table snapshot from a virtual relation spec.
#[must_use]
pub fn virtual_relation(view: &VirtualRelation) -> TableSnapshot {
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
    name: LocalHipStr::from(view.name),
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

/// Renders the rows and output types of one virtual relation.
#[must_use]
pub fn render_row_li<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  view: &VirtualRelation,
) -> (Vec<SqlType>, Vec<DataRow>) {
  let dir = ctx.dir;
  let database_li: Vec<DictDatabase<'_>> = dir
    .database_li()
    .iter()
    .map(|(tenant_id, meta)| DictDatabase::new(*tenant_id, meta))
    .collect();
  let table_li: Vec<&TableMeta> = dir
    .table_snapshot_li()
    .iter()
    .map(|snapshot| &snapshot.meta)
    .collect();
  let acl = ctx.engine.acl();
  let user_li = acl.dict_user_li();
  let grant_li = acl.grant_li().to_vec();
  drop(acl);
  let var_li = session_var_li(ctx);
  let db_name = ctx.db.name.as_str();
  let usage_li = [DictUsage {
    tenant_id: ctx.tenant_id,
    db_id: ctx.db.db_id,
    db_name: db_name.to_owned(),
    engine: String::from("MariaDB"),
    window_start_ms: ctx.usage.window_start_ms,
    counter: UsageCounter::from_slice(ctx.usage),
  }];
  let catalog = DictCatalog::new(&database_li, &table_li, &user_li, &grant_li, &usage_li);
  let session = DictSession {
    tenant_id: ctx.tenant_id,
    db_id: ctx.db.db_id,
    db_name,
    user: ctx.user,
    host: ctx.host,
    role_id: ctx.role_id,
    priv_flag: PrivFlag::ALL,
    is_admin: ctx.is_admin,
    connection_id: ctx.connection_id,
    var_li: &var_li,
  };
  let row_li = catalog
    .row_li(view.schema, view.name, &session)
    .unwrap_or_default()
    .into_iter()
    .map(|row| row.into_iter().map(datum).collect())
    .collect();
  let out_ty = view.col_li.iter().map(|column| column.sql_type).collect();
  (out_ty, row_li)
}

/// Output types and rows of one rendered relation.
pub type RenderedView = (Vec<SqlType>, Vec<DataRow>);

/// Renders the rows of one relation identifier.
#[must_use]
pub fn render_view_id<B: KvClient>(ctx: &QueryCtx<'_, B>, view_id: u32) -> Option<RenderedView> {
  relation_by_id(view_id).map(|view| render_row_li(ctx, view))
}

/// Session variables visible through `performance_schema`.
fn session_var_li<B: KvClient>(ctx: &QueryCtx<'_, B>) -> Vec<DictVar> {
  var_name_li()
    .into_iter()
    .filter_map(|name| {
      ctx.var.text(name).map(|value| DictVar {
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
