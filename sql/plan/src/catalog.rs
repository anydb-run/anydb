//! Read-only catalog view, virtual system catalogs and an offline DDL builder.
//!
//! [`SchemaSnapshot::from_ddl`] parses `schema.sql` without any storage handle
//! and materializes [`anydb_catalog`] rows, so the binder and optimizer can
//! run against exactly the model a live catalog publishes.

use anydb_base::{
  ColId, DatabaseId, IndexId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutCeiling,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, Error as AnyDbCatalogError,
  FIRST_USER_OID, GeneratedKind, IndexKeyAttr, IndexMeta, IndexState, ReplicaIdentity, TableMeta,
};
use anydb_parser::{
  AlterActionKind, AlterObject, Constraint, CreateObject, Expr, IndexDef, Literal, Node, NodeList,
  Parsed, PolicyCommand, PolicyDef, SequenceDef, SetExpr, Stmt, StmtId, StmtOptionValue,
  TableConstraint, TableDef, TypeName, ViewDef, parse,
};
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use hipstr::LocalHipStr;

use crate::{
  Error, Result,
  binder::{canonical_index_elem, index_elem_attr},
};

/// Catalog schema row; `anydb_catalog` stores schemas only as key prefixes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMeta {
  /// Schema identifier.
  pub schema_id: SchemaId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Schema name.
  pub name: LocalHipStr<'static>,
  /// Owner role.
  pub owner_role_id: RoleId,
}

/// One row-security policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyMeta {
  /// Owning table.
  pub table_id: TableId,
  /// Policy name.
  pub name: LocalHipStr<'static>,
  /// `USING` predicate text.
  pub using_expr: Option<LocalHipStr<'static>>,
  /// `WITH CHECK` predicate text.
  pub check_expr: Option<LocalHipStr<'static>>,
  /// Whether the policy is enabled.
  pub enabled: bool,
  /// Whether the policy is `PERMISSIVE` (the default) or `RESTRICTIVE`.
  pub permissive: bool,
  /// Command the policy applies to.
  pub command: PolicyCommand,
  /// Roles the policy applies to; empty means `PUBLIC`.
  pub role_li: Vec<LocalHipStr<'static>>,
}

/// One foreign-key constraint recorded by the offline builder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKey {
  /// Constraint name.
  pub name: LocalHipStr<'static>,
  /// Local columns.
  pub col_li: Vec<ColId>,
  /// Referenced relation name.
  pub ref_table: LocalHipStr<'static>,
  /// Optional referenced schema.
  pub ref_schema: Option<LocalHipStr<'static>>,
  /// Referenced column names.
  pub ref_col_name_li: Vec<LocalHipStr<'static>>,
}

/// One table and every object it owns, detached from a live catalog handle.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSnapshot {
  /// Table header.
  pub meta: TableMeta,
  /// Row-security policies.
  pub policy_li: Vec<PolicyMeta>,
  /// Foreign keys declared on this table.
  pub fk_li: Vec<ForeignKey>,
  /// `GENERATED ... AS IDENTITY` and `SERIAL` columns.
  pub auto_id_col_li: Vec<ColId>,
  /// Whether row-level security is enabled.
  pub rls: bool,
}

impl TableSnapshot {
  /// Wraps one catalog descriptor with no policy or foreign key.
  pub fn from_meta(meta: TableMeta) -> Self {
    let rls = meta.rls;
    Self {
      meta,
      policy_li: Vec::new(),
      fk_li: Vec::new(),
      auto_id_col_li: Vec::new(),
      rls,
    }
  }

  /// Recomputes the deterministic schema signature for this snapshot.
  pub fn schema_sig(&self) -> u64 {
    self.meta.table_version
  }

  /// Secondary indexes.
  #[inline]
  pub fn index_li(&self) -> &[IndexMeta] {
    &self.meta.index_li
  }

  /// Iterates over live columns in declaration order.
  pub fn active_col_li(&self) -> impl Iterator<Item = &ColumnMeta> {
    self.meta.column_li.iter().filter(|col| !col.dropped)
  }

  /// Looks up one live column by name.
  pub fn col_by_name(&self, name: &str) -> Option<&ColumnMeta> {
    self.active_col_li().find(|col| col.name.as_str() == name)
  }

  /// Looks up one live column by identifier.
  pub fn col_by_id(&self, col_id: ColId) -> Option<&ColumnMeta> {
    self
      .meta
      .column_li
      .iter()
      .find(|col| col.col_id == col_id && !col.dropped)
  }

  /// Iterates over enabled row-security policies.
  pub fn enabled_policy_li(&self) -> impl Iterator<Item = &PolicyMeta> {
    self.policy_li.iter().filter(|policy| policy.enabled)
  }

  /// Mode A isolation scope.
  #[inline]
  pub fn scope_id(&self) -> Option<ScopeId> {
    self.meta.scope_id
  }
}

/// One column of a view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewColumn {
  /// Column name.
  pub name: LocalHipStr<'static>,
  /// Declared or inferred type.
  pub sql_type: SqlType,
  /// Whether the column may be `NULL`.
  pub nullable: bool,
}

/// One view catalog object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewMeta {
  /// Stable identifier inside the snapshot.
  pub view_id: u32,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// View name.
  pub name: LocalHipStr<'static>,
  /// Output columns.
  pub col_li: Vec<ViewColumn>,
}

/// One sequence catalog object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceMeta {
  /// PostgreSQL sequence OID (`0` triggers derived catalog OID fallback).
  pub pg_oid: u32,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Sequence name.
  pub name: LocalHipStr<'static>,
}

/// One `DEFAULT` expression recorded by the offline builder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultValue {
  /// Owning table.
  pub table_id: TableId,
  /// Target column.
  pub col_id: ColId,
  /// Source expression text.
  pub expr: String,
}

/// Read-only catalog contract used by the binder.
pub trait CatalogView {
  /// Materialized database row.
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta>;
  /// Database lookup by name.
  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta>;
  /// Schema lookup by name.
  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta>;
  /// Schema lookup by identifier.
  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta>;
  /// Table lookup by schema and name.
  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot>;
  /// Table lookup by identifier.
  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot>;
  /// View lookup by schema and name.
  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta>;
  /// Sequence lookup by schema and name.
  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta>;
  /// Whether `user` holds transitive membership in `target_role`.
  fn is_role_member(&self, _user: &str, _target_role: &str) -> bool {
    false
  }
  /// Resolves an installed extension scalar or set-returning function.
  fn plugin_func(&self, _name: &str, _arg_cnt: usize) -> Option<PluginFuncDef> {
    None
  }
  /// Resolves an installed extension operator by symbol and operand types.
  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }
  /// Resolves an installed extension custom SQL type.
  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

/// Catalog view over already-materialized snapshots.
#[derive(Debug, Clone, Copy)]
pub struct CatalogSnapshotView<'a> {
  db_li: &'a [DatabaseMeta],
  schema_li: &'a [SchemaMeta],
  table_li: &'a [TableSnapshot],
  view_li: &'a [ViewMeta],
  sequence_li: &'a [SequenceMeta],
  role_member_li: &'a [(LocalHipStr<'static>, LocalHipStr<'static>)],
}

impl<'a> CatalogSnapshotView<'a> {
  /// Builds a view over detached snapshots.
  pub const fn new(
    db_li: &'a [DatabaseMeta],
    schema_li: &'a [SchemaMeta],
    table_li: &'a [TableSnapshot],
    view_li: &'a [ViewMeta],
    sequence_li: &'a [SequenceMeta],
  ) -> Self {
    Self {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      role_member_li: &[],
    }
  }

  /// Attaches `(role, member)` grants used when expanding RLS policy roles.
  #[must_use]
  pub const fn with_role_member_li(
    mut self,
    role_member_li: &'a [(LocalHipStr<'static>, LocalHipStr<'static>)],
  ) -> Self {
    self.role_member_li = role_member_li;
    self
  }
}

impl CatalogView for CatalogSnapshotView<'_> {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(self.role_member_li, user, target_role)
  }
}

/// Resolves transitive `(role, member)` grants.
pub fn resolve_role_member(
  pair_li: &[(LocalHipStr<'static>, LocalHipStr<'static>)],
  user: &str,
  target_role: &str,
) -> bool {
  if user == target_role {
    return true;
  }
  let mut visited: Vec<&str> = vec![user];
  let mut cursor = 0;
  while let Some(&current) = visited.get(cursor) {
    cursor += 1;
    for (role, member) in pair_li {
      if member.as_str() == current {
        let granted = role.as_str();
        if granted == target_role {
          return true;
        }
        if !visited.contains(&granted) {
          visited.push(granted);
        }
      }
    }
  }
  false
}

/// Default database identifier used by an offline snapshot.
pub const OFFLINE_DB_ID: DatabaseId = DatabaseId(1);
/// Default tenant identifier used by an offline snapshot.
pub const OFFLINE_TENANT_ID: TenantId = TenantId(1);
/// Name of the schema created with every database.
pub const PUBLIC_SCHEMA: &str = "public";
/// Schema holding PostgreSQL system catalogs.
pub const PG_CATALOG_SCHEMA: &str = "pg_catalog";
/// Schema holding SQL standard information views.
pub const INFORMATION_SCHEMA: &str = "information_schema";
/// Synthetic schema id of `pg_catalog`.
pub const PG_CATALOG_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Synthetic schema id of `information_schema`.
pub const INFORMATION_SCHEMA_ID: SchemaId = SchemaId::new(u64::MAX);
/// Default database name of an offline snapshot.
pub const OFFLINE_DB_NAME: &str = "anydb";

/// Fixed OID of `pg_stat_tenant_usage`.
pub const BILLING_TENANT_USAGE_OID: u32 = 9001;
/// Fixed OID of `pg_stat_database_usage`.
pub const BILLING_DATABASE_USAGE_OID: u32 = 9002;
/// Fixed OID of `pg_billing_usage_hourly`.
pub const BILLING_USAGE_HOURLY_OID: u32 = 9003;
/// Fixed OID of `pg_billing_usage_daily`.
pub const BILLING_USAGE_DAILY_OID: u32 = 9004;
/// Fixed OID of `pg_billing_current`.
pub const BILLING_CURRENT_OID: u32 = 9005;

/// Whether `oid` names one of the fixed virtual billing views.
#[inline]
pub const fn is_billing_view_oid(oid: u32) -> bool {
  oid >= BILLING_TENANT_USAGE_OID && oid <= BILLING_CURRENT_OID
}

/// Whether `oid` names a tenant-wide metering view.
#[inline]
pub const fn is_tenant_scope_view_oid(oid: u32) -> bool {
  oid == BILLING_TENANT_USAGE_OID
}

/// Whether a schema name addresses a shared virtual system catalog.
#[inline]
pub fn is_system_schema(name: &str) -> bool {
  name.eq_ignore_ascii_case(PG_CATALOG_SCHEMA) || name.eq_ignore_ascii_case(INFORMATION_SCHEMA)
}

/// Fully materialized offline schema built from a DDL script.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaSnapshot {
  tenant_id: TenantId,
  db_li: Vec<DatabaseMeta>,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  default_li: Vec<DefaultValue>,
  role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
}

impl SchemaSnapshot {
  /// Parses `sql` and builds a virtual catalog without any storage handle.
  pub fn from_ddl(sql: &str) -> Result<Self> {
    Builder::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME).build(sql)
  }

  /// Builds the virtual catalog for a caller-selected database identifier.
  pub fn from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<Self> {
    Builder::new(OFFLINE_TENANT_ID, db_id, OFFLINE_DB_NAME).build(sql)
  }

  /// Builds a snapshot for an explicit tenant, database and name.
  pub fn from_ddl_full(
    sql: &str,
    tenant_id: TenantId,
    db_id: DatabaseId,
    db_name: &str,
  ) -> Result<Self> {
    Builder::new(tenant_id, db_id, db_name).build(sql)
  }

  /// Adds one detached table, returning the snapshot for fluent test setup.
  pub fn with_table(&mut self, table: TableSnapshot) {
    self.table_li.push(table);
  }

  /// Records a `(role, member)` grant edge so RLS policy role resolution sees membership.
  pub fn with_role_member(&mut self, role: &str, member: &str) {
    self.role_member_li.push((hip(role), hip(member)));
  }

  /// Database identifier this snapshot models.
  pub fn db_id(&self) -> DatabaseId {
    self
      .db_li
      .first()
      .map_or(OFFLINE_DB_ID, |db| DatabaseId(db.pg_oid as u64))
  }

  /// Tenant identifier this snapshot models.
  pub fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Database rows.
  pub fn db_li(&self) -> &[DatabaseMeta] {
    &self.db_li
  }

  /// Schema rows.
  pub fn schema_li(&self) -> &[SchemaMeta] {
    &self.schema_li
  }

  /// Table snapshots.
  pub fn table_li(&self) -> &[TableSnapshot] {
    &self.table_li
  }

  /// View metadata.
  pub fn view_li(&self) -> &[ViewMeta] {
    &self.view_li
  }

  /// Sequence metadata.
  pub fn sequence_li(&self) -> &[SequenceMeta] {
    &self.sequence_li
  }

  /// Recorded `DEFAULT` expressions.
  pub fn default_li(&self) -> &[DefaultValue] {
    &self.default_li
  }
}

impl CatalogView for SchemaSnapshot {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }
}

// --- virtual system catalogs ----------------------------------------------

type VirtualSpec = (u32, u64, &'static [(&'static str, SqlType, bool)]);

/// Builds one shared virtual system catalog relation, if `name` is known.
///
/// The table mirrors [`anydb_sysview`]'s relation registry one-for-one, so the
/// binder resolves every column the scanner can synthesize. PostgreSQL 17+
/// exposes `NOT NULL` as a first-class constraint, so each non-null column also
/// emits a `contype = 'n'` row.
pub fn virtual_relation(schema: &str, name: &str) -> Option<TableSnapshot> {
  let lower = name.to_ascii_lowercase();
  let (oid, table_id, col_li): VirtualSpec = if schema.eq_ignore_ascii_case(PG_CATALOG_SCHEMA) {
    match lower.as_str() {
      "pg_class" => (
        1259,
        9000200,
        &[
          ("oid", SqlType::Oid, true),
          ("relname", SqlType::Name, true),
          ("relnamespace", SqlType::Oid, true),
          ("reltype", SqlType::Oid, true),
          ("reloftype", SqlType::Oid, true),
          ("relowner", SqlType::Oid, true),
          ("relam", SqlType::Oid, true),
          ("relfilenode", SqlType::Oid, true),
          ("reltablespace", SqlType::Oid, true),
          ("relpages", SqlType::Int4, true),
          ("reltuples", SqlType::Float4, true),
          ("relallvisible", SqlType::Int4, true),
          ("relallfrozen", SqlType::Int4, true),
          ("reltoastrelid", SqlType::Oid, true),
          ("relhasindex", SqlType::Bool, true),
          ("relisshared", SqlType::Bool, true),
          ("relpersistence", SqlType::Char, true),
          ("relkind", SqlType::Char, true),
          ("relnatts", SqlType::Int2, true),
          ("relchecks", SqlType::Int2, true),
          ("relhasrules", SqlType::Bool, true),
          ("relhastriggers", SqlType::Bool, true),
          ("relhassubclass", SqlType::Bool, true),
          ("relrowsecurity", SqlType::Bool, true),
          ("relforcerowsecurity", SqlType::Bool, true),
          ("relispopulated", SqlType::Bool, true),
          ("relreplident", SqlType::Char, true),
          ("relispartition", SqlType::Bool, true),
          ("relrewrite", SqlType::Oid, true),
          ("relfrozenxid", SqlType::Xid, true),
          ("relminmxid", SqlType::Xid, true),
          ("relacl", SqlType::Text, false),
          ("reloptions", SqlType::Text, false),
          ("relpartbound", SqlType::PgNodeTree, false),
          ("tableoid", SqlType::Oid, true),
          ("xmin", SqlType::Xid, true),
        ],
      ),
      "pg_attribute" => (
        1249,
        9000201,
        &[
          ("attrelid", SqlType::Oid, true),
          ("attname", SqlType::Name, true),
          ("atttypid", SqlType::Oid, true),
          ("attstattarget", SqlType::Int4, true),
          ("attlen", SqlType::Int2, true),
          ("attnum", SqlType::Int2, true),
          ("attndims", SqlType::Int4, true),
          ("attcacheoff", SqlType::Int4, true),
          ("atttypmod", SqlType::Int4, true),
          ("attbyval", SqlType::Bool, true),
          ("attalign", SqlType::Char, true),
          ("attstorage", SqlType::Char, true),
          ("attcompression", SqlType::Char, true),
          ("attnotnull", SqlType::Bool, true),
          ("atthasdef", SqlType::Bool, true),
          ("atthasmissing", SqlType::Bool, true),
          ("attidentity", SqlType::Char, true),
          ("attgenerated", SqlType::Char, true),
          ("attisdropped", SqlType::Bool, true),
          ("attislocal", SqlType::Bool, true),
          ("attinhcount", SqlType::Int4, true),
          ("attcollation", SqlType::Oid, true),
          ("attacl", SqlType::Text, false),
          ("attoptions", SqlType::Text, false),
          ("attfdwoptions", SqlType::Text, false),
          ("attmissingval", SqlType::Text, false),
          ("tableoid", SqlType::Oid, true),
          ("xmin", SqlType::Xid, true),
        ],
      ),
      "pg_namespace" => (
        2615,
        9000202,
        &[
          ("oid", SqlType::Oid, true),
          ("nspname", SqlType::Name, true),
          ("nspowner", SqlType::Oid, true),
          ("nspacl", SqlType::Text, false),
        ],
      ),
      "pg_index" => (
        2610,
        9000203,
        &[
          ("indexrelid", SqlType::Oid, true),
          ("indrelid", SqlType::Oid, true),
          ("indnatts", SqlType::Int2, true),
          ("indnkeyatts", SqlType::Int2, true),
          ("indisunique", SqlType::Bool, true),
          ("indnullsnotdistinct", SqlType::Bool, true),
          ("indisprimary", SqlType::Bool, true),
          ("indisexclusion", SqlType::Bool, true),
          ("indimmediate", SqlType::Bool, true),
          ("indisclustered", SqlType::Bool, true),
          ("indisvalid", SqlType::Bool, true),
          ("indcheckxmin", SqlType::Bool, true),
          ("indisready", SqlType::Bool, true),
          ("indislive", SqlType::Bool, true),
          ("indisreplident", SqlType::Bool, true),
          ("indkey", SqlType::Int2Vector, true),
          ("indcollation", SqlType::OidVector, true),
          ("indclass", SqlType::OidVector, true),
          ("indoption", SqlType::Int2Vector, true),
          ("indexprs", SqlType::PgNodeTree, false),
          ("indpred", SqlType::PgNodeTree, false),
        ],
      ),
      "pg_constraint" => (
        2606,
        9000204,
        &[
          ("oid", SqlType::Oid, true),
          ("conname", SqlType::Name, true),
          ("connamespace", SqlType::Oid, true),
          ("contype", SqlType::Char, true),
          ("condeferrable", SqlType::Bool, true),
          ("condeferred", SqlType::Bool, true),
          ("convalidated", SqlType::Bool, true),
          ("conrelid", SqlType::Oid, true),
          ("contypid", SqlType::Oid, true),
          ("conindid", SqlType::Oid, true),
          ("conparentid", SqlType::Oid, true),
          ("confrelid", SqlType::Oid, true),
          ("confupdtype", SqlType::Char, true),
          ("confdeltype", SqlType::Char, true),
          ("confmatchtype", SqlType::Char, true),
          ("conislocal", SqlType::Bool, true),
          ("coninhcount", SqlType::Int4, true),
          ("connoinherit", SqlType::Bool, true),
          ("conkey", SqlType::Int2Vector, true),
          ("confkey", SqlType::Int2Vector, true),
          ("conpfeqop", SqlType::OidVector, true),
          ("conppeqop", SqlType::OidVector, true),
          ("conffeqop", SqlType::OidVector, true),
          ("confdelsetcols", SqlType::Int2Vector, true),
          ("conexclop", SqlType::OidVector, true),
          ("conbin", SqlType::PgNodeTree, false),
          ("conenforced", SqlType::Bool, true),
          ("conperiod", SqlType::Bool, true),
        ],
      ),
      "pg_attrdef" => (
        2604,
        9000205,
        &[
          ("oid", SqlType::Oid, true),
          ("adrelid", SqlType::Oid, true),
          ("adnum", SqlType::Int2, true),
          ("adbin", SqlType::PgNodeTree, true),
        ],
      ),
      "pg_database" => (
        1262,
        9000206,
        &[
          ("oid", SqlType::Oid, true),
          ("datname", SqlType::Name, true),
          ("datdba", SqlType::Oid, true),
          ("encoding", SqlType::Int4, true),
          ("datlocprovider", SqlType::Char, true),
          ("datistemplate", SqlType::Bool, true),
          ("datallowconn", SqlType::Bool, true),
          ("dathasloginevt", SqlType::Bool, true),
          ("datconnlimit", SqlType::Int4, true),
          ("datfrozenxid", SqlType::Xid, true),
          ("datminmxid", SqlType::Xid, true),
          ("dattablespace", SqlType::Oid, true),
          ("datcollate", SqlType::Text, true),
          ("datctype", SqlType::Text, true),
          ("datlocale", SqlType::Text, true),
          ("daticurules", SqlType::Text, false),
          ("datcollversion", SqlType::Text, false),
          ("datacl", SqlType::Text, false),
        ],
      ),
      "pg_roles" => (
        9020,
        9000207,
        &[
          ("oid", SqlType::Oid, true),
          ("rolname", SqlType::Name, true),
          ("rolsuper", SqlType::Bool, true),
          ("rolinherit", SqlType::Bool, true),
          ("rolcreaterole", SqlType::Bool, true),
          ("rolcreatedb", SqlType::Bool, true),
          ("rolcanlogin", SqlType::Bool, true),
          ("rolreplication", SqlType::Bool, true),
          ("rolconnlimit", SqlType::Int4, true),
          ("rolpassword", SqlType::Text, false),
          ("rolvaliduntil", SqlType::TimestampTz, false),
          ("rolbypassrls", SqlType::Bool, true),
          ("rolconfig", SqlType::Text, false),
        ],
      ),
      "pg_user" => (
        9021,
        9000208,
        &[
          ("usename", SqlType::Name, true),
          ("usesysid", SqlType::Oid, true),
          ("usecreatedb", SqlType::Bool, true),
          ("usesuper", SqlType::Bool, true),
          ("userepl", SqlType::Bool, true),
          ("usebypassrls", SqlType::Bool, true),
          ("passwd", SqlType::Text, false),
          ("valuntil", SqlType::TimestampTz, false),
          ("useconfig", SqlType::Text, false),
        ],
      ),
      "pg_authid" => (
        1260,
        9000209,
        &[
          ("oid", SqlType::Oid, true),
          ("rolname", SqlType::Name, true),
          ("rolsuper", SqlType::Bool, true),
          ("rolinherit", SqlType::Bool, true),
          ("rolcreaterole", SqlType::Bool, true),
          ("rolcreatedb", SqlType::Bool, true),
          ("rolcanlogin", SqlType::Bool, true),
          ("rolreplication", SqlType::Bool, true),
          ("rolbypassrls", SqlType::Bool, true),
          ("rolconnlimit", SqlType::Int4, true),
          ("rolpassword", SqlType::Text, false),
          ("rolvaliduntil", SqlType::TimestampTz, false),
        ],
      ),
      "pg_auth_members" => (
        1261,
        9000210,
        &[
          ("oid", SqlType::Oid, true),
          ("roleid", SqlType::Oid, true),
          ("member", SqlType::Oid, true),
          ("grantor", SqlType::Oid, true),
          ("admin_option", SqlType::Bool, true),
          ("inherit_option", SqlType::Bool, true),
          ("set_option", SqlType::Bool, true),
        ],
      ),
      "pg_inherits" => (
        2611,
        9000211,
        &[
          ("inhrelid", SqlType::Oid, true),
          ("inhparent", SqlType::Oid, true),
          ("inhseqno", SqlType::Int4, true),
          ("inhdetachpending", SqlType::Bool, true),
        ],
      ),
      "pg_partitioned_table" => (
        3350,
        9000212,
        &[
          ("partrelid", SqlType::Oid, true),
          ("partstrat", SqlType::Char, true),
          ("partnatts", SqlType::Int2, true),
          ("partdefid", SqlType::Oid, true),
          ("partattrs", SqlType::Int2Vector, true),
          ("partclass", SqlType::OidVector, true),
          ("partcollation", SqlType::OidVector, true),
          ("partexprs", SqlType::PgNodeTree, false),
        ],
      ),
      "pg_publication" => (
        6104,
        9000213,
        &[
          ("oid", SqlType::Oid, true),
          ("pubname", SqlType::Name, true),
          ("pubowner", SqlType::Oid, true),
          ("puballtables", SqlType::Bool, true),
          ("pubinsert", SqlType::Bool, true),
          ("pubupdate", SqlType::Bool, true),
          ("pubdelete", SqlType::Bool, true),
          ("pubtruncate", SqlType::Bool, true),
          ("pubviaroot", SqlType::Bool, true),
          ("pubgencols", SqlType::Char, true),
        ],
      ),
      "pg_publication_tables" => (
        6114,
        9000214,
        &[
          ("pubname", SqlType::Name, true),
          ("schemaname", SqlType::Name, true),
          ("tablename", SqlType::Name, true),
          ("attnames", SqlType::Text, false),
          ("rowfilter", SqlType::Text, false),
          ("pubgencols", SqlType::Char, true),
        ],
      ),
      "pg_publication_rel" => (
        6106,
        9000215,
        &[
          ("oid", SqlType::Oid, true),
          ("prpubid", SqlType::Oid, true),
          ("prrelid", SqlType::Oid, true),
          ("prqual", SqlType::PgNodeTree, false),
          ("prattrs", SqlType::Int2Vector, true),
        ],
      ),
      "pg_publication_namespace" => (
        6237,
        9000216,
        &[
          ("oid", SqlType::Oid, true),
          ("pnpubid", SqlType::Oid, true),
          ("pnnspid", SqlType::Oid, true),
        ],
      ),
      "pg_subscription" => (
        6100,
        9000217,
        &[
          ("oid", SqlType::Oid, true),
          ("subdbid", SqlType::Oid, true),
          ("subskiplsn", SqlType::PgLsn, true),
          ("subname", SqlType::Name, true),
          ("subowner", SqlType::Oid, true),
          ("subenabled", SqlType::Bool, true),
          ("subbinary", SqlType::Bool, true),
          ("substream", SqlType::Char, true),
          ("subtwophasestate", SqlType::Char, true),
          ("subdisableonerr", SqlType::Bool, true),
          ("subpasswordrequired", SqlType::Bool, true),
          ("subrunasowner", SqlType::Bool, true),
          ("subfailover", SqlType::Bool, true),
          ("subconninfo", SqlType::Text, true),
          ("subslotname", SqlType::Name, false),
          ("subsynccommit", SqlType::Text, true),
          ("subpublications", SqlType::Text, true),
          ("suborigin", SqlType::Text, true),
        ],
      ),
      "pg_subscription_rel" => (
        6102,
        9000218,
        &[
          ("srsubid", SqlType::Oid, true),
          ("srrelid", SqlType::Oid, true),
          ("srsubstate", SqlType::Char, true),
          ("srsublsn", SqlType::PgLsn, false),
        ],
      ),
      "pg_replication_slots" => (
        6003,
        9000219,
        &[
          ("slot_name", SqlType::Name, true),
          ("plugin", SqlType::Name, false),
          ("slot_type", SqlType::Text, true),
          ("datoid", SqlType::Oid, true),
          ("database", SqlType::Name, false),
          ("temporary", SqlType::Bool, true),
          ("active", SqlType::Bool, true),
          ("active_pid", SqlType::Int4, false),
          ("xmin", SqlType::Xid, false),
          ("catalog_xmin", SqlType::Xid, false),
          ("restart_lsn", SqlType::PgLsn, false),
          ("confirmed_flush_lsn", SqlType::PgLsn, false),
          ("wal_status", SqlType::Text, false),
          ("safe_wal_size", SqlType::Int8, false),
          ("two_phase", SqlType::Bool, true),
          ("two_phase_at", SqlType::PgLsn, false),
          ("inactive_since", SqlType::TimestampTz, false),
          ("conflicting", SqlType::Bool, true),
          ("invalidation_reason", SqlType::Text, false),
          ("failover", SqlType::Bool, true),
          ("synced", SqlType::Bool, true),
          ("slotsync_skip_reason", SqlType::Text, false),
        ],
      ),
      "pg_sequence" => (
        2224,
        9000220,
        &[
          ("seqrelid", SqlType::Oid, true),
          ("seqtypid", SqlType::Oid, true),
          ("seqstart", SqlType::Int8, true),
          ("seqincrement", SqlType::Int8, true),
          ("seqmax", SqlType::Int8, true),
          ("seqmin", SqlType::Int8, true),
          ("seqcache", SqlType::Int8, true),
          ("seqcycle", SqlType::Bool, true),
        ],
      ),
      "pg_sequences" => (
        9221,
        9000221,
        &[
          ("schemaname", SqlType::Name, true),
          ("sequencename", SqlType::Name, true),
          ("sequenceowner", SqlType::Name, true),
          ("data_type", SqlType::Regtype, true),
          ("start_value", SqlType::Int8, true),
          ("min_value", SqlType::Int8, true),
          ("max_value", SqlType::Int8, true),
          ("increment_by", SqlType::Int8, true),
          ("cycle", SqlType::Bool, true),
          ("cache_size", SqlType::Int8, true),
          ("last_value", SqlType::Int8, false),
        ],
      ),
      "pg_views" => (
        9227,
        9000222,
        &[
          ("schemaname", SqlType::Name, true),
          ("viewname", SqlType::Name, true),
          ("viewowner", SqlType::Name, true),
          ("definition", SqlType::Text, true),
        ],
      ),
      "pg_matviews" => (
        9228,
        9000223,
        &[
          ("schemaname", SqlType::Name, true),
          ("matviewname", SqlType::Name, true),
          ("matviewowner", SqlType::Name, true),
          ("tablespace", SqlType::Name, false),
          ("hasindexes", SqlType::Bool, true),
          ("ispopulated", SqlType::Bool, true),
          ("definition", SqlType::Text, true),
        ],
      ),
      "pg_tables" => (
        9226,
        9000224,
        &[
          ("schemaname", SqlType::Name, true),
          ("tablename", SqlType::Name, true),
          ("tableowner", SqlType::Name, true),
          ("tablespace", SqlType::Name, false),
          ("hasindexes", SqlType::Bool, true),
          ("hasrules", SqlType::Bool, true),
          ("hastriggers", SqlType::Bool, true),
          ("rowsecurity", SqlType::Bool, true),
        ],
      ),
      "pg_trigger" => (
        3394,
        9000225,
        &[
          ("oid", SqlType::Oid, true),
          ("tgrelid", SqlType::Oid, true),
          ("tgparentid", SqlType::Oid, true),
          ("tgname", SqlType::Name, true),
          ("tgfoid", SqlType::Oid, true),
          ("tgtype", SqlType::Int2, true),
          ("tgenabled", SqlType::Char, true),
          ("tgisinternal", SqlType::Bool, true),
          ("tgconstrrelid", SqlType::Oid, true),
          ("tgconstrindid", SqlType::Oid, true),
          ("tgconstraint", SqlType::Oid, true),
          ("tgdeferrable", SqlType::Bool, true),
          ("tginitdeferred", SqlType::Bool, true),
          ("tgnargs", SqlType::Int2, true),
          ("tgattr", SqlType::Int2Vector, true),
          ("tgargs", SqlType::Bytea, true),
          ("tgqual", SqlType::PgNodeTree, false),
          ("tgoldtable", SqlType::Name, false),
          ("tgnewtable", SqlType::Name, false),
        ],
      ),
      "pg_policy" => (
        3256,
        9000226,
        &[
          ("oid", SqlType::Oid, true),
          ("polname", SqlType::Name, true),
          ("polrelid", SqlType::Oid, true),
          ("polcmd", SqlType::Char, true),
          ("polpermissive", SqlType::Bool, true),
          ("polroles", SqlType::OidVector, true),
          ("polqual", SqlType::PgNodeTree, false),
          ("polwithcheck", SqlType::PgNodeTree, false),
        ],
      ),
      "pg_policies" => (
        9222,
        9000227,
        &[
          ("schemaname", SqlType::Name, true),
          ("tablename", SqlType::Name, true),
          ("policyname", SqlType::Name, true),
          ("permissive", SqlType::Text, true),
          ("roles", SqlType::Text, true),
          ("cmd", SqlType::Text, true),
          ("qual", SqlType::Text, false),
          ("with_check", SqlType::Text, false),
        ],
      ),
      "pg_rewrite" => (
        2618,
        9000228,
        &[
          ("oid", SqlType::Oid, true),
          ("rulename", SqlType::Name, true),
          ("ev_class", SqlType::Oid, true),
          ("ev_type", SqlType::Char, true),
          ("ev_enabled", SqlType::Char, true),
          ("is_instead", SqlType::Bool, true),
          ("ev_qual", SqlType::PgNodeTree, false),
          ("ev_action", SqlType::PgNodeTree, false),
        ],
      ),
      "pg_settings" => (
        3403,
        9000229,
        &[
          ("name", SqlType::Text, true),
          ("setting", SqlType::Text, true),
          ("unit", SqlType::Text, false),
          ("category", SqlType::Text, true),
          ("short_desc", SqlType::Text, true),
          ("extra_desc", SqlType::Text, false),
          ("context", SqlType::Text, true),
          ("vartype", SqlType::Text, true),
          ("source", SqlType::Text, true),
          ("min_val", SqlType::Text, false),
          ("max_val", SqlType::Text, false),
          ("enumvals", SqlType::Text, false),
          ("boot_val", SqlType::Text, true),
          ("reset_val", SqlType::Text, true),
          ("sourcefile", SqlType::Text, false),
          ("sourceline", SqlType::Int4, false),
          ("pending_restart", SqlType::Bool, true),
        ],
      ),
      "pg_description" => (
        2609,
        9000230,
        &[
          ("objoid", SqlType::Oid, true),
          ("classoid", SqlType::Oid, true),
          ("objsubid", SqlType::Int4, true),
          ("description", SqlType::Text, true),
        ],
      ),
      "pg_shdescription" => (
        2396,
        9000231,
        &[
          ("objoid", SqlType::Oid, true),
          ("classoid", SqlType::Oid, true),
          ("description", SqlType::Text, true),
        ],
      ),
      "pg_depend" => (
        2608,
        9000232,
        &[
          ("classid", SqlType::Oid, true),
          ("objid", SqlType::Oid, true),
          ("objsubid", SqlType::Int4, true),
          ("refclassid", SqlType::Oid, true),
          ("refobjid", SqlType::Oid, true),
          ("refobjsubid", SqlType::Int4, true),
          ("deptype", SqlType::Char, true),
        ],
      ),
      "pg_shdepend" => (
        1214,
        9000233,
        &[
          ("dbid", SqlType::Oid, true),
          ("classid", SqlType::Oid, true),
          ("objid", SqlType::Oid, true),
          ("objsubid", SqlType::Int4, true),
          ("refclassid", SqlType::Oid, true),
          ("refobjid", SqlType::Oid, true),
          ("deptype", SqlType::Char, true),
        ],
      ),
      "pg_enum" => (
        3500,
        9000234,
        &[
          ("oid", SqlType::Oid, true),
          ("enumtypid", SqlType::Oid, true),
          ("enumsortorder", SqlType::Float4, true),
          ("enumlabel", SqlType::Name, true),
        ],
      ),
      "pg_range" => (
        3541,
        9000235,
        &[
          ("rngtypid", SqlType::Oid, true),
          ("rngsubtype", SqlType::Oid, true),
          ("rngmultitypid", SqlType::Oid, true),
          ("rngcollation", SqlType::Oid, true),
          ("rngsubopc", SqlType::Oid, true),
          ("rngcanonical", SqlType::Regproc, true),
          ("rngsubdiff", SqlType::Regproc, true),
        ],
      ),
      "pg_conversion" => (
        2607,
        9000236,
        &[
          ("oid", SqlType::Oid, true),
          ("conname", SqlType::Name, true),
          ("connamespace", SqlType::Oid, true),
          ("conowner", SqlType::Oid, true),
          ("conforencoding", SqlType::Int4, true),
          ("contoencoding", SqlType::Int4, true),
          ("conproc", SqlType::Regproc, true),
          ("condefault", SqlType::Bool, true),
        ],
      ),
      "pg_event_trigger" => (
        3466,
        9000237,
        &[
          ("oid", SqlType::Oid, true),
          ("evtname", SqlType::Name, true),
          ("evtevent", SqlType::Name, true),
          ("evtowner", SqlType::Oid, true),
          ("evtfoid", SqlType::Oid, true),
          ("evtenabled", SqlType::Char, true),
          ("evttags", SqlType::Text, false),
        ],
      ),
      "pg_default_acl" => (
        826,
        9000238,
        &[
          ("oid", SqlType::Oid, true),
          ("defaclrole", SqlType::Oid, true),
          ("defaclnamespace", SqlType::Oid, true),
          ("defaclobjtype", SqlType::Char, true),
          ("defaclacl", SqlType::Text, true),
        ],
      ),
      "pg_seclabel" => (
        3596,
        9000239,
        &[
          ("objoid", SqlType::Oid, true),
          ("classoid", SqlType::Oid, true),
          ("objsubid", SqlType::Int4, true),
          ("provider", SqlType::Text, true),
          ("label", SqlType::Text, true),
        ],
      ),
      "pg_seclabels" => (
        9223,
        9000240,
        &[
          ("objoid", SqlType::Oid, true),
          ("classoid", SqlType::Oid, true),
          ("objsubid", SqlType::Int4, true),
          ("objtype", SqlType::Text, true),
          ("objnamespace", SqlType::Oid, true),
          ("objname", SqlType::Text, true),
          ("provider", SqlType::Text, true),
          ("label", SqlType::Text, true),
        ],
      ),
      "pg_shseclabel" => (
        3592,
        9000241,
        &[
          ("objoid", SqlType::Oid, true),
          ("classoid", SqlType::Oid, true),
          ("provider", SqlType::Text, true),
          ("label", SqlType::Text, true),
        ],
      ),
      "pg_db_role_setting" => (
        2964,
        9000242,
        &[
          ("setdatabase", SqlType::Oid, true),
          ("setrole", SqlType::Oid, true),
          ("setconfig", SqlType::Text, false),
        ],
      ),
      "pg_extension" => (
        3079,
        9000243,
        &[
          ("oid", SqlType::Oid, true),
          ("extname", SqlType::Name, true),
          ("extowner", SqlType::Oid, true),
          ("extnamespace", SqlType::Oid, true),
          ("extrelocatable", SqlType::Bool, true),
          ("extversion", SqlType::Text, true),
          ("extconfig", SqlType::Text, false),
          ("extcondition", SqlType::Text, false),
        ],
      ),
      "pg_available_extensions" => (
        9224,
        9000244,
        &[
          ("name", SqlType::Name, true),
          ("default_version", SqlType::Text, false),
          ("installed_version", SqlType::Text, false),
          ("comment", SqlType::Text, false),
        ],
      ),
      "pg_stats" => (
        9225,
        9000245,
        &[
          ("schemaname", SqlType::Name, true),
          ("tablename", SqlType::Name, true),
          ("attname", SqlType::Name, true),
          ("inherited", SqlType::Bool, true),
          ("null_frac", SqlType::Float4, true),
          ("avg_width", SqlType::Int4, true),
          ("n_distinct", SqlType::Float4, true),
          ("most_common_vals", SqlType::Text, false),
          ("most_common_freqs", SqlType::Text, false),
          ("histogram_bounds", SqlType::Text, false),
          ("correlation", SqlType::Float4, true),
          ("most_common_elems", SqlType::Text, false),
          ("most_common_elem_freqs", SqlType::Text, false),
          ("elem_count_histogram", SqlType::Text, false),
        ],
      ),
      "pg_locks" => (
        1200,
        9000246,
        &[
          ("locktype", SqlType::Text, true),
          ("database", SqlType::Oid, false),
          ("relation", SqlType::Oid, false),
          ("page", SqlType::Int4, false),
          ("tuple", SqlType::Int2, false),
          ("virtualxid", SqlType::Text, false),
          ("transactionid", SqlType::Xid, false),
          ("classid", SqlType::Oid, false),
          ("objid", SqlType::Oid, false),
          ("objsubid", SqlType::Int2, false),
          ("virtualtransaction", SqlType::Text, true),
          ("pid", SqlType::Int4, false),
          ("mode", SqlType::Text, true),
          ("granted", SqlType::Bool, true),
          ("fastpath", SqlType::Bool, true),
          ("waitstart", SqlType::TimestampTz, false),
        ],
      ),
      "pg_prepared_xacts" => (
        1179,
        9000247,
        &[
          ("transaction", SqlType::Xid, true),
          ("gid", SqlType::Text, true),
          ("prepared", SqlType::TimestampTz, true),
          ("owner", SqlType::Name, true),
          ("database", SqlType::Name, true),
        ],
      ),
      "pg_foreign_data_wrapper" => (
        2328,
        9000248,
        &[
          ("oid", SqlType::Oid, true),
          ("fdwname", SqlType::Name, true),
          ("fdwowner", SqlType::Oid, true),
          ("fdwhandler", SqlType::Oid, true),
          ("fdwvalidator", SqlType::Oid, true),
          ("fdwacl", SqlType::Text, false),
          ("fdwoptions", SqlType::Text, false),
        ],
      ),
      "pg_foreign_server" => (
        1417,
        9000249,
        &[
          ("oid", SqlType::Oid, true),
          ("srvname", SqlType::Name, true),
          ("srvowner", SqlType::Oid, true),
          ("srvfdw", SqlType::Oid, true),
          ("srvtype", SqlType::Text, false),
          ("srvversion", SqlType::Text, false),
          ("srvacl", SqlType::Text, false),
          ("srvoptions", SqlType::Text, false),
        ],
      ),
      "pg_foreign_table" => (
        3119,
        9000250,
        &[
          ("ftrelid", SqlType::Oid, true),
          ("ftserver", SqlType::Oid, true),
          ("ftoptions", SqlType::Text, false),
        ],
      ),
      "pg_user_mapping" => (
        1418,
        9000251,
        &[
          ("oid", SqlType::Oid, true),
          ("umuser", SqlType::Oid, true),
          ("umserver", SqlType::Oid, true),
          ("umoptions", SqlType::Text, false),
        ],
      ),
      "pg_ts_config" => (
        3602,
        9000252,
        &[
          ("oid", SqlType::Oid, true),
          ("cfgname", SqlType::Name, true),
          ("cfgnamespace", SqlType::Oid, true),
          ("cfgowner", SqlType::Oid, true),
          ("cfgparser", SqlType::Oid, true),
        ],
      ),
      "pg_ts_dict" => (
        3600,
        9000253,
        &[
          ("oid", SqlType::Oid, true),
          ("dictname", SqlType::Name, true),
          ("dictnamespace", SqlType::Oid, true),
          ("dictowner", SqlType::Oid, true),
          ("dicttemplate", SqlType::Oid, true),
          ("dictinitoption", SqlType::Text, false),
        ],
      ),
      "pg_ts_parser" => (
        3601,
        9000254,
        &[
          ("oid", SqlType::Oid, true),
          ("prsname", SqlType::Name, true),
          ("prsnamespace", SqlType::Oid, true),
          ("prsstart", SqlType::Regproc, true),
          ("prstoken", SqlType::Regproc, true),
          ("prsend", SqlType::Regproc, true),
          ("prsheadline", SqlType::Regproc, true),
          ("prslextype", SqlType::Regproc, true),
        ],
      ),
      "pg_ts_template" => (
        3603,
        9000255,
        &[
          ("oid", SqlType::Oid, true),
          ("tmplname", SqlType::Name, true),
          ("tmplnamespace", SqlType::Oid, true),
          ("tmplinit", SqlType::Regproc, true),
          ("tmpllexize", SqlType::Regproc, true),
        ],
      ),
      "pg_stat_activity" => (
        9200,
        9000256,
        &[
          ("datid", SqlType::Oid, false),
          ("datname", SqlType::Name, false),
          ("pid", SqlType::Int4, true),
          ("leader_pid", SqlType::Int4, false),
          ("usesysid", SqlType::Oid, false),
          ("usename", SqlType::Name, false),
          ("application_name", SqlType::Text, true),
          ("client_addr", SqlType::Inet, false),
          ("client_hostname", SqlType::Text, false),
          ("client_port", SqlType::Int4, false),
          ("backend_start", SqlType::TimestampTz, false),
          ("xact_start", SqlType::TimestampTz, false),
          ("query_start", SqlType::TimestampTz, false),
          ("state_change", SqlType::TimestampTz, false),
          ("wait_event_type", SqlType::Text, false),
          ("wait_event", SqlType::Text, false),
          ("state", SqlType::Text, false),
          ("backend_xid", SqlType::Xid, false),
          ("backend_xmin", SqlType::Xid, false),
          ("query_id", SqlType::Int8, false),
          ("query", SqlType::Text, true),
          ("backend_type", SqlType::Text, true),
        ],
      ),
      "pg_stat_gssapi" => (
        1130,
        9000257,
        &[
          ("pid", SqlType::Int4, true),
          ("gss_authenticated", SqlType::Bool, true),
          ("principal", SqlType::Text, false),
          ("encrypted", SqlType::Bool, true),
          ("credentials_delegated", SqlType::Bool, true),
        ],
      ),
      "pg_stat_ssl" => (
        1131,
        9000258,
        &[
          ("pid", SqlType::Int4, true),
          ("ssl", SqlType::Bool, true),
          ("version", SqlType::Text, false),
          ("cipher", SqlType::Text, false),
          ("bits", SqlType::Int4, false),
          ("client_dn", SqlType::Text, false),
          ("client_serial", SqlType::Numeric, false),
          ("issuer_dn", SqlType::Text, false),
        ],
      ),
      "pg_stat_database" => (
        9201,
        9000259,
        &[
          ("datid", SqlType::Oid, false),
          ("datname", SqlType::Name, false),
          ("numbackends", SqlType::Int4, true),
          ("xact_commit", SqlType::Int8, true),
          ("xact_rollback", SqlType::Int8, true),
          ("blks_read", SqlType::Int8, true),
          ("blks_hit", SqlType::Int8, true),
          ("tup_returned", SqlType::Int8, true),
          ("tup_fetched", SqlType::Int8, true),
          ("tup_inserted", SqlType::Int8, true),
          ("tup_updated", SqlType::Int8, true),
          ("tup_deleted", SqlType::Int8, true),
          ("conflicts", SqlType::Int8, true),
          ("temp_files", SqlType::Int8, true),
          ("temp_bytes", SqlType::Int8, true),
          ("deadlocks", SqlType::Int8, true),
          ("checksum_failures", SqlType::Int8, false),
          ("checksum_last_failure", SqlType::TimestampTz, false),
          ("blk_read_time", SqlType::Float8, true),
          ("blk_write_time", SqlType::Float8, true),
          ("session_time", SqlType::Float8, true),
          ("active_time", SqlType::Float8, true),
          ("idle_in_transaction_time", SqlType::Float8, true),
          ("sessions", SqlType::Int8, true),
          ("sessions_abandoned", SqlType::Int8, true),
          ("sessions_fatal", SqlType::Int8, true),
          ("sessions_killed", SqlType::Int8, true),
          ("stats_reset", SqlType::TimestampTz, false),
        ],
      ),
      "pg_stat_all_tables" => (
        9202,
        9000260,
        &[
          ("relid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("seq_scan", SqlType::Int8, true),
          ("last_seq_scan", SqlType::TimestampTz, false),
          ("seq_tup_read", SqlType::Int8, true),
          ("idx_scan", SqlType::Int8, true),
          ("last_idx_scan", SqlType::TimestampTz, false),
          ("idx_tup_fetch", SqlType::Int8, true),
          ("n_tup_ins", SqlType::Int8, true),
          ("n_tup_upd", SqlType::Int8, true),
          ("n_tup_del", SqlType::Int8, true),
          ("n_tup_hot_upd", SqlType::Int8, true),
          ("n_tup_newpage_upd", SqlType::Int8, true),
          ("n_live_tup", SqlType::Int8, true),
          ("n_dead_tup", SqlType::Int8, true),
          ("n_mod_since_analyze", SqlType::Int8, true),
          ("n_ins_since_vacuum", SqlType::Int8, true),
          ("last_vacuum", SqlType::TimestampTz, false),
          ("last_autovacuum", SqlType::TimestampTz, false),
          ("last_analyze", SqlType::TimestampTz, false),
          ("last_autoanalyze", SqlType::TimestampTz, false),
          ("vacuum_count", SqlType::Int8, true),
          ("autovacuum_count", SqlType::Int8, true),
          ("analyze_count", SqlType::Int8, true),
          ("autoanalyze_count", SqlType::Int8, true),
        ],
      ),
      "pg_stat_user_tables" => (
        9203,
        9000261,
        &[
          ("relid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("seq_scan", SqlType::Int8, true),
          ("last_seq_scan", SqlType::TimestampTz, false),
          ("seq_tup_read", SqlType::Int8, true),
          ("idx_scan", SqlType::Int8, true),
          ("last_idx_scan", SqlType::TimestampTz, false),
          ("idx_tup_fetch", SqlType::Int8, true),
          ("n_tup_ins", SqlType::Int8, true),
          ("n_tup_upd", SqlType::Int8, true),
          ("n_tup_del", SqlType::Int8, true),
          ("n_tup_hot_upd", SqlType::Int8, true),
          ("n_tup_newpage_upd", SqlType::Int8, true),
          ("n_live_tup", SqlType::Int8, true),
          ("n_dead_tup", SqlType::Int8, true),
          ("n_mod_since_analyze", SqlType::Int8, true),
          ("n_ins_since_vacuum", SqlType::Int8, true),
          ("last_vacuum", SqlType::TimestampTz, false),
          ("last_autovacuum", SqlType::TimestampTz, false),
          ("last_analyze", SqlType::TimestampTz, false),
          ("last_autoanalyze", SqlType::TimestampTz, false),
          ("vacuum_count", SqlType::Int8, true),
          ("autovacuum_count", SqlType::Int8, true),
          ("analyze_count", SqlType::Int8, true),
          ("autoanalyze_count", SqlType::Int8, true),
        ],
      ),
      "pg_statio_all_tables" => (
        9204,
        9000262,
        &[
          ("relid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("heap_blks_read", SqlType::Int8, true),
          ("heap_blks_hit", SqlType::Int8, true),
          ("idx_blks_read", SqlType::Int8, true),
          ("idx_blks_hit", SqlType::Int8, true),
          ("toast_blks_read", SqlType::Int8, true),
          ("toast_blks_hit", SqlType::Int8, true),
          ("tidx_blks_read", SqlType::Int8, true),
          ("tidx_blks_hit", SqlType::Int8, true),
        ],
      ),
      "pg_stat_all_indexes" => (
        9205,
        9000263,
        &[
          ("relid", SqlType::Oid, true),
          ("indexrelid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("indexrelname", SqlType::Name, true),
          ("idx_scan", SqlType::Int8, true),
          ("last_idx_scan", SqlType::TimestampTz, false),
          ("idx_tup_read", SqlType::Int8, true),
          ("idx_tup_fetch", SqlType::Int8, true),
        ],
      ),
      "pg_statio_all_indexes" => (
        9206,
        9000264,
        &[
          ("relid", SqlType::Oid, true),
          ("indexrelid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("indexrelname", SqlType::Name, true),
          ("idx_blks_read", SqlType::Int8, true),
          ("idx_blks_hit", SqlType::Int8, true),
        ],
      ),
      "pg_statio_all_sequences" => (
        9207,
        9000265,
        &[
          ("relid", SqlType::Oid, true),
          ("schemaname", SqlType::Name, true),
          ("relname", SqlType::Name, true),
          ("blks_read", SqlType::Int8, true),
          ("blks_hit", SqlType::Int8, true),
        ],
      ),
      "pg_stat_replication" => (
        9208,
        9000266,
        &[
          ("pid", SqlType::Int4, true),
          ("usesysid", SqlType::Oid, true),
          ("usename", SqlType::Name, true),
          ("application_name", SqlType::Text, true),
          ("client_addr", SqlType::Inet, false),
          ("client_hostname", SqlType::Text, false),
          ("client_port", SqlType::Int4, false),
          ("backend_start", SqlType::TimestampTz, true),
          ("backend_xmin", SqlType::Xid, false),
          ("state", SqlType::Text, true),
          ("sent_lsn", SqlType::PgLsn, false),
          ("write_lsn", SqlType::PgLsn, false),
          ("flush_lsn", SqlType::PgLsn, false),
          ("replay_lsn", SqlType::PgLsn, false),
          ("write_lag", SqlType::Interval, false),
          ("flush_lag", SqlType::Interval, false),
          ("replay_lag", SqlType::Interval, false),
          ("sync_priority", SqlType::Int4, true),
          ("sync_state", SqlType::Text, true),
          ("reply_time", SqlType::TimestampTz, false),
        ],
      ),
      "pg_stat_subscription" => (
        9209,
        9000267,
        &[
          ("subid", SqlType::Oid, true),
          ("subname", SqlType::Name, true),
          ("worker_type", SqlType::Text, true),
          ("pid", SqlType::Int4, true),
          ("leader_pid", SqlType::Int4, false),
          ("relid", SqlType::Oid, false),
          ("received_lsn", SqlType::PgLsn, false),
          ("last_msg_send_time", SqlType::TimestampTz, false),
          ("last_msg_receipt_time", SqlType::TimestampTz, false),
          ("latest_end_lsn", SqlType::PgLsn, false),
          ("latest_end_time", SqlType::TimestampTz, false),
        ],
      ),
      "pg_stat_subscription_stats" => (
        6238,
        9000268,
        &[
          ("subid", SqlType::Oid, true),
          ("subname", SqlType::Name, true),
          ("apply_error_count", SqlType::Int8, true),
          ("sync_error_count", SqlType::Int8, true),
          ("confl_insert_exists", SqlType::Int8, true),
          ("confl_update_origin_differs", SqlType::Int8, true),
          ("confl_update_exists", SqlType::Int8, true),
          ("confl_update_deleted", SqlType::Int8, true),
          ("confl_delete_origin_differs", SqlType::Int8, true),
          ("confl_delete_exists", SqlType::Int8, true),
          ("confl_multiple_unique_conflicts", SqlType::Int8, true),
          ("stats_reset", SqlType::TimestampTz, false),
        ],
      ),
      "pg_type" => (
        1247,
        9000269,
        &[
          ("oid", SqlType::Oid, true),
          ("typname", SqlType::Name, true),
          ("typnamespace", SqlType::Oid, true),
          ("typowner", SqlType::Oid, true),
          ("typlen", SqlType::Int2, true),
          ("typbyval", SqlType::Bool, true),
          ("typtype", SqlType::Char, true),
          ("typcategory", SqlType::Char, true),
          ("typispreferred", SqlType::Bool, true),
          ("typisdefined", SqlType::Bool, true),
          ("typdelim", SqlType::Char, true),
          ("typrelid", SqlType::Oid, true),
          ("typelem", SqlType::Oid, true),
          ("typarray", SqlType::Oid, true),
          ("typinput", SqlType::Regproc, true),
          ("typoutput", SqlType::Regproc, true),
          ("typreceive", SqlType::Regproc, true),
          ("typsend", SqlType::Regproc, true),
          ("typmodin", SqlType::Regproc, true),
          ("typmodout", SqlType::Regproc, true),
          ("typanalyze", SqlType::Regproc, true),
          ("typalign", SqlType::Char, true),
          ("typstorage", SqlType::Char, true),
          ("typnotnull", SqlType::Bool, true),
          ("typbasetype", SqlType::Oid, true),
          ("typtypmod", SqlType::Int4, true),
          ("typndims", SqlType::Int4, true),
          ("typcollation", SqlType::Oid, true),
          ("typdefaultbin", SqlType::PgNodeTree, false),
          ("typdefault", SqlType::Text, false),
          ("typacl", SqlType::Text, false),
        ],
      ),
      "pg_operator" => (
        2617,
        9000270,
        &[
          ("oid", SqlType::Oid, true),
          ("oprname", SqlType::Name, true),
          ("oprnamespace", SqlType::Oid, true),
          ("oprowner", SqlType::Oid, true),
          ("oprkind", SqlType::Char, true),
          ("oprcanmerge", SqlType::Bool, true),
          ("oprcanhash", SqlType::Bool, true),
          ("oprleft", SqlType::Oid, true),
          ("oprright", SqlType::Oid, true),
          ("oprresult", SqlType::Oid, true),
          ("oprcom", SqlType::Oid, true),
          ("oprnegate", SqlType::Oid, true),
          ("oprcode", SqlType::Regproc, true),
          ("oprrest", SqlType::Regproc, true),
          ("oprjoin", SqlType::Regproc, true),
        ],
      ),
      "pg_proc" => (
        1255,
        9000271,
        &[
          ("oid", SqlType::Oid, true),
          ("proname", SqlType::Name, true),
          ("pronamespace", SqlType::Oid, true),
          ("proowner", SqlType::Oid, true),
          ("prolang", SqlType::Oid, true),
          ("procost", SqlType::Float4, true),
          ("prorows", SqlType::Float4, true),
          ("provariadic", SqlType::Oid, true),
          ("prosupport", SqlType::Regproc, true),
          ("prokind", SqlType::Char, true),
          ("prosecdef", SqlType::Bool, true),
          ("proleakproof", SqlType::Bool, true),
          ("proisstrict", SqlType::Bool, true),
          ("proretset", SqlType::Bool, true),
          ("provolatile", SqlType::Char, true),
          ("proparallel", SqlType::Char, true),
          ("pronargs", SqlType::Int2, true),
          ("pronargdefaults", SqlType::Int2, true),
          ("prorettype", SqlType::Oid, true),
          ("proargtypes", SqlType::OidVector, true),
          ("proallargtypes", SqlType::Text, false),
          ("proargmodes", SqlType::Text, false),
          ("proargnames", SqlType::Text, false),
          ("proargdefaults", SqlType::PgNodeTree, false),
          ("protrftypes", SqlType::Text, false),
          ("prosrc", SqlType::Text, true),
          ("probin", SqlType::Text, false),
          ("prosqlbody", SqlType::PgNodeTree, false),
          ("proconfig", SqlType::Text, false),
          ("proacl", SqlType::Text, false),
        ],
      ),
      "pg_am" => (
        2601,
        9000272,
        &[
          ("oid", SqlType::Oid, true),
          ("amname", SqlType::Name, true),
          ("amhandler", SqlType::Regproc, true),
          ("amtype", SqlType::Char, true),
        ],
      ),
      "pg_cast" => (
        2605,
        9000273,
        &[
          ("oid", SqlType::Oid, true),
          ("castsource", SqlType::Oid, true),
          ("casttarget", SqlType::Oid, true),
          ("castfunc", SqlType::Oid, true),
          ("castcontext", SqlType::Char, true),
          ("castmethod", SqlType::Char, true),
        ],
      ),
      "pg_language" => (
        2612,
        9000274,
        &[
          ("oid", SqlType::Oid, true),
          ("lanname", SqlType::Name, true),
          ("lanowner", SqlType::Oid, true),
          ("lanispl", SqlType::Bool, true),
          ("lanpltrusted", SqlType::Bool, true),
          ("lanplcallfoid", SqlType::Oid, true),
          ("laninline", SqlType::Oid, true),
          ("lanvalidator", SqlType::Oid, true),
          ("lanacl", SqlType::Text, false),
        ],
      ),
      "pg_collation" => (
        3456,
        9000275,
        &[
          ("oid", SqlType::Oid, true),
          ("collname", SqlType::Name, true),
          ("collnamespace", SqlType::Oid, true),
          ("collowner", SqlType::Oid, true),
          ("collprovider", SqlType::Char, true),
          ("collisdeterministic", SqlType::Bool, true),
          ("collencoding", SqlType::Int4, true),
          ("collcollate", SqlType::Text, false),
          ("collctype", SqlType::Text, false),
          ("colllocale", SqlType::Text, false),
          ("collicurules", SqlType::Text, false),
          ("collversion", SqlType::Text, false),
        ],
      ),
      "pg_tablespace" => (
        1213,
        9000276,
        &[
          ("oid", SqlType::Oid, true),
          ("spcname", SqlType::Name, true),
          ("spcowner", SqlType::Oid, true),
          ("spcacl", SqlType::Text, false),
          ("spcoptions", SqlType::Text, false),
        ],
      ),
      "pg_aggregate" => (
        2600,
        9000277,
        &[
          ("aggfnoid", SqlType::Regproc, true),
          ("aggkind", SqlType::Char, true),
          ("aggnumdirectargs", SqlType::Int2, true),
          ("aggtransfn", SqlType::Regproc, true),
          ("aggfinalfn", SqlType::Regproc, true),
          ("aggcombinefn", SqlType::Regproc, true),
          ("aggserialfn", SqlType::Regproc, true),
          ("aggdeserialfn", SqlType::Regproc, true),
          ("aggmtransfn", SqlType::Regproc, true),
          ("aggminvtransfn", SqlType::Regproc, true),
          ("aggmfinalfn", SqlType::Regproc, true),
          ("aggfinalextra", SqlType::Bool, true),
          ("aggmfinalextra", SqlType::Bool, true),
          ("aggfinalmodify", SqlType::Char, true),
          ("aggmfinalmodify", SqlType::Char, true),
          ("aggsortop", SqlType::Oid, true),
          ("aggtranstype", SqlType::Oid, true),
          ("aggtransspace", SqlType::Int4, true),
          ("aggmtranstype", SqlType::Oid, true),
          ("aggmtransspace", SqlType::Int4, true),
          ("agginitval", SqlType::Text, false),
          ("aggminitval", SqlType::Text, false),
        ],
      ),
      "pg_opclass" => (
        2616,
        9000278,
        &[
          ("oid", SqlType::Oid, true),
          ("opcmethod", SqlType::Oid, true),
          ("opcname", SqlType::Name, true),
          ("opcnamespace", SqlType::Oid, true),
          ("opcowner", SqlType::Oid, true),
          ("opcfamily", SqlType::Oid, true),
          ("opcintype", SqlType::Oid, true),
          ("opcdefault", SqlType::Bool, true),
          ("opckeytype", SqlType::Oid, true),
        ],
      ),
      "pg_opfamily" => (
        2753,
        9000279,
        &[
          ("oid", SqlType::Oid, true),
          ("opfmethod", SqlType::Oid, true),
          ("opfname", SqlType::Name, true),
          ("opfnamespace", SqlType::Oid, true),
          ("opfowner", SqlType::Oid, true),
        ],
      ),
      "pg_amop" => (
        2602,
        9000280,
        &[
          ("oid", SqlType::Oid, true),
          ("amopfamily", SqlType::Oid, true),
          ("amoplefttype", SqlType::Oid, true),
          ("amoprighttype", SqlType::Oid, true),
          ("amopstrategy", SqlType::Int2, true),
          ("amoppurpose", SqlType::Char, true),
          ("amopopr", SqlType::Oid, true),
          ("amopmethod", SqlType::Oid, true),
          ("amopsortfamily", SqlType::Oid, true),
        ],
      ),
      "pg_amproc" => (
        2603,
        9000281,
        &[
          ("oid", SqlType::Oid, true),
          ("amprocfamily", SqlType::Oid, true),
          ("amproclefttype", SqlType::Oid, true),
          ("amprocrighttype", SqlType::Oid, true),
          ("amprocnum", SqlType::Int2, true),
          ("amproc", SqlType::Regproc, true),
        ],
      ),
      "pg_stat_tenant_usage" => (
        9001,
        9000101,
        &[
          ("tenant_id", SqlType::Int8, true),
          ("tenant_name", SqlType::Name, true),
          ("db_cnt", SqlType::Int8, true),
          ("table_cnt", SqlType::Int8, true),
          ("row_cnt", SqlType::Int8, true),
          ("storage_bytes", SqlType::Int8, true),
          ("index_bytes", SqlType::Int8, true),
          ("storage_byte_sec", SqlType::Numeric, true),
          ("cpu_ms", SqlType::Float8, true),
          ("cpu_hours", SqlType::Float8, true),
          ("active_ms", SqlType::Int8, true),
          ("query_cnt", SqlType::Int8, true),
          ("txn_commit_cnt", SqlType::Int8, true),
          ("txn_rollback_cnt", SqlType::Int8, true),
          ("row_read_cnt", SqlType::Int8, true),
          ("row_write_cnt", SqlType::Int8, true),
          ("kv_read_bytes", SqlType::Int8, true),
          ("kv_write_bytes", SqlType::Int8, true),
          ("period_start", SqlType::TimestampTz, true),
          ("period_end", SqlType::TimestampTz, true),
        ],
      ),
      "pg_stat_database_usage" => (
        9002,
        9000102,
        &[
          ("tenant_id", SqlType::Int8, true),
          ("db_id", SqlType::Int8, true),
          ("db_name", SqlType::Name, true),
          ("table_cnt", SqlType::Int8, true),
          ("row_cnt", SqlType::Int8, true),
          ("storage_bytes", SqlType::Int8, true),
          ("index_bytes", SqlType::Int8, true),
          ("storage_byte_sec", SqlType::Numeric, true),
          ("cpu_ms", SqlType::Float8, true),
          ("cpu_hours", SqlType::Float8, true),
          ("active_ms", SqlType::Int8, true),
          ("query_cnt", SqlType::Int8, true),
          ("txn_commit_cnt", SqlType::Int8, true),
          ("txn_rollback_cnt", SqlType::Int8, true),
          ("kv_read_bytes", SqlType::Int8, true),
          ("kv_write_bytes", SqlType::Int8, true),
          ("period_start", SqlType::TimestampTz, true),
          ("period_end", SqlType::TimestampTz, true),
        ],
      ),
      "pg_billing_usage_hourly" => (
        9003,
        9000103,
        &[
          ("tenant_id", SqlType::Int8, true),
          ("db_id", SqlType::Int8, true),
          ("bucket_start", SqlType::TimestampTz, true),
          ("storage_byte_sec", SqlType::Numeric, true),
          ("cpu_ms", SqlType::Float8, true),
          ("cpu_hours", SqlType::Float8, true),
          ("row_read_cnt", SqlType::Int8, true),
          ("row_write_cnt", SqlType::Int8, true),
          ("kv_read_bytes", SqlType::Int8, true),
          ("kv_write_bytes", SqlType::Int8, true),
          ("query_cnt", SqlType::Int8, true),
          ("txn_commit_cnt", SqlType::Int8, true),
          ("txn_rollback_cnt", SqlType::Int8, true),
        ],
      ),
      "pg_billing_usage_daily" => (
        9004,
        9000104,
        &[
          ("tenant_id", SqlType::Int8, true),
          ("db_id", SqlType::Int8, true),
          ("bucket_date", SqlType::Date, true),
          ("storage_byte_sec", SqlType::Numeric, true),
          ("cpu_ms", SqlType::Float8, true),
          ("cpu_hours", SqlType::Float8, true),
          ("row_read_cnt", SqlType::Int8, true),
          ("row_write_cnt", SqlType::Int8, true),
          ("kv_read_bytes", SqlType::Int8, true),
          ("kv_write_bytes", SqlType::Int8, true),
          ("query_cnt", SqlType::Int8, true),
          ("txn_commit_cnt", SqlType::Int8, true),
          ("txn_rollback_cnt", SqlType::Int8, true),
        ],
      ),
      "pg_billing_current" => (
        9005,
        9000105,
        &[
          ("tenant_id", SqlType::Int8, true),
          ("db_id", SqlType::Int8, true),
          ("period_start", SqlType::Date, true),
          ("storage_bytes", SqlType::Int8, true),
          ("index_bytes", SqlType::Int8, true),
          ("storage_gb_month", SqlType::Float8, true),
          ("storage_gib_month", SqlType::Float8, true),
          ("cpu_ms", SqlType::Float8, true),
          ("cpu_hours", SqlType::Float8, true),
          ("row_write_cnt", SqlType::Int8, true),
          ("query_cnt", SqlType::Int8, true),
        ],
      ),
      _ => return None,
    }
  } else if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
    match lower.as_str() {
      "tables" => (
        9101,
        9101,
        &[
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("table_type", SqlType::Text, true),
          ("self_referencing_column_name", SqlType::Name, false),
          ("reference_generation", SqlType::Text, false),
          ("user_defined_type_catalog", SqlType::Name, false),
          ("user_defined_type_schema", SqlType::Name, false),
          ("user_defined_type_name", SqlType::Name, false),
          ("is_insertable_into", SqlType::Text, true),
          ("is_typed", SqlType::Text, true),
          ("commit_action", SqlType::Text, false),
        ],
      ),
      "columns" => (
        9102,
        9102,
        &[
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("column_name", SqlType::Name, true),
          ("ordinal_position", SqlType::Int4, true),
          ("column_default", SqlType::Text, false),
          ("is_nullable", SqlType::Text, true),
          ("data_type", SqlType::Text, true),
          ("character_maximum_length", SqlType::Int4, false),
          ("character_octet_length", SqlType::Int4, false),
          ("numeric_precision", SqlType::Int4, false),
          ("numeric_precision_radix", SqlType::Int4, false),
          ("numeric_scale", SqlType::Int4, false),
          ("datetime_precision", SqlType::Int4, false),
          ("interval_type", SqlType::Text, false),
          ("interval_precision", SqlType::Int4, false),
          ("character_set_catalog", SqlType::Name, false),
          ("character_set_schema", SqlType::Name, false),
          ("character_set_name", SqlType::Name, false),
          ("collation_catalog", SqlType::Name, false),
          ("collation_schema", SqlType::Name, false),
          ("collation_name", SqlType::Name, false),
          ("domain_catalog", SqlType::Name, false),
          ("domain_schema", SqlType::Name, false),
          ("domain_name", SqlType::Name, false),
          ("udt_catalog", SqlType::Name, true),
          ("udt_schema", SqlType::Name, true),
          ("udt_name", SqlType::Name, true),
          ("scope_catalog", SqlType::Name, false),
          ("scope_schema", SqlType::Name, false),
          ("scope_name", SqlType::Name, false),
          ("maximum_cardinality", SqlType::Int4, false),
          ("dtd_identifier", SqlType::Text, true),
          ("is_self_referencing", SqlType::Text, true),
          ("is_identity", SqlType::Text, true),
          ("identity_generation", SqlType::Text, false),
          ("identity_start", SqlType::Text, false),
          ("identity_increment", SqlType::Text, false),
          ("identity_maximum", SqlType::Text, false),
          ("identity_minimum", SqlType::Text, false),
          ("identity_cycle", SqlType::Text, false),
          ("is_generated", SqlType::Text, true),
          ("generation_expression", SqlType::Text, false),
          ("is_updatable", SqlType::Text, true),
        ],
      ),
      "views" => (
        9104,
        9104,
        &[
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("view_definition", SqlType::Text, true),
          ("check_option", SqlType::Text, true),
          ("is_updatable", SqlType::Text, true),
          ("is_insertable_into", SqlType::Text, true),
          ("is_trigger_updatable", SqlType::Text, true),
          ("is_trigger_deletable", SqlType::Text, true),
          ("is_trigger_insertable_into", SqlType::Text, true),
        ],
      ),
      "schemata" => (
        9103,
        9103,
        &[
          ("catalog_name", SqlType::Name, true),
          ("schema_name", SqlType::Name, true),
          ("schema_owner", SqlType::Name, true),
          ("default_character_set_catalog", SqlType::Name, false),
          ("default_character_set_schema", SqlType::Name, false),
          ("default_character_set_name", SqlType::Name, false),
          ("sql_path", SqlType::Text, false),
        ],
      ),
      "table_constraints" => (
        9105,
        9105,
        &[
          ("constraint_catalog", SqlType::Name, true),
          ("constraint_schema", SqlType::Name, true),
          ("constraint_name", SqlType::Name, true),
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("constraint_type", SqlType::Text, true),
          ("is_deferrable", SqlType::Text, true),
          ("initially_deferred", SqlType::Text, true),
          ("enforced", SqlType::Text, true),
        ],
      ),
      "key_column_usage" => (
        9106,
        9106,
        &[
          ("constraint_catalog", SqlType::Name, true),
          ("constraint_schema", SqlType::Name, true),
          ("constraint_name", SqlType::Name, true),
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("column_name", SqlType::Name, true),
          ("ordinal_position", SqlType::Int4, true),
          ("position_in_unique_constraint", SqlType::Int4, false),
        ],
      ),
      "referential_constraints" => (
        9107,
        9107,
        &[
          ("constraint_catalog", SqlType::Name, true),
          ("constraint_schema", SqlType::Name, true),
          ("constraint_name", SqlType::Name, true),
          ("unique_constraint_catalog", SqlType::Name, true),
          ("unique_constraint_schema", SqlType::Name, true),
          ("unique_constraint_name", SqlType::Name, true),
          ("match_option", SqlType::Text, true),
          ("update_rule", SqlType::Text, true),
          ("delete_rule", SqlType::Text, true),
        ],
      ),
      "check_constraints" => (
        9108,
        9108,
        &[
          ("constraint_catalog", SqlType::Name, true),
          ("constraint_schema", SqlType::Name, true),
          ("constraint_name", SqlType::Name, true),
          ("check_clause", SqlType::Text, true),
        ],
      ),
      "routines" => (
        9109,
        9109,
        &[
          ("specific_catalog", SqlType::Name, true),
          ("specific_schema", SqlType::Name, true),
          ("specific_name", SqlType::Name, true),
          ("routine_catalog", SqlType::Name, true),
          ("routine_schema", SqlType::Name, true),
          ("routine_name", SqlType::Name, true),
          ("routine_type", SqlType::Text, true),
          ("data_type", SqlType::Text, true),
          ("character_maximum_length", SqlType::Int4, false),
          ("character_octet_length", SqlType::Int4, false),
          ("numeric_precision", SqlType::Int4, false),
          ("numeric_precision_radix", SqlType::Int4, false),
          ("numeric_scale", SqlType::Int4, false),
          ("datetime_precision", SqlType::Int4, false),
          ("interval_type", SqlType::Text, false),
          ("interval_precision", SqlType::Int4, false),
          ("type_udt_catalog", SqlType::Name, false),
          ("type_udt_schema", SqlType::Name, false),
          ("type_udt_name", SqlType::Name, false),
          ("scope_catalog", SqlType::Name, false),
          ("scope_schema", SqlType::Name, false),
          ("scope_name", SqlType::Name, false),
          ("maximum_cardinality", SqlType::Int4, false),
          ("dtd_identifier", SqlType::Text, false),
          ("routine_body", SqlType::Text, true),
          ("routine_definition", SqlType::Text, false),
          ("external_name", SqlType::Text, false),
          ("external_language", SqlType::Text, true),
          ("parameter_style", SqlType::Text, true),
          ("is_deterministic", SqlType::Text, true),
          ("sql_data_access", SqlType::Text, true),
          ("is_null_call", SqlType::Text, true),
          ("sql_path", SqlType::Text, false),
          ("schema_level_routine", SqlType::Text, true),
          ("max_dynamic_result_sets", SqlType::Int4, false),
          ("is_user_defined_cast", SqlType::Text, false),
          ("is_implicitly_invocable", SqlType::Text, false),
          ("security_type", SqlType::Text, true),
          ("is_result", SqlType::Text, false),
        ],
      ),
      "parameters" => (
        9110,
        9110,
        &[
          ("specific_catalog", SqlType::Name, true),
          ("specific_schema", SqlType::Name, true),
          ("specific_name", SqlType::Name, true),
          ("ordinal_position", SqlType::Int4, true),
          ("parameter_mode", SqlType::Text, false),
          ("is_result", SqlType::Text, false),
          ("as_locator", SqlType::Text, false),
          ("parameter_name", SqlType::Name, false),
          ("data_type", SqlType::Text, false),
          ("character_maximum_length", SqlType::Int4, false),
          ("character_octet_length", SqlType::Int4, false),
          ("numeric_precision", SqlType::Int4, false),
          ("numeric_precision_radix", SqlType::Int4, false),
          ("numeric_scale", SqlType::Int4, false),
          ("datetime_precision", SqlType::Int4, false),
          ("interval_type", SqlType::Text, false),
          ("interval_precision", SqlType::Int4, false),
          ("udt_catalog", SqlType::Name, false),
          ("udt_schema", SqlType::Name, false),
          ("udt_name", SqlType::Name, false),
          ("scope_catalog", SqlType::Name, false),
          ("scope_schema", SqlType::Name, false),
          ("scope_name", SqlType::Name, false),
          ("maximum_cardinality", SqlType::Int4, false),
          ("dtd_identifier", SqlType::Text, false),
          ("parameter_default", SqlType::Text, false),
        ],
      ),
      "triggers" => (
        9111,
        9111,
        &[
          ("trigger_catalog", SqlType::Name, true),
          ("trigger_schema", SqlType::Name, true),
          ("trigger_name", SqlType::Name, true),
          ("event_manipulation", SqlType::Text, true),
          ("event_object_catalog", SqlType::Name, true),
          ("event_object_schema", SqlType::Name, true),
          ("event_object_table", SqlType::Name, true),
          ("action_order", SqlType::Int4, false),
          ("action_condition", SqlType::Text, false),
          ("action_statement", SqlType::Text, true),
          ("action_orientation", SqlType::Text, true),
          ("action_timing", SqlType::Text, true),
          ("action_reference_old_table", SqlType::Name, false),
          ("action_reference_new_table", SqlType::Name, false),
          ("action_reference_old_row", SqlType::Name, false),
          ("action_reference_new_row", SqlType::Name, false),
          ("created", SqlType::TimestampTz, false),
        ],
      ),
      "sequences" => (
        9112,
        9112,
        &[
          ("sequence_catalog", SqlType::Name, true),
          ("sequence_schema", SqlType::Name, true),
          ("sequence_name", SqlType::Name, true),
          ("data_type", SqlType::Text, true),
          ("numeric_precision", SqlType::Int4, true),
          ("numeric_precision_radix", SqlType::Int4, true),
          ("numeric_scale", SqlType::Int4, true),
          ("start_value", SqlType::Text, true),
          ("minimum_value", SqlType::Text, true),
          ("maximum_value", SqlType::Text, true),
          ("increment", SqlType::Text, true),
          ("cycle_option", SqlType::Text, true),
        ],
      ),
      "role_table_grants" => (
        9113,
        9113,
        &[
          ("grantor", SqlType::Name, true),
          ("grantee", SqlType::Name, true),
          ("table_catalog", SqlType::Name, true),
          ("table_schema", SqlType::Name, true),
          ("table_name", SqlType::Name, true),
          ("privilege_type", SqlType::Text, true),
          ("is_grantable", SqlType::Text, true),
          ("with_hierarchy", SqlType::Text, true),
        ],
      ),
      _ => return None,
    }
  } else {
    return None;
  };
  let schema_id = if schema.eq_ignore_ascii_case(PG_CATALOG_SCHEMA) {
    PG_CATALOG_SCHEMA_ID
  } else {
    INFORMATION_SCHEMA_ID
  };
  let mut column_li = Vec::with_capacity(col_li.len());
  let mut constraint_li = Vec::with_capacity(col_li.len());
  for (index, (name, ty, not_null)) in col_li.iter().enumerate() {
    let col_id = ColId::new(u32::try_from(index + 1).ok()?);
    let mut col = ColumnMeta::new(col_id, name, *ty);
    col.not_null = *not_null;
    if *not_null {
      constraint_li.push(
        ConstraintMeta::not_null(&format!("{lower}_{name}_not_null"), vec![col_id])
          .with_pg_oid(FIRST_USER_OID + 100_000 + col_id.get()),
      );
    }
    column_li.push(col);
  }
  let meta = TableMeta {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id: TableId::new(table_id),
    name: hip(&lower),
    pg_oid: oid,
    phys_table_id: table_id as i64,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li,
    constraint_li,
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  Some(TableSnapshot::from_meta(meta))
}

// --- DDL builder ----------------------------------------------------------

struct Builder {
  tenant_id: TenantId,
  db_id: DatabaseId,
  db_name: String,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  default_li: Vec<DefaultValue>,
  next_table: u32,
  next_index: u32,
  next_view: u32,
  next_oid: u32,
}

impl Builder {
  fn new(tenant_id: TenantId, db_id: DatabaseId, db_name: &str) -> Self {
    let public = SchemaMeta {
      schema_id: SchemaId::new(1),
      db_id,
      name: hip(PUBLIC_SCHEMA),
      owner_role_id: RoleId::new(1),
    };
    Self {
      tenant_id,
      db_id,
      db_name: String::from(db_name),
      schema_li: vec![public],
      table_li: Vec::new(),
      view_li: Vec::new(),
      sequence_li: Vec::new(),
      default_li: Vec::new(),
      next_table: 1,
      next_index: 1,
      next_view: 1,
      next_oid: FIRST_USER_OID + 10_000,
    }
  }

  fn alloc_oid(&mut self) -> u32 {
    let oid = self.next_oid;
    self.next_oid = self.next_oid.saturating_add(1);
    oid
  }

  fn build(mut self, sql: &str) -> Result<SchemaSnapshot> {
    let parsed = parse(sql)?;
    for &stmt_id in &parsed.stmt_li {
      self.apply_stmt(&parsed, stmt_id, sql)?;
    }
    for table in &mut self.table_li {
      table.meta.table_version = schema_signature(table);
    }
    let db_li = vec![DatabaseMeta {
      pg_oid: self.db_id.get() as u32,
      db_id: self.db_id,
      owner_role_id: RoleId::new(1),
      name: hip(&self.db_name),
      datlocale: hip("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: hip("C"),
      ctype: hip("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
    }];
    Ok(SchemaSnapshot {
      tenant_id: self.tenant_id,
      db_li,
      schema_li: self.schema_li,
      table_li: self.table_li,
      view_li: self.view_li,
      sequence_li: self.sequence_li,
      default_li: self.default_li,
      role_member_li: Vec::new(),
    })
  }

  fn apply_stmt(&mut self, parsed: &Parsed<'_>, stmt_id: StmtId, sql: &str) -> Result<()> {
    let stmt = parsed.arena.stmt(stmt_id);
    match stmt {
      Stmt::Create(create) => self.apply_create(parsed, &create.object, sql),
      Stmt::Alter(alter) => match &alter.object {
        AlterObject::Table(table) => self.apply_alter_table(parsed, table, sql),
        _ => Ok(()),
      },
      _ => Ok(()),
    }
  }

  fn apply_create(&mut self, parsed: &Parsed<'_>, object: &CreateObject, sql: &str) -> Result<()> {
    match object {
      CreateObject::Schema(def) => {
        let Some(name) = single_name(parsed, def.name) else {
          return Err(Error::InvalidParameter("CREATE SCHEMA without a name"));
        };
        if self.schema_by_name(name).is_none() {
          let schema_id = SchemaId::new(self.schema_li.len() as u64 + 1);
          self.schema_li.push(SchemaMeta {
            schema_id,
            db_id: self.db_id,
            name: hip(name),
            owner_role_id: RoleId::new(1),
          });
        }
        Ok(())
      }
      CreateObject::Table(def) => self.create_table(parsed, def, sql),
      CreateObject::Index(def) => self.create_index(parsed, def, sql),
      CreateObject::Policy(def) => self.create_policy(parsed, def, sql),
      CreateObject::View(def) => self.create_view(parsed, def),
      CreateObject::Sequence(def) => self.create_sequence(parsed, def),
      _ => Ok(()),
    }
  }

  fn schema_by_name(&self, name: &str) -> Option<SchemaId> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.name.as_str() == name)
      .map(|schema| schema.schema_id)
  }

  fn resolve_schema(&self, part_li: &[&str]) -> Result<(SchemaId, String)> {
    match part_li {
      [name] => Ok((
        self
          .schema_by_name(PUBLIC_SCHEMA)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(PUBLIC_SCHEMA),
          })?,
        String::from(*name),
      )),
      [schema, name] => Ok((
        self
          .schema_by_name(schema)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(*schema),
          })?,
        String::from(*name),
      )),
      _ => Err(Error::InvalidParameter("qualified name has too many parts")),
    }
  }

  fn table_mut(&mut self, schema_id: SchemaId, name: &str) -> Option<&mut TableSnapshot> {
    self
      .table_li
      .iter_mut()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_index(&self, schema_id: SchemaId, name: &str) -> Option<usize> {
    self
      .table_li
      .iter()
      .position(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn create_table(&mut self, parsed: &Parsed<'_>, def: &TableDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    if self.table_index(schema_id, &table_name).is_some() {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(AnyDbCatalogError::InvalidTable {
        reason: "table already exists",
      }));
    }
    let table_id = TableId::new(u64::from(self.next_table));
    self.next_table = self.next_table.saturating_add(1);
    let pg_oid = FIRST_USER_OID + table_id.get() as u32;
    let mut column_li: Vec<ColumnMeta> = Vec::new();
    let mut constraint_li: Vec<ConstraintMeta> = Vec::new();
    let mut fk_li: Vec<ForeignKey> = Vec::new();
    let mut auto_id_col_li: Vec<ColId> = Vec::new();
    let mut column_pk_li: Vec<ColId> = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      match parsed.arena.node(element_id) {
        Node::Column(column) => {
          let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
          let mut not_null = false;
          let mut attgenerated = GeneratedKind::None;
          let mut identity = false;
          for &constraint_id in parsed.arena.list_slice(column.constraint_li) {
            let Node::Constraint { node, .. } = parsed.arena.node(constraint_id) else {
              continue;
            };
            match node {
              Constraint::NotNull => not_null = true,
              Constraint::PrimaryKey => {
                not_null = true;
                column_pk_li.push(col_id);
              }
              Constraint::Generated { stored, .. } => {
                attgenerated = match stored {
                  Some(false) => GeneratedKind::Virtual,
                  _ => GeneratedKind::Stored,
                };
              }
              Constraint::Identity { .. } => identity = true,
              Constraint::Unique => constraint_li.push(ConstraintMeta {
                name: hip(format!("{}_{}_key", table_name, column.name.as_str())),
                pg_oid: 0,
                kind: ConstraintKind::Unique,
                conenforced: true,
                conperiod: false,
                col_li: vec![col_id],
                expr_raw: None,
              }),
              Constraint::Default(_) => {
                self.default_li.push(DefaultValue {
                  table_id,
                  col_id,
                  expr: String::from("DEFAULT"),
                });
              }
              Constraint::References { table, column_li } => {
                let fk_name = hip(format!("{}_fkey", column.name.as_str()));
                constraint_li.push(ConstraintMeta {
                  name: fk_name.clone(),
                  pg_oid: 0,
                  kind: ConstraintKind::ForeignKey,
                  conenforced: true,
                  conperiod: false,
                  col_li: vec![col_id],
                  expr_raw: None,
                });
                fk_li.push(ForeignKey {
                  name: fk_name,
                  col_li: vec![col_id],
                  ref_table: hip(
                    name_text(parsed, *table)
                      .last()
                      .copied()
                      .unwrap_or_default(),
                  ),
                  ref_schema: name_text(parsed, *table)
                    .get(name_text(parsed, *table).len().saturating_sub(2))
                    .map(|name| hip(*name)),
                  ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
                });
              }
              _ => {}
            }
          }
          let serial = match parsed.arena.node(column.type_name) {
            Node::Type(ty) => matches!(
              type_text(parsed, ty).to_ascii_lowercase().as_str(),
              "serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
            ),
            _ => false,
          };
          if identity || serial {
            auto_id_col_li.push(col_id);
          }
          let (pg_type, elem_type) = self.type_and_elem_of(parsed, column.type_name)?;
          column_li.push(ColumnMeta {
            col_id,
            name: hip(column.name.as_str()),
            pg_type,
            elem_type,
            typmod: -1,
            not_null,
            default_val: None,
            attgenerated,
            dropped: false,
          });
        }
        Node::TableConstraint(table) => {
          Self::apply_table_constraint(
            parsed,
            table,
            &mut column_li,
            &mut constraint_li,
            &mut fk_li,
            sql,
          )?;
        }
        _ => {}
      }
    }
    if !column_pk_li.is_empty()
      && !constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    {
      constraint_li.push(ConstraintMeta {
        name: hip(format!("{table_name}_pkey")),
        pg_oid: 0,
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        col_li: column_pk_li,
        expr_raw: None,
      });
    }
    let pk_col_li: Vec<ColId> = constraint_li
      .iter()
      .filter(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .flat_map(|constraint| constraint.col_li.iter().copied())
      .collect();
    for col in &mut column_li {
      if pk_col_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    // PostgreSQL 17+ exposes a first-class `NOT NULL` constraint for every
    // not-null column, including the ones implied by the primary key.
    for col in &column_li {
      if !col.not_null {
        continue;
      }
      let covered = constraint_li.iter().any(|constraint| {
        constraint.kind == ConstraintKind::NotNull && constraint.col_li == [col.col_id]
      });
      if !covered {
        constraint_li.push(ConstraintMeta::not_null(
          &format!("{}_{}_not_null", table_name, col.name.as_str()),
          vec![col.col_id],
        ));
      }
    }
    for constraint in &mut constraint_li {
      if constraint.pg_oid == 0 {
        constraint.pg_oid = self.alloc_oid();
      }
    }
    let (scope_id, phys_table_id) = table_layout(parsed, def, table_id)?;
    let meta = TableMeta {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      schema_id,
      table_id,
      name: hip(&table_name),
      pg_oid,
      phys_table_id,
      scope_id,
      temporary: def.temporary,
      unlogged: def.unlogged,
      replica_identity: ReplicaIdentity::Default,
      relallfrozen: 0,
      table_version: 1,
      column_li,
      constraint_li,
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    };
    self.table_li.push(TableSnapshot {
      meta,
      policy_li: Vec::new(),
      fk_li,
      auto_id_col_li,
      rls: false,
    });
    Ok(())
  }

  fn apply_table_constraint(
    parsed: &Parsed<'_>,
    table: &TableConstraint<'_>,
    col_li: &mut [ColumnMeta],
    constraint_li: &mut Vec<ConstraintMeta>,
    fk_li: &mut Vec<ForeignKey>,
    sql: &str,
  ) -> Result<()> {
    let name_li = name_text(parsed, table.column_li);
    let col_id_li: Vec<ColId> = name_li
      .iter()
      .filter_map(|name| {
        col_li
          .iter()
          .find(|col| col.name.as_str() == *name)
          .map(|col| col.col_id)
      })
      .collect();
    let name = table
      .name
      .as_ref()
      .map(|ident| String::from(ident.as_str()))
      .unwrap_or_else(|| format!("constraint_{}", constraint_li.len()));
    match &table.constraint {
      Constraint::PrimaryKey => {
        for col in col_li.iter_mut() {
          if col_id_li.contains(&col.col_id) {
            col.not_null = true;
          }
        }
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: 0,
          kind: ConstraintKind::PrimaryKey,
          conenforced: true,
          conperiod: false,
          col_li: col_id_li,
          expr_raw: None,
        });
      }
      Constraint::Unique => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: 0,
        kind: ConstraintKind::Unique,
        conenforced: true,
        conperiod: false,
        col_li: col_id_li,
        expr_raw: None,
      }),
      Constraint::Check(_) => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: 0,
        kind: ConstraintKind::Check,
        conenforced: true,
        conperiod: false,
        col_li: col_id_li,
        expr_raw: Some(Vec::from(sql.as_bytes())),
      }),
      Constraint::References {
        table: ref_table,
        column_li,
      } => {
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: 0,
          kind: ConstraintKind::ForeignKey,
          conenforced: true,
          conperiod: false,
          col_li: col_id_li.clone(),
          expr_raw: None,
        });
        let ref_name_li = name_text(parsed, *ref_table);
        fk_li.push(ForeignKey {
          name: hip(&name),
          col_li: col_id_li,
          ref_table: hip(ref_name_li.last().copied().unwrap_or_default()),
          ref_schema: ref_name_li
            .get(ref_name_li.len().saturating_sub(2))
            .map(|schema| hip(*schema)),
          ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
        });
      }
      _ => {}
    }
    Ok(())
  }

  fn create_index(&mut self, parsed: &Parsed<'_>, def: &IndexDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let index_name = def
      .name
      .map(|list| name_text(parsed, list).join("."))
      .unwrap_or_else(|| format!("{table_name}_idx"));
    let index_id = IndexId::new(u64::from(self.next_index));
    let pg_oid = FIRST_USER_OID + self.next_index;
    self.next_index = self.next_index.saturating_add(1);
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone(),
      })?;
    if table
      .meta
      .index_li
      .iter()
      .any(|index| index.name.as_str() == index_name.as_str())
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(AnyDbCatalogError::InvalidTable {
        reason: "index already exists",
      }));
    }
    let mut key_col_li = Vec::new();
    let mut key_attr_li = Vec::new();
    let mut expr_li = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      let Node::IndexElem(element) = parsed.arena.node(element_id) else {
        continue;
      };
      if let Some(name) = index_element_name(parsed, element.expr) {
        let col = table
          .col_by_name(name)
          .ok_or_else(|| Error::UndefinedColumn {
            name: String::from(name),
          })?;
        let (coll, opclass) = index_elem_attr(&parsed.arena, element);
        key_col_li.push(col.col_id);
        key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
      } else {
        expr_li.push(canonical_index_elem(&parsed.arena, element));
      }
    }
    if key_attr_li.iter().all(IndexKeyAttr::is_default) {
      key_attr_li.clear();
    }
    let mut include_col_li = Vec::new();
    for name in name_text(parsed, def.include_li) {
      let col = table
        .col_by_name(name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: String::from(name),
        })?;
      include_col_li.push(col.col_id);
    }
    let pred_raw = def
      .where_clause
      .map(|expr| Vec::from(expr_span(parsed, expr).slice(sql).as_bytes()));
    let expr_raw = (!expr_li.is_empty()).then(|| crate::encode_index_expr_raw(&expr_li));
    table.meta.index_li.push(IndexMeta {
      index_id,
      name: hip(&index_name),
      pg_oid,
      key_col_li,
      key_attr_li,
      include_col_li,
      unique: def.unique,
      nulls_not_distinct: def.nulls_not_distinct,
      expr_raw,
      pred_raw,
      state: IndexState::Public,
    });
    Ok(())
  }

  fn create_policy(&mut self, parsed: &Parsed<'_>, def: &PolicyDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let policy_name = name_text(parsed, def.name).join(".");
    let using_expr = def
      .using
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let check_expr = def
      .check
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone(),
      })?;
    let policy = PolicyMeta {
      table_id: table.meta.table_id,
      name: hip(&policy_name),
      using_expr,
      check_expr,
      enabled: true,
      permissive: def.permissive.unwrap_or(true),
      command: def.command.unwrap_or(PolicyCommand::All),
      role_li: name_text(parsed, def.role_li)
        .into_iter()
        .map(hip)
        .collect(),
    };
    table
      .policy_li
      .retain(|item| item.name.as_str() != policy.name.as_str());
    table.policy_li.push(policy);
    Ok(())
  }

  fn create_view(&mut self, parsed: &Parsed<'_>, def: &ViewDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, view_name) = self.resolve_schema(&part_li)?;
    let col_li = if !def.column_li.is_empty() {
      name_text(parsed, def.column_li)
        .into_iter()
        .map(|name| ViewColumn {
          name: hip(name),
          sql_type: SqlType::Unknown,
          nullable: true,
        })
        .collect()
    } else {
      def
        .query
        .map(|query| view_column_li(parsed, query))
        .unwrap_or_default()
    };
    let view_id = self.next_view;
    self.next_view = self.next_view.saturating_add(1);
    self.view_li.push(ViewMeta {
      view_id,
      schema_id,
      name: hip(&view_name),
      col_li,
    });
    Ok(())
  }

  fn create_sequence(&mut self, parsed: &Parsed<'_>, def: &SequenceDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, sequence_name) = self.resolve_schema(&part_li)?;
    let pg_oid = self.alloc_oid();
    self.sequence_li.push(SequenceMeta {
      pg_oid,
      schema_id,
      name: hip(&sequence_name),
    });
    Ok(())
  }

  fn apply_alter_table(
    &mut self,
    parsed: &Parsed<'_>,
    table: &anydb_parser::AlterTable,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let mut rls = None;
    let mut force_rls = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      if action.kind == AlterActionKind::RowLevelSecurity {
        let text = action.span.slice(sql).to_ascii_lowercase();
        if text.contains("disable") {
          rls = Some(false);
        } else if text.contains("no force") {
          force_rls = Some(false);
        } else if text.contains("force") {
          force_rls = Some(true);
        } else if text.contains("enable") {
          rls = Some(true);
        }
      }
    }
    if (rls.is_some() || force_rls.is_some())
      && let Some(table) = self.table_mut(schema_id, &table_name)
    {
      if let Some(enabled) = rls {
        table.rls = enabled;
        table.meta.rls = enabled;
      }
      if let Some(forced) = force_rls {
        table.meta.force_rls = forced;
      }
    }
    Ok(())
  }

  fn type_and_elem_of(
    &self,
    parsed: &Parsed<'_>,
    node_id: anydb_parser::NodeId,
  ) -> Result<(SqlType, Option<SqlType>)> {
    let Node::Type(ty) = parsed.arena.node(node_id) else {
      return Err(Error::Internal("type name node expected"));
    };
    if let Some(builtin) = ty.builtin {
      if ty.array_dim > 0 {
        return Ok((SqlType::AnyArray, Some(builtin)));
      }
      return Ok((builtin, None));
    }
    let text = type_text(parsed, ty);
    resolve_type_and_elem(&text).ok_or_else(|| Error::UndefinedObject {
      name: format!("type {text}"),
    })
  }
}

fn hip(text: impl AsRef<str>) -> LocalHipStr<'static> {
  LocalHipStr::from(String::from(text.as_ref()))
}

fn name_text<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Vec<&'p str> {
  parsed
    .arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect()
}

fn single_name<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Option<&'p str> {
  name_text(parsed, list).into_iter().next()
}

fn type_text(parsed: &Parsed<'_>, ty: &TypeName) -> String {
  let mut text = name_text(parsed, ty.name).join(" ");
  for _ in 0..ty.array_dim {
    text.push_str("[]");
  }
  text
}

/// Resolves a rendered type name to a SQL type.
pub(crate) fn resolve_type_text(text: &str) -> Option<SqlType> {
  resolve_type(text)
}

fn resolve_type(text: &str) -> Option<SqlType> {
  resolve_type_and_elem(text).map(|(ty, elem)| elem.unwrap_or(ty))
}

pub(crate) fn resolve_type_and_elem(text: &str) -> Option<(SqlType, Option<SqlType>)> {
  let trimmed = text.trim().trim_matches('"').to_ascii_lowercase();
  let stripped = trimmed
    .strip_prefix("public.")
    .or_else(|| trimmed.strip_prefix("pg_catalog."))
    .unwrap_or(&trimmed)
    .trim_matches('"');
  if let Some(base) = stripped.strip_suffix("[]") {
    let base_ty = resolve_scalar_type(base)?;
    return Some(match base_ty {
      SqlType::AclItem => (SqlType::Text, None),
      other => (SqlType::AnyArray, Some(other)),
    });
  }
  if let Some(elem_name) = stripped.strip_prefix('_')
    && let Some(elem_ty) = resolve_scalar_type(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem_ty)));
  }
  resolve_scalar_type(stripped).map(|ty| (ty, None))
}

fn resolve_scalar_type(text: &str) -> Option<SqlType> {
  let text = text.trim().trim_matches('"');
  Some(match text {
    "timestamp with time zone" | "timestamptz" => SqlType::TimestampTz,
    "timestamp without time zone" | "timestamp" => SqlType::Timestamp,
    "time with time zone" | "timetz" => SqlType::TimeTz,
    "time without time zone" | "time" => SqlType::Time,
    "double precision" | "float8" | "f64" | "float" => SqlType::Float8,
    "character varying" | "varchar" => SqlType::Varchar,
    "character" | "char" => SqlType::Char,
    "bit varying" => SqlType::VarBit,
    "i8" | "int1" => SqlType::Int1,
    "u8" | "uint1" => SqlType::Uint1,
    "u16" | "uint2" => SqlType::Uint2,
    "u32" | "uint4" => SqlType::Uint4,
    "u64" | "uint8" => SqlType::Uint8,
    "i128" | "int16" => SqlType::Int128,
    "u128" | "uint16" => SqlType::Uint128,
    "i16" | "smallint" | "int2" | "smallserial" | "serial2" => SqlType::Int2,
    "i32" | "int" | "integer" | "int4" | "serial" | "serial4" => SqlType::Int4,
    "i64" | "bigint" | "int8" | "bigserial" | "serial8" => SqlType::Int8,
    "f32" | "real" | "float4" => SqlType::Float4,
    "boolean" | "bool" => SqlType::Bool,
    "decimal" | "numeric" => SqlType::Numeric,
    "vector" => SqlType::Vector,
    "regclass" => SqlType::Regclass,
    "regtype" => SqlType::Regtype,
    "regproc" => SqlType::Regproc,
    "oidvector" => SqlType::OidVector,
    "int2vector" => SqlType::Int2Vector,
    "aclitem" => SqlType::AclItem,
    "text" => SqlType::Text,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    other => SqlType::list().find(|ty| ty.name() == other)?,
  })
}

fn expr_span(parsed: &Parsed<'_>, expr: anydb_parser::ExprAstId) -> anydb_parser::Span {
  parsed.arena.expr(expr).span()
}

fn index_element_name<'p>(
  parsed: &'p Parsed<'_>,
  mut expr: anydb_parser::ExprAstId,
) -> Option<&'p str> {
  while let Expr::Collate { expr: inner, .. } = parsed.arena.expr(expr) {
    expr = *inner;
  }
  let Expr::ColumnRef { field_li, .. } = parsed.arena.expr(expr) else {
    return None;
  };
  name_text(parsed, *field_li).into_iter().last()
}

fn view_column_li(parsed: &Parsed<'_>, query: StmtId) -> Vec<ViewColumn> {
  let stmt = parsed.arena.stmt(query);
  let Some(select) = stmt.as_select() else {
    return Vec::new();
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Vec::new();
  };
  parsed
    .arena
    .list_slice(core.target_li)
    .iter()
    .filter_map(|&id| {
      let Node::Target(target) = parsed.arena.node(id) else {
        return None;
      };
      let name = if let Some(alias) = &target.alias {
        alias.as_str().to_owned()
      } else {
        match parsed.arena.expr(target.expr) {
          Expr::ColumnRef { field_li, .. } => name_text(parsed, *field_li)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          Expr::Func { name, .. } => name_text(parsed, *name)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          _ => String::from("?column?"),
        }
      };
      Some(ViewColumn {
        name: hip(&name),
        sql_type: SqlType::Unknown,
        nullable: true,
      })
    })
    .collect()
}

/// Reads the Mode A layout options of one `CREATE TABLE`.
fn table_layout(
  parsed: &Parsed<'_>,
  def: &TableDef,
  table_id: TableId,
) -> Result<(Option<ScopeId>, i64)> {
  let mut scope_id = None;
  let mut phys_table_id = None;
  for &option_id in parsed.arena.list_slice(def.option_li) {
    let Node::Option(option) = parsed.arena.node(option_id) else {
      continue;
    };
    let name = option.name.as_str().to_ascii_lowercase();
    let Some(value) = &option.value else {
      continue;
    };
    let text = match value {
      StmtOptionValue::Name(ident) => ident.as_str().to_owned(),
      StmtOptionValue::Literal(Literal::Number { text, .. }) => String::from(*text),
      _ => continue,
    };
    let raw: i64 = text
      .trim_matches('\'')
      .parse()
      .map_err(|_| Error::InvalidParameter("invalid table storage option"))?;
    if name == "scope_id" || name == "scope" {
      scope_id = Some(ScopeId::new(raw.max(0) as u64));
    } else if name == "phys_table_id" || name == "phys" {
      phys_table_id = Some(raw);
    }
  }
  let phys = phys_table_id.unwrap_or(1_024 + table_id.get() as i64);
  Ok((scope_id, phys))
}

/// Deterministic schema signature used as the pinned table version.
fn schema_signature(table: &TableSnapshot) -> u64 {
  let mut raw = Vec::new();
  raw.extend_from_slice(table.meta.name.as_str().as_bytes());
  raw.extend_from_slice(&table.meta.schema_id.get().to_be_bytes());
  for col in table.active_col_li() {
    raw.extend_from_slice(col.name.as_str().as_bytes());
    raw.extend_from_slice(col.pg_type.name().as_bytes());
    raw.push(u8::from(col.not_null));
  }
  for index in &table.meta.index_li {
    raw.extend_from_slice(index.name.as_str().as_bytes());
    for col in &index.key_col_li {
      raw.extend_from_slice(&col.get().to_be_bytes());
    }
    for col in &index.include_col_li {
      raw.extend_from_slice(&col.get().to_be_bytes());
    }
  }
  for policy in &table.policy_li {
    raw.extend_from_slice(policy.name.as_str().as_bytes());
  }
  ihash::hash64(&raw).max(1)
}

/// Description of a Mode A table built by [`shared_table`].
#[derive(Debug, Clone, Copy)]
pub struct SharedTableSpec<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Table name.
  pub name: &'a str,
  /// Mode A isolation scope.
  pub scope_id: ScopeId,
  /// Shared physical template id.
  pub phys_table_id: i64,
  /// Columns in declaration order.
  pub col_li: &'a [(&'a str, SqlType)],
}

/// Convenience constructor for a Mode A table in tests.
pub fn shared_table(spec: SharedTableSpec<'_>) -> TableSnapshot {
  let SharedTableSpec {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    name,
    scope_id,
    phys_table_id,
    col_li,
  } = spec;
  let mut column_li = Vec::with_capacity(col_li.len());
  for (index, (col_name, ty)) in col_li.iter().enumerate() {
    let Ok(col_id) = u32::try_from(index + 1) else {
      break;
    };
    column_li.push(ColumnMeta::new(ColId::new(col_id), col_name, *ty));
  }
  let meta = TableMeta {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    name: hip(name),
    pg_oid: FIRST_USER_OID + table_id.get() as u32,
    phys_table_id,
    scope_id: Some(scope_id),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li,
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}
