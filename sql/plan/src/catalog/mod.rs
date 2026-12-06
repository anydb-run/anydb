//! Read-only catalog view and virtual system catalogs.
//!
//! [`SchemaSnapshot`] is the detached catalog model the binder and optimizer
//! share. PostgreSQL-specific DDL parsing lives in `anydb_pg_binder`, which
//! fills the snapshot through [`SchemaSnapshot::from_parts`].

use anydb_base::{ColId, DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_catalog::{ColumnMeta, DatabaseMeta, EnumTypeMeta, IndexMeta, TableMeta};
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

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
}

impl TableSnapshot {
  /// Wraps one catalog descriptor with no policy or foreign key.
  pub fn from_meta(meta: TableMeta) -> Self {
    Self {
      meta,
      policy_li: Vec::new(),
      fk_li: Vec::new(),
      auto_id_col_li: Vec::new(),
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

  /// Iterates over publicly visible columns in declaration order.
  ///
  /// A column that is still transitioning through the online DDL states keeps
  /// its physical bytes until `Absent`, but neither the binder nor the
  /// optimizer may observe it before it becomes `Public`.
  pub fn active_col_li(&self) -> impl Iterator<Item = &ColumnMeta> {
    self
      .meta
      .column_li
      .iter()
      .filter(|col| !col.dropped && col.state.is_public())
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
      .find(|col| col.col_id == col_id && !col.dropped && col.state.is_public())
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
  /// User-defined enum type lookup by schema and name.
  fn enum_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&EnumTypeMeta> {
    None
  }
  /// User-defined enum type lookup by `pg_type.oid`.
  fn enum_by_oid(&self, _oid: u32) -> Option<&EnumTypeMeta> {
    None
  }
  /// Whether `user` holds transitive membership in `target_role`.
  fn is_role_member(&self, _user: &str, _target_role: &str) -> bool {
    false
  }
  /// Resolves an installed extension scalar or set-returning function.
  fn plugin_func(&self, _name: &str, _arg_cnt: usize) -> Option<PluginFuncDef> {
    None
  }
  /// Resolves an installed extension or SQL routine matching an optional schema, name and argument types.
  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    self.plugin_func(name, arg_ty_li.len())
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

/// Zero-cost static system-catalog provider.
///
/// `sql/plan` stays dialect-neutral: the engine crate that owns the virtual
/// catalog (for PostgreSQL, `anydb_sysview`) implements this trait, and the
/// generic binder resolves `pg_catalog`/`information_schema` rows through the
/// marker type instead of embedding PostgreSQL table definitions here.
pub trait SysCatalogProvider: 'static {
  /// Whether `schema` is a synthesized system schema.
  fn is_system_schema(schema: &str) -> bool;

  /// Builds one synthesized relation, or `None` when the name is unknown.
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot>;
}

/// Provider used by dialects without a synthesized system catalog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoSysCatalog;

impl SysCatalogProvider for NoSysCatalog {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn relation(_schema: &str, _name: &str) -> Option<TableSnapshot> {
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
  enum_li: &'a [EnumTypeMeta],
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
      enum_li: &[],
      role_member_li: &[],
    }
  }

  /// Attaches user-defined enum type descriptors.
  #[must_use]
  pub const fn with_enum_li(mut self, enum_li: &'a [EnumTypeMeta]) -> Self {
    self.enum_li = enum_li;
    self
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

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.enum_li.iter().find(|item| item.pg_oid == oid)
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
  let mut visited: HashSet<&str> = HashSet::new();
  visited.insert(user);
  let mut frontier = vec![user];
  while let Some(current) = frontier.pop() {
    for (role, member) in pair_li {
      if member.as_str() != current {
        continue;
      }
      let granted = role.as_str();
      if granted == target_role {
        return true;
      }
      if visited.insert(granted) {
        frontier.push(granted);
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

/// Hash indexes giving every snapshot lookup O(1) amortized time.
#[derive(Debug, Clone, Default, PartialEq)]
struct SnapshotIndex {
  db_by_id: HashMap<u64, usize>,
  db_by_name: HashMap<LocalHipStr<'static>, usize>,
  schema_by_id: HashMap<u64, usize>,
  schema_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  table_by_id: HashMap<u64, usize>,
  table_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  view_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  sequence_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  enum_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  enum_by_oid: HashMap<u32, usize>,
}

impl SnapshotIndex {
  fn from_content(content: &SchemaSnapshotContent) -> Self {
    let mut index = Self::default();
    for (position, db) in content.db_li.iter().enumerate() {
      index.db_by_id.insert(db.db_id.get(), position);
      index.db_by_name.insert(db.name.clone(), position);
    }
    for (position, schema) in content.schema_li.iter().enumerate() {
      index.schema_by_id.insert(schema.schema_id.get(), position);
      index
        .schema_by_name
        .entry(schema.db_id.get())
        .or_default()
        .insert(schema.name.clone(), position);
    }
    for (position, table) in content.table_li.iter().enumerate() {
      index.index_table(position, table);
    }
    for (position, view) in content.view_li.iter().enumerate() {
      index
        .view_by_name
        .entry(view.schema_id.get())
        .or_default()
        .insert(view.name.clone(), position);
    }
    for (position, sequence) in content.sequence_li.iter().enumerate() {
      index
        .sequence_by_name
        .entry(sequence.schema_id.get())
        .or_default()
        .insert(sequence.name.clone(), position);
    }
    index
  }

  fn index_table(&mut self, position: usize, table: &TableSnapshot) {
    self.table_by_id.insert(table.meta.table_id.get(), position);
    self
      .table_by_name
      .entry(table.meta.schema_id.get())
      .or_default()
      .insert(table.meta.name.clone(), position);
  }

  fn index_enum_li(&mut self, enum_li: &[EnumTypeMeta]) {
    self.enum_by_name.clear();
    self.enum_by_oid.clear();
    for (position, item) in enum_li.iter().enumerate() {
      self
        .enum_by_name
        .entry(item.schema_id.get())
        .or_default()
        .insert(item.name.clone(), position);
      self.enum_by_oid.insert(item.pg_oid, position);
    }
  }
}

fn hip(text: impl AsRef<str>) -> LocalHipStr<'static> {
  LocalHipStr::from(text.as_ref())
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
  enum_li: Vec<EnumTypeMeta>,
  default_li: Vec<DefaultValue>,
  role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  index: SnapshotIndex,
}

/// Materialized rows used to assemble a [`SchemaSnapshot`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SchemaSnapshotContent {
  /// Tenant the snapshot models.
  pub tenant_id: TenantId,
  /// Database rows.
  pub db_li: Vec<DatabaseMeta>,
  /// Schema rows.
  pub schema_li: Vec<SchemaMeta>,
  /// Table snapshots.
  pub table_li: Vec<TableSnapshot>,
  /// View metadata.
  pub view_li: Vec<ViewMeta>,
  /// Sequence metadata.
  pub sequence_li: Vec<SequenceMeta>,
  /// Recorded `DEFAULT` expressions.
  pub default_li: Vec<DefaultValue>,
  /// Recorded `(role, member)` grants.
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
}

impl SchemaSnapshot {
  /// Assembles a snapshot from already materialized catalog rows.
  pub fn from_parts(content: SchemaSnapshotContent) -> Self {
    let index = SnapshotIndex::from_content(&content);
    Self {
      tenant_id: content.tenant_id,
      db_li: content.db_li,
      schema_li: content.schema_li,
      table_li: content.table_li,
      view_li: content.view_li,
      sequence_li: content.sequence_li,
      enum_li: Vec::new(),
      default_li: content.default_li,
      role_member_li: content.role_member_li,
      index,
    }
  }

  /// Attaches user-defined enum type metadata.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.index.index_enum_li(&enum_li);
    self.enum_li = enum_li;
    self
  }

  /// Adds one detached table, returning the snapshot for fluent test setup.
  pub fn with_table(&mut self, table: TableSnapshot) {
    let position = self.table_li.len();
    self.index.index_table(position, &table);
    self.table_li.push(table);
  }

  /// Records a `(role, member)` grant edge so RLS policy role resolution sees membership.
  pub fn with_role_member(&mut self, role: &str, member: &str) {
    self.role_member_li.push((hip(role), hip(member)));
  }

  /// Database identifier this snapshot models.
  pub fn db_id(&self) -> DatabaseId {
    self.db_li.first().map_or(OFFLINE_DB_ID, |db| db.db_id)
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

  /// User-defined enum type metadata.
  pub fn enum_li(&self) -> &[EnumTypeMeta] {
    &self.enum_li
  }

  /// Recorded `DEFAULT` expressions.
  pub fn default_li(&self) -> &[DefaultValue] {
    &self.default_li
  }
}

impl CatalogView for SchemaSnapshot {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self
      .index
      .db_by_id
      .get(&db_id.get())
      .and_then(|position| self.db_li.get(*position))
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self
      .index
      .db_by_name
      .get(name)
      .and_then(|position| self.db_li.get(*position))
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .index
      .schema_by_name
      .get(&db_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.schema_li.get(*position))
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .index
      .schema_by_id
      .get(&schema_id.get())
      .and_then(|position| self.schema_li.get(*position))
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .index
      .table_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.table_li.get(*position))
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .index
      .table_by_id
      .get(&table_id.get())
      .and_then(|position| self.table_li.get(*position))
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .index
      .view_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.view_li.get(*position))
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .index
      .sequence_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.sequence_li.get(*position))
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .index
      .enum_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.enum_li.get(*position))
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self
      .index
      .enum_by_oid
      .get(&oid)
      .and_then(|position| self.enum_li.get(*position))
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }
}

mod signature;
mod type_name;

pub use signature::schema_signature;
pub use type_name::{resolve_type_and_elem, resolve_type_text};
