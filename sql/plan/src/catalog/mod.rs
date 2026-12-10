//! Read-only catalog view and virtual system catalogs.
//!
//! [`SchemaSnapshot`] is the detached catalog model the binder and optimizer
//! share. PostgreSQL-specific DDL parsing lives in `anydb_pg_binder`, which
//! fills the snapshot through [`SchemaSnapshot::from_parts`].

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_catalog::{ColumnMeta, DatabaseMeta, EnumTypeMeta, IndexMeta, TableMeta};
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_sql_dialect::{NoSysView, SysViewProviderSpi};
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
  /// PostgreSQL sequence OID assigned at creation.
  pub pg_oid: NonZeroU32,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Sequence name.
  pub name: LocalHipStr<'static>,
  /// First value returned by `NEXTVAL`.
  pub start: i64,
  /// Step between consecutive values.
  pub increment: i64,
  /// Lowest value the sequence may return.
  pub min_value: i64,
  /// Highest value the sequence may return.
  pub max_value: i64,
  /// Whether the sequence wraps instead of reporting exhaustion.
  pub cycle: bool,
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
  /// Table lookup for dialects whose table names are case-insensitive.
  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.table_by_name(schema_id, name)
  }
  /// Table lookup by identifier.
  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot>;
  /// View lookup by schema and name.
  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta>;
  /// View lookup for dialects whose table names are case-insensitive.
  fn view_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self.view_by_name(schema_id, name)
  }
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
  /// Argument names of a routine, used to reorder `name => value` call sites.
  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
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

/// Zero-cost static system-catalog provider.
///
/// `sql/plan` stays dialect-neutral: the engine crate that owns the virtual
/// catalog (for PostgreSQL, `anydb_sysview`) implements this trait, and the
/// generic binder resolves `pg_catalog`/`information_schema` rows through the
/// marker type instead of embedding PostgreSQL table definitions here.
pub trait SysCatalogProvider: SysViewProviderSpi {
  /// Builds one synthesized relation, or `None` when the name is unknown.
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot>;
}

/// Provider used by dialects without a synthesized system catalog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoSysCatalog;

impl SysViewProviderSpi for NoSysCatalog {
  fn is_system_schema(schema: &str) -> bool {
    NoSysView::is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    NoSysView::implicit_system_schema()
  }

  fn system_schema_id() -> SchemaId {
    NoSysView::system_schema_id()
  }

  fn system_schema_name() -> &'static str {
    NoSysView::system_schema_name()
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    NoSysView::system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    NoSysView::system_schema_name_of(schema)
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    NoSysView::system_schema_name_of_id(schema_id)
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    NoSysView::is_system_relation(schema, name)
  }

  fn is_billing_view(view_id: u32) -> bool {
    NoSysView::is_billing_view(view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    NoSysView::is_tenant_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    NoSysView::is_readonly_system_id(id)
  }
}

impl SysCatalogProvider for NoSysCatalog {
  fn relation(_schema: &str, _name: &str) -> Option<TableSnapshot> {
    None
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
/// Default database name of an offline snapshot.
pub const OFFLINE_DB_NAME: &str = "anydb";

mod signature;
mod snapshot;
mod stat;

pub use signature::schema_signature;
pub use snapshot::{CatalogSnapshotView, SchemaSnapshot, SchemaSnapshotContent};
pub use stat::{NoStatsCatalog, StatsCatalog, StatsCatalogSpi};
