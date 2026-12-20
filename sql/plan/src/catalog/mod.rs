//! Read-only catalog view and virtual system catalogs.
//!
//! [`SchemaSnapshot`] is the detached catalog model the binder and optimizer
//! share. PostgreSQL-specific DDL parsing lives in `anydb_pg_binder`, which
//! fills the snapshot through [`SchemaSnapshot::from_parts`].

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, EnumTypeMeta, FkAction, FkMatch, IndexMeta, TableMeta,
};
use anydb_engine_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_expr::ColumnHint;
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
  /// Action applied when the referenced key changes; `NoAction` is implicit.
  pub on_update: FkAction,
  /// Action applied when the referenced row is deleted; `NoAction` is implicit.
  pub on_delete: FkAction,
  /// Declared match type; `Simple` is the implicit default.
  pub match_type: FkMatch,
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
  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta>;
  /// User-defined enum type lookup by `pg_type.oid`.
  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta>;
  /// Whether `user` holds transitive membership in `target_role`.
  fn is_role_member(&self, user: &str, target_role: &str) -> bool;
  /// Resolves an installed extension or SQL routine matching an optional
  /// schema, name and argument types.
  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef>;
  /// Argument names of a routine, used to reorder `name => value` call sites.
  fn func_arg_name_li(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Vec<String>>;
  /// Resolves an installed extension operator by symbol and operand types.
  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef>;
  /// Resolves an installed extension custom SQL type.
  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef>;
}

/// Zero-cost static system-catalog provider.
///
/// `sql/plan` stays dialect-neutral: the engine crate that owns the virtual
/// catalog (for PostgreSQL, `anydb_pg_sysview`) implements this trait, and the
/// generic binder resolves `pg_catalog`/`information_schema` rows through the
/// marker type instead of embedding PostgreSQL table definitions here.
pub trait SysCatalogProvider: SysViewProviderSpi {
  /// Builds one synthesized relation, or `None` when the name is unknown.
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot>;
}

impl SysCatalogProvider for NoSysView {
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

/// Parses PostgreSQL `numeric(precision, scale)` bounds from a type modifier.
///
/// A modifier below four is an unconstrained `numeric`, and PostgreSQL 15+
/// stores a signed scale in the low 16 bits; a negative scale has no
/// `MyDecimal` representation and is rejected.
pub fn numeric_bounds(typmod: i32) -> Option<(u16, u16)> {
  if typmod < 4 {
    return None;
  }
  let raw = typmod - 4;
  let prec = u16::try_from((raw >> 16) & 0xffff).ok()?;
  let scale = i16::try_from((raw & 0xffff) as u16).ok()?;
  let scale = u16::try_from(scale).ok()?;
  Some((prec, scale))
}

/// Declared type, numeric bounds and nullability of one catalog column.
pub fn column_hint(col: &ColumnMeta) -> ColumnHint {
  let mut hint = if col.pg_type == SqlType::Numeric {
    numeric_bounds(col.typmod).map_or_else(
      || ColumnHint::new(SqlType::Numeric),
      |(prec, scale)| ColumnHint::numeric(prec, scale),
    )
  } else {
    ColumnHint::new(col.pg_type)
  };
  if col.pg_type == SqlType::Numeric && col.has_non_finite_numeric {
    hint = hint.with_non_finite_numeric();
  }
  if col.not_null {
    hint.with_not_null()
  } else {
    hint
  }
}

/// Default database identifier used by an offline snapshot.
pub const OFFLINE_DB_ID: DatabaseId = DatabaseId(1);
/// Default org identifier used by an offline snapshot.
pub const OFFLINE_ORG_ID: OrgId = OrgId(1);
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
