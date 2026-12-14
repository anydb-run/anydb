//! Compile-time system view classification shared by the planner and executor.
//!
//! `pg_catalog`, `information_schema`, MariaDB `mysql.*` and Oracle
//! `ALL_*`/`DBA_*`/`V$*` relations are synthesized from engine metadata rather
//! than stored as ordinary tables. Only context-free facts belong here; every
//! session-bound operation (virtual scans, builtins, `regclass` and GUC reads)
//! lives on the `&self` host traits owned by the executor.

use anydb_base::SchemaId;

/// First identifier reserved for synthesized system metadata.
pub const SYSTEM_ID_BEGIN: u32 = 1;
/// Last identifier reserved for synthesized system metadata.
pub const SYSTEM_ID_END: u32 = 0x3fff;
/// First metering/billing view identifier.
pub const BILLING_VIEW_BEGIN: u32 = 0x8000;
/// Last metering/billing view identifier.
pub const BILLING_VIEW_END: u32 = 0x8fff;
/// Last tenant-scope metering view identifier.
pub const TENANT_VIEW_END: u32 = 0x87ff;

/// Whether `id` names a metering/billing view.
#[inline]
#[must_use]
pub const fn is_billing_view_id(id: u32) -> bool {
  id >= BILLING_VIEW_BEGIN && id <= BILLING_VIEW_END
}

/// Whether `id` names a tenant-wide metering view.
#[inline]
#[must_use]
pub const fn is_tenant_scope_view_id(id: u32) -> bool {
  id >= BILLING_VIEW_BEGIN && id <= TENANT_VIEW_END
}

/// Whether `id` belongs to the read-only system object range.
#[inline]
#[must_use]
pub const fn is_readonly_system_id(id: u32) -> bool {
  id >= SYSTEM_ID_BEGIN && id <= SYSTEM_ID_END
}

/// Compile-time contract implemented by every dialect's virtual catalog.
///
/// Every hook is a pure function of its arguments, so a provider can be a
/// zero-sized marker and the planner resolves them at compile time.
pub trait SysViewProviderSpi: 'static {
  /// Whether `schema` is a synthesized system schema.
  fn is_system_schema(schema: &str) -> bool;

  /// Schema the resolver prepends before the explicit search path, if any.
  fn implicit_system_schema() -> Option<&'static str>;

  /// Synthetic identifier of the primary system schema.
  fn system_schema_id() -> SchemaId;

  /// Primary system schema name used in rendered and catalog output.
  fn system_schema_name() -> &'static str;

  /// Synthetic identifier of `schema` when it is a system schema.
  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    Self::is_system_schema(schema).then(Self::system_schema_id)
  }

  /// Canonical name of `schema` when it is a system schema.
  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    Self::is_system_schema(schema).then(Self::system_schema_name)
  }

  /// Canonical name of the system schema carrying `schema_id`.
  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    (!Self::system_schema_name().is_empty() && schema_id == Self::system_schema_id())
      .then(Self::system_schema_name)
  }

  /// Whether `schema.name` is a synthesized system relation.
  fn is_system_relation(schema: &str, name: &str) -> bool;

  /// Whether `view_id` names a metering/billing view the session may read.
  fn is_billing_view(view_id: u32) -> bool;

  /// Whether `view_id` names a tenant-wide metering view.
  fn is_tenant_scope_view(view_id: u32) -> bool;

  /// Whether `id` belongs to the read-only system object range.
  fn is_readonly_system_id(id: u32) -> bool;

  /// Whether `name` spells the type-introspection function of this dialect.
  ///
  /// The executor routes a matching call to the host's `eval_typeof` hook
  /// instead of the regular builtin path.
  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("typeof")
  }
}

/// Provider for dialects without a synthesized system catalog.
///
/// Every classification is negative, so an unknown relation yields a regular
/// undefined-relation diagnostic instead of a silent empty scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NoSysView;

impl SysViewProviderSpi for NoSysView {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    ""
  }

  fn system_schema_name_of_id(_schema_id: SchemaId) -> Option<&'static str> {
    None
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_tenant_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}
