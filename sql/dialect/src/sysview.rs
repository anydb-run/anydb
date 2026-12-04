//! Static system view provider contract shared by the planner and executor.
//!
//! `pg_catalog`, `information_schema`, MariaDB `mysql.*` and Oracle
//! `ALL_*`/`DBA_*`/`V$*` relations are synthesized from engine metadata rather
//! than stored as ordinary tables. Each dialect crate implements
//! [`SysViewProviderSpi`] with a zero-sized marker, so the planner and executor
//! dispatch statically and never allocate a trait object.

use anydb_base::DatabaseId;

/// One system relation lookup key.
///
/// The provider resolves the key inside the owning database; the schema and
/// relation names are already folded by the dialect front end.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SysViewLookup {
  /// Database owning the relation.
  pub db_id: DatabaseId,
  /// Schema spelling, for example `pg_catalog`.
  pub schema: String,
  /// Relation spelling, for example `pg_class`.
  pub name: String,
}

impl SysViewLookup {
  /// Builds a lookup key.
  pub fn new(db_id: DatabaseId, schema: impl Into<String>, name: impl Into<String>) -> Self {
    Self {
      db_id,
      schema: schema.into(),
      name: name.into(),
    }
  }
}

/// Compile-time contract implemented by every dialect's virtual catalog.
///
/// The associated types keep the shared crate free of any storage or value
/// representation. Implementations are zero-sized markers, so `is_billing_view`
/// and friends are resolved at compile time.
pub trait SysViewProviderSpi: 'static {
  /// A single value produced by a builtin function.
  type Value;
  /// Opaque scan handle returned for a known relation.
  type Scan;
  /// A materialized relation row.
  type Row;

  /// Whether `oid` names a metering/billing view the session may read.
  fn is_billing_view(oid: u32) -> bool;

  /// Whether `schema.name` is a synthesized system relation.
  fn is_system_relation(schema: &str, name: &str) -> bool;

  /// Prepares a scan over one synthesized relation.
  fn scan_relation(lookup: &SysViewLookup) -> Option<Self::Scan>;

  /// Evaluates one builtin with already evaluated arguments.
  fn eval_builtin(name: &str, arg_li: &[Self::Value]) -> Option<Self::Value>;

  /// Resolves a `regclass` literal to its OID.
  fn resolve_regclass(text: &str) -> Option<u32>;

  /// Reads one session or server setting.
  fn get_setting(name: &str) -> Option<String>;
}

/// Provider used when no engine dialect is linked.
///
/// Every lookup miss is reported as `None`, so an unsupported relation yields a
/// regular undefined-relation diagnostic instead of a silent empty scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NoopSysViewProvider;

impl SysViewProviderSpi for NoopSysViewProvider {
  type Value = ();
  type Scan = ();
  type Row = ();

  #[inline]
  fn is_billing_view(_oid: u32) -> bool {
    false
  }

  #[inline]
  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  #[inline]
  fn scan_relation(_lookup: &SysViewLookup) -> Option<Self::Scan> {
    None
  }

  #[inline]
  fn eval_builtin(_name: &str, _arg_li: &[Self::Value]) -> Option<Self::Value> {
    None
  }

  #[inline]
  fn resolve_regclass(_text: &str) -> Option<u32> {
    None
  }

  #[inline]
  fn get_setting(_name: &str) -> Option<String> {
    None
  }
}
