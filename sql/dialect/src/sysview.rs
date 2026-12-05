//! Compile-time system view classification shared by the planner and executor.
//!
//! `pg_catalog`, `information_schema`, MariaDB `mysql.*` and Oracle
//! `ALL_*`/`DBA_*`/`V$*` relations are synthesized from engine metadata rather
//! than stored as ordinary tables. Only context-free facts belong here; every
//! session-bound operation (virtual scans, builtins, `regclass` and GUC reads)
//! lives on the `&self` host traits owned by the executor.

/// Compile-time contract implemented by every dialect's virtual catalog.
///
/// Both hooks are pure functions of their arguments, so a provider can be a
/// zero-sized marker and the planner resolves them at compile time.
pub trait SysViewProviderSpi: 'static {
  /// Whether `oid` names a metering/billing view the session may read.
  fn is_billing_view(oid: u32) -> bool;

  /// Whether `schema.name` is a synthesized system relation.
  fn is_system_relation(schema: &str, name: &str) -> bool;
}
