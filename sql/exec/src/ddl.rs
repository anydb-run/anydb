//! Tenant, database and role limit enforcement used by DDL execution.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{
  DatabaseId, EffectiveTimeout, TenantId, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind,
};
use anydb_catalog::DatabaseMeta;
use anydb_sql_dialect::{SqlDialect, TxnDdlMode};
use anydb_store::{SqlTxn, TxnDdlPolicy};
use anydb_tenant::{TenantMeta, TenantRole};

use crate::error::{Error, Result};

/// Maps the dialect DDL policy onto the protocol-neutral store policy.
pub const fn txn_ddl_policy<D: SqlDialect>() -> TxnDdlPolicy {
  match D::TXN_DDL_MODE {
    TxnDdlMode::Transactional => TxnDdlPolicy::Transactional,
    TxnDdlMode::ImplicitCommitBeforeAfter => TxnDdlPolicy::ImplicitCommitBeforeAfter,
  }
}

/// Whether DDL in this dialect commits the active transaction implicitly.
pub const fn ddl_implicit_commit<D: SqlDialect>() -> bool {
  txn_ddl_policy::<D>().implicit_commit()
}

/// Applies the pre-DDL half of the dialect transaction policy.
pub async fn ddl_pre_commit<D: SqlDialect>(txn: &mut SqlTxn) -> Result<()> {
  txn.ddl_pre_commit(txn_ddl_policy::<D>()).await?;
  Ok(())
}

/// Applies the post-DDL half of the dialect transaction policy.
pub async fn ddl_post_commit<D: SqlDialect>(txn: &mut SqlTxn) -> Result<()> {
  txn.ddl_post_commit(txn_ddl_policy::<D>()).await?;
  Ok(())
}

/// Validates `ALTER DATABASE` / `ALTER ROLE` `SET <timeout> = requested`.
///
/// A tenant ceiling is the top authority: when it is non-zero, both an explicit
/// zero and a larger value are rejected with `42501`, so a child layer can only
/// tighten. `RESET` writes zero, which means "inherit the tenant limit".
pub fn validate_timeout_set(
  kind: TimeoutKind,
  requested_ms: u64,
  tenant: &TenantMeta,
) -> Result<()> {
  let parent = tenant.timeout_ceiling.limit(kind);
  TimeoutCeiling::validate_explicit_set(kind, requested_ms, parent)
    .map_err(|_| Error::LimitExceedsTenant)
}

/// Applies one validated database timeout.
pub fn apply_database_timeout(
  database: &mut DatabaseMeta,
  kind: TimeoutKind,
  requested_ms: u64,
  tenant: &TenantMeta,
) -> Result<()> {
  validate_timeout_set(kind, requested_ms, tenant)?;
  set_ceiling(&mut database.timeout_ceiling, kind, requested_ms);
  Ok(())
}

/// Applies one validated role timeout.
pub fn apply_role_timeout(
  role: &mut TenantRole,
  kind: TimeoutKind,
  requested_ms: u64,
  tenant: &TenantMeta,
) -> Result<()> {
  validate_timeout_set(kind, requested_ms, tenant)?;
  set_ceiling(&mut role.timeout_ceiling, kind, requested_ms);
  Ok(())
}

/// Resets a child limit to zero, which inherits the tenant ceiling.
pub fn reset_ceiling(ceiling: &mut TimeoutCeiling, kind: TimeoutKind) {
  set_ceiling(ceiling, kind, 0);
}

fn set_ceiling(ceiling: &mut TimeoutCeiling, kind: TimeoutKind, value: u64) {
  match kind {
    TimeoutKind::Statement => ceiling.statement_ms = value,
    TimeoutKind::Transaction => ceiling.transaction_ms = value,
    TimeoutKind::IdleInTransaction => ceiling.idle_in_txn_ms = value,
    TimeoutKind::Lock => ceiling.lock_ms = value,
    TimeoutKind::IdleSession => ceiling.idle_session_ms = value,
  }
}

/// Resolves one statement budget from the four policy layers.
///
/// There is no global runtime hard cap: a zero tenant, database, role and
/// session value yields an unbounded budget.
pub fn resolve_budget(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &TenantRole,
  session: TimeoutCfg,
  now: Instant,
) -> TimeoutBudget {
  let effective = EffectiveTimeout::resolve(
    session,
    tenant.timeout_ceiling,
    database.timeout_ceiling,
    role.timeout_ceiling,
  );
  TimeoutBudget::new(
    deadline(effective.statement_ms, now),
    deadline(effective.transaction_ms, now),
    deadline(effective.lock_ms, now),
  )
}

fn deadline(ms: u64, now: Instant) -> Option<Instant> {
  (ms != 0)
    .then(|| Duration::from_millis(ms))
    .and_then(|span| now.checked_add(span))
}

/// Identity of the DDL limit operation being executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitObject {
  /// `ALTER TENANT`.
  Tenant(TenantId),
  /// `ALTER DATABASE`.
  Database(TenantId, DatabaseId),
  /// `ALTER ROLE` / `ALTER USER`.
  Role(TenantId, u64),
}
