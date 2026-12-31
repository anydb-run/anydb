//! Shared authorization helpers for `mail.*` control-plane operations and views.

use anydb_base::now_ms;
use anydb_exec::{Error as ExecError, Result as ExecResult, SysViewError};
use anydb_pg_err::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR};
use anydb_rel_sys::GrantRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelCatalog, RelRow};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, SessionIdentity};
use anydb_spi_type::SchemaId;
use anydb_store::KvRelEngine;

fn auth_err(err: impl ToString) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: SQLSTATE_INTERNAL_ERROR,
    message: err.to_string().into_boxed_str(),
  }))
}

fn perm_err(err: impl ToString) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: SQLSTATE_INSUFFICIENT_PRIVILEGE,
    message: err.to_string().into_boxed_str(),
  }))
}

/// Returns whether a principal is privileged for `mail.*` control-plane access.
pub(crate) fn mail_admin_privileged(is_superuser: bool, cap_mask: u64) -> bool {
  is_superuser || (cap_mask & CAP_TENANT_ADMIN) != 0
}

/// Verifies that `auth` holds cluster superuser/system privilege or an active
/// tenant-wide `CAP_TENANT_ADMIN` grant via O(1) index lookup on `grant`.
pub(crate) async fn require_mail_tenant_admin<B: KvStore + Clone + 'static>(
  rel_catalog: &KvRelEngine<B>,
  auth: &SessionIdentity,
) -> ExecResult<()> {
  if auth.is_superuser || auth.is_system {
    return Ok(());
  }
  if rel_catalog.static_schema(GrantRow::TABLE).is_some() {
    let txn = rel_catalog
      .begin(
        auth.tenant_id,
        auth.db_id,
        SchemaId::new(0),
        GrantRow::TABLE,
      )
      .await
      .map_err(auth_err)?;
    let now = now_ms();
    if let Some(row) = GrantRow::lookup(&txn, auth.tenant_id.get(), None, auth.principal_id.get())
      .await
      .map_err(auth_err)?
    {
      let active = row.expires_ms.is_none_or(|exp| exp > now);
      if active && mail_admin_privileged(false, row.cap_mask) {
        return Ok(());
      }
    }
  }
  Err(perm_err(
    "permission denied: CAP_TENANT_ADMIN required for mail control operations",
  ))
}
