//! Shared authorization helpers for `mail.*` control-plane operations and views.

use anydb_base::now_ms;
use anydb_exec::{Error as ExecError, Result as ExecResult, SysViewError};
use anydb_pg_err::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR};
use anydb_rel_sys::GrantRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelCatalog, RelRow, StaticTable, TenantRow, TenantRowKey};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, SessionIdentity};
use anydb_spi_type::{RowScratch, SchemaId, TenantId};
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn};
use ihash::HashSet;

use super::{MailResult, MailSqlErr, map_rel};
use crate::static_rel::{decode_projected_row_at, mail_schema::get_by_handle};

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

const MAX_TENANT_ANCESTOR_DEPTH: usize = 64;

fn decode_tenant_row(
  shard: &anydb_spi_rel::ShardKey,
  handle: &anydb_spi_rel::Handle,
  raw: &[u8],
  scratch: &mut RowScratch,
) -> MailResult<TenantRow> {
  let decoded = decode_projected_row_at(
    &TenantRow::SCHEMA,
    shard.as_slice(),
    handle.as_slice(),
    raw,
    &[],
    scratch,
  )
  .map_err(|err| MailSqlErr::new("XX000", err))?;
  TenantRow::decode(&decoded).map_err(map_rel)
}

/// Loads `target_tid` and verifies via bottom-up `parent_id` traversal that it belongs to
/// `caller.tenant_id`'s subtree unless `caller` is a root superuser.
pub(super) async fn load_authorized_tenant_for_mail<B: KvStore + Clone + 'static>(
  t_tbl: &KvRelTable<B>,
  guard: &mut SqlTxn<B>,
  caller: &SessionIdentity,
  target_tid: TenantId,
) -> MailResult<TenantRow> {
  let outside_subtree =
    target_tid != caller.tenant_id && !(caller.is_superuser && caller.tenant_id.is_root());
  let key = TenantRowKey {
    tenant_id: target_tid.get(),
  };
  let shard = key.shard_key();
  let handle = key.to_handle();
  let Some(val) = get_by_handle(t_tbl, guard, &shard, &handle)
    .await
    .map_err(map_rel)?
  else {
    return Err(if outside_subtree {
      MailSqlErr::new(
        "42501",
        "permission denied: target tenant is outside caller subtree",
      )
    } else {
      MailSqlErr::new("22023", format!("tenant {} not found", target_tid.get()))
    });
  };
  let mut scratch = RowScratch::new();
  let tenant = decode_tenant_row(&shard, &handle, &val, &mut scratch)?;
  if !outside_subtree {
    return Ok(tenant);
  }
  let caller_id = caller.tenant_id.get();
  let mut cur_parent = tenant.parent_id;
  let mut seen: HashSet<u64> = HashSet::default();
  seen.insert(target_tid.get());
  for _ in 0..MAX_TENANT_ANCESTOR_DEPTH {
    if cur_parent == caller_id {
      return Ok(tenant);
    }
    if cur_parent == 0 || !seen.insert(cur_parent) {
      break;
    }
    let p_key = TenantRowKey {
      tenant_id: cur_parent,
    };
    let p_shard = p_key.shard_key();
    let p_handle = p_key.to_handle();
    let Some(p_val) = get_by_handle(t_tbl, guard, &p_shard, &p_handle)
      .await
      .map_err(map_rel)?
    else {
      break;
    };
    cur_parent = decode_tenant_row(&p_shard, &p_handle, &p_val, &mut scratch)?.parent_id;
  }
  Err(MailSqlErr::new(
    "42501",
    "permission denied: target tenant is outside caller subtree",
  ))
}
