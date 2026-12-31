//! Tenant-scoped DKIM public slot provisioning bridge for `anydb.mail_dkim_ensure`.

use core::{future::Future, pin::Pin};
use std::rc::Rc;

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{EngineId, RowScratch, TenantId};
use anydb_store::SqlTxn;

use super::{
  MailResult, MailSqlErr,
  service::{SqlTxnMailService, map_rel, normalize_domain},
};
use crate::{
  engine::EngineCtx,
  static_rel::{
    decode_projected_row_at,
    mail_schema::{get_by_handle, schema_required},
    mail_views::GLOBAL_NAME_KIND_MAIL_DOMAIN,
  },
};

/// Future returned by `MailDkimEnsureBridge::ensure_dkim`.
pub type MailDkimFut<'a> = Pin<Box<dyn Future<Output = MailResult<String>> + 'a>>;

/// Lightweight `!Send` bridge from cooperative SQL mail operations to the
/// admin mail plane holding the DKIM keyring.
pub trait MailDkimEnsureBridge {
  /// Ensures an active DKIM slot for `domain` under `tenant_id` and resolves
  /// to the serialized public response JSON aligned with `MailDkimEnsureResp`.
  ///
  /// Implementations must never include private key material in the reply.
  fn ensure_dkim<'a>(
    &'a self,
    tenant_id: TenantId,
    domain: &'a str,
    include_warmup: bool,
    caller_is_admin: bool,
  ) -> MailDkimFut<'a>;
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Mounts or clears the per-core DKIM ensure bridge used by `anydb.mail_dkim_ensure`.
  pub fn set_mail_dkim_bridge(&self, bridge: Option<Rc<dyn MailDkimEnsureBridge>>) {
    self.mail.set_dkim_bridge(bridge);
  }
}

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  async fn lookup_global_domain_claim(
    &self,
    guard: &mut SqlTxn<B>,
    domain_norm: &str,
  ) -> MailResult<Option<GlobalNameRow>> {
    let schema = schema_required(&self.rel_catalog, GlobalNameRow::TABLE).map_err(map_rel)?;
    let table = self
      .rel_catalog
      .table_handle(GlobalNameRow::TABLE)
      .map_err(map_rel)?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let Some(val) = get_by_handle(&table, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Ok(None);
    };
    let mut scratch = RowScratch::new();
    let decoded = decode_projected_row_at(
      schema,
      shard.as_slice(),
      handle.as_slice(),
      &val,
      &[],
      &mut scratch,
    )
    .map_err(|err| MailSqlErr::new("XX000", err))?;
    GlobalNameRow::decode(&decoded).map(Some).map_err(map_rel)
  }

  fn is_root_mail_privileged(&self) -> bool {
    (self.auth.is_superuser && self.auth.tenant_id.is_root()) || self.auth.is_system
  }

  async fn resolve_ensure_target(
    &self,
    guard: &mut SqlTxn<B>,
    domain_norm: &str,
  ) -> MailResult<(TenantId, String)> {
    let own_tid = self.auth.tenant_id;
    if let Some(dom) = self
      .resolve_domain_by_name(guard, own_tid, domain_norm)
      .await?
    {
      return Ok((own_tid, dom.domain_norm));
    }
    let Some(claim) = self.lookup_global_domain_claim(guard, domain_norm).await? else {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" is not bound to the current tenant"),
      ));
    };
    if claim.tenant_id == own_tid.get() {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" is not bound to the current tenant"),
      ));
    }
    if !self.is_root_mail_privileged() {
      return Err(MailSqlErr::new(
        "42501",
        format!("permission denied: mail domain \"{domain_norm}\" belongs to another tenant"),
      ));
    }
    let target_tid = TenantId::new(claim.tenant_id)
      .ok_or_else(|| MailSqlErr::new("XX000", "global mail domain claim has invalid tenant_id"))?;
    let Some(dom) = self
      .resolve_domain_by_name(guard, target_tid, domain_norm)
      .await?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" is not bound to the target tenant"),
      ));
    };
    Ok((target_tid, dom.domain_norm))
  }

  pub(crate) async fn ensure_dkim(
    &self,
    raw_domain: &str,
    include_warmup: bool,
    bridge: Option<Rc<dyn MailDkimEnsureBridge>>,
  ) -> MailResult<String> {
    let domain_norm = normalize_domain(raw_domain)?;
    let caller_is_admin = self.auth.is_superuser || self.auth.is_system;
    let (bridge, target_tenant, clean_domain) = {
      let mut guard = self.open_admin_txn().await?;
      let Some(bridge) = bridge else {
        return Err(MailSqlErr::new(
          "0A000",
          "anydb.mail_dkim_ensure is unavailable: no DKIM ensure bridge is mounted",
        ));
      };
      let (target_tenant, clean_domain) =
        self.resolve_ensure_target(&mut guard, &domain_norm).await?;
      (bridge, target_tenant, clean_domain)
    };
    bridge
      .ensure_dkim(
        target_tenant,
        &clean_domain,
        include_warmup,
        caller_is_admin,
      )
      .await
  }
}
