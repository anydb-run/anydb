//! Production `TlsCertBridge` reusing the admin TLS certificate upsert core.

use std::rc::Rc;

use anydb_base::now_ms;
use anydb_mail_core::DkimKeyring;
use anydb_pg_engine::{EngineCtx, TlsCertBridge, TlsCertFut, TlsCertResult, TlsCertSqlErr};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{PrincipalId, TenantId};

use crate::admin::{
  TlsCertUpsertCmd, TlsCertUpsertErr, TlsCertUpsertReq,
  cert::{execute_tls_cert_upsert, validate_upsert_request},
};

/// `!Send` bridge validating and persisting TLS certificates through the admin core.
pub(crate) struct LocalTlsCertBridge<B: KvStore + Clone + 'static> {
  backend: B,
  keyring: Rc<DkimKeyring>,
}

impl<B: KvStore + Clone + 'static> LocalTlsCertBridge<B> {
  fn new(backend: B, keyring: DkimKeyring) -> Self {
    Self {
      backend,
      keyring: Rc::new(keyring),
    }
  }

  async fn apply_cert(
    &self,
    tenant_id: TenantId,
    domain: &str,
    cert_pem: &str,
    key_pem: &str,
  ) -> TlsCertResult<String> {
    let now_ms_val = now_ms();
    let req = TlsCertUpsertReq {
      tenant_id: tenant_id.get(),
      host_norm: domain.to_owned(),
      cert_pem: cert_pem.to_owned(),
      key_pem: key_pem.to_owned(),
    };
    let (host_norm, not_before_ms, not_after_ms) = validate_upsert_request(&req, now_ms_val)
      .await
      .map_err(map_tls_err)?;
    let cmd = TlsCertUpsertCmd {
      tenant_id: tenant_id.get(),
      host_norm,
      cert_pem: req.cert_pem,
      key_pem: req.key_pem,
      not_before_ms,
      not_after_ms,
      now_ms: now_ms_val,
    };
    let resp = execute_tls_cert_upsert(&self.backend, &self.keyring, &cmd)
      .await
      .map_err(map_tls_err)?;
    sonic_rs::to_string(&resp)
      .map_err(|_| TlsCertSqlErr::new("XX000", "tls cert response serialization failed"))
  }
}

impl<B: KvStore + Clone + 'static> TlsCertBridge for LocalTlsCertBridge<B> {
  fn upsert_cert<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    domain: &'a str,
    cert_pem: &'a str,
    key_pem: &'a str,
  ) -> TlsCertFut<'a> {
    Box::pin(async move { self.apply_cert(tenant_id, domain, cert_pem, key_pem).await })
  }
}

/// Wraps one core backend and DKIM keyring into the engine-facing TLS bridge.
#[must_use]
pub(crate) fn tls_cert_bridge<B: KvStore + Clone + 'static>(
  backend: B,
  keyring: DkimKeyring,
) -> Rc<dyn TlsCertBridge> {
  Rc::new(LocalTlsCertBridge::new(backend, keyring))
}

/// Mounts the TLS bridge on `engine` when a DKIM master keyring is configured.
pub(crate) fn mount_tls_cert_bridge<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  keyring: Option<DkimKeyring>,
) {
  if let Some(keyring) = keyring {
    engine.set_tls_cert_bridge(Some(tls_cert_bridge(engine.backend.clone(), keyring)));
  }
}

fn map_tls_err(err: TlsCertUpsertErr) -> TlsCertSqlErr {
  let sqlstate = match err.status {
    400 | 404 | 409 => "22023",
    401 | 403 => "42501",
    503 => "0A000",
    _ => "XX000",
  };
  TlsCertSqlErr::new(sqlstate, err.message)
}
