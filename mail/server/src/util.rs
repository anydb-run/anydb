//! Shared verified-domain resolution helpers.

use anydb_spi_kv::KvStore;
use anydb_mail_core::{domain_global_key, normalize_domain};
use anydb_spi_obj::ObjStore;
use anydb_spi_tenant::TenantId;

use crate::{
  MailPlane,
  error::{Error, Result},
};

/// Resolves one verified domain name to its owning tenant and domain id.
pub async fn lookup_global_domain<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  domain_norm: &str,
) -> Result<Option<(TenantId, u64)>> {
  let key = domain_global_key(domain_norm);
  let Some(raw) = plane.store().get(&key, None, None).await? else {
    return Ok(None);
  };
  if raw.len() != 16 {
    return Err(Error::Config("malformed global domain value"));
  }
  let tenant_raw = u64::from_be_bytes(
    raw[..8]
      .try_into()
      .map_err(|_| Error::Config("domain tenant"))?,
  );
  let domain_id = u64::from_be_bytes(
    raw[8..]
      .try_into()
      .map_err(|_| Error::Config("domain id"))?,
  );
  let Some(tenant_id) = TenantId::new(tenant_raw) else {
    return Ok(None);
  };
  Ok(Some((tenant_id, domain_id)))
}

/// Splits and normalizes an email address into `(local_norm, domain_norm)`.
pub fn split_mailbox(addr: &str) -> Result<Option<(String, String)>> {
  let trimmed = addr.trim();
  let Some((local, domain)) = trimmed.rsplit_once('@') else {
    return Ok(None);
  };
  let local_norm = local.trim().to_ascii_lowercase();
  if local_norm.is_empty() || local_norm.len() > 64 {
    return Ok(None);
  }
  let Ok(domain_norm) = normalize_domain(domain) else {
    return Ok(None);
  };
  Ok(Some((local_norm, domain_norm)))
}
