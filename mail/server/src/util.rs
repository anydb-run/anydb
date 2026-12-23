//! Shared verified-domain resolution helpers.

use anydb_mail_core::normalize_domain;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;

use crate::{MailPlane, error::Result};

/// Resolves one verified domain name to its owning tenant and domain id.
pub async fn lookup_global_domain<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  domain_norm: &str,
) -> Result<Option<(TenantId, u64)>> {
  Ok(plane.find_domain_global(domain_norm).await?)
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
