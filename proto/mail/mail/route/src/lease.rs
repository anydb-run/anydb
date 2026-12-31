//! IPv6 lease state transitions: `Active -> Cooldown -> Retired`.

use anydb_mail_core::{MailPlane, V6_ACTIVE, V6_COOLDOWN, V6_RETIRED, V6LeaseRecord};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use v6pool::Prefix64;

use crate::error::{Error, Result};

/// Ensures one domain/host lease exists and recovers expired cooldowns to `Active`.
pub async fn ensure_v6_lease<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  host_id: u64,
  prefix: Prefix64,
  now_ms: u64,
) -> Result<V6LeaseRecord> {
  if let Some(mut lease) = plane.get_v6_lease(tenant_id, domain_id, host_id).await? {
    match lease.state {
      V6_COOLDOWN if now_ms >= lease.cooldown_until_ms => {
        lease.state = V6_ACTIVE;
        lease.cooldown_until_ms = 0;
        lease.updated_ms = now_ms;
        plane.put_v6_lease(tenant_id, &lease).await?;
        return Ok(lease);
      }
      V6_ACTIVE | V6_COOLDOWN | V6_RETIRED => return Ok(lease),
      _ => {
        return plane
          .allocate_v6_lease(tenant_id, domain_id, host_id, prefix, now_ms)
          .await
          .map_err(Into::into);
      }
    }
  }
  plane
    .allocate_v6_lease(tenant_id, domain_id, host_id, prefix, now_ms)
    .await
    .map_err(Into::into)
}

/// Moves one lease into `Cooldown` after soft failures.
pub async fn lease_soft_fail<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  host_id: u64,
  cooldown_ms: u64,
  now_ms: u64,
) -> Result<V6LeaseRecord> {
  let Some(mut lease) = plane.get_v6_lease(tenant_id, domain_id, host_id).await? else {
    return Err(Error::NotFound);
  };
  lease.state = V6_COOLDOWN;
  lease.cooldown_until_ms = now_ms.saturating_add(cooldown_ms);
  lease.soft_bounce_cnt = lease.soft_bounce_cnt.saturating_add(1);
  lease.updated_ms = now_ms;
  plane.put_v6_lease(tenant_id, &lease).await?;
  Ok(lease)
}

/// Converts one expired cooldown lease back to `Active`.
pub async fn lease_recover<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  host_id: u64,
  now_ms: u64,
) -> Result<Option<V6LeaseRecord>> {
  let Some(mut lease) = plane.get_v6_lease(tenant_id, domain_id, host_id).await? else {
    return Ok(None);
  };
  if lease.state == V6_COOLDOWN && now_ms >= lease.cooldown_until_ms {
    lease.state = V6_ACTIVE;
    lease.cooldown_until_ms = 0;
    lease.updated_ms = now_ms;
    plane.put_v6_lease(tenant_id, &lease).await?;
  }
  Ok(Some(lease))
}

/// Retires one lease after hard failures or permanent IPv6 rejection.
pub async fn lease_retire<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  host_id: u64,
  now_ms: u64,
) -> Result<V6LeaseRecord> {
  let Some(mut lease) = plane.get_v6_lease(tenant_id, domain_id, host_id).await? else {
    return Err(Error::NotFound);
  };
  lease.state = V6_RETIRED;
  lease.cooldown_until_ms = 0;
  lease.hard_bounce_cnt = lease.hard_bounce_cnt.saturating_add(1);
  lease.updated_ms = now_ms;
  plane.put_v6_lease(tenant_id, &lease).await?;
  Ok(lease)
}
