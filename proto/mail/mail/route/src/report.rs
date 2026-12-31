//! Node IP report, pool membership and recovery health transitions.

use anydb_mail_core::{
  HEALTH_DEGRADED, HEALTH_OFFLINE, HEALTH_ONLINE, HostHealthRecord, HostIpRecord,
  IpPoolMemberRecord, MailPlane,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;

use crate::{
  config::MailIpConfig,
  error::{Error, Result},
};

/// Applies one parsed `ip.nt` configuration idempotently and starts in `Degraded`.
pub async fn apply_ip_config<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
  host_id: u64,
  cfg: &MailIpConfig,
  now_ms: u64,
) -> Result<HostHealthRecord> {
  if cfg.host_name.is_empty() || cfg.pool_li.is_empty() {
    return Err(Error::InvalidArgument("incomplete ip.nt configuration"));
  }
  let first_prefix = cfg.ipv6_prefix_li.first().map(|prefix| prefix.prefix);
  let v6_ptr_delegated = cfg
    .ipv6_prefix_li
    .iter()
    .any(|prefix| prefix.ip6_arpa_delegated);
  let host_ip = HostIpRecord {
    host_id,
    tenant_id: root.get(),
    host_name: cfg.host_name.clone(),
    role_mask: 1,
    ipv4_raw: HostIpRecord::encode_ipv4_li(&cfg.ipv4_li),
    v6_prefix: first_prefix.map(|prefix| prefix.to_vec()),
    v6_ptr_delegated,
    weight: cfg.weight,
    warmup_started_ms: cfg.warmup_started_ms,
    reported_ms: now_ms,
  };
  plane.report_host_ip(root, &host_ip).await?;
  for pool_name in &cfg.pool_li {
    let pool = match plane.ip_pool_by_name(root, pool_name).await? {
      Some(pool) => pool,
      None => {
        plane
          .create_ip_pool(root, pool_name, first_prefix.is_some(), true, now_ms)
          .await?
      }
    };
    for ipv4 in &cfg.ipv4_li {
      let member = IpPoolMemberRecord {
        pool_id: pool.pool_id,
        host_id,
        family_u8: 4,
        addr_key: ipv4.to_vec(),
        tenant_id: root.get(),
        addr_v4_raw: Some(ipv4.to_vec()),
        v6_prefix: None,
        weight: cfg.weight,
        warmup_started_ms: cfg.warmup_started_ms,
        enabled: true,
      };
      plane.add_pool_member(root, &member).await?;
    }
    for prefix in &cfg.ipv6_prefix_li {
      let member = IpPoolMemberRecord {
        pool_id: pool.pool_id,
        host_id,
        family_u8: 6,
        addr_key: prefix.prefix.to_vec(),
        tenant_id: root.get(),
        addr_v4_raw: None,
        v6_prefix: Some(prefix.prefix.to_vec()),
        weight: cfg.weight,
        warmup_started_ms: cfg.warmup_started_ms,
        enabled: true,
      };
      plane.add_pool_member(root, &member).await?;
    }
  }
  let health = HostHealthRecord {
    host_id,
    tenant_id: root.get(),
    health_state: HEALTH_DEGRADED,
    v6_egress_ok: false,
    v6_ptr_ready: false,
    last_heartbeat_ms: now_ms,
    last_self_check_ms: 0,
    last_ptr_check_ms: 0,
  };
  plane.put_host_health(root, &health).await?;
  Ok(health)
}

/// Completes local self-check and PTR verification before flipping back to `Online`.
pub async fn complete_recovery<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
  host_id: u64,
  egress_ok: bool,
  ptr_ready: bool,
  now_ms: u64,
) -> Result<HostHealthRecord> {
  let mut health = match plane.get_host_health(root, host_id).await? {
    Some(health) => health,
    None => HostHealthRecord {
      host_id,
      tenant_id: root.get(),
      ..HostHealthRecord::default()
    },
  };
  health.last_self_check_ms = now_ms;
  health.v6_egress_ok = egress_ok;
  if egress_ok && ptr_ready {
    health.health_state = HEALTH_ONLINE;
    health.v6_ptr_ready = true;
    health.last_ptr_check_ms = now_ms;
  } else {
    health.health_state = HEALTH_DEGRADED;
    health.v6_ptr_ready = false;
  }
  plane.put_host_health(root, &health).await?;
  Ok(health)
}

/// Marks one node offline so v6 selection immediately skips it.
pub async fn mark_host_offline<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
  host_id: u64,
  now_ms: u64,
) -> Result<HostHealthRecord> {
  let mut health = plane
    .get_host_health(root, host_id)
    .await?
    .unwrap_or_default();
  health.host_id = host_id;
  health.tenant_id = root.get();
  health.health_state = HEALTH_OFFLINE;
  health.v6_egress_ok = false;
  health.v6_ptr_ready = false;
  health.last_heartbeat_ms = now_ms;
  plane.put_host_health(root, &health).await?;
  Ok(health)
}
