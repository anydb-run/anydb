//! Source address selection with PTR failure fallback and IPv4 pool routing.

use anydb_mail_core::{
  HEALTH_ONLINE, HostHealthRecord, HostIpRecord, IpPoolMemberRecord, MailPlane, V6_ACTIVE,
  V6_COOLDOWN, V6LeaseRecord,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysRowCursor, SysScanReq, SysTableSpi, TableError, sys_table_id};
use v6pool::Prefix64;

use crate::{
  error::{Error, Result},
  lease::ensure_v6_lease,
};

/// Source address selected for one outbound delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceChoice {
  /// Local preferred host IPv6 address.
  LocalV6 {
    /// Selected host identifier.
    host_id: u64,
    /// Full IPv6 address.
    ipv6: [u8; 16],
  },
  /// Healthy peer host IPv6 address.
  PeerV6 {
    /// Selected host identifier.
    host_id: u64,
    /// Full IPv6 address.
    ipv6: [u8; 16],
  },
  /// Public IPv4 fallback from the domain pool.
  Ipv4 {
    /// Selected host identifier.
    host_id: u64,
    /// Pool identifier.
    pool_id: u64,
    /// Selected IPv4 address.
    ipv4: [u8; 4],
  },
  /// No healthy source address is currently available.
  Unavailable,
}

/// Source selection request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceReq {
  /// Domain owning tenant shard.
  pub tenant_id: TenantId,
  /// Global root shard for node and pool tables.
  pub root: TenantId,
  /// Mail domain identifier.
  pub domain_id: u64,
  /// Preferred host identifier.
  pub preferred_host_id: Option<u64>,
  /// Whether the target MX only accepts IPv4.
  pub target_only_v4: bool,
  /// Current timestamp.
  pub now_ms: u64,
}

fn decode_record<T: for<'a> icode::Decode<'a>>(payload: &[u8]) -> Result<T> {
  icode::decode(payload).map_err(|_| Error::InvalidArgument("mail route record decode"))
}

fn map_scan_err(err: TableError) -> Error {
  Error::Table(err)
}

async fn scan_health<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
) -> Result<Vec<HostHealthRecord>> {
  let mut cursor = plane
    .scan_stream(SysScanReq::new(sys_table_id::MAIL_HOST_HEALTH, root))
    .await
    .map_err(map_scan_err)?;
  let mut out = Vec::new();
  while let Some(row) = cursor.next().await.map_err(map_scan_err)? {
    out.push(decode_record::<HostHealthRecord>(&row.value)?);
  }
  Ok(out)
}

async fn scan_host_ip<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
) -> Result<Vec<HostIpRecord>> {
  let mut cursor = plane
    .scan_stream(SysScanReq::new(sys_table_id::MAIL_HOST_IP, root))
    .await
    .map_err(map_scan_err)?;
  let mut out = Vec::new();
  while let Some(row) = cursor.next().await.map_err(map_scan_err)? {
    out.push(decode_record::<HostIpRecord>(&row.value)?);
  }
  Ok(out)
}

async fn scan_pool_members<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  root: TenantId,
) -> Result<Vec<IpPoolMemberRecord>> {
  let mut cursor = plane
    .scan_stream(SysScanReq::new(sys_table_id::MAIL_IP_POOL_MEMBER, root))
    .await
    .map_err(map_scan_err)?;
  let mut out = Vec::new();
  while let Some(row) = cursor.next().await.map_err(map_scan_err)? {
    out.push(decode_record::<IpPoolMemberRecord>(&row.value)?);
  }
  Ok(out)
}

fn is_online(health_li: &[HostHealthRecord], host_id: u64) -> bool {
  health_li
    .iter()
    .find(|health| health.host_id == host_id)
    .is_some_and(|health| health.health_state == HEALTH_ONLINE)
}

fn pool_ipv4_fallback(
  domain_pool_id: u64,
  pool_member_li: &[IpPoolMemberRecord],
  host_ip_li: &[HostIpRecord],
  health_li: &[HostHealthRecord],
) -> SourceChoice {
  let mut member_li: Vec<&IpPoolMemberRecord> = pool_member_li
    .iter()
    .filter(|member| {
      member.pool_id == domain_pool_id
        && member.enabled
        && member.family_u8 == 4
        && member.addr_v4.is_some()
    })
    .collect();
  member_li.sort_by_key(|member| (member.host_id, member.addr_v4));
  for member in member_li {
    if !is_online(health_li, member.host_id) {
      continue;
    }
    if let Some(ipv4) = member.addr_v4 {
      return SourceChoice::Ipv4 {
        host_id: member.host_id,
        pool_id: domain_pool_id,
        ipv4,
      };
    }
  }
  let mut host_li: Vec<&HostIpRecord> = host_ip_li
    .iter()
    .filter(|host| is_online(health_li, host.host_id) && !host.ipv4_li.is_empty())
    .collect();
  host_li.sort_by_key(|host| host.host_id);
  if let Some(host) = host_li.first().copied()
    && let Some(ipv4) = host.ipv4_li.first().copied()
  {
    return SourceChoice::Ipv4 {
      host_id: host.host_id,
      pool_id: domain_pool_id,
      ipv4,
    };
  }
  SourceChoice::Unavailable
}

fn lease_usable(lease: &V6LeaseRecord) -> bool {
  lease.state == V6_ACTIVE || lease.state == V6_COOLDOWN
}

/// Selects one outbound source address for a domain and target capability.
pub async fn select_source<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &SourceReq,
) -> Result<SourceChoice> {
  let Some(domain) = plane.get_domain(req.tenant_id, req.domain_id).await? else {
    return Err(Error::NotFound);
  };
  let health_li = scan_health(plane, req.root).await?;
  let host_ip_li = scan_host_ip(plane, req.root).await?;
  let pool_member_li = scan_pool_members(plane, req.root).await?;
  if !req.target_only_v4 {
    let mut candidate_li: Vec<(&HostIpRecord, [u8; 8])> = host_ip_li
      .iter()
      .filter_map(|host| {
        let health = health_li
          .iter()
          .find(|health| health.host_id == host.host_id)?;
        if health.health_state != HEALTH_ONLINE || !health.v6_egress_ok || !health.v6_ptr_ready {
          return None;
        }
        let prefix = host.v6_prefix?;
        Some((host, prefix))
      })
      .collect();
    candidate_li.sort_by_key(|(host, _)| host.host_id);
    if let Some(preferred) = req.preferred_host_id
      && let Some(index) = candidate_li
        .iter()
        .position(|(host, _)| host.host_id == preferred)
    {
      let item = candidate_li.remove(index);
      candidate_li.insert(0, item);
    }
    for (host, prefix) in candidate_li {
      let lease = ensure_v6_lease(
        plane,
        req.tenant_id,
        req.domain_id,
        host.host_id,
        Prefix64::from_octets(prefix),
        req.now_ms,
      )
      .await?;
      if !lease_usable(&lease) || lease.state != V6_ACTIVE {
        continue;
      }
      if req.preferred_host_id == Some(host.host_id) {
        return Ok(SourceChoice::LocalV6 {
          host_id: host.host_id,
          ipv6: lease.ipv6_addr,
        });
      }
      return Ok(SourceChoice::PeerV6 {
        host_id: host.host_id,
        ipv6: lease.ipv6_addr,
      });
    }
  }
  Ok(pool_ipv4_fallback(
    domain.ipv4_pool_id,
    &pool_member_li,
    &host_ip_li,
    &health_li,
  ))
}
