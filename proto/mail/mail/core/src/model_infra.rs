//! Static `rel` table definitions for mail egress hosts, IP pools, IPv6 leases,
//! and monotonic ID allocation.

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Host health online.
pub const HEALTH_ONLINE: u8 = 0;
/// Host health degraded.
pub const HEALTH_DEGRADED: u8 = 1;
/// Host draining.
pub const HEALTH_DRAINING: u8 = 2;
/// Host offline.
pub const HEALTH_OFFLINE: u8 = 3;

/// IPv6 lease active.
pub const V6_ACTIVE: u8 = 0;
/// IPv6 lease cooling down.
pub const V6_COOLDOWN: u8 = 1;
/// IPv6 lease retired.
pub const V6_RETIRED: u8 = 2;

/// Node IP report row (`mail_host_ip`, id 40).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_host_ip_name",
  cols = ["tenant_id", "host_name"],
  unique = true
)]
pub struct HostIpRecord {
  /// Host identifier.
  pub host_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Unique host name.
  pub host_name: String,
  /// Role bit mask.
  pub role_mask: u16,
  /// Concatenated 4-byte public IPv4 addresses.
  pub ipv4_raw: Vec<u8>,
  /// Optional 8-byte `/64` IPv6 prefix.
  pub v6_prefix: Option<Vec<u8>>,
  /// Whether the reverse zone is delegated.
  pub v6_ptr_delegated: bool,
  /// Selection weight.
  pub weight: u16,
  /// Optional IPv6 warm-up start timestamp in milliseconds (`ML25`).
  pub warmup_started_ms: Option<u64>,
  /// Report timestamp.
  pub reported_ms: u64,
}

impl HostIpRecord {
  /// Encodes a slice of 4-byte IPv4 addresses into `ipv4_raw`.
  pub fn encode_ipv4_li(ipv4_li: &[[u8; 4]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ipv4_li.len() * 4);
    for addr in ipv4_li {
      out.extend_from_slice(addr);
    }
    out
  }

  /// Decodes `ipv4_raw` into 4-byte IPv4 addresses.
  pub fn ipv4_li(&self) -> Vec<[u8; 4]> {
    self.ipv4_raw.as_chunks::<4>().0.to_vec()
  }

  /// Decodes `v6_prefix` into an 8-byte `/64` prefix when present and valid.
  pub fn v6_prefix_arr(&self) -> Option<[u8; 8]> {
    self.v6_prefix.as_deref()?.try_into().ok()
  }
}

/// Node health row (`mail_host_health`, id 41).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 41,
  name = "mail_host_health",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub struct HostHealthRecord {
  /// Host identifier.
  pub host_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Health state constant.
  pub health_state: u8,
  /// Whether IPv6 egress works.
  pub v6_egress_ok: bool,
  /// Whether IPv6 PTR is ready.
  pub v6_ptr_ready: bool,
  /// Last heartbeat timestamp.
  pub last_heartbeat_ms: u64,
  /// Last self-check timestamp.
  pub last_self_check_ms: u64,
  /// Last PTR check timestamp.
  pub last_ptr_check_ms: u64,
}

/// Logical sending IP pool (`mail_ip_pool`, id 42).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 42,
  name = "mail_ip_pool",
  shard_by = "tenant_id",
  pk = "pool_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_ip_pool_name",
  cols = ["tenant_id", "pool_name"],
  unique = true
)]
pub struct IpPoolRecord {
  /// Pool identifier.
  pub pool_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Unique pool name.
  pub pool_name: String,
  /// Whether IPv6 is preferred.
  pub prefer_v6: bool,
  /// Whether the pool is enabled.
  pub enabled: bool,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// One host membership in a sending pool (`mail_ip_pool_member`, id 43).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 43,
  name = "mail_ip_pool_member",
  shard_by = "tenant_id",
  pk = ["pool_id", "host_id", "family_u8", "addr_key"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub struct IpPoolMemberRecord {
  /// Pool identifier.
  pub pool_id: u64,
  /// Host identifier.
  pub host_id: u64,
  /// Address family tag.
  pub family_u8: u8,
  /// Address key bytes.
  pub addr_key: Vec<u8>,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Optional 4-byte IPv4 address.
  pub addr_v4_raw: Option<Vec<u8>>,
  /// Optional 8-byte `/64` prefix.
  pub v6_prefix: Option<Vec<u8>>,
  /// Selection weight.
  pub weight: u16,
  /// Optional member warm-up start timestamp in milliseconds (`ML25`).
  pub warmup_started_ms: Option<u64>,
  /// Whether the member is enabled.
  pub enabled: bool,
}

impl IpPoolMemberRecord {
  /// Returns the optional 4-byte IPv4 address when valid.
  pub fn addr_v4_arr(&self) -> Option<[u8; 4]> {
    self.addr_v4_raw.as_deref()?.try_into().ok()
  }

  /// Returns the optional 8-byte IPv6 `/64` prefix when valid.
  pub fn v6_prefix_arr(&self) -> Option<[u8; 8]> {
    self.v6_prefix.as_deref()?.try_into().ok()
  }
}

/// Per-domain per-host IPv6 lease (`mail_v6_lease`, id 44).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 44,
  name = "mail_v6_lease",
  shard_by = "tenant_id",
  pk = ["domain_id", "host_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_v6_lease_addr",
  cols = ["tenant_id", "ipv6_addr"],
  unique = true
)]
pub struct V6LeaseRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Host identifier.
  pub host_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Full 16-byte IPv6 address.
  pub ipv6_addr: Vec<u8>,
  /// Interface identifier.
  pub iid: u64,
  /// Lease state constant.
  pub state: u8,
  /// Cooldown deadline.
  pub cooldown_until_ms: u64,
  /// Soft bounce count.
  pub soft_bounce_cnt: u32,
  /// Hard bounce count.
  pub hard_bounce_cnt: u32,
  /// Update timestamp.
  pub updated_ms: u64,
}

impl V6LeaseRecord {
  /// Returns the 16-byte IPv6 address when valid.
  pub fn ipv6_addr_arr(&self) -> Option<[u8; 16]> {
    self.ipv6_addr.as_slice().try_into().ok()
  }
}

/// Closed category discriminants for monotonic mail ID allocation (`mail_alloc`, id 249).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MailAllocCategory {
  /// Domain identifier (`mail_domain_id`).
  Domain = 1,
  /// Mailbox account identifier (`mail_account_id`).
  Account = 2,
  /// Route rule identifier (`mail_route_rule_id`).
  RouteRule = 3,
  /// Outbox entry identifier (`mail_outbox_id`).
  Outbox = 4,
  /// Stored message identifier (`mail_message_id`).
  Message = 5,
  /// Dedicated IP pool identifier (`mail_ip_pool_id`).
  IpPool = 6,
  /// CNAME base identifier (`mail_cname_base_id`).
  CnameBase = 7,
  /// Quota group identifier (`mail_quota_group.group_id`).
  QuotaGroup = 8,
  /// Forward destination identifier (`mail_forward_dest.dest_id`).
  ForwardDest = 9,
}

impl MailAllocCategory {
  /// Returns the single-byte persisted primary-key discriminant.
  #[inline]
  pub const fn code(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted single-byte discriminant.
  #[inline]
  pub const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      1 => Some(Self::Domain),
      2 => Some(Self::Account),
      3 => Some(Self::RouteRule),
      4 => Some(Self::Outbox),
      5 => Some(Self::Message),
      6 => Some(Self::IpPool),
      7 => Some(Self::CnameBase),
      8 => Some(Self::QuotaGroup),
      9 => Some(Self::ForwardDest),
      _ => None,
    }
  }
}

/// Monotonic ID allocator row for mail control-plane categories (`mail_alloc`, id 249).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, RelTable)]
#[rel_table(id = 249, name = "mail_alloc", pk = "category", cdc = "none")]
pub struct MailAllocRow {
  /// Single-byte allocator category discriminant ([`MailAllocCategory`]).
  pub category: u8,
  /// Next unallocated identifier (`>= 1`).
  pub next_id: u64,
}

/// Static schema constant for `mail_alloc` (id 249).
pub const MAIL_ALLOC_SCHEMA: TableSchema = MailAllocRow::SCHEMA;
