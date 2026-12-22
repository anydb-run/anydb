//! Binary records of the three authoritative DNS system tables.

/// Tenant-owned authoritative zone.
pub const ZONE_TENANT: u8 = 0;
/// Platform-owned system zone writable only by root tenant.
pub const ZONE_SYSTEM: u8 = 1;

/// Private base domain valid only inside its owning tenant.
pub const BASE_SCOPE_PRIVATE: u8 = 0;
/// Subtree base domain inherited by descendants.
pub const BASE_SCOPE_SUBTREE: u8 = 1;

/// Authoritative zone row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct ZoneRecord {
  /// Zone identifier.
  pub zone_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized lowercase zone name.
  pub zone_norm: String,
  /// Zone kind constant.
  pub zone_kind: u8,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Authoritative resource record row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct RecordRecord {
  /// Record identifier.
  pub record_id: u64,
  /// Owning zone identifier.
  pub zone_id: u64,
  /// Normalized lowercase owner name.
  pub owner_norm: String,
  /// Numeric DNS record type.
  pub rtype: u16,
  /// Record time to live in seconds.
  pub ttl: u32,
  /// RFC 1035 wire-format RDATA bytes.
  pub rdata_wire: Vec<u8>,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Tenant or root mail CNAME base domain row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct CnameBaseRecord {
  /// Base identifier.
  pub base_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized lowercase base domain.
  pub base_domain_norm: String,
  /// Scope constant.
  pub scope: u8,
  /// Whether this is the root `ip6.arpa` reverse base.
  pub is_root_ptr_base: bool,
  /// Whether NS delegation has been verified.
  pub ns_verified: bool,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

impl CnameBaseRecord {
  /// Whether descendants may inherit this base domain.
  pub fn inheritable(&self) -> bool {
    self.ns_verified && self.scope == BASE_SCOPE_SUBTREE
  }
}
