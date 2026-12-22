//! Cache key, entry and counters for the per-core DNS response cache.

use hio_dns::DnsZoneReply;

/// Cache key scoped to `(zone_id, owner_norm, qtype)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
  /// Zone identifier.
  pub zone_id: u64,
  /// Normalized owner name.
  pub owner_norm: String,
  /// Numeric query type.
  pub qtype: u16,
}

/// Cached reply with generation tokens for precise invalidation.
#[derive(Debug, Clone)]
pub struct CacheEntry {
  /// Cached authoritative reply.
  pub reply: DnsZoneReply,
  /// Expiration timestamp in milliseconds.
  pub expire_ms: u64,
  /// Tenant generation token.
  pub tenant_gen: u64,
  /// Zone generation token.
  pub zone_gen: u64,
  /// Owner generation token.
  pub owner_gen: u64,
}

/// Cache hit and miss counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
  /// Number of cache hits.
  pub hit_cnt: u64,
  /// Number of cache misses.
  pub miss_cnt: u64,
}
