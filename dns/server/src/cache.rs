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

/// Generation dependency tracked for each owner hop resolved for a cached reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheDep {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Zone identifier.
  pub zone_id: u64,
  /// Normalized owner name.
  pub owner_norm: String,
  /// Tenant generation token snapshot.
  pub tenant_gen: u64,
  /// Zone generation token snapshot.
  pub zone_gen: u64,
  /// Owner generation token snapshot.
  pub owner_gen: u64,
}

/// Cached reply with epoch and dependency generation tokens for precise invalidation.
#[derive(Debug, Clone)]
pub struct CacheEntry {
  /// Cached authoritative reply.
  pub reply: DnsZoneReply,
  /// Expiration timestamp in milliseconds.
  pub expire_ms: u64,
  /// Cache epoch token bumped on clear or generation table reset.
  pub cache_epoch: u64,
  /// Generation dependencies for the entry owner and any followed CNAME or wildcard hops.
  pub deps: Vec<CacheDep>,
}

/// Cache hit, miss and generation-table counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
  /// Number of cache hits.
  pub hit_cnt: u64,
  /// Number of cache misses.
  pub miss_cnt: u64,
  /// Current count of retained tenant, zone and owner generation entries.
  pub gen_entries: usize,
}
