//! Cache key, entry and counters for the per-core DNS response cache.

use core::hash::Hash;
use std::{collections::VecDeque, sync::OnceLock, time::Instant};

use anydb_spi_rel::{DecodedKey, RelResult, RelRow, decode_static_row_at};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::RowScratch;
use dns_wire::{RCode, RData, ResourceRecord};
use hio_dns::DnsZoneReply;
use ihash::{HashMap, HashMapExt};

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

/// Zone-name suffix generation snapshot captured while selecting a zone for one query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuffixDep {
  /// Normalized candidate zone name probed while selecting a zone.
  pub name: String,
  /// Zone-name suffix generation token snapshot.
  pub generation: u64,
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
  /// Zone-name suffix generation snapshots probed while selecting zones for this reply.
  pub suffix_deps: Vec<SuffixDep>,
}

/// Cache hit, miss and generation-table counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
  /// Number of cache hits.
  pub hit_cnt: u64,
  /// Number of cache misses.
  pub miss_cnt: u64,
  /// Current count of retained tenant, zone, owner and zone-suffix generation entries.
  pub gen_entries: usize,
}

pub(crate) const MAX_GEN_ENTRIES: usize = 4096;
pub(crate) const MAX_GEN_TOMBSTONES: usize = MAX_GEN_ENTRIES * 2;

/// Bounded monotonic generation table with a floor guarding evicted entries.
///
/// The floor tracks the highest generation removed by capacity eviction so a
/// stale dependency can never reappear as valid after its entry is dropped.
pub(crate) struct BoundedGen<K> {
  map: HashMap<K, u64>,
  order: VecDeque<K>,
  grave: HashMap<K, u64>,
  grave_order: VecDeque<(K, u64)>,
  floor: u64,
}

impl<K: Clone + Eq + Hash> BoundedGen<K> {
  pub(crate) fn new() -> Self {
    Self {
      map: HashMap::new(),
      order: VecDeque::new(),
      grave: HashMap::new(),
      grave_order: VecDeque::new(),
      floor: 0,
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.map.len()
  }

  pub(crate) fn clear(&mut self) {
    self.map.clear();
    self.order.clear();
    self.grave.clear();
    self.grave_order.clear();
    self.floor = 0;
  }

  pub(crate) fn current(&self, id: &K) -> u64 {
    self
      .map
      .get(id)
      .or_else(|| self.grave.get(id))
      .copied()
      .unwrap_or(0)
      .max(self.floor)
  }

  pub(crate) fn is_valid(&self, id: &K, dep_gen: u64) -> bool {
    dep_gen >= self.floor && self.current(id) == dep_gen
  }

  pub(crate) fn remember_evicted(&mut self, id: K, generation: u64) {
    while self.grave.len() >= MAX_GEN_TOMBSTONES || self.grave_order.len() >= MAX_GEN_TOMBSTONES {
      let Some((old_id, old_gen)) = self.grave_order.pop_front() else {
        break;
      };
      if self.grave.get(&old_id) != Some(&old_gen) {
        continue;
      }
      self.grave.remove(&old_id);
      self.floor = self.floor.max(old_gen);
    }
    self.grave.insert(id.clone(), generation);
    self.grave_order.push_back((id, generation));
    debug_assert!(self.grave_order.len() <= MAX_GEN_TOMBSTONES);
  }

  pub(crate) fn bump(&mut self, id: K, next: u64) {
    if let Some(generation) = self.map.get_mut(&id) {
      *generation = next;
      return;
    }
    while self.map.len() >= MAX_GEN_ENTRIES {
      let Some(evicted) = self.order.pop_front() else {
        break;
      };
      if let Some(generation) = self.map.remove(&evicted) {
        self.remember_evicted(evicted, generation);
      }
    }
    let _ = self.grave.remove(&id);
    self.map.insert(id.clone(), next);
    self.order.push_back(id);
  }
}

#[inline]
pub(crate) fn rdata_weight_byte(rdata: &RData) -> usize {
  match rdata {
    RData::A(_) => 4,
    RData::Aaaa(_) => 16,
    RData::Ns(name) | RData::Cname(name) | RData::Ptr(name) => name.len(),
    RData::Mx { exchange, .. } => 2 + exchange.len(),
    RData::Txt(data) => data.len(),
    RData::Soa { mname, rname, .. } => mname.len() + rname.len() + 20,
    RData::Srv { target, .. } => 6 + target.len(),
    RData::Tlsa { data, .. } => 3 + data.len(),
    RData::Caa { tag, value, .. } => 2 + tag.len() + value.len(),
    RData::Hinfo { cpu, os } => cpu.len() + os.len(),
    RData::Opt { opt_li, .. } => opt_li.iter().map(|opt| 4 + opt.data.len()).sum(),
    RData::Raw { data, .. } => data.len(),
  }
}

#[inline]
pub(crate) fn rr_weight_byte(rr: &ResourceRecord) -> usize {
  rr.name.len() + 32 + rdata_weight_byte(&rr.rdata)
}

#[inline]
pub(crate) fn empty_reply(rcode: RCode) -> DnsZoneReply {
  DnsZoneReply {
    rcode,
    authoritative: false,
    answer_li: Vec::new(),
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  }
}

#[inline]
pub(crate) fn is_within_zone(name: &str, zone_norm: &str) -> bool {
  name == zone_norm
    || (name.len() > zone_norm.len()
      && name.ends_with(zone_norm)
      && name.as_bytes()[name.len() - zone_norm.len() - 1] == b'.')
}

static MONO_EPOCH: OnceLock<Instant> = OnceLock::new();

pub(crate) fn current_ms() -> u64 {
  if let Ok(ms) = hio_exec::try_now_ms() {
    return ms;
  }
  if let Ok(ms) = u64::try_from(MONO_EPOCH.get_or_init(Instant::now).elapsed().as_millis()) {
    return ms;
  }
  u64::MAX
}

pub(crate) fn decode_cdc_row<R: RelRow>(
  shard: &[u8],
  handle: &[u8],
  val: Option<&[u8]>,
) -> RelResult<Option<R>> {
  val
    .map(|bytes| decode_static_row_at::<R>(R::TABLE, shard, handle, bytes, &mut RowScratch::new()))
    .transpose()
}

pub(crate) fn decoded_handle_u64(decoded: &DecodedKey<'_>, table_raw: u64) -> Option<u64> {
  let DecodedKey::Row { handle, .. } = decoded else {
    return None;
  };
  let raw: [u8; 8] = handle.get(..8)?.try_into().ok()?;
  let value = u64::from_be_bytes(raw);
  if table_raw == sys_table_id::MAIL_DKIM_KEY.get() {
    return Some(value);
  }
  Some(value ^ (1u64 << 63))
}
