//! Client-side coprocessor response cache.
//!
//! The cache key follows the TiPB request fields exactly: request type, encoded
//! DAG payload, requested key ranges and a one-byte paging marker. Cached
//! responses are only reused after TiKV confirms the region data version through
//! `cache_if_match_version`.

use core::{hash::Hasher, mem::size_of};
use std::rc::Rc;

use anydb_base::BoundedLru;
use anydb_kv_proto::{
  coprocessor,
  tipb::{DagRequest, ExecType},
};
use ihash::IHasher;
use prost::Message;

use super::REQ_TYPE_DAG;
use crate::error::{KvError, KvResult};

/// Default byte capacity of the client-side coprocessor cache.
pub const DEFAULT_COPR_CACHE_CAPACITY_BYTE: usize = 256 * 1024 * 1024;
/// Default largest response body admitted into the cache.
pub const DEFAULT_COPR_CACHE_MAX_RESULT_BYTE: usize = 10 * 1024 * 1024;
/// Default minimum server processing time before a response is cached.
pub const DEFAULT_COPR_CACHE_MIN_PROCESS_MS: u64 = 5;
/// Default request range admission limit; zero means unlimited.
pub const DEFAULT_COPR_CACHE_MAX_RANGE_CNT: usize = 0;

/// Nanoseconds in one millisecond.
const NANOSECOND_PER_MILLISECOND: u64 = 1_000_000;
/// Upper bound in bytes for a compact cache entry protected from wide scans.
const COMPACT_ENTRY_MAX_BYTE: usize = 64 * 1024;
/// Upper bound in bytes for a small TopN response eligible for the reduced latency gate.
const SMALL_RESULT_MAX_BYTE: usize = 64 * 1024;
/// Upper bound in bytes for a partial aggregation response eligible for the reduced latency gate.
const SMALL_AGG_MAX_BYTE: usize = 512 * 1024;
/// Denominator giving the protected compact tier 25% of shard capacity.
const COMPACT_TIER_DIVISOR: usize = 4;

/// Splits `capacity_byte` into `(compact_cap, large_cap)` without adding budget.
///
/// Below `2 * COMPACT_ENTRY_MAX_BYTE`, all entries share the single compact tier.
#[inline]
const fn tier_caps(capacity_byte: usize) -> (usize, usize) {
  if capacity_byte < 2 * COMPACT_ENTRY_MAX_BYTE {
    return (capacity_byte, 0);
  }
  let compact = capacity_byte / COMPACT_TIER_DIVISOR;
  (compact, capacity_byte - compact)
}

/// Explicit configuration of the client-side coprocessor cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoprCacheCfg {
  /// Bounded cache capacity in bytes; zero disables the cache.
  pub capacity_byte: usize,
  /// Largest response body in bytes admitted into the cache.
  pub max_result_byte: usize,
  /// Largest request range count admitted into the cache; zero is unlimited.
  pub max_range_cnt: usize,
  /// Minimum server processing time in milliseconds before caching a response.
  pub min_process_ms: u64,
}

impl CoprCacheCfg {
  /// Default configuration aligned with TiDB's coprocessor cache defaults.
  pub const DEFAULT: Self = Self {
    capacity_byte: DEFAULT_COPR_CACHE_CAPACITY_BYTE,
    max_result_byte: DEFAULT_COPR_CACHE_MAX_RESULT_BYTE,
    max_range_cnt: DEFAULT_COPR_CACHE_MAX_RANGE_CNT,
    min_process_ms: DEFAULT_COPR_CACHE_MIN_PROCESS_MS,
  };

  /// Disabled configuration.
  pub const DISABLED: Self = Self {
    capacity_byte: 0,
    max_result_byte: 0,
    max_range_cnt: 0,
    min_process_ms: 0,
  };

  /// Whether the configuration is internally consistent.
  ///
  /// A disabled cache (zero capacity) ignores admission thresholds. An enabled
  /// cache requires a positive result limit no larger than its capacity.
  #[inline]
  pub const fn is_valid(&self) -> bool {
    if self.capacity_byte == 0 {
      return true;
    }
    self.max_result_byte > 0 && self.max_result_byte <= self.capacity_byte
  }

  /// Whether the configuration enables a usable cache.
  #[inline]
  pub const fn is_active(&self) -> bool {
    self.capacity_byte > 0 && self.is_valid()
  }

  /// Splits this node-wide byte budget evenly across `worker_cnt` shard cores.
  ///
  /// When `worker_cnt <= 1`, the full node budget stays on the single shard.
  /// When `capacity_byte` is active and positive, each shard receives at least
  /// one byte and `max_result_byte` is clamped to stay within the shard cap.
  #[inline]
  pub const fn per_shard(self, worker_cnt: usize) -> Self {
    if !self.is_active() || worker_cnt <= 1 {
      return self;
    }
    let shard_cap = self.capacity_byte / worker_cnt;
    let capacity_byte = if shard_cap > 0 { shard_cap } else { 1 };
    let max_result_byte = if self.max_result_byte > capacity_byte {
      capacity_byte
    } else {
      self.max_result_byte
    };
    Self {
      capacity_byte,
      max_result_byte,
      max_range_cnt: self.max_range_cnt,
      min_process_ms: self.min_process_ms,
    }
  }
}

impl Default for CoprCacheCfg {
  #[inline]
  fn default() -> Self {
    Self::DEFAULT
  }
}

/// Cache counters of one coprocessor request or of the whole cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CoprCacheStat {
  /// Cache hits.
  pub hit: u64,
  /// Cache misses.
  pub miss: u64,
  /// Cache entries evicted.
  pub evict: u64,
  /// Response bytes served from the cache.
  pub read_byte: u64,
  /// Response bytes inserted into the cache.
  pub write_byte: u64,
  /// Keys read by responses served from the cache.
  pub keys_read: u64,
}

impl CoprCacheStat {
  /// Adds one request's counters.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.hit = self.hit.saturating_add(other.hit);
    self.miss = self.miss.saturating_add(other.miss);
    self.evict = self.evict.saturating_add(other.evict);
    self.read_byte = self.read_byte.saturating_add(other.read_byte);
    self.write_byte = self.write_byte.saturating_add(other.write_byte);
    self.keys_read = self.keys_read.saturating_add(other.keys_read);
  }

  /// Whether every counter is zero.
  #[inline]
  pub const fn is_zero(self) -> bool {
    self.hit == 0
      && self.miss == 0
      && self.evict == 0
      && self.read_byte == 0
      && self.write_byte == 0
      && self.keys_read == 0
  }
}

/// Pagination boundaries stored with one cached response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoprCachePageRange {
  /// Page lower bound.
  pub start: Vec<u8>,
  /// Page upper bound.
  pub end: Vec<u8>,
}

/// One cached coprocessor response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoprCacheValue {
  /// Raw `SelectResponse` payload.
  pub data: Rc<[u8]>,
  /// Snapshot timestamp of the request that produced this response.
  pub timestamp: u64,
  /// Region identifier the response belongs to.
  pub region_id: u64,
  /// Region data version reported by TiKV.
  pub region_data_version: u64,
  /// Number of keys read by this response.
  pub keys_read: u64,
  /// Pagination boundaries reported by TiKV.
  pub page_range: Option<CoprCachePageRange>,
}

impl CoprCacheValue {
  /// Deterministic heap cost of this entry under `key`.
  fn cost(&self, key_byte: usize) -> usize {
    let page_byte = self
      .page_range
      .as_ref()
      .map_or(0, |page| page.start.len().saturating_add(page.end.len()));
    size_of::<Self>()
      .saturating_add(key_byte)
      .saturating_add(self.data.len())
      .saturating_add(page_byte)
  }
}

/// Builds the stable cache key of one TiPB coprocessor request.
///
/// Layout: one byte request type, four-byte little-endian payload length,
/// payload bytes, then for every range a two-byte little-endian start length,
/// start bytes, a two-byte little-endian end length and end bytes. Requests
/// that page carry one trailing marker byte; the exact page size is excluded so
/// a cached self-describing page is shared across page granularities while
/// non-paging requests stay in a separate key space.
pub fn copr_cache_key(req: &coprocessor::Request) -> KvResult<Vec<u8>> {
  let tp = u8::try_from(req.tp)
    .map_err(|_| KvError::Coprocessor("copr cache request type exceeds one byte"))?;
  let data_len = u32::try_from(req.data.len())
    .map_err(|_| KvError::Coprocessor("copr cache request payload is too large"))?;
  let paging = req.paging_size > 0;
  let mut total_byte = 1usize
    .checked_add(4)
    .and_then(|byte| byte.checked_add(req.data.len()))
    .ok_or(KvError::Coprocessor("copr cache key length overflow"))?;
  for range in &req.range_li {
    let start_len = u16::try_from(range.start.len())
      .map_err(|_| KvError::Coprocessor("copr cache range start key is too large"))?;
    let end_len = u16::try_from(range.end.len())
      .map_err(|_| KvError::Coprocessor("copr cache range end key is too large"))?;
    let range_byte = 2usize
      .saturating_add(usize::from(start_len))
      .saturating_add(2)
      .saturating_add(usize::from(end_len));
    total_byte = total_byte
      .checked_add(range_byte)
      .ok_or(KvError::Coprocessor("copr cache key length overflow"))?;
  }
  if paging {
    total_byte = total_byte
      .checked_add(1)
      .ok_or(KvError::Coprocessor("copr cache key length overflow"))?;
  }
  let mut key = Vec::with_capacity(total_byte);
  key.push(tp);
  key.extend_from_slice(&data_len.to_le_bytes());
  key.extend_from_slice(&req.data);
  for range in &req.range_li {
    let start_len = u16::try_from(range.start.len())
      .map_err(|_| KvError::Coprocessor("copr cache range start key is too large"))?;
    key.extend_from_slice(&start_len.to_le_bytes());
    key.extend_from_slice(&range.start);
    let end_len = u16::try_from(range.end.len())
      .map_err(|_| KvError::Coprocessor("copr cache range end key is too large"))?;
    key.extend_from_slice(&end_len.to_le_bytes());
    key.extend_from_slice(&range.end);
  }
  if paging {
    key.push(1);
  }
  Ok(key)
}

/// Per-request state retained across the RPC round trip.
pub struct CoprCacheProbe {
  key: Option<Box<[u8]>>,
  entry: Option<CoprCacheValue>,
  start_ts: u64,
  paging: bool,
  range_start: Vec<u8>,
  range_end: Vec<u8>,
  owner_shard: usize,
  is_remote: bool,
  is_agg: bool,
  is_topn: bool,
}

impl CoprCacheProbe {
  /// Inactive probe that never modifies a request or response.
  pub fn inactive() -> Self {
    Self {
      key: None,
      entry: None,
      start_ts: 0,
      paging: false,
      range_start: Vec::new(),
      range_end: Vec::new(),
      owner_shard: 0,
      is_remote: false,
      is_agg: false,
      is_topn: false,
    }
  }

  /// Whether the request passed admission and carries a cache key.
  #[inline]
  pub fn is_active(&self) -> bool { self.key.is_some() }

  /// Whether a version-compatible cached entry is ready to match TiKV's reply.
  #[inline]
  pub fn has_candidate(&self) -> bool { self.entry.is_some() }

  /// Cache key of the request, when the probe is active.
  #[inline]
  pub fn key(&self) -> Option<&[u8]> { self.key.as_deref() }

  /// Shard core index owning this request's cache entry.
  #[inline]
  pub const fn owner_shard(&self) -> usize { self.owner_shard }

  /// Whether this probe targets a shard owned by another core.
  #[inline]
  pub const fn is_remote(&self) -> bool { self.is_remote }

  /// Snapshot timestamp of the request.
  #[inline]
  pub const fn start_ts(&self) -> u64 { self.start_ts }

  /// Whether this request uses paging.
  #[inline]
  pub const fn paging(&self) -> bool { self.paging }

  /// Lower request range bound (empty means unbounded).
  #[inline]
  pub fn range_start(&self) -> &[u8] { &self.range_start }

  /// Upper request range bound (empty means unbounded).
  #[inline]
  pub fn range_end(&self) -> &[u8] { &self.range_end }

  /// Builds a candidate-free probe from wire lookup fields received from a peer core.
  pub(crate) fn query_probe(
    key: Box<[u8]>,
    start_ts: u64,
    paging: bool,
    range_start: Vec<u8>,
    range_end: Vec<u8>,
  ) -> Self {
    Self { key: Some(key), entry: None, start_ts, paging, range_start, range_end, owner_shard: 0, is_remote: true, is_agg: false, is_topn: false }
  }
}

/// Whether the request ranges admit the cache under `cfg`.
#[inline]
fn request_admitted(cfg: &CoprCacheCfg, range_cnt: usize) -> bool {
  cfg.max_range_cnt == 0 || range_cnt <= cfg.max_range_cnt
}

/// Executor kinds that qualify for the reduced-latency result-size exemption.
#[derive(Debug, Clone, Copy, Default)]
struct DagCacheHint {
  is_agg: bool,
  is_topn: bool,
}

/// Extracts aggregate and TopN presence from one encoded DAG payload.
fn dag_cache_hint(data: &[u8]) -> DagCacheHint {
  DagRequest::decode(data).map_or_else(
    |_| DagCacheHint::default(),
    |dag| {
      let mut hint = DagCacheHint::default();
      for exec in dag.executor_li {
        hint.is_agg |= exec.tp == ExecType::TypeAggregation as i32
          || exec.tp == ExecType::TypeStreamAgg as i32;
        hint.is_topn |= exec.tp == ExecType::TypeTopN as i32;
      }
      hint
    },
  )
}

/// Whether the response body and server processing time admit the cache.
fn response_admitted(
  cfg: &CoprCacheCfg,
  resp: &coprocessor::Response,
  hint: DagCacheHint,
) -> bool {
  let data_len = resp.data.len();
  if data_len == 0 || data_len > cfg.max_result_byte || data_len > cfg.capacity_byte {
    return false;
  }
  let Some(detail) = resp.exec_detail_v2.as_deref() else {
    return false;
  };
  if hint.is_agg && data_len <= SMALL_AGG_MAX_BYTE {
    return true;
  }
  if hint.is_topn && data_len <= SMALL_RESULT_MAX_BYTE {
    return true;
  }
  let process_ns = detail
    .time_detail_v2
    .map_or(0, |time| time.process_wall_time_ns);
  let min_ns = cfg
    .min_process_ms
    .saturating_mul(NANOSECOND_PER_MILLISECOND);
  process_ns >= min_ns
}

/// Lower and upper bounds of the requested ranges; empty means unbounded.
fn request_range_bounds(range_li: &[coprocessor::KeyRange]) -> (Vec<u8>, Vec<u8>) {
  let mut start_out: Option<&[u8]> = None;
  let mut end_out: Option<&[u8]> = None;
  let (mut start_unbounded, mut end_unbounded) = (false, false);
  for range in range_li {
    if range.start.is_empty() {
      start_unbounded = true;
    } else if !start_unbounded && start_out.is_none_or(|cur| range.start.as_slice() < cur) {
      start_out = Some(&range.start);
    }
    if range.end.is_empty() {
      end_unbounded = true;
    } else if !end_unbounded && end_out.is_none_or(|cur| range.end.as_slice() > cur) {
      end_out = Some(&range.end);
    }
  }
  let start = if start_unbounded { Vec::new() } else { start_out.map_or_else(Vec::new, <[u8]>::to_vec) };
  let end = if end_unbounded { Vec::new() } else { end_out.map_or_else(Vec::new, <[u8]>::to_vec) };
  (start, end)
}

/// Whether a cached page range stays inside the request bounds.
fn page_range_valid(
  page_range: &Option<CoprCachePageRange>,
  range_start: &[u8],
  range_end: &[u8],
) -> bool {
  let Some(page) = page_range else {
    return true;
  };
  if !page.start.is_empty() && !page.end.is_empty() && page.start.as_slice() > page.end.as_slice() {
    return false;
  }
  if !page.start.is_empty() && !range_start.is_empty() && page.start.as_slice() < range_start {
    return false;
  }
  if !page.end.is_empty() && !range_end.is_empty() && page.end.as_slice() > range_end {
    return false;
  }
  true
}

/// Whether a cache entry may serve `region_id` at snapshot `start_ts`.
fn value_compatible(
  value: &CoprCacheValue,
  region_id: u64,
  start_ts: u64,
  paging: bool,
  range_start: &[u8],
  range_end: &[u8],
) -> bool {
  value.region_id == region_id
    && value.region_data_version > 0
    && value.timestamp <= start_ts
    && (!paging || page_range_valid(&value.page_range, range_start, range_end))
}

/// Number of keys a response read.
fn processed_keys(resp: &coprocessor::Response) -> u64 {
  resp
    .exec_detail_v2
    .as_deref()
    .and_then(|detail| detail.scan_detail_v2)
    .map_or(0, |scan| scan.processed_version)
}

/// One entry stored inside a tier [`BoundedLru`].
struct CacheEntry {
  value: CoprCacheValue,
  cost: usize,
}

/// One scan-isolated LRU tier with independent byte accounting.
struct TierLru {
  lru: BoundedLru<Rc<[u8]>, CacheEntry>,
  used_byte: usize,
  cap_byte: usize,
}

impl TierLru {
  fn new(cap_byte: usize) -> Self {
    Self { lru: BoundedLru::with_capacity_clamped(cap_byte.max(1)), used_byte: 0, cap_byte }
  }

  #[inline]
  fn lookup(&mut self, key: &[u8]) -> Option<CoprCacheValue> {
    self.lru.with_mut(key, |entry| entry.value.clone())
  }

  #[inline]
  fn remove(&mut self, key: &[u8]) {
    if let Some(old) = self.lru.remove(key) {
      self.used_byte = self.used_byte.saturating_sub(old.cost);
    }
  }

  fn insert_bounded(&mut self, key: &[u8], value: CoprCacheValue, cost: usize) -> u64 {
    let mut evicted = 0_u64;
    while self.used_byte.saturating_add(cost) > self.cap_byte {
      let Some((_, old)) = self.lru.pop_tail() else { break };
      self.used_byte = self.used_byte.saturating_sub(old.cost);
      evicted = evicted.saturating_add(1);
    }
    if let Some((_, old)) = self.lru.insert(Rc::from(key), CacheEntry { value, cost }) {
      self.used_byte = self.used_byte.saturating_sub(old.cost);
      evicted = evicted.saturating_add(1);
    }
    self.used_byte = self.used_byte.saturating_add(cost);
    evicted
  }
}

/// Two-tier scan-resistant coprocessor cache under a single byte budget.
///
/// Compact responses (`<= 64 KiB`) occupy a protected 25% tier so large scans
/// (`> 64 KiB`) in the remaining 75% tier can never evict them.
pub struct CoprCache {
  cfg: CoprCacheCfg,
  compact: TierLru,
  large: TierLru,
  stat: CoprCacheStat,
}

impl CoprCache {
  /// Creates a cache under an explicit configuration.
  pub fn new(cfg: CoprCacheCfg) -> Self {
    let (compact_cap, large_cap) = tier_caps(cfg.capacity_byte);
    Self {
      cfg,
      compact: TierLru::new(compact_cap),
      large: TierLru::new(large_cap),
      stat: CoprCacheStat::default(),
    }
  }

  /// Whether the cache is configured and valid.
  #[inline]
  pub const fn is_active(&self) -> bool { self.cfg.is_active() }

  /// Explicit cache configuration.
  #[inline]
  pub const fn cfg(&self) -> CoprCacheCfg { self.cfg }

  /// Cumulative counters of this cache.
  #[inline]
  pub const fn stat(&self) -> CoprCacheStat { self.stat }

  /// Number of resident entries across both tiers.
  #[inline]
  pub fn len(&self) -> usize { self.compact.lru.len() + self.large.lru.len() }

  /// Whether the cache holds no entry.
  #[inline]
  pub fn is_empty(&self) -> bool { self.compact.lru.is_empty() && self.large.lru.is_empty() }

  /// Bytes currently retained by entries across both tiers.
  #[inline]
  pub const fn used_byte(&self) -> usize { self.compact.used_byte.saturating_add(self.large.used_byte) }

  /// Looks up a key and marks it most recently used inside its tier.
  pub fn lookup(&mut self, key: &[u8]) -> Option<CoprCacheValue> {
    if !self.is_active() {
      return None;
    }
    self.compact.lookup(key).or_else(|| (self.large.cap_byte > 0).then(|| self.large.lookup(key)).flatten())
  }

  /// Computes the owning shard core index for `(region_id, key)`.
  ///
  /// `key` encodes request type, DAG payload signature, key ranges and paging
  /// marker, so routing on `(region_id, key)` spreads regions and plans evenly
  /// across all shards without cross-core duplication.
  #[inline]
  pub fn shard_of(region_id: u64, key: &[u8], worker_cnt: usize) -> usize {
    if worker_cnt <= 1 {
      return 0;
    }
    let mut hasher = IHasher::new();
    hasher.write_u64(region_id);
    hasher.write(key);
    usize::try_from(hasher.finish() % (worker_cnt as u64)).unwrap_or(0)
  }

  /// Looks up a key validated against region, snapshot timestamp and paging bounds.
  pub(crate) fn lookup_compatible(
    &mut self,
    probe: &CoprCacheProbe,
    region_id: u64,
  ) -> Option<CoprCacheValue> {
    let key = probe.key.as_deref()?;
    self.lookup(key).filter(|value| {
      value_compatible(
        value,
        region_id,
        probe.start_ts,
        probe.paging,
        &probe.range_start,
        &probe.range_end,
      )
    })
  }

  /// Inserts or replaces one entry inside its tier, keeping both tiers bounded.
  pub fn insert(&mut self, key: &[u8], value: CoprCacheValue) -> CoprCacheStat {
    let mut stat = CoprCacheStat::default();
    if !self.is_active() {
      return stat;
    }
    let cost = value.cost(key.len());
    let (target, other) =
      if self.large.cap_byte == 0 || value.data.len() <= COMPACT_ENTRY_MAX_BYTE {
      (&mut self.compact, &mut self.large)
    } else {
      (&mut self.large, &mut self.compact)
    };
    if cost > target.cap_byte {
      return stat;
    }
    // Remove any prior copy in either tier so a key never resides in both.
    if other.cap_byte > 0 {
      other.remove(key);
    }
    target.remove(key);
    let write_byte = u64::try_from(value.data.len()).unwrap_or(u64::MAX);
    let evicted = target.insert_bounded(key, value, cost);
    self.stat.evict = self.stat.evict.saturating_add(evicted);
    self.stat.write_byte = self.stat.write_byte.saturating_add(write_byte);
    stat.evict = evicted;
    stat.write_byte = write_byte;
    stat
  }

  /// Extracts a cacheable response value when admission rules accept it.
  pub(crate) fn admit_response(
    cfg: &CoprCacheCfg,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &coprocessor::Response,
  ) -> Option<CoprCacheValue> {
    if !resp.can_be_cached
      || resp.cache_last_version == 0
      || !response_admitted(
        cfg,
        resp,
        DagCacheHint {
          is_agg: probe.is_agg,
          is_topn: probe.is_topn,
        },
      )
    {
      return None;
    }
    Some(CoprCacheValue {
      data: Rc::from(resp.data.as_slice()),
      timestamp: probe.start_ts,
      region_id,
      region_data_version: resp.cache_last_version,
      keys_read: processed_keys(resp),
      page_range: resp.range.as_ref().map(|range| CoprCachePageRange {
        start: range.start.clone(),
        end: range.end.clone(),
      }),
    })
  }

  /// Prepares request admission metadata and cache key without touching any shard.
  pub(crate) fn prepare_probe(
    cfg: &CoprCacheCfg,
    req: &mut coprocessor::Request,
  ) -> Option<CoprCacheProbe> {
    if !req.is_cache_enabled {
      return None;
    }
    if !cfg.is_active()
      || !req.task_li.is_empty()
      || req.tp != REQ_TYPE_DAG
      || !request_admitted(cfg, req.range_li.len())
    {
      req.is_cache_enabled = false;
      req.cache_if_match_version = 0;
      return None;
    }
    let Ok(key) = copr_cache_key(req) else {
      req.is_cache_enabled = false;
      req.cache_if_match_version = 0;
      return None;
    };
    let (range_start, range_end) = request_range_bounds(&req.range_li);
    let hint = dag_cache_hint(&req.data);
    Some(CoprCacheProbe {
      key: Some(key.into_boxed_slice()),
      entry: None,
      start_ts: req.start_ts,
      paging: req.paging_size > 0,
      range_start,
      range_end,
      owner_shard: 0,
      is_remote: false,
      is_agg: hint.is_agg,
      is_topn: hint.is_topn,
    })
  }

  /// Attaches a resolved candidate entry and updates the request's match version.
  pub(crate) fn finish_probe(
    req: &mut coprocessor::Request,
    mut probe: CoprCacheProbe,
    entry: Option<CoprCacheValue>,
    owner_shard: usize,
    is_remote: bool,
  ) -> CoprCacheProbe {
    match entry.as_ref() {
      Some(value) => req.cache_if_match_version = value.region_data_version,
      None => req.cache_if_match_version = 0,
    }
    req.is_cache_enabled = true;
    probe.entry = entry;
    probe.owner_shard = owner_shard;
    probe.is_remote = is_remote;
    probe
  }

  /// Validates and applies a server-confirmed cache hit onto `resp`.
  pub(crate) fn apply_hit(
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    let Some(value) = probe.entry.as_ref() else {
      return Err(KvError::Coprocessor(
        "cached coprocessor response has no matching entry",
      ));
    };
    if !value_compatible(
      value,
      region_id,
      probe.start_ts,
      probe.paging,
      &probe.range_start,
      &probe.range_end,
    ) {
      return Err(KvError::Coprocessor(
        "cached coprocessor response failed validation",
      ));
    }
    resp.data = value.data.as_ref().to_vec();
    if probe.paging {
      resp.range = value.page_range.as_ref().map(|page| coprocessor::KeyRange {
        start: page.start.clone(),
        end: page.end.clone(),
      });
    }
    let read_byte = u64::try_from(value.data.len()).unwrap_or(u64::MAX);
    Ok(CoprCacheStat {
      hit: 1,
      read_byte,
      keys_read: value.keys_read,
      ..CoprCacheStat::default()
    })
  }

  /// Records a hit served by a remote shard into local counters.
  #[inline]
  pub(crate) fn record_hit(&mut self, stat: CoprCacheStat) {
    self.stat.hit = self.stat.hit.saturating_add(stat.hit);
    self.stat.read_byte = self.stat.read_byte.saturating_add(stat.read_byte);
    self.stat.keys_read = self.stat.keys_read.saturating_add(stat.keys_read);
  }

  /// Records a miss (and optional remote insertion outcome) into local counters.
  #[inline]
  pub(crate) fn record_miss(&mut self, evict: u64, write_byte: u64) {
    self.stat.miss = self.stat.miss.saturating_add(1);
    self.stat.evict = self.stat.evict.saturating_add(evict);
    self.stat.write_byte = self.stat.write_byte.saturating_add(write_byte);
  }

  /// Prepares one request for the cache protocol.
  ///
  /// When the cache is inactive, the request is not cacheable on this client,
  /// or request admission rejects it, cache flags are cleared so TiKV never
  /// receives a cache hint the client cannot validate.
  pub fn prepare(&mut self, req: &mut coprocessor::Request, region_id: u64) -> CoprCacheProbe {
    let Some(probe) = Self::prepare_probe(&self.cfg, req) else {
      return CoprCacheProbe::inactive();
    };
    let entry = self.lookup_compatible(&probe, region_id);
    Self::finish_probe(req, probe, entry, 0, false)
  }

  /// Applies TiKV's cache reply and stores an admitted fresh response.
  pub fn finish(
    &mut self,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    if resp.locked.is_some() || !resp.other_error.is_empty() {
      return Ok(CoprCacheStat::default());
    }
    if resp.is_cache_hit {
      let stat = Self::apply_hit(probe, region_id, resp)?;
      self.record_hit(stat);
      return Ok(stat);
    }
    let Some(key) = probe.key.as_deref() else {
      return Ok(CoprCacheStat::default());
    };
    self.stat.miss = self.stat.miss.saturating_add(1);
    let mut stat = CoprCacheStat {
      miss: 1,
      ..CoprCacheStat::default()
    };
    if let Some(value) = Self::admit_response(&self.cfg, probe, region_id, resp) {
      let inserted = self.insert(key, value);
      stat.evict = inserted.evict;
      stat.write_byte = inserted.write_byte;
    }
    Ok(stat)
  }
}
