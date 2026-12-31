//! Deterministic fault-injecting hybrid block cache double for single-core tests.
//!
//! Models a unidirectional memory -> disk block cache using shared `Rc<[u8]>` /
//! `Rc<AlignedBuf>` payloads, `crc32c_simd` checksums, `ihash::HashMap`, and
//! `hio_ctrl::SingleFlight` miss coalescing.

#![forbid(unsafe_code)]

pub mod conformance;

use core::{fmt, ops::Deref};
use std::{cell::RefCell, rc::Rc};

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
  CacheStat,
};
use anydb_spi_type::ShardId;
use crc32c_simd::crc32c;
use hio_buf::AlignedBuf;
use hio_ctrl::SingleFlight;
use ihash::{HashMap, HashMapExt};
use wsieve::WSieve;

const DEFAULT_MEM_CAP_BYTE: u64 = 256 * 1024;
const DEFAULT_DISK_CAP_BYTE: u64 = 1024 * 1024;
const DEFAULT_RETRY_MS: u64 = 5;

/// Shared zero-copy payload backing one cached block.
#[derive(Clone)]
enum MockPayload {
  /// Unaligned immutable byte slice transferred without copying.
  Slice(Rc<[u8]>),
  /// Direct-I/O aligned buffer transferred without copying.
  Aligned(Rc<AlignedBuf>),
}

impl MockPayload {
  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Slice(rc) => rc.as_ref(),
      Self::Aligned(abuf) => abuf.as_slice(),
    }
  }

  #[inline]
  fn from_cache_payload(payload: CachePayload) -> Self {
    match payload {
      CachePayload::Slice(rc) => Self::Slice(rc),
      CachePayload::Aligned(abuf) => Self::Aligned(Rc::new(abuf)),
    }
  }
}

/// Shared zero-copy cached block handle backed by an [`Rc`] payload.
#[derive(Clone)]
pub struct MockBlock(MockPayload);

impl MockBlock {
  /// Returns the initialized byte slice of this cached block.
  #[inline]
  #[must_use]
  pub fn as_slice(&self) -> &[u8] {
    self.0.as_slice()
  }
}

impl fmt::Debug for MockBlock {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("MockBlock")
      .field(&self.as_slice().len())
      .finish()
  }
}

impl AsRef<[u8]> for MockBlock {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.0.as_slice()
  }
}

impl Deref for MockBlock {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.0.as_slice()
  }
}

/// Sizing and backpressure configuration for [`MockHybridCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MockCacheCfg {
  /// Maximum resident bytes allowed in the memory tier before demotion to disk.
  pub mem_cap_byte: u64,
  /// Maximum resident bytes allowed in the disk tier before eviction.
  pub disk_cap_byte: u64,
  /// Default throttle retry hint returned on backpressure.
  pub default_retry_ms: u64,
}

impl Default for MockCacheCfg {
  fn default() -> Self {
    Self {
      mem_cap_byte: DEFAULT_MEM_CAP_BYTE,
      disk_cap_byte: DEFAULT_DISK_CAP_BYTE,
      default_retry_ms: DEFAULT_RETRY_MS,
    }
  }
}

/// Fault-injection knobs controlling admission, backpressure, capacity, and corruption.
#[derive(Debug, Clone, Default)]
pub struct MockCacheFault {
  /// Reject the next `N` writes with [`AdmitDecision::Reject`].
  pub reject_next_cnt: u64,
  /// Throttle the next `N` writes with [`AdmitDecision::Throttled`].
  pub throttle_next_cnt: u64,
  /// Optional override for the throttle retry delay in milliseconds.
  pub throttle_retry_ms: u64,
  /// Drop writes spilling to or entering the disk tier and increment `disk_spill_drop_cnt` /
  /// `evict_cnt` without failing synchronous `BlockCache::put`.
  pub disk_full: bool,
  /// Evict all resident entries before the next insertion to simulate an eviction storm.
  pub evict_storm_on_put: bool,
  /// Corrupt checksum verification on the next `N` cache hits.
  pub corrupt_on_read_cnt: u64,
  /// Corrupt checksum verification whenever this specific key is read.
  pub corrupt_key: Option<BlockKey>,
}

struct StoredBlock {
  buf: MockPayload,
  checksum: u32,
  byte_len: u32,
}

impl StoredBlock {
  fn from_payload(buf: MockPayload, byte_len: u32) -> Self {
    let checksum = crc32c(buf.as_slice());
    Self {
      buf,
      checksum,
      byte_len,
    }
  }

  fn verify(&self) -> bool {
    crc32c(self.buf.as_slice()) == self.checksum
  }
}

const MAX_WSIEVE_ENTRY: usize = u32::MAX as usize - 1;

struct CacheTier {
  cap_byte: u64,
  entries: WSieve<BlockKey, StoredBlock>,
}

impl CacheTier {
  fn new(cap_byte: u64) -> Self {
    let max_weight = usize::try_from(cap_byte).unwrap_or(usize::MAX).max(1);
    let max_entry = max_weight.clamp(1, MAX_WSIEVE_ENTRY);
    let entries = match WSieve::try_new(max_entry, max_weight) {
      Ok(entries) => entries,
      Err(_) => WSieve::with_capacity_clamped(1),
    };
    Self { cap_byte, entries }
  }

  fn used_byte(&self) -> u64 {
    u64::try_from(self.entries.weight()).unwrap_or(u64::MAX)
  }

  fn remove(&mut self, key: &BlockKey) -> Option<StoredBlock> {
    self.entries.remove(key).map(|(_, block, _)| block)
  }

  fn pop_oldest(&mut self) -> Option<(BlockKey, StoredBlock)> {
    self.entries.evict_one().map(|(key, block, _)| (key, block))
  }

  fn insert(&mut self, key: BlockKey, block: StoredBlock) {
    let weight = block.byte_len as usize;
    let _ = self
      .entries
      .insert_on_evict(key, block, weight, |_, _, _| {});
  }

  fn remove_shard(&mut self, shard: ShardId) -> usize {
    self.entries.remove_where(|key, _| key.shard == shard).len()
  }
}

struct HybridState {
  cfg: MockCacheCfg,
  fault: MockCacheFault,
  clock_ms: u64,
  stat: CacheStat,
  disk_spill_drop_cnt: u64,
  mem: CacheTier,
  disk: CacheTier,
  next_gen: u64,
  key_gen: HashMap<BlockKey, u64>,
  shard_gen: HashMap<ShardId, u64>,
  active_key_cnt: HashMap<BlockKey, usize>,
  active_shard_cnt: HashMap<ShardId, usize>,
}

impl HybridState {
  fn current_gen(&self, key: BlockKey) -> u64 {
    let k = self.key_gen.get(&key).copied().unwrap_or(0);
    let s = self.shard_gen.get(&key.shard).copied().unwrap_or(0);
    k.max(s)
  }

  fn bump_key_gen(&mut self, key: BlockKey) -> u64 {
    if !self.active_key_cnt.contains_key(&key) {
      return 0;
    }
    self.next_gen = self.next_gen.saturating_add(1);
    self.key_gen.insert(key, self.next_gen);
    self.next_gen
  }

  fn bump_shard_gen(&mut self, shard: ShardId) -> u64 {
    if !self.active_shard_cnt.contains_key(&shard) {
      return 0;
    }
    self.next_gen = self.next_gen.saturating_add(1);
    self.shard_gen.insert(shard, self.next_gen);
    self.next_gen
  }

  fn sync_byte_stat(&mut self) {
    self.stat.mem_byte = self.mem.used_byte();
    self.stat.disk_byte = self.disk.used_byte();
  }

  fn spill_to_disk(&mut self, key: BlockKey, block: StoredBlock) {
    let need = u64::from(block.byte_len);
    if self.fault.disk_full || need > self.disk.cap_byte {
      self.disk_spill_drop_cnt = self.disk_spill_drop_cnt.saturating_add(1);
      self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
      self.sync_byte_stat();
      return;
    }
    while self.disk.used_byte().saturating_add(need) > self.disk.cap_byte {
      if self.disk.pop_oldest().is_some() {
        self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
      } else {
        self.disk_spill_drop_cnt = self.disk_spill_drop_cnt.saturating_add(1);
        self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
        self.sync_byte_stat();
        return;
      }
    }
    self.disk.insert(key, block);
    self.sync_byte_stat();
  }

  fn evict_all_storm(&mut self) {
    while self.mem.pop_oldest().is_some() {
      self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
    }
    while self.disk.pop_oldest().is_some() {
      self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
    }
    self.sync_byte_stat();
  }

  fn read_block_inner(
    &mut self,
    key: BlockKey,
    count_miss: bool,
  ) -> CacheResult<Option<MockBlock>> {
    let from_mem = self.mem.entries.contains(&key);
    let tier = if from_mem {
      &mut self.mem
    } else if self.disk.entries.contains(&key) {
      &mut self.disk
    } else {
      if count_miss {
        self.stat.misses = self.stat.misses.saturating_add(1);
      }
      return Ok(None);
    };

    let force_corrupt = if self.fault.corrupt_key == Some(key) {
      true
    } else if self.fault.corrupt_on_read_cnt > 0 {
      self.fault.corrupt_on_read_cnt -= 1;
      true
    } else {
      false
    };

    let (corrupt, buf) = {
      let Some(entry) = tier.entries.get(&key) else {
        if count_miss {
          self.stat.misses = self.stat.misses.saturating_add(1);
        }
        return Ok(None);
      };
      (force_corrupt || !entry.verify(), entry.buf.clone())
    };

    if corrupt {
      let _ = tier.remove(&key);
      self.stat.corrupt_cnt = self.stat.corrupt_cnt.saturating_add(1);
      self.sync_byte_stat();
      return Err(CacheErr::CorruptChecksum);
    }

    let out = MockBlock(buf);
    self.stat.hits = self.stat.hits.saturating_add(1);
    Ok(Some(out))
  }

  fn put_payload(
    &mut self,
    key: BlockKey,
    payload: MockPayload,
    hint: CacheHint,
  ) -> CacheResult<AdmitDecision> {
    key.validate_payload_len(payload.as_slice().len())?;

    if hint == CacheHint::LowBypass {
      self.stat.admit_reject_cnt = self.stat.admit_reject_cnt.saturating_add(1);
      return Ok(AdmitDecision::Reject);
    }

    if self.fault.reject_next_cnt > 0 {
      self.fault.reject_next_cnt -= 1;
      self.stat.admit_reject_cnt = self.stat.admit_reject_cnt.saturating_add(1);
      return Ok(AdmitDecision::Reject);
    }

    if self.fault.throttle_next_cnt > 0 {
      self.fault.throttle_next_cnt -= 1;
      self.stat.throttle_cnt = self.stat.throttle_cnt.saturating_add(1);
      let retry_ms = if self.fault.throttle_retry_ms > 0 {
        self.fault.throttle_retry_ms
      } else {
        self.cfg.default_retry_ms
      };
      return Ok(AdmitDecision::Throttled { retry_ms });
    }

    if self.fault.evict_storm_on_put {
      self.fault.evict_storm_on_put = false;
      self.evict_all_storm();
    }

    let _ = self.mem.remove(&key);
    let _ = self.disk.remove(&key);
    self.sync_byte_stat();

    let need = u64::from(key.block_len);
    let block = StoredBlock::from_payload(payload, key.block_len);

    // If memory tier cannot fit a single block, spill directly to disk tier.
    if need > self.mem.cap_byte {
      self.spill_to_disk(key, block);
      return Ok(AdmitDecision::Admit);
    }

    // Demote oldest memory blocks unidirectionally into the disk tier when full.
    while self.mem.used_byte().saturating_add(need) > self.mem.cap_byte {
      let Some((old_key, old_block)) = self.mem.pop_oldest() else {
        break;
      };
      self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
      self.spill_to_disk(old_key, old_block);
    }

    self.mem.insert(key, block);
    self.sync_byte_stat();
    Ok(AdmitDecision::Admit)
  }
}

type FlightKey = (BlockKey, u64);
type FlightSlot = Rc<RefCell<Option<CacheResult<MockBlock>>>>;

struct ActiveFlight {
  slot: FlightSlot,
  cache_hint: Option<CacheHint>,
}

struct FlightActiveGuard<'a> {
  state: &'a RefCell<HybridState>,
  active_flights: &'a RefCell<HashMap<FlightKey, ActiveFlight>>,
  flight_key: FlightKey,
}

impl Drop for FlightActiveGuard<'_> {
  fn drop(&mut self) {
    self.active_flights.borrow_mut().remove(&self.flight_key);
    let mut state = self.state.borrow_mut();
    let key = self.flight_key.0;
    let remove_key = match state.active_key_cnt.get_mut(&key) {
      Some(cnt) if *cnt > 1 => {
        *cnt -= 1;
        false
      }
      Some(_) => true,
      None => false,
    };
    if remove_key {
      state.active_key_cnt.remove(&key);
      state.key_gen.remove(&key);
    }
    let remove_shard = match state.active_shard_cnt.get_mut(&key.shard) {
      Some(cnt) if *cnt > 1 => {
        *cnt -= 1;
        false
      }
      Some(_) => true,
      None => false,
    };
    if remove_shard {
      state.active_shard_cnt.remove(&key.shard);
      state.shard_gen.remove(&key.shard);
    }
  }
}

/// Deterministic per-core `!Send` hybrid memory + disk block cache double.
pub struct MockHybridCache {
  state: RefCell<HybridState>,
  flight: SingleFlight<FlightKey>,
  active_flights: RefCell<HashMap<FlightKey, ActiveFlight>>,
}

impl Default for MockHybridCache {
  fn default() -> Self {
    Self::new(MockCacheCfg::default())
  }
}

impl MockHybridCache {
  /// Creates an empty hybrid cache double with `cfg`.
  pub fn new(cfg: MockCacheCfg) -> Self {
    Self {
      state: RefCell::new(HybridState {
        mem: CacheTier::new(cfg.mem_cap_byte),
        disk: CacheTier::new(cfg.disk_cap_byte),
        cfg,
        fault: MockCacheFault::default(),
        clock_ms: 0,
        stat: CacheStat::default(),
        disk_spill_drop_cnt: 0,
        next_gen: 0,
        key_gen: HashMap::new(),
        shard_gen: HashMap::new(),
        active_key_cnt: HashMap::new(),
        active_shard_cnt: HashMap::new(),
      }),
      flight: SingleFlight::new(),
      active_flights: RefCell::new(HashMap::new()),
    }
  }

  /// Returns the current deterministic logical clock timestamp in milliseconds.
  pub fn now_ms(&self) -> u64 {
    self.state.borrow().clock_ms
  }

  /// Advances the deterministic logical clock by `delta_ms`.
  pub fn advance_ms(&self, delta_ms: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    state.clock_ms = state.clock_ms.saturating_add(delta_ms);
    state.clock_ms
  }

  /// Replaces the active fault-injection configuration.
  pub fn set_fault(&self, fault: MockCacheFault) {
    self.state.borrow_mut().fault = fault;
  }

  /// Returns a snapshot of the active fault-injection configuration.
  pub fn fault(&self) -> MockCacheFault {
    self.state.borrow().fault.clone()
  }

  fn put_payload_entry(
    &self,
    key: BlockKey,
    payload: MockPayload,
    hint: CacheHint,
  ) -> CacheResult<AdmitDecision> {
    key.validate_payload_len(payload.as_slice().len())?;
    let mut state = self.state.borrow_mut();
    let decision = state.put_payload(key, payload, hint)?;
    // Advance key generation only after the write is admitted and stored so
    // rejected, throttled, or failed puts never fence an active get_or_load.
    if decision == AdmitDecision::Admit {
      let _ = state.bump_key_gen(key);
    }
    Ok(decision)
  }

  /// Number of disk-tier spill writes dropped due to `disk_full` or oversized capacity.
  #[must_use]
  pub fn disk_spill_drop_cnt(&self) -> u64 {
    self.state.borrow().disk_spill_drop_cnt
  }

  /// Flips one byte inside the stored block for `key` to simulate silent corruption.
  pub fn corrupt_stored_block(&self, key: BlockKey) -> bool {
    let mut guard = self.state.borrow_mut();
    let state = &mut *guard;
    let entry = state
      .mem
      .entries
      .peek_mut(&key)
      .or_else(|| state.disk.entries.peek_mut(&key));
    let Some(entry) = entry else {
      return false;
    };
    let mut copy = entry.buf.as_slice().to_vec();
    if let Some(first) = copy.first_mut() {
      *first ^= 0x5a;
      entry.buf = MockPayload::Slice(Rc::<[u8]>::from(copy));
      return true;
    }
    false
  }

  /// Invalidates every cached block belonging to `shard`, returning removed count.
  pub fn invalidate_shard(&self, shard: ShardId) -> usize {
    let mut state = self.state.borrow_mut();
    let _ = state.bump_shard_gen(shard);
    let removed = state
      .mem
      .remove_shard(shard)
      .saturating_add(state.disk.remove_shard(shard));
    state.sync_byte_stat();
    removed
  }
}

impl BlockCache for MockHybridCache {
  type Block = MockBlock;

  async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
    key.validate_block_len()?;
    let cur_gen = self.state.borrow().current_gen(key);
    if self.active_flights.borrow().contains_key(&(key, cur_gen)) {
      let mut state = self.state.borrow_mut();
      state.stat.misses = state.stat.misses.saturating_add(1);
      return Ok(None);
    }
    self.state.borrow_mut().read_block_inner(key, true)
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    hint: CacheHint,
  ) -> CacheResult<Self::Block> {
    key.validate_block_len()?;

    loop {
      let cur_gen = self.state.borrow().current_gen(key);
      let flight_key = (key, cur_gen);
      let has_flight = self.active_flights.borrow().contains_key(&flight_key);
      if !has_flight {
        match self.state.borrow_mut().read_block_inner(key, false) {
          Ok(Some(hit)) => return Ok(hit),
          Ok(None) | Err(CacheErr::CorruptChecksum) => {}
          Err(err) => return Err(err),
        }
      }

      match self.flight.enter(flight_key) {
        Some(_lead) => {
          let slot: FlightSlot = Rc::new(RefCell::new(None));
          self.active_flights.borrow_mut().insert(
            flight_key,
            ActiveFlight {
              slot: Rc::clone(&slot),
              cache_hint: (hint != CacheHint::LowBypass).then_some(hint),
            },
          );
          {
            let mut state = self.state.borrow_mut();
            *state.active_key_cnt.entry(key).or_insert(0) += 1;
            *state.active_shard_cnt.entry(key.shard).or_insert(0) += 1;
          }
          let _guard = FlightActiveGuard {
            state: &self.state,
            active_flights: &self.active_flights,
            flight_key,
          };

          if let Ok(Some(hit)) = self.state.borrow_mut().read_block_inner(key, false)
            && self.state.borrow().current_gen(key) == cur_gen
          {
            *slot.borrow_mut() = Some(Ok(hit.clone()));
            return Ok(hit);
          }

          {
            let mut state = self.state.borrow_mut();
            state.stat.misses = state.stat.misses.saturating_add(1);
          }

          let loaded = match loader.load_payload(key).await {
            Ok(payload) => payload,
            Err(err) => {
              *slot.borrow_mut() = Some(Err(err.clone()));
              return Err(err);
            }
          };
          let payload = MockPayload::from_cache_payload(loaded);
          if let Err(err) = key.validate_payload_len(payload.as_slice().len()) {
            *slot.borrow_mut() = Some(Err(err.clone()));
            return Err(err);
          }

          let block = MockBlock(payload.clone());
          let resolved_hint = self
            .active_flights
            .borrow()
            .get(&flight_key)
            .and_then(|entry| entry.cache_hint);
          {
            let mut state = self.state.borrow_mut();
            // Do not populate the cache if invalidate/put advanced the key generation mid-flight.
            if state.current_gen(key) == cur_gen
              && let Some(effective_hint) = resolved_hint
              && let Err(err) = state.put_payload(key, payload, effective_hint)
            {
              *slot.borrow_mut() = Some(Err(err.clone()));
              return Err(err);
            }
          }
          *slot.borrow_mut() = Some(Ok(block.clone()));
          return Ok(block);
        }
        None => {
          let slot = {
            let mut flights = self.active_flights.borrow_mut();
            flights.get_mut(&flight_key).map(|entry| {
              if hint != CacheHint::LowBypass {
                entry.cache_hint = match (entry.cache_hint, hint) {
                  (_, CacheHint::MetaHigh) | (Some(CacheHint::MetaHigh), _) => {
                    Some(CacheHint::MetaHigh)
                  }
                  _ => Some(CacheHint::Normal),
                };
              }
              Rc::clone(&entry.slot)
            })
          };
          {
            let mut state = self.state.borrow_mut();
            state.stat.singleflight_join_cnt = state.stat.singleflight_join_cnt.saturating_add(1);
          }
          self.flight.wait(&flight_key).await;
          if let Some(slot_rc) = slot
            && let Some(outcome) = slot_rc.borrow().clone()
          {
            if outcome.is_ok() {
              let mut state = self.state.borrow_mut();
              state.stat.hits = state.stat.hits.saturating_add(1);
            }
            return outcome;
          }
          // Leader dropped or cancelled before publishing an outcome: loop cleanly.
        }
      }
    }
  }

  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.put_payload_entry(key, MockPayload::Aligned(Rc::new(data)), hint)
  }

  fn put_slice(&self, key: BlockKey, data: &[u8], hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.put_payload_entry(key, MockPayload::Slice(Rc::<[u8]>::from(data)), hint)
  }

  fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
    key.validate_block_len()?;
    let mut state = self.state.borrow_mut();
    let _ = state.bump_key_gen(key);
    let in_mem = state.mem.remove(&key).is_some();
    let in_disk = state.disk.remove(&key).is_some();
    state.sync_byte_stat();
    Ok(in_mem || in_disk)
  }

  fn stat(&self) -> CacheStat {
    self.state.borrow().stat
  }
}
