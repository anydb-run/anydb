//! Deterministic fault-injecting hybrid block cache double for single-core tests.
//!
//! Models a unidirectional memory -> disk block cache using `hio_buf::AlignedBuf`,
//! `crc32fast` checksums, `ihash::HashMap`, and `hio_ctrl::SingleFlight` miss
//! coalescing.

#![forbid(unsafe_code)]

pub mod conformance;

use core::{fmt, ops::Deref};
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CacheResult, CacheStat,
  MAX_BLOCK_BYTE,
};
use anydb_spi_type::ShardId;
use crc32fast::hash as crc32;
use hio_buf::AlignedBuf;
use hio_ctrl::SingleFlight;
use ihash::{HashMap, HashMapExt};

const DEFAULT_MEM_CAP_BYTE: u64 = 256 * 1024;
const DEFAULT_DISK_CAP_BYTE: u64 = 1024 * 1024;
const DEFAULT_RETRY_MS: u64 = 5;

/// Shared zero-copy cached block handle backed by `Rc<AlignedBuf>`.
#[derive(Clone)]
pub struct MockBlock(Rc<AlignedBuf>);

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
  /// Reject writes spilling to or entering the disk tier with [`CacheErr::RegionFull`].
  pub disk_full: bool,
  /// Evict all resident entries before the next insertion to simulate an eviction storm.
  pub evict_storm_on_put: bool,
  /// Corrupt checksum verification on the next `N` cache hits.
  pub corrupt_on_read_cnt: u64,
  /// Corrupt checksum verification whenever this specific key is read.
  pub corrupt_key: Option<BlockKey>,
}

struct StoredBlock {
  buf: Rc<AlignedBuf>,
  checksum: u32,
  byte_len: u32,
}

impl StoredBlock {
  fn from_rc(buf: Rc<AlignedBuf>, byte_len: u32) -> Self {
    let checksum = crc32(buf.as_slice());
    Self {
      buf,
      checksum,
      byte_len,
    }
  }

  fn verify(&self) -> bool {
    crc32(self.buf.as_slice()) == self.checksum
  }
}

struct TierEntry {
  seq: u64,
  block: StoredBlock,
}

struct CacheTier {
  cap_byte: u64,
  used_byte: u64,
  next_seq: u64,
  entry_map: HashMap<BlockKey, TierEntry>,
  order_li: VecDeque<(BlockKey, u64)>,
}

impl CacheTier {
  fn new(cap_byte: u64) -> Self {
    Self {
      cap_byte,
      used_byte: 0,
      next_seq: 0,
      entry_map: HashMap::new(),
      order_li: VecDeque::new(),
    }
  }

  fn compact_order_if_needed(&mut self) {
    let threshold = self.entry_map.len().saturating_mul(2).max(64);
    if self.order_li.len() <= threshold {
      return;
    }
    let mut rebuilt = VecDeque::with_capacity(self.entry_map.len());
    while let Some((key, seq)) = self.order_li.pop_front() {
      if self.entry_map.get(&key).is_some_and(|e| e.seq == seq) {
        rebuilt.push_back((key, seq));
      }
    }
    self.order_li = rebuilt;
  }

  fn remove(&mut self, key: &BlockKey) -> Option<StoredBlock> {
    let entry = self.entry_map.remove(key)?;
    self.used_byte = self
      .used_byte
      .saturating_sub(u64::from(entry.block.byte_len));
    self.compact_order_if_needed();
    Some(entry.block)
  }

  fn pop_oldest(&mut self) -> Option<(BlockKey, StoredBlock)> {
    while let Some((key, seq)) = self.order_li.pop_front() {
      if self.entry_map.get(&key).is_some_and(|e| e.seq == seq)
        && let Some(entry) = self.entry_map.remove(&key)
      {
        self.used_byte = self
          .used_byte
          .saturating_sub(u64::from(entry.block.byte_len));
        return Some((key, entry.block));
      }
    }
    None
  }

  fn insert(&mut self, key: BlockKey, block: StoredBlock) {
    if let Some(prev) = self.entry_map.remove(&key) {
      self.used_byte = self
        .used_byte
        .saturating_sub(u64::from(prev.block.byte_len));
    }
    self.next_seq = self.next_seq.saturating_add(1);
    let seq = self.next_seq;
    self.used_byte = self.used_byte.saturating_add(u64::from(block.byte_len));
    self.order_li.push_back((key, seq));
    self.entry_map.insert(key, TierEntry { seq, block });
    self.compact_order_if_needed();
  }
}

struct HybridState {
  cfg: MockCacheCfg,
  fault: MockCacheFault,
  clock_ms: u64,
  stat: CacheStat,
  mem: CacheTier,
  disk: CacheTier,
  next_gen: u64,
  key_gen: HashMap<BlockKey, u64>,
  shard_gen: HashMap<ShardId, u64>,
  active_key_cnt: HashMap<BlockKey, usize>,
  active_shard_cnt: HashMap<ShardId, usize>,
}

fn validate_block_len_matches(key: BlockKey, len: usize) -> CacheResult<()> {
  if len == 0 || len > MAX_BLOCK_BYTE as usize {
    let clamped = len.min(u32::MAX as usize) as u32;
    return Err(CacheErr::BlockTooLarge { byte_len: clamped });
  }
  key.validate_block_len()?;
  if len != key.block_len as usize {
    return Err(CacheErr::InvalidKey);
  }
  Ok(())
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
    self.stat.mem_byte = self.mem.used_byte;
    self.stat.disk_byte = self.disk.used_byte;
  }

  fn spill_to_disk(&mut self, key: BlockKey, block: StoredBlock) -> CacheResult<()> {
    if self.fault.disk_full {
      return Err(CacheErr::RegionFull);
    }
    let need = u64::from(block.byte_len);
    if need > self.disk.cap_byte {
      return Err(CacheErr::RegionFull);
    }
    while self.disk.used_byte.saturating_add(need) > self.disk.cap_byte {
      if self.disk.pop_oldest().is_some() {
        self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
      } else {
        return Err(CacheErr::RegionFull);
      }
    }
    self.disk.insert(key, block);
    self.sync_byte_stat();
    Ok(())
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
    let from_mem = self.mem.entry_map.contains_key(&key);
    let tier = if from_mem {
      &mut self.mem
    } else if self.disk.entry_map.contains_key(&key) {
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

    let Some(entry) = tier.entry_map.get(&key) else {
      if count_miss {
        self.stat.misses = self.stat.misses.saturating_add(1);
      }
      return Ok(None);
    };

    if force_corrupt || !entry.block.verify() {
      let _ = tier.remove(&key);
      self.stat.corrupt_cnt = self.stat.corrupt_cnt.saturating_add(1);
      self.sync_byte_stat();
      return Err(CacheErr::CorruptChecksum);
    }

    let out = MockBlock(Rc::clone(&entry.block.buf));
    self.stat.hits = self.stat.hits.saturating_add(1);
    Ok(Some(out))
  }

  fn put_rc_block(
    &mut self,
    key: BlockKey,
    data: Rc<AlignedBuf>,
    hint: CacheHint,
  ) -> CacheResult<AdmitDecision> {
    validate_block_len_matches(key, data.len())?;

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

    if self.fault.reject_next_cnt > 0 {
      self.fault.reject_next_cnt -= 1;
      self.stat.admit_reject_cnt = self.stat.admit_reject_cnt.saturating_add(1);
      return Ok(AdmitDecision::Reject);
    }

    if hint == CacheHint::LowBypass {
      self.stat.admit_reject_cnt = self.stat.admit_reject_cnt.saturating_add(1);
      return Ok(AdmitDecision::Reject);
    }

    if self.fault.evict_storm_on_put {
      self.fault.evict_storm_on_put = false;
      self.evict_all_storm();
    }

    let need = u64::from(key.block_len);
    let mem_without_key = self.mem.used_byte.saturating_sub(
      self
        .mem
        .entry_map
        .get(&key)
        .map_or(0, |e| u64::from(e.block.byte_len)),
    );
    if need > self.mem.cap_byte {
      if self.fault.disk_full || need > self.disk.cap_byte {
        return Err(CacheErr::RegionFull);
      }
    } else if mem_without_key.saturating_add(need) > self.mem.cap_byte {
      if self.fault.disk_full {
        return Err(CacheErr::RegionFull);
      }
      let mut rem_mem = mem_without_key;
      for &(cand_key, seq) in &self.mem.order_li {
        if rem_mem.saturating_add(need) <= self.mem.cap_byte {
          break;
        }
        if cand_key == key {
          continue;
        }
        if let Some(entry) = self.mem.entry_map.get(&cand_key)
          && entry.seq == seq
        {
          let old_len = u64::from(entry.block.byte_len);
          if old_len > self.disk.cap_byte {
            return Err(CacheErr::RegionFull);
          }
          rem_mem = rem_mem.saturating_sub(old_len);
        }
      }
    }

    // Remove any existing copy only after capacity and disk availability checks succeed.
    let _ = self.mem.remove(&key);
    let _ = self.disk.remove(&key);
    self.sync_byte_stat();

    let block = StoredBlock::from_rc(data, key.block_len);

    // If memory tier cannot fit a single block, spill directly to disk tier.
    if need > self.mem.cap_byte {
      self.spill_to_disk(key, block)?;
      return Ok(AdmitDecision::Admit);
    }

    // Demote oldest memory blocks unidirectionally into the disk tier when full.
    while self.mem.used_byte.saturating_add(need) > self.mem.cap_byte {
      let Some((old_key, old_block)) = self.mem.pop_oldest() else {
        break;
      };
      self.stat.evict_cnt = self.stat.evict_cnt.saturating_add(1);
      if self.fault.disk_full {
        self.sync_byte_stat();
        return Err(CacheErr::RegionFull);
      }
      self.spill_to_disk(old_key, old_block)?;
    }

    self.mem.insert(key, block);
    self.sync_byte_stat();
    Ok(AdmitDecision::Admit)
  }
}

type FlightKey = (BlockKey, u64);
type FlightSlot = Rc<RefCell<Option<CacheResult<MockBlock>>>>;

struct FlightActiveGuard<'a> {
  state: &'a RefCell<HybridState>,
  active_flights: &'a RefCell<HashMap<FlightKey, FlightSlot>>,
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
  active_flights: RefCell<HashMap<FlightKey, FlightSlot>>,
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

  /// Flips one byte inside the stored block for `key` to simulate silent corruption.
  pub fn corrupt_stored_block(&self, key: BlockKey) -> bool {
    let mut guard = self.state.borrow_mut();
    let state = &mut *guard;
    let entry = state
      .mem
      .entry_map
      .get_mut(&key)
      .or_else(|| state.disk.entry_map.get_mut(&key));
    let Some(entry) = entry else {
      return false;
    };
    let mut copy = AlignedBuf::from_slice(entry.block.buf.as_slice());
    if let Some(first) = copy.as_mut_slice().first_mut() {
      *first ^= 0x5a;
      entry.block.buf = Rc::new(copy);
      return true;
    }
    false
  }

  /// Invalidates every cached block belonging to `shard`, returning removed count.
  pub fn invalidate_shard(&self, shard: ShardId) -> usize {
    let mut state = self.state.borrow_mut();
    let _ = state.bump_shard_gen(shard);
    let mem_key_li: Vec<BlockKey> = state
      .mem
      .entry_map
      .keys()
      .copied()
      .filter(|k| k.shard == shard)
      .collect();
    let disk_key_li: Vec<BlockKey> = state
      .disk
      .entry_map
      .keys()
      .copied()
      .filter(|k| k.shard == shard)
      .collect();
    let mut removed = 0_usize;
    for key in mem_key_li {
      if state.mem.remove(&key).is_some() {
        removed += 1;
      }
    }
    for key in disk_key_li {
      if state.disk.remove(&key).is_some() {
        removed += 1;
      }
    }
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
          self
            .active_flights
            .borrow_mut()
            .insert(flight_key, Rc::clone(&slot));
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

          let loaded = match loader.load(key).await {
            Ok(buf) => buf,
            Err(err) => {
              *slot.borrow_mut() = Some(Err(err.clone()));
              return Err(err);
            }
          };
          if let Err(err) = validate_block_len_matches(key, loaded.len()) {
            *slot.borrow_mut() = Some(Err(err.clone()));
            return Err(err);
          }

          let block = MockBlock(Rc::new(loaded));
          {
            let mut state = self.state.borrow_mut();
            // Do not populate the cache if invalidate/put advanced the key generation mid-flight.
            if state.current_gen(key) == cur_gen && hint != CacheHint::LowBypass {
              match state.put_rc_block(key, Rc::clone(&block.0), hint) {
                Ok(_) | Err(CacheErr::RegionFull) => {}
                Err(err) => {
                  *slot.borrow_mut() = Some(Err(err.clone()));
                  return Err(err);
                }
              }
            }
          }
          *slot.borrow_mut() = Some(Ok(block.clone()));
          return Ok(block);
        }
        None => {
          let slot = self.active_flights.borrow().get(&flight_key).cloned();
          {
            let mut state = self.state.borrow_mut();
            state.stat.singleflight_join_cnt = state.stat.singleflight_join_cnt.saturating_add(1);
          }
          self.flight.wait(&flight_key).await;
          if let Some(slot_rc) = slot
            && let Some(outcome) = slot_rc.borrow().clone()
          {
            return outcome;
          }
          // Leader dropped or cancelled before publishing an outcome: loop cleanly.
        }
      }
    }
  }

  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision> {
    validate_block_len_matches(key, data.len())?;
    let mut state = self.state.borrow_mut();
    let decision = state.put_rc_block(key, Rc::new(data), hint)?;
    // Advance key generation only after the write is admitted and stored so
    // rejected, throttled, or failed puts never fence an active get_or_load.
    if decision == AdmitDecision::Admit {
      let _ = state.bump_key_gen(key);
    }
    Ok(decision)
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
