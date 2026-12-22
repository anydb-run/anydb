//! `anydb_spi_cache` adapters for [`TinyLfuAdmission`] and `hio::cache::PlatRegionCache`.

use core::cell::RefCell;
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  rc::Rc,
};

use anydb_spi_cache::{
  AdmissionPicker as SpiAdmissionPicker, AdmitDecision, BLOCK_KEY_LEN, BlockCache,
  BlockKey as SpiBlockKey, BlockKind as SpiBlockKind, CacheErr, CacheHint as SpiCacheHint,
  CacheResult, CacheStat, MAX_BLOCK_BYTE,
};
use hio::cache::PlatRegionCache;
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker as HioAdmissionPicker, BlockKey as HioBlockKey, BlockKind as HioBlockKind,
  CacheHint as HioCacheHint, DiskCacheErr,
};

use crate::admit::TinyLfuAdmission;

type RawKey = [u8; BLOCK_KEY_LEN];

#[inline]
const fn to_hio_kind(kind: SpiBlockKind) -> HioBlockKind {
  match kind {
    SpiBlockKind::Data => HioBlockKind::Data,
    SpiBlockKind::Index => HioBlockKind::Index,
    SpiBlockKind::Filter => HioBlockKind::Filter,
    SpiBlockKind::Meta => HioBlockKind::Meta,
  }
}

#[inline]
const fn to_hio_key(key: SpiBlockKey) -> HioBlockKey {
  HioBlockKey {
    shard_id: key.shard.0,
    obj_id: key.sst_id,
    block_off: key.block_off,
    block_len: key.block_len,
    block_kind: to_hio_kind(key.kind),
  }
}

#[inline]
const fn to_hio_hint(hint: SpiCacheHint) -> HioCacheHint {
  match hint {
    SpiCacheHint::LowBypass => HioCacheHint::LowBypass,
    SpiCacheHint::Normal => HioCacheHint::Normal,
    SpiCacheHint::MetaHigh => HioCacheHint::MetaHigh,
  }
}

fn map_disk_err(err: DiskCacheErr) -> CacheErr {
  match err {
    DiskCacheErr::EntryTooLarge => CacheErr::BlockTooLarge { byte_len: u32::MAX },
    DiskCacheErr::Corrupt => CacheErr::CorruptChecksum,
    DiskCacheErr::InvalidCfg | DiskCacheErr::Io(_) => CacheErr::Internal(err.to_string().into()),
  }
}

/// Default admission picker that admits `Normal` and `MetaHigh` blocks while rejecting `LowBypass`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AlwaysSpiAdmit;

impl SpiAdmissionPicker for AlwaysSpiAdmit {
  #[inline]
  fn admit(&self, _key: SpiBlockKey, byte_len: u32, hint: SpiCacheHint) -> AdmitDecision {
    if byte_len == 0 || byte_len > MAX_BLOCK_BYTE || hint == SpiCacheHint::LowBypass {
      return AdmitDecision::Reject;
    }
    AdmitDecision::Admit
  }
}

impl SpiAdmissionPicker for TinyLfuAdmission {
  fn admit(&self, key: SpiBlockKey, byte_len: u32, hint: SpiCacheHint) -> AdmitDecision {
    if byte_len == 0 || byte_len > MAX_BLOCK_BYTE || hint == SpiCacheHint::LowBypass {
      return AdmitDecision::Reject;
    }
    let hio_key = to_hio_key(key);
    let hio_hint = to_hio_hint(hint);
    if HioAdmissionPicker::admit(self, hio_key, byte_len as usize, hio_hint) {
      AdmitDecision::Admit
    } else {
      AdmitDecision::Reject
    }
  }
}

struct MemEntry {
  val: Rc<[u8]>,
  byte_len: u32,
  seq: u64,
}

struct EvictedEntry {
  raw_key: RawKey,
  val: Rc<[u8]>,
  byte_len: u32,
}

struct BlockState {
  mem_map: BTreeMap<RawKey, MemEntry>,
  mem_order_li: VecDeque<(RawKey, u64)>,
  mem_byte: u64,
  disk_len_map: BTreeMap<RawKey, u32>,
  tombstone_set: BTreeSet<RawKey>,
  inflight_spill_set: BTreeSet<RawKey>,
  last_disk_evict_cnt: u64,
  next_seq: u64,
  stat: CacheStat,
}

impl BlockState {
  fn new(last_disk_evict_cnt: u64) -> Self {
    Self {
      mem_map: BTreeMap::new(),
      mem_order_li: VecDeque::new(),
      mem_byte: 0,
      disk_len_map: BTreeMap::new(),
      tombstone_set: BTreeSet::new(),
      inflight_spill_set: BTreeSet::new(),
      last_disk_evict_cnt,
      next_seq: 0,
      stat: CacheStat::default(),
    }
  }

  fn sync_stat(&mut self) {
    self.stat.mem_byte = self.mem_byte;
  }

  fn sync_disk_eviction(&mut self, disk: &PlatRegionCache) {
    let cur_evict = disk.evicted_region_cnt();
    if cur_evict == self.last_disk_evict_cnt {
      return;
    }
    self.last_disk_evict_cnt = cur_evict;
    self
      .tombstone_set
      .retain(|raw_key| disk.contains(raw_key) || self.inflight_spill_set.contains(raw_key));
    let mut removed_byte = 0_u64;
    self.disk_len_map.retain(|raw_key, byte_len| {
      if disk.contains(raw_key) {
        true
      } else {
        removed_byte = removed_byte.saturating_add(u64::from(*byte_len));
        false
      }
    });
    self.stat.disk_byte = self.stat.disk_byte.saturating_sub(removed_byte);
  }

  fn remove_mem(&mut self, raw_key: &RawKey) -> bool {
    let Some(entry) = self.mem_map.remove(raw_key) else {
      return false;
    };
    self.mem_byte = self.mem_byte.saturating_sub(u64::from(entry.byte_len));
    true
  }

  fn insert_mem(&mut self, raw_key: RawKey, val: Rc<[u8]>, byte_len: u32) {
    self.next_seq = self.next_seq.saturating_add(1);
    let seq = self.next_seq;
    let _ = self.remove_mem(&raw_key);
    self.mem_byte = self.mem_byte.saturating_add(u64::from(byte_len));
    self.mem_order_li.push_back((raw_key, seq));
    self.mem_map.insert(raw_key, MemEntry { val, byte_len, seq });
  }

  fn pop_oldest_mem(&mut self) -> Option<EvictedEntry> {
    while let Some((raw_key, seq)) = self.mem_order_li.pop_front() {
      let is_live = self
        .mem_map
        .get(&raw_key)
        .is_some_and(|entry| entry.seq == seq);
      if is_live && let Some(entry) = self.mem_map.remove(&raw_key) {
        self.mem_byte = self.mem_byte.saturating_sub(u64::from(entry.byte_len));
        return Some(EvictedEntry {
          raw_key,
          val: entry.val,
          byte_len: entry.byte_len,
        });
      }
    }
    None
  }

  fn record_disk_write(&mut self, raw_key: RawKey, byte_len: u32) {
    if let Some(prev_len) = self.disk_len_map.insert(raw_key, byte_len) {
      self.stat.disk_byte = self.stat.disk_byte.saturating_sub(u64::from(prev_len));
    }
    self.stat.disk_byte = self.stat.disk_byte.saturating_add(u64::from(byte_len));
  }
}

/// Per-core `!Send` unidirectional hybrid block cache implementing [`BlockCache`].
///
/// Serves hot entries from a bounded in-memory FIFO tier, spills evicted blocks
/// unidirectionally to [`PlatRegionCache`], and tracks tombstones for explicit
/// invalidation over the append-only disk tier.
pub struct HybridBlockCache<A = AlwaysSpiAdmit> {
  mem_max_byte: u64,
  disk: PlatRegionCache,
  admission: A,
  state: RefCell<BlockState>,
}

impl HybridBlockCache<AlwaysSpiAdmit> {
  /// Constructs a hybrid block cache with [`AlwaysSpiAdmit`] policy.
  #[must_use]
  pub fn new(mem_max_byte: usize, disk: PlatRegionCache) -> Self {
    Self::with_admission(mem_max_byte, disk, AlwaysSpiAdmit)
  }
}

impl<A: SpiAdmissionPicker> HybridBlockCache<A> {
  /// Constructs a hybrid block cache with an explicit [`SpiAdmissionPicker`].
  #[must_use]
  pub fn with_admission(mem_max_byte: usize, disk: PlatRegionCache, admission: A) -> Self {
    let initial_evict = disk.evicted_region_cnt();
    Self {
      mem_max_byte: mem_max_byte as u64,
      disk,
      admission,
      state: RefCell::new(BlockState::new(initial_evict)),
    }
  }

  /// Returns a reference to the backing [`PlatRegionCache`].
  #[inline]
  #[must_use]
  pub fn disk(&self) -> &PlatRegionCache {
    &self.disk
  }

  /// Flushes staged writes in the backing [`PlatRegionCache`].
  pub async fn flush(&self) -> CacheResult<()> {
    self.disk.flush().await.map_err(map_disk_err)
  }

  async fn lookup_rc(&self, key: SpiBlockKey) -> CacheResult<Option<Rc<[u8]>>> {
    key.validate_block_len()?;
    let raw_key = key.encode();

    {
      let mut state = self.state.borrow_mut();
      state.sync_disk_eviction(&self.disk);
      if let Some(entry) = state.mem_map.get(&raw_key) {
        let val = Rc::clone(&entry.val);
        state.stat.hits = state.stat.hits.saturating_add(1);
        return Ok(Some(val));
      }
      if state.tombstone_set.contains(&raw_key) {
        if !self.disk.contains(&raw_key) && !state.inflight_spill_set.contains(&raw_key) {
          state.tombstone_set.remove(&raw_key);
        }
        state.stat.misses = state.stat.misses.saturating_add(1);
        return Ok(None);
      }
      if !self.disk.contains(&raw_key) {
        state.stat.misses = state.stat.misses.saturating_add(1);
        return Ok(None);
      }
    }

    match self.disk.get_rc(&raw_key).await {
      Ok(Some(val)) => {
        let mut state = self.state.borrow_mut();
        if state.tombstone_set.contains(&raw_key) {
          state.stat.misses = state.stat.misses.saturating_add(1);
          return Ok(None);
        }
        state.stat.hits = state.stat.hits.saturating_add(1);
        Ok(Some(val))
      }
      Ok(None) => {
        let mut state = self.state.borrow_mut();
        state.stat.misses = state.stat.misses.saturating_add(1);
        Ok(None)
      }
      Err(err) => Err(map_disk_err(err)),
    }
  }

  async fn spill_to_disk(
    &self,
    raw_key: RawKey,
    val: &[u8],
    byte_len: u32,
  ) -> CacheResult<()> {
    self.state.borrow_mut().inflight_spill_set.insert(raw_key);
    let res = self.disk.put(&raw_key, val).await;
    let mut state = self.state.borrow_mut();
    state.inflight_spill_set.remove(&raw_key);
    res.map_err(map_disk_err)?;
    state.record_disk_write(raw_key, byte_len);
    Ok(())
  }

  async fn put_bytes(
    &self,
    key: SpiBlockKey,
    data: &[u8],
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    let raw_len = data.len();
    if raw_len == 0 || raw_len > MAX_BLOCK_BYTE as usize {
      return Err(CacheErr::BlockTooLarge {
        byte_len: raw_len.min(u32::MAX as usize) as u32,
      });
    }
    key.validate_block_len()?;
    if raw_len != key.block_len as usize {
      return Err(CacheErr::InvalidKey);
    }

    match self.admission.admit(key, key.block_len, hint) {
      AdmitDecision::Admit => {}
      AdmitDecision::Reject => {
        let mut state = self.state.borrow_mut();
        state.stat.admit_reject_cnt = state.stat.admit_reject_cnt.saturating_add(1);
        return Ok(AdmitDecision::Reject);
      }
      AdmitDecision::Throttled { retry_ms } => {
        let mut state = self.state.borrow_mut();
        state.stat.throttle_cnt = state.stat.throttle_cnt.saturating_add(1);
        return Ok(AdmitDecision::Throttled { retry_ms });
      }
    }

    let raw_key = key.encode();
    let val: Rc<[u8]> = Rc::from(data);
    let need = u64::from(key.block_len);

    if need > self.mem_max_byte {
      {
        let mut state = self.state.borrow_mut();
        state.sync_disk_eviction(&self.disk);
        state.remove_mem(&raw_key);
        state.tombstone_set.remove(&raw_key);
        state.sync_stat();
      }
      self.spill_to_disk(raw_key, &val, key.block_len).await?;
      return Ok(AdmitDecision::Admit);
    }

    let evict_li = {
      let mut state = self.state.borrow_mut();
      state.sync_disk_eviction(&self.disk);
      state.tombstone_set.remove(&raw_key);
      let _ = state.remove_mem(&raw_key);
      let mut evict_li = Vec::new();
      while state.mem_byte.saturating_add(need) > self.mem_max_byte {
        let Some(old) = state.pop_oldest_mem() else {
          break;
        };
        state.stat.evict_cnt = state.stat.evict_cnt.saturating_add(1);
        evict_li.push(old);
      }
      state.insert_mem(raw_key, val, key.block_len);
      state.sync_stat();
      evict_li
    };

    for old in evict_li {
      let should_spill = {
        let state = self.state.borrow();
        !state.mem_map.contains_key(&old.raw_key) && !state.tombstone_set.contains(&old.raw_key)
      };
      if should_spill {
        self
          .spill_to_disk(old.raw_key, &old.val, old.byte_len)
          .await?;
      }
    }

    Ok(AdmitDecision::Admit)
  }
}

impl<A: SpiAdmissionPicker> BlockCache for HybridBlockCache<A> {
  async fn get(&self, key: SpiBlockKey) -> CacheResult<Option<Vec<u8>>> {
    Ok(self.lookup_rc(key).await?.map(|rc| rc.as_ref().to_vec()))
  }

  async fn get_aligned(&self, key: SpiBlockKey) -> CacheResult<Option<AlignedBuf>> {
    Ok(
      self
        .lookup_rc(key)
        .await?
        .map(|rc| AlignedBuf::from_slice(rc.as_ref())),
    )
  }

  async fn put(
    &self,
    key: SpiBlockKey,
    data: &[u8],
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    self.put_bytes(key, data, hint).await
  }

  async fn put_aligned(
    &self,
    key: SpiBlockKey,
    data: AlignedBuf,
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    self.put_bytes(key, data.as_slice(), hint).await
  }

  async fn invalidate(&self, key: SpiBlockKey) -> CacheResult<bool> {
    key.validate_block_len()?;
    let raw_key = key.encode();
    let mut state = self.state.borrow_mut();
    state.sync_disk_eviction(&self.disk);
    let in_mem = state.remove_mem(&raw_key);
    let disk_present = self.disk.contains(&raw_key) || state.inflight_spill_set.contains(&raw_key);
    let was_tombstoned = state.tombstone_set.contains(&raw_key);
    let in_disk = disk_present && !was_tombstoned;
    if in_disk {
      state.tombstone_set.insert(raw_key);
    }
    if let Some(prev_len) = state.disk_len_map.remove(&raw_key) {
      state.stat.disk_byte = state.stat.disk_byte.saturating_sub(u64::from(prev_len));
    }
    state.sync_stat();
    Ok(in_mem || in_disk)
  }

  fn stat(&self) -> CacheStat {
    self.state.borrow().stat
  }
}
