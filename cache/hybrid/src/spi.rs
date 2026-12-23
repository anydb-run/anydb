//! `anydb_spi_cache` adapters for [`TinyLfuAdmission`] and `hio_cache::RegionCache`.

use core::cell::RefCell;
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_cache::{
  AdmissionPicker as SpiAdmissionPicker, AdmitDecision, BLOCK_KEY_LEN, BlockCache,
  BlockKey as SpiBlockKey, BlockKind as SpiBlockKind, BlockLoader, CacheErr,
  CacheHint as SpiCacheHint, CacheResult, CacheStat, MAX_BLOCK_BYTE,
};
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker as HioAdmissionPicker, BlockKey as HioBlockKey, BlockKind as HioBlockKind,
  CacheHint as HioCacheHint, DiskCacheErr, RegionCache,
};
use hio_ctrl::SingleFlight;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::admit::TinyLfuAdmission;

type RawKey = [u8; BLOCK_KEY_LEN];
type FlightSlot = Rc<RefCell<Option<CacheResult<Rc<[u8]>>>>>;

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
  mem_map: HashMap<RawKey, MemEntry>,
  mem_order_li: VecDeque<(RawKey, u64)>,
  mem_byte: u64,
  disk_len_map: HashMap<RawKey, u32>,
  tombstone_set: HashSet<RawKey>,
  inflight_spill_set: HashSet<RawKey>,
  key_ver_map: HashMap<RawKey, u64>,
  last_disk_evict_cnt: u64,
  next_seq: u64,
  stat: CacheStat,
}

impl BlockState {
  fn new(last_disk_evict_cnt: u64) -> Self {
    Self {
      mem_map: HashMap::new(),
      mem_order_li: VecDeque::new(),
      mem_byte: 0,
      disk_len_map: HashMap::new(),
      tombstone_set: HashSet::new(),
      inflight_spill_set: HashSet::new(),
      key_ver_map: HashMap::new(),
      last_disk_evict_cnt,
      next_seq: 0,
      stat: CacheStat::default(),
    }
  }

  fn sync_stat(&mut self) {
    self.stat.mem_byte = self.mem_byte;
  }

  fn bump_key_ver(&mut self, raw_key: RawKey) -> u64 {
    self.next_seq = self.next_seq.saturating_add(1);
    let ver = self.next_seq;
    self.key_ver_map.insert(raw_key, ver);
    ver
  }

  fn key_ver(&self, raw_key: &RawKey) -> u64 {
    self.key_ver_map.get(raw_key).copied().unwrap_or(0)
  }

  fn sync_disk_eviction<D: FsExtDriver>(&mut self, disk: &RegionCache<D>) {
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
    let seq = self.bump_key_ver(raw_key);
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

struct FlightCleanup<'a> {
  slots: &'a RefCell<HashMap<RawKey, FlightSlot>>,
  raw_key: RawKey,
}

impl Drop for FlightCleanup<'_> {
  fn drop(&mut self) {
    self.slots.borrow_mut().remove(&self.raw_key);
  }
}

/// Per-core `!Send` unidirectional hybrid block cache implementing [`BlockCache`].
///
/// Serves hot entries from a bounded in-memory FIFO tier, spills evicted blocks
/// unidirectionally to [`RegionCache`], and tracks tombstones plus per-key
/// mutation versions so in-flight loads or spills never resurrect stale data.
pub struct HybridBlockCache<D: FsExtDriver, A = AlwaysSpiAdmit> {
  mem_max_byte: u64,
  disk: RegionCache<D>,
  admission: A,
  state: RefCell<BlockState>,
  flight: SingleFlight<RawKey>,
  flight_slots: RefCell<HashMap<RawKey, FlightSlot>>,
}

impl<D: FsExtDriver> HybridBlockCache<D, AlwaysSpiAdmit> {
  /// Constructs a hybrid block cache with [`AlwaysSpiAdmit`] policy.
  #[must_use]
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>) -> Self {
    Self::with_admission(mem_max_byte, disk, AlwaysSpiAdmit)
  }
}

impl<D: FsExtDriver, A: SpiAdmissionPicker> HybridBlockCache<D, A> {
  /// Constructs a hybrid block cache with an explicit [`SpiAdmissionPicker`].
  #[must_use]
  pub fn with_admission(mem_max_byte: usize, disk: RegionCache<D>, admission: A) -> Self {
    let initial_evict = disk.evicted_region_cnt();
    Self {
      mem_max_byte: mem_max_byte as u64,
      disk,
      admission,
      state: RefCell::new(BlockState::new(initial_evict)),
      flight: SingleFlight::new(),
      flight_slots: RefCell::new(HashMap::new()),
    }
  }

  /// Returns a reference to the backing [`RegionCache`].
  #[inline]
  #[must_use]
  pub fn disk(&self) -> &RegionCache<D> {
    &self.disk
  }

  /// Flushes staged writes in the backing [`RegionCache`].
  pub async fn flush(&self) -> CacheResult<()> {
    self.disk.flush().await.map_err(map_disk_err)
  }

  /// Fetches `key` as a zero-copy `Rc<[u8]>` when cached in memory or on disk.
  pub async fn get_rc(&self, key: SpiBlockKey) -> CacheResult<Option<Rc<[u8]>>> {
    self.lookup_rc(key).await
  }

  /// Fetches `key` from cache or coalesces concurrent misses via [`SingleFlight`] into `Rc<[u8]>`.
  pub async fn get_or_load_rc<L: BlockLoader>(
    &self,
    key: SpiBlockKey,
    loader: &L,
    hint: SpiCacheHint,
  ) -> CacheResult<Rc<[u8]>> {
    if let Some(hit) = self.lookup_rc(key).await? {
      return Ok(hit);
    }
    let raw_key = key.encode();
    loop {
      if let Some(lead) = self.flight.enter(raw_key) {
        let start_ver = self.state.borrow().key_ver(&raw_key);
        let slot: FlightSlot = Rc::new(RefCell::new(None));
        self.flight_slots.borrow_mut().insert(raw_key, Rc::clone(&slot));
        let _cleanup = FlightCleanup {
          slots: &self.flight_slots,
          raw_key,
        };

        let res: CacheResult<Rc<[u8]>> = match loader.load(key).await {
          Ok(buf) => {
            if buf.as_slice().len() != key.block_len as usize {
              Err(CacheErr::InvalidKey)
            } else {
              let val: Rc<[u8]> = Rc::from(buf.as_slice());
              let stale = self.state.borrow().key_ver(&raw_key) != start_ver;
              if !stale && hint != SpiCacheHint::LowBypass {
                let _ = self.put_rc(key, Rc::clone(&val), hint).await?;
              }
              Ok(val)
            }
          }
          Err(err) => Err(err),
        };
        *slot.borrow_mut() = Some(res.clone());
        drop(_cleanup);
        drop(lead);
        return res;
      }

      {
        let mut state = self.state.borrow_mut();
        state.stat.singleflight_join_cnt = state.stat.singleflight_join_cnt.saturating_add(1);
      }
      let slot = self.flight_slots.borrow().get(&raw_key).cloned();
      self.flight.wait(&raw_key).await;
      if let Some(slot) = slot
        && let Some(res) = slot.borrow().clone()
      {
        return res;
      }
      if let Some(hit) = self.lookup_rc(key).await? {
        return Ok(hit);
      }
    }
  }

  async fn lookup_rc(&self, key: SpiBlockKey) -> CacheResult<Option<Rc<[u8]>>> {
    key.validate_block_len()?;
    let raw_key = key.encode();

    let start_ver = {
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
      state.key_ver(&raw_key)
    };

    match self.disk.get_rc(&raw_key).await {
      Ok(Some(val)) => {
        let mut state = self.state.borrow_mut();
        if let Some(entry) = state.mem_map.get(&raw_key) {
          let newer = Rc::clone(&entry.val);
          state.stat.hits = state.stat.hits.saturating_add(1);
          return Ok(Some(newer));
        }
        if state.tombstone_set.contains(&raw_key) || state.key_ver(&raw_key) != start_ver {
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
    let start_ver = {
      let mut state = self.state.borrow_mut();
      state.inflight_spill_set.insert(raw_key);
      state.key_ver(&raw_key)
    };
    let res = self.disk.put(&raw_key, val).await;
    let mut state = self.state.borrow_mut();
    state.inflight_spill_set.remove(&raw_key);
    res.map_err(map_disk_err)?;
    if state.key_ver(&raw_key) == start_ver && !state.tombstone_set.contains(&raw_key) {
      state.record_disk_write(raw_key, byte_len);
    }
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
    self.put_rc(key, Rc::from(data), hint).await
  }

  async fn put_rc(
    &self,
    key: SpiBlockKey,
    val: Rc<[u8]>,
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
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
    let need = u64::from(key.block_len);

    if need > self.mem_max_byte {
      {
        let mut state = self.state.borrow_mut();
        state.sync_disk_eviction(&self.disk);
        state.bump_key_ver(raw_key);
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

impl<D: FsExtDriver, A: SpiAdmissionPicker> BlockCache for HybridBlockCache<D, A> {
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
    state.bump_key_ver(raw_key);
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
