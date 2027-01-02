//! Append-only fixed-size region cache with O(1) epoch reclamation, v3 aligned batch framing,
//! compact zero-heap-allocation index, and `hio_fs` acceleration.

use core::{
  cell::{Cell, RefCell},
  mem::take,
  num::NonZeroU64,
};
use std::{io::Error as StdIoError, rc::Rc};

use hio_fs::{
  DEFAULT_MAX_INFLIGHT_COST, File, FixedBufPool, IoClass, IoOpKind, IoSched, create_dir_all,
};
use hio_sync::Mutex;
use hio_trait::FsExtDriver;

use crate::{
  CacheBytes,
  format::{
    BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryHdr, EntryVerify, MAX_KEY_LEN,
    verify_entry_frame,
  },
  key::BLOCK_KEY_LEN,
};

mod cfg;
mod index;
mod io;
mod recover;
mod reinsert;
mod write;

pub use cfg::{DatasetIdentity, DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg};
use index::{CacheState, KeyHash, MAX_REGION_CNT};

const MIN_REGION_CNT: usize = 2;
pub(super) const REGION_SCRATCH_HIGH_WATER_CAP: usize = 128;
const DEFAULT_SCHED_COST: NonZeroU64 = match NonZeroU64::new(DEFAULT_MAX_INFLIGHT_COST) {
  Some(val) => val,
  None => NonZeroU64::MIN,
};

#[inline]
pub(super) fn trim_vec_cap<T>(buf: &mut Vec<T>, high_water: usize) {
  if buf.capacity() > high_water {
    buf.shrink_to(high_water);
  }
}

#[derive(Default)]
struct RegionBatchScratch {
  collected: Vec<(usize, CacheBytes)>,
  guard_li: Vec<write::DirectGuardSlot>,
  hdr_li: Vec<EntryHdr>,
}

impl RegionBatchScratch {
  fn reset_and_trim(&mut self) {
    self.collected.clear();
    self.guard_li.clear();
    self.hdr_li.clear();
    trim_vec_cap(&mut self.collected, REGION_SCRATCH_HIGH_WATER_CAP);
    trim_vec_cap(&mut self.guard_li, REGION_SCRATCH_HIGH_WATER_CAP);
    trim_vec_cap(&mut self.hdr_li, REGION_SCRATCH_HIGH_WATER_CAP);
  }
}

/// Single-threaded append-only region cache with resident handles, single-read
/// indexed lookups, O(1) epoch-based reclamation, and `IoSched` prioritization.
pub struct RegionCache<D: FsExtDriver> {
  driver: Rc<D>,
  cfg: Rc<RegionCfg>,
  align: usize,
  effective_region_byte: u64,
  fixed_pool: Option<FixedBufPool<D>>,
  io_sched: Rc<IoSched>,
  write_queue: Rc<Mutex<()>>,
  fixed_read_cnt: Rc<Cell<u64>>,
  fixed_write_cnt: Rc<Cell<u64>>,
  direct_write_cnt: Rc<Cell<u64>>,
  corrupt_cnt: Rc<Cell<u64>>,
  state: Rc<RefCell<CacheState<D>>>,
  batch_scratch: Rc<RefCell<Option<RegionBatchScratch>>>,
}

impl<D: FsExtDriver> Clone for RegionCache<D> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      driver: Rc::clone(&self.driver),
      cfg: Rc::clone(&self.cfg),
      align: self.align,
      effective_region_byte: self.effective_region_byte,
      fixed_pool: self.fixed_pool.clone(),
      io_sched: Rc::clone(&self.io_sched),
      write_queue: Rc::clone(&self.write_queue),
      fixed_read_cnt: Rc::clone(&self.fixed_read_cnt),
      fixed_write_cnt: Rc::clone(&self.fixed_write_cnt),
      direct_write_cnt: Rc::clone(&self.direct_write_cnt),
      corrupt_cnt: Rc::clone(&self.corrupt_cnt),
      state: Rc::clone(&self.state),
      batch_scratch: Rc::clone(&self.batch_scratch),
    }
  }
}

#[inline]
pub(super) fn map_io(err: impl Into<StdIoError>) -> DiskCacheErr {
  DiskCacheErr::Io(Box::new(err.into()))
}

#[inline]
pub(super) const fn round_up(val: usize, align: usize) -> usize {
  if align <= 1 {
    return val;
  }
  let rem = val & (align - 1);
  if rem == 0 { val } else { val + (align - rem) }
}

impl<D: FsExtDriver> RegionCache<D> {
  /// Opens existing region files according to `cfg.recover_mode` and keeps handles resident.
  pub async fn open(driver: Rc<D>, cfg: RegionCfg) -> DiskCacheResult<Self> {
    Self::open_with_pool(driver, cfg, None).await
  }

  /// Opens region files using an externally injected [`FixedBufPool`] when supplied.
  pub async fn open_with_pool(
    driver: Rc<D>,
    cfg: RegionCfg,
    injected_pool: Option<FixedBufPool<D>>,
  ) -> DiskCacheResult<Self> {
    let align = hio_buf::io_align();
    let payload_cap = cfg::payload_capacity(cfg.region_byte, align);
    if cfg.region_cnt < MIN_REGION_CNT
      || cfg.region_cnt > MAX_REGION_CNT
      || cfg.region_byte < (align as u64).saturating_mul(2)
      || cfg.region_byte > u64::from(u32::MAX)
      || !cfg.region_byte.is_multiple_of(align as u64)
      || cfg.write_buf_byte as u64 > payload_cap
      || cfg.reclaim_invalid_ratio_pct > 100
      || cfg.reinsert_max_bytes as u64 > payload_cap
      || cfg.hot_hit_threshold == 0
      || align < io::MIN_HEADER_ALIGN
      || cfg.dataset_id.as_ref().is_some_and(|id| !id.is_valid())
    {
      return Err(DiskCacheErr::InvalidCfg);
    }
    create_dir_all(&*driver, &cfg.root).await.map_err(map_io)?;

    let io_sched = match cfg.io_sched.clone() {
      Some(sched) => sched,
      None => Rc::new(IoSched::new(DEFAULT_SCHED_COST)),
    };
    let fixed_pool = injected_pool.or_else(|| {
      if cfg.fixed_buf_slots > 0 && driver.fixed_buf() {
        let block_size = round_up(cfg.fixed_buf_block_size.max(align), align);
        FixedBufPool::new(Rc::clone(&driver), cfg.fixed_buf_slots, block_size).ok()
      } else {
        None
      }
    });

    let effective_region_byte = cfg.region_byte;
    let state = recover::recover_state(&driver, &cfg, align).await?;

    Ok(Self {
      driver,
      cfg: Rc::new(cfg),
      align,
      effective_region_byte,
      fixed_pool,
      io_sched,
      write_queue: Rc::new(Mutex::new(())),
      fixed_read_cnt: Rc::new(Cell::new(0)),
      fixed_write_cnt: Rc::new(Cell::new(0)),
      direct_write_cnt: Rc::new(Cell::new(0)),
      corrupt_cnt: Rc::new(Cell::new(0)),
      state: Rc::new(RefCell::new(state)),
      batch_scratch: Rc::new(RefCell::new(None)),
    })
  }

  /// Returns the bound [`DatasetIdentity`] configured for this region cache, if any.
  #[must_use]
  pub fn dataset_id(&self) -> Option<DatasetIdentity> {
    self.cfg.dataset_id
  }

  /// Number of live indexed keys across valid regions.
  #[must_use]
  pub fn len(&self) -> usize {
    self.state.borrow().total_live_entries as usize
  }

  /// Returns `true` when no valid entries are indexed.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().total_live_entries == 0
  }

  /// Heap bytes currently allocated by the in-memory region index table.
  #[must_use]
  pub fn index_memory_bytes(&self) -> usize {
    self.state.borrow().index_memory_bytes()
  }

  /// Reports whether `key` has a live slot in a healthy region without issuing I/O.
  #[must_use]
  pub fn contains(&self, key: &[u8]) -> bool {
    let kh = KeyHash::from_bytes(key);
    let state = self.state.borrow();
    state.index.get(&kh).is_some_and(|&slot| {
      !state.region_li[slot.region_id()].quarantined && state.is_slot_live(slot)
    })
  }

  /// Marks `rid` quarantined so subsequent reads skip it and writes rotate away from it.
  pub(crate) fn quarantine_region(&self, rid: usize) {
    let mut state = self.state.borrow_mut();
    let active_id = state.active_id;
    if let Some(meta) = state.region_li.get_mut(rid) {
      meta.quarantined = true;
      if rid == active_id {
        state.active_tainted = true;
      }
    }
  }

  /// Returns `true` when every region in the cache has been quarantined.
  #[must_use]
  pub(crate) fn is_all_quarantined(&self) -> bool {
    self.state.borrow().is_all_quarantined()
  }

  /// Total live frame bytes currently indexed across valid regions.
  #[must_use]
  pub fn live_bytes(&self) -> u64 {
    self.state.borrow().total_live_bytes
  }

  /// Number of whole-region FIFO reclamations performed since `open`.
  #[must_use]
  pub fn evicted_region_cnt(&self) -> u64 {
    self.state.borrow().evicted_region_cnt
  }

  /// Total live entries evicted by region reclamation since `open`.
  #[must_use]
  pub fn evicted_entry_cnt(&self) -> u64 {
    self.state.borrow().evicted_entry_cnt
  }

  /// Total live entries preserved across region reclamation via hot-block reinsertion.
  #[must_use]
  pub fn reinserted_entry_cnt(&self) -> u64 {
    self.state.borrow().reinserted_entry_cnt
  }

  /// Total entry frame bytes preserved across region reclamation via hot-block reinsertion.
  #[must_use]
  pub fn reinserted_bytes(&self) -> u64 {
    self.state.borrow().reinserted_bytes
  }

  /// Number of regions truncated and quarantined during startup `Safe` recovery.
  #[must_use]
  pub fn recover_corrupt_region_cnt(&self) -> u64 {
    self.state.borrow().recover_corrupt_region_cnt
  }

  /// Total checksum/frame corruption detections observed during reads.
  #[must_use]
  pub fn corrupt_cnt(&self) -> u64 {
    self.corrupt_cnt.get()
  }

  /// Removes `key` from the in-memory region index and stages an on-disk tombstone if previously live
  /// or currently in-flight on the direct-write path.
  pub fn remove(&self, key: &[u8]) -> bool {
    if key.is_empty() || key.len() > MAX_KEY_LEN {
      return false;
    }
    let kh = KeyHash::from_bytes(key);
    let mut state = self.state.borrow_mut();
    if state.remove_live(kh) {
      state.stage_tombstone(
        key,
        self.align,
        self.effective_region_byte,
        self.cfg.write_buf_byte,
      );
      return true;
    }
    let mut inflight_hit = false;
    {
      let st = &mut *state;
      let region_li = &st.region_li;
      for inflight in st.inflight_direct.iter_mut() {
        if inflight.kh == kh && region_li[inflight.region_id].epoch == inflight.epoch {
          inflight.removed = true;
          inflight_hit = true;
        }
      }
    }
    if inflight_hit {
      return true;
    }
    let mut reinsert_hit = false;
    for inflight in state.reinsert_inflight.iter_mut() {
      if inflight.kh == kh && !inflight.removed {
        inflight.removed = true;
        reinsert_hit = true;
      }
    }
    if reinsert_hit {
      return true;
    }
    let mut unconfirmed_hit = false;
    loop {
      let pos = {
        let st = &*state;
        st.unconfirmed_direct
          .iter()
          .position(|&(uk, rid, uep)| uk == kh && st.region_li[rid].epoch == uep)
      };
      let Some(pos) = pos else {
        break;
      };
      state.unconfirmed_direct.swap_remove(pos);
      unconfirmed_hit = true;
    }
    if unconfirmed_hit {
      state.stage_tombstone(
        key,
        self.align,
        self.effective_region_byte,
        self.cfg.write_buf_byte,
      );
      return true;
    }
    false
  }

  /// Peak temporary buffer bytes allocated during startup recovery.
  #[must_use]
  pub fn last_recover_peak_bytes(&self) -> usize {
    self.state.borrow().last_recover_peak_bytes
  }

  /// Number of positional reads submitted through `FixedBufPool`.
  #[must_use]
  pub fn fixed_read_cnt(&self) -> u64 {
    self.fixed_read_cnt.get()
  }

  /// Number of positional writes submitted through `FixedBufPool`.
  #[must_use]
  pub fn fixed_write_cnt(&self) -> u64 {
    self.fixed_write_cnt.get()
  }

  /// Number of direct batch writes submitted without stage-buffer staging.
  #[must_use]
  pub fn direct_write_cnt(&self) -> u64 {
    self.direct_write_cnt.get()
  }

  /// Unflushed bytes currently staged in memory.
  #[must_use]
  pub fn buffered_bytes(&self) -> usize {
    let state = self.state.borrow();
    if state.dirty_stage {
      state.stage_buf.len()
    } else {
      0
    }
  }

  /// Returns `true` when staged writes or pending tombstones await disk flush.
  #[must_use]
  pub fn has_unflushed(&self) -> bool {
    let state = self.state.borrow();
    state.dirty_stage || !state.pending_tombstones.is_empty()
  }

  /// Flushes all staged entries and pending tombstones in the active region to disk.
  pub async fn flush(&self) -> DiskCacheResult<()> {
    let _guard = self.write_queue.lock().await;
    loop {
      {
        let s = self.state.borrow();
        if s.pending_tombstones.is_empty() && !s.dirty_stage && !s.active_tainted {
          return Ok(());
        }
      }
      self.drain_pending_tombstones_locked().await?;
      self.flush_stage_locked().await?;
      self.reclaim_if_tainted_locked().await?;
    }
  }

  /// Returns the number of region files currently holding open handles.
  #[must_use]
  pub fn open_handle_cnt(&self) -> usize {
    self
      .state
      .borrow()
      .region_li
      .iter()
      .filter(|meta| meta.file.is_some())
      .count()
  }

  /// Closes all resident region file handles without flushing buffered writes.
  pub(crate) async fn close_handles_only(&self) -> DiskCacheResult<()> {
    let files: Vec<Rc<File<D>>> = {
      let mut state = self.state.borrow_mut();
      state
        .region_li
        .iter_mut()
        .filter_map(|meta| meta.file.take())
        .collect()
    };
    let mut first_err: Option<DiskCacheErr> = None;
    for rc_file in files {
      if let Ok(file) = Rc::try_unwrap(rc_file)
        && let Err(err) = file.close().await.map_err(map_io)
        && first_err.is_none()
      {
        first_err = Some(err);
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Idempotently flushes pending writes and explicitly closes all resident region file handles.
  pub async fn close_handles(&self) -> DiskCacheResult<()> {
    if self.is_all_quarantined() {
      return self.close_handles_only().await;
    }
    let flush_res = self.flush().await;
    let close_res = self.close_handles_only().await;
    flush_res?;
    close_res
  }

  /// Flushes pending writes and releases resident file handles cleanly.
  pub async fn close(self) -> DiskCacheResult<()> {
    self.close_handles().await
  }

  /// Appends `(key, val)` to the staging write buffer, reclaiming/flushing when needed.
  pub async fn put(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    let _guard = self.write_queue.lock().await;
    self.drain_pending_tombstones_locked().await?;
    self.put_one_locked(key, val).await
  }

  /// Appends a batch of live `(key, val)` entries under a single lock acquisition,
  /// fetching each payload lazily inside `write_queue.lock()` only if still live.
  pub(crate) async fn put_batch_if_live(
    &self,
    keys: &[[u8; BLOCK_KEY_LEN]],
    out: &mut Vec<DiskCacheResult<bool>>,
    mut get_live_val: impl FnMut(usize, &[u8]) -> Option<CacheBytes>,
  ) -> DiskCacheResult<()> {
    struct RegionScratchGuard<'a> {
      slot: &'a RefCell<Option<RegionBatchScratch>>,
      scratch: RegionBatchScratch,
    }

    impl Drop for RegionScratchGuard<'_> {
      fn drop(&mut self) {
        self.scratch.reset_and_trim();
        if let Ok(mut slot) = self.slot.try_borrow_mut()
          && slot.is_none()
        {
          *slot = Some(take(&mut self.scratch));
        }
      }
    }

    out.clear();
    let _guard = self.write_queue.lock().await;
    if keys.is_empty() {
      self.drain_pending_tombstones_locked().await?;
      return Ok(());
    }
    out.reserve(keys.len());
    let mut scratch_guard = RegionScratchGuard {
      slot: &self.batch_scratch,
      scratch: self.batch_scratch.borrow_mut().take().unwrap_or_default(),
    };
    scratch_guard.scratch.reset_and_trim();

    let mut idx = 0_usize;
    while idx < keys.len() {
      self.drain_pending_tombstones_locked().await?;
      let direct_base_off = {
        let state = self.state.borrow();
        let active_id = state.active_id;
        let meta = &state.region_li[active_id];
        if state.stage_buf.is_empty()
          && !state.dirty_stage
          && !state.active_tainted
          && !meta.quarantined
          && !meta.recover_quarantined
          && meta.file.is_some()
        {
          Some(state.stage_base_off)
        } else {
          None
        }
      };
      let Some(base_off) = direct_base_off else {
        let raw_key = &keys[idx];
        match get_live_val(idx, raw_key) {
          Some(val) => match self.put_one_locked(raw_key, val.as_slice()).await {
            Ok(()) => out.push(Ok(true)),
            Err(err) => out.push(Err(err)),
          },
          None => out.push(Ok(false)),
        }
        idx += 1;
        continue;
      };

      scratch_guard.scratch.collected.clear();
      let mut payload_sum = 0_usize;
      let mut probe: Option<(usize, CacheBytes)> = None;
      let mut dead_idx: Option<usize> = None;
      let mut cursor_idx = idx;
      while let Some(raw_key) = keys.get(cursor_idx) {
        let raw_total = BATCH_HDR_LEN
          .checked_add(payload_sum)
          .and_then(|n| n.checked_add(BATCH_TAIL_LEN));
        if !scratch_guard.scratch.collected.is_empty()
          && raw_total.is_some_and(|raw| raw >= self.cfg.write_buf_byte)
        {
          break;
        }
        let Some(val) = get_live_val(cursor_idx, raw_key) else {
          dead_idx = Some(cursor_idx);
          break;
        };
        let candidate = ENTRY_HDR_LEN
          .checked_add(raw_key.len())
          .and_then(|n| n.checked_add(val.len()))
          .and_then(|frame_len| {
            payload_sum
              .checked_add(frame_len)
              .and_then(|sum| BATCH_HDR_LEN.checked_add(sum))
              .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
              .map(|raw| (frame_len, raw))
          });
        let Some((frame_len, raw)) = candidate else {
          probe = Some((cursor_idx, val));
          break;
        };
        let needed_aligned = round_up(raw, self.align);
        if base_off.saturating_add(needed_aligned as u64) > self.effective_region_byte {
          probe = Some((cursor_idx, val));
          break;
        }
        payload_sum += frame_len;
        scratch_guard.scratch.collected.push((cursor_idx, val));
        cursor_idx += 1;
      }

      let reached = !scratch_guard.scratch.collected.is_empty()
        && BATCH_HDR_LEN
          .checked_add(payload_sum)
          .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
          .is_some_and(|raw| raw >= self.cfg.write_buf_byte);
      if reached {
        let cnt = scratch_guard.scratch.collected.len();
        let res = if cnt == 1 {
          let (item_idx, ref val) = scratch_guard.scratch.collected[0];
          self
            .write_direct_single_locked(&keys[item_idx], val.as_slice())
            .await
        } else {
          let scratch = &mut scratch_guard.scratch;
          self
            .write_direct_batch_locked(
              keys,
              &scratch.collected,
              &mut scratch.guard_li,
              &mut scratch.hdr_li,
            )
            .await
        };
        scratch_guard.scratch.collected.clear();
        for _ in 0..cnt {
          out.push(match &res {
            Ok(()) => Ok(true),
            Err(err) => Err(err.clone_err()),
          });
        }
        idx = cursor_idx;
        continue;
      }

      for (item_idx, val) in scratch_guard.scratch.collected.drain(..) {
        let raw_key = &keys[item_idx];
        match self.put_one_locked(raw_key, val.as_slice()).await {
          Ok(()) => out.push(Ok(true)),
          Err(err) => out.push(Err(err)),
        }
      }
      idx = cursor_idx;
      if let Some((probe_idx, val)) = probe {
        let raw_key = &keys[probe_idx];
        match self.put_one_locked(raw_key, val.as_slice()).await {
          Ok(()) => out.push(Ok(true)),
          Err(err) => out.push(Err(err)),
        }
        idx = probe_idx + 1;
      } else if let Some(dead_idx) = dead_idx {
        out.push(Ok(false));
        idx = dead_idx + 1;
      }
    }
    Ok(())
  }

  /// Reads `key`, returning a zero-copy `Rc<[u8]>` on hit or `Ok(None)` on miss/corruption.
  pub async fn get_rc(&self, key: &[u8]) -> DiskCacheResult<Option<Rc<[u8]>>> {
    match self.get_rc_checked(key).await {
      Ok(val) => Ok(val),
      Err(DiskCacheErr::Corrupt) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Reads `key`, surfacing [`DiskCacheErr::Corrupt`] on checksum/frame corruption.
  pub async fn get_rc_checked(&self, key: &[u8]) -> DiskCacheResult<Option<Rc<[u8]>>> {
    self.get_rc_checked_with_rid(key).await.0
  }

  /// Reads `key` and returns the target region id alongside any outcome/error for fault quarantine.
  pub(crate) async fn get_rc_checked_with_rid(
    &self,
    key: &[u8],
  ) -> (DiskCacheResult<Option<Rc<[u8]>>>, Option<usize>) {
    let kh = KeyHash::from_bytes(key);
    let (slot, file, epoch) = {
      let state = self.state.borrow();
      let Some(&slot) = state.index.get(&kh) else {
        return (Ok(None), None);
      };
      let rid = slot.region_id();
      if state.region_li[rid].quarantined {
        return (Ok(None), None);
      }
      let cur_epoch = state.region_li[rid].epoch;
      if cur_epoch == 0 || (cur_epoch as u32) != slot.epoch_lo() {
        drop(state);
        self.state.borrow_mut().evict_stale_if_same(kh, slot);
        return (Ok(None), None);
      }
      let slot_off = u64::from(slot.off());
      if rid == state.active_id && slot_off >= state.stage_base_off {
        let rel = (slot_off - state.stage_base_off) as usize;
        let flen = slot.frame_len() as usize;
        if let Some(frame) = state.stage_buf.get(rel..rel + flen) {
          return match verify_entry_frame(frame, rid as u32, cur_epoch, key) {
            EntryVerify::Hit(val) => {
              let out = Rc::<[u8]>::from(val);
              drop(state);
              self
                .state
                .borrow_mut()
                .bump_hit_if_same(kh, slot, self.cfg.hot_hit_threshold);
              (Ok(Some(out)), Some(rid))
            }
            EntryVerify::KeyMismatch => (Ok(None), Some(rid)),
            EntryVerify::Corrupt => {
              drop(state);
              self
                .corrupt_cnt
                .set(self.corrupt_cnt.get().saturating_add(1));
              self.state.borrow_mut().remove_if_same(kh, slot);
              (Err(DiskCacheErr::Corrupt), Some(rid))
            }
          };
        }
      }
      let Some(file) = state.region_li[rid].file.as_ref().map(Rc::clone) else {
        return (Ok(None), None);
      };
      (slot, file, cur_epoch)
    };

    let rid = slot.region_id();
    let flen = slot.frame_len() as usize;
    let slot_off = u64::from(slot.off());
    let mask = (self.align - 1) as u64;
    let aligned_off = slot_off & !mask;
    let delta = (slot_off - aligned_off) as usize;
    let read_len = round_up(delta + flen, self.align);

    let _permit = self
      .io_sched
      .acquire(IoClass::LATENCY, IoOpKind::Read, read_len)
      .await;
    let (outcome, used_fixed) = io::read_and_verify_rc(
      &file,
      self.fixed_pool.as_ref(),
      io::ReadVerifyReq {
        read_off: aligned_off,
        read_len,
        delta,
        frame_len: flen,
        region_id: rid as u32,
        epoch,
        align: self.align,
      },
      key,
    )
    .await;
    if used_fixed {
      self.fixed_read_cnt.set(self.fixed_read_cnt.get() + 1);
    }
    let mut state = self.state.borrow_mut();
    let still_live = !state.region_li[rid].quarantined
      && state.is_slot_live(slot)
      && state.index.get(&kh).is_some_and(|cur| cur.same_entry(slot));
    if !still_live {
      return (Ok(None), None);
    }
    match outcome {
      io::ReadOutcome::Hit(val) => {
        state.bump_hit_if_same(kh, slot, self.cfg.hot_hit_threshold);
        (Ok(Some(val)), Some(rid))
      }
      io::ReadOutcome::KeyMismatch => (Ok(None), Some(rid)),
      io::ReadOutcome::Corrupt => {
        self
          .corrupt_cnt
          .set(self.corrupt_cnt.get().saturating_add(1));
        state.remove_if_same(kh, slot);
        (Err(DiskCacheErr::Corrupt), Some(rid))
      }
      io::ReadOutcome::IoErr(err) => (Err(map_io(err)), Some(rid)),
    }
  }
}
