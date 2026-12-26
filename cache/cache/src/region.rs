//! Append-only fixed-size region cache with O(1) epoch reclamation, v3 aligned batch framing,
//! compact zero-heap-allocation index, and `hio_fs` acceleration.

use core::{
  cell::{Cell, RefCell},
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
  format::{EntryVerify, MAX_KEY_LEN, verify_entry_frame},
  key::BLOCK_KEY_LEN,
};

mod cfg;
mod index;
mod io;
mod recover;
mod write;

pub use cfg::{DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg};
use index::{CacheState, KeyHash, MAX_REGION_CNT};

const MIN_REGION_CNT: usize = 2;
const DEFAULT_SCHED_COST: NonZeroU64 = match NonZeroU64::new(DEFAULT_MAX_INFLIGHT_COST) {
  Some(val) => val,
  None => NonZeroU64::MIN,
};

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
  corrupt_cnt: Rc<Cell<u64>>,
  state: Rc<RefCell<CacheState<D>>>,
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
      corrupt_cnt: Rc::clone(&self.corrupt_cnt),
      state: Rc::clone(&self.state),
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
    let align = hio_buf::io_align().max(4096);
    if cfg.region_cnt < MIN_REGION_CNT
      || cfg.region_cnt > MAX_REGION_CNT
      || cfg.region_byte < (align as u64).saturating_mul(2)
      || cfg.region_byte > u64::from(u32::MAX)
      || !cfg.region_byte.is_multiple_of(align as u64)
      || (cfg.write_buf_byte as u64) > cfg.region_byte - align as u64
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
      corrupt_cnt: Rc::new(Cell::new(0)),
      state: Rc::new(RefCell::new(state)),
    })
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

  /// Reports whether `key` has a live slot in the index without issuing I/O.
  #[must_use]
  pub fn contains(&self, key: &[u8]) -> bool {
    let kh = KeyHash::from_bytes(key);
    let state = self.state.borrow();
    state
      .index
      .get(&kh)
      .is_some_and(|&slot| state.is_slot_live(slot))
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
    let match_inflight = state
      .inflight_direct
      .as_ref()
      .is_some_and(|d| d.kh == kh && state.region_li[d.region_id].epoch == d.epoch);
    if match_inflight {
      if let Some(inflight) = state.inflight_direct.as_mut() {
        inflight.removed = true;
      }
      return true;
    }
    if let Some((uk, rid, uep)) = state.unconfirmed_direct
      && uk == kh
      && state.region_li[rid].epoch == uep
    {
      state.unconfirmed_direct = None;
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

  /// Whether `O_DIRECT` / unbuffered transfers remain active on region files.
  #[must_use]
  pub fn is_direct(&self) -> bool {
    self.state.borrow().direct_active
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

  /// Shared I/O scheduler used for foreground reads and background flushes.
  #[must_use]
  pub fn io_sched(&self) -> &Rc<IoSched> {
    &self.io_sched
  }

  /// Flushes all staged entries and pending tombstones in the active region to disk.
  pub async fn flush(&self) -> DiskCacheResult<()> {
    let _guard = self.write_queue.lock().await;
    loop {
      self.drain_pending_tombstones_locked().await?;
      self.flush_stage_locked().await?;
      self.reclaim_if_tainted_locked().await?;
      let s = self.state.borrow();
      if s.pending_tombstones.is_empty() && !s.dirty_stage && !s.active_tainted {
        return Ok(());
      }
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
    mut get_live_val: impl FnMut(usize, &[u8]) -> Option<CacheBytes>,
  ) -> DiskCacheResult<Vec<DiskCacheResult<bool>>> {
    let _guard = self.write_queue.lock().await;
    self.drain_pending_tombstones_locked().await?;
    let mut out = Vec::with_capacity(keys.len());
    for (idx, raw_key) in keys.iter().enumerate() {
      let Some(val) = get_live_val(idx, raw_key) else {
        out.push(Ok(false));
        continue;
      };
      match self.put_one_locked(raw_key, val.as_slice()).await {
        Ok(()) => out.push(Ok(true)),
        Err(err) => out.push(Err(err)),
      }
    }
    Ok(out)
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
    let kh = KeyHash::from_bytes(key);
    let (slot, file, epoch) = {
      let state = self.state.borrow();
      let Some(&slot) = state.index.get(&kh) else {
        return Ok(None);
      };
      let rid = slot.region_id();
      let cur_epoch = state.region_li[rid].epoch;
      if cur_epoch == 0 || (cur_epoch as u32) != slot.epoch_lo() {
        drop(state);
        self.state.borrow_mut().evict_stale_if_same(kh, slot);
        return Ok(None);
      }
      let slot_off = u64::from(slot.off());
      if rid == state.active_id && slot_off >= state.stage_base_off {
        let rel = (slot_off - state.stage_base_off) as usize;
        let flen = slot.frame_len() as usize;
        if let Some(frame) = state.stage_buf.get(rel..rel + flen) {
          return match verify_entry_frame(frame, rid as u32, cur_epoch, key) {
            EntryVerify::Hit(val) => Ok(Some(Rc::<[u8]>::from(val))),
            EntryVerify::KeyMismatch => Ok(None),
            EntryVerify::Corrupt => {
              drop(state);
              self
                .corrupt_cnt
                .set(self.corrupt_cnt.get().saturating_add(1));
              self.state.borrow_mut().remove_if_same(kh, slot);
              Err(DiskCacheErr::Corrupt)
            }
          };
        }
      }
      let Some(file) = state.region_li[rid].file.as_ref().map(Rc::clone) else {
        return Ok(None);
      };
      (slot, file, cur_epoch)
    };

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
        region_id: slot.region_id() as u32,
        epoch,
        align: self.align,
      },
      key,
    )
    .await;
    if used_fixed {
      self.fixed_read_cnt.set(self.fixed_read_cnt.get() + 1);
    }
    let still_live = {
      let state = self.state.borrow();
      state.is_slot_live(slot)
        && state.index.get(&kh).is_some_and(|cur| {
          cur.region_id() == slot.region_id()
            && cur.epoch_lo() == slot.epoch_lo()
            && cur.off() == slot.off()
        })
    };
    if !still_live {
      return Ok(None);
    }
    match outcome {
      io::ReadOutcome::Hit(val) => Ok(Some(val)),
      io::ReadOutcome::KeyMismatch => Ok(None),
      io::ReadOutcome::Corrupt => {
        self
          .corrupt_cnt
          .set(self.corrupt_cnt.get().saturating_add(1));
        self.state.borrow_mut().remove_if_same(kh, slot);
        Err(DiskCacheErr::Corrupt)
      }
      io::ReadOutcome::IoErr(err) => Err(map_io(err)),
    }
  }
}
