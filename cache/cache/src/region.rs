//! Append-only fixed-size region cache with O(1) epoch reclamation, v2 aligned batch framing,
//! compact zero-heap-allocation index, and `hio_fs` acceleration.

use core::{
  cell::{Cell, RefCell},
  num::NonZeroU64,
};
use std::{collections::VecDeque, io::Error as StdIoError, rc::Rc};

use hio_fs::{
  DEFAULT_MAX_INFLIGHT_COST, File, FixedBufPool, IoClass, IoOpKind, IoSched, create_dir_all,
};
use hio_sync::Mutex;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};

use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryVerify, encode_entry_into,
  encode_tombstone_into, verify_entry_frame,
};

mod cfg;
mod index;
mod io;

pub use cfg::{DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg};
use index::{CacheState, KeyHash, MAX_FRAME_LEN, MAX_REGION_CNT, RegionMeta, Slot};

const MIN_REGION_CNT: usize = 2;
const DEFAULT_SCHED_COST: NonZeroU64 = match NonZeroU64::new(DEFAULT_MAX_INFLIGHT_COST) {
  Some(val) => val,
  None => NonZeroU64::MIN,
};

pub(crate) type KeyValRef<'a> = (&'a [u8], &'a [u8]);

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
    {
      return Err(DiskCacheErr::InvalidCfg);
    }
    create_dir_all(&*driver, &cfg.root).await.map_err(map_io)?;

    let io_sched = cfg
      .io_sched
      .clone()
      .unwrap_or_else(|| Rc::new(IoSched::new(DEFAULT_SCHED_COST)));
    let fixed_pool = injected_pool.or_else(|| {
      if cfg.fixed_buf_slots > 0 && driver.fixed_buf() {
        let block_size = round_up(cfg.fixed_buf_block_size.max(align), align);
        FixedBufPool::new(Rc::clone(&driver), cfg.fixed_buf_slots, block_size).ok()
      } else {
        None
      }
    });

    let direct_active = cfg.direct;
    let effective_region_byte = cfg.region_byte;
    let mut region_li = Vec::with_capacity(cfg.region_cnt);
    let mut replay_order = Vec::new();
    let mut max_gen = 0_u64;

    if cfg.recover_mode == RecoverMode::None {
      for _ in 0..cfg.region_cnt {
        region_li.push(RegionMeta {
          epoch: 0,
          write_off: align as u64,
          last_batch_crc: 0,
          live_bytes: 0,
          live_entries: 0,
          file: None,
        });
      }
    } else {
      for id in 0..cfg.region_cnt {
        let path = io::region_path(&cfg.root, id);
        let (epoch, file) = io::open_and_read_epoch(
          &driver,
          io::OpenEpochReq {
            path: &path,
            region_id: id as u32,
            align,
            region_byte: effective_region_byte,
            direct: direct_active,
            mode: cfg.recover_mode,
          },
        )
        .await?;
        if epoch > max_gen {
          max_gen = epoch;
        }
        if epoch > 0 {
          replay_order.push((epoch, id));
        }
        region_li.push(RegionMeta {
          epoch,
          write_off: align as u64,
          last_batch_crc: 0,
          live_bytes: 0,
          live_entries: 0,
          file,
        });
      }
    }

    replay_order.sort_by_key(|&(epoch, id)| (epoch, id));
    let mut state = CacheState {
      region_li,
      index: HashMap::new(),
      active_id: 0,
      next_gen: 1,
      total_live_bytes: 0,
      total_live_entries: 0,
      evicted_region_cnt: 0,
      evicted_entry_cnt: 0,
      last_recover_peak_bytes: 0,
      stage_base_off: align as u64,
      stage_buf: Vec::new(),
      stage_entry_cnt: 0,
      dirty_stage: false,
      flushing_stage: false,
      pending_tombstones: VecDeque::new(),
      direct_active,
    };
    let mut scan_ctx = io::ScanCtx {
      region_id: 0,
      epoch: 0,
      region_byte: effective_region_byte,
      window_byte: cfg.recover_window_byte.max(align),
      mode: cfg.recover_mode,
      align,
    };
    for &(epoch, id) in &replay_order {
      if let Some(file) = state.region_li[id].file.clone() {
        scan_ctx.region_id = id as u32;
        scan_ctx.epoch = epoch;
        let out = io::scan_region_into_index(&file, scan_ctx, &mut state).await?;
        state.last_recover_peak_bytes = state.last_recover_peak_bytes.max(out.peak_bytes);
        state.region_li[id].write_off = out.end_off;
        state.region_li[id].last_batch_crc = out.last_batch_crc;
        state.active_id = id;
      }
    }

    if max_gen == 0 {
      let file = io::init_region(
        &driver,
        io::InitRegionReq {
          root: &cfg.root,
          region_id: 0,
          epoch: 1,
          region_byte: effective_region_byte,
          direct: direct_active,
          align,
        },
      )
      .await?;
      state.region_li[0] = RegionMeta {
        epoch: 1,
        write_off: align as u64,
        last_batch_crc: 0,
        live_bytes: 0,
        live_entries: 0,
        file: Some(Rc::new(file)),
      };
      state.active_id = 0;
      state.next_gen = 2;
      state.stage_base_off = align as u64;
    } else {
      state.next_gen = max_gen.saturating_add(1);
      state.stage_base_off = state.region_li[state.active_id].write_off;
    }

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

  /// Removes `key` from the in-memory region index and stages an on-disk tombstone if previously live.
  pub fn remove(&self, key: &[u8]) -> bool {
    let kh = KeyHash::from_bytes(key);
    let mut state = self.state.borrow_mut();
    if !state.remove_live(kh) {
      return false;
    }
    state.stage_tombstone(key, self.align, self.effective_region_byte);
    true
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
      let s = self.state.borrow();
      if s.pending_tombstones.is_empty() && !s.dirty_stage {
        return Ok(());
      }
    }
  }

  /// Flushes pending writes and releases resident file handles cleanly.
  pub async fn close(self) -> DiskCacheResult<()> {
    self.flush().await?;
    let files: Vec<Rc<File<D>>> = {
      let mut state = self.state.borrow_mut();
      state
        .region_li
        .iter_mut()
        .filter_map(|meta| meta.file.take())
        .collect()
    };
    for rc_file in files {
      if let Ok(file) = Rc::try_unwrap(rc_file) {
        file.close().await.map_err(map_io)?;
      }
    }
    Ok(())
  }

  /// Appends `(key, val)` to the staging write buffer, reclaiming/flushing when needed.
  pub async fn put(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    let _guard = self.write_queue.lock().await;
    self.drain_pending_tombstones_locked().await?;
    self.put_one_locked(key, val).await
  }

  /// Appends a batch of `(key, val)` entries under a single lock acquisition, checking
  /// `is_live(idx, key)` synchronously before encoding each entry into `stage_buf` and `index`.
  pub(crate) async fn put_batch_if_live(
    &self,
    items: &[KeyValRef<'_>],
    mut is_live: impl FnMut(usize, &[u8]) -> bool,
  ) -> Vec<DiskCacheResult<bool>> {
    let _guard = self.write_queue.lock().await;
    if let Err(err) = self.drain_pending_tombstones_locked().await {
      let msg = err.to_string();
      return items
        .iter()
        .map(|_| Err(DiskCacheErr::Io(Box::new(StdIoError::other(msg.clone())))))
        .collect();
    }
    let mut out = Vec::with_capacity(items.len());
    for (idx, &(key, val)) in items.iter().enumerate() {
      if !is_live(idx, key) {
        out.push(Ok(false));
        continue;
      }
      match self.put_one_locked(key, val).await {
        Ok(()) => out.push(Ok(true)),
        Err(err) => out.push(Err(err)),
      }
    }
    out
  }

  async fn drain_pending_tombstones_locked(&self) -> DiskCacheResult<()> {
    loop {
      let Some(key) = self.state.borrow().pending_tombstones.front().cloned() else {
        return Ok(());
      };
      let Some(frame_len) = ENTRY_HDR_LEN.checked_add(key.len()) else {
        let _ = self.state.borrow_mut().pending_tombstones.pop_front();
        continue;
      };
      let need_reclaim = {
        let state = self.state.borrow();
        let cur_prefix = if state.stage_buf.is_empty() {
          BATCH_HDR_LEN
        } else {
          state.stage_buf.len()
        };
        let Some(raw_total) = cur_prefix
          .checked_add(frame_len)
          .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
        else {
          drop(state);
          let _ = self.state.borrow_mut().pending_tombstones.pop_front();
          continue;
        };
        let needed_aligned = round_up(raw_total, self.align);
        if state.stage_base_off.saturating_add(needed_aligned as u64) > self.effective_region_byte {
          let next_id = (state.active_id + 1) % self.cfg.region_cnt;
          Some((next_id, state.next_gen))
        } else {
          None
        }
      };
      if let Some((next_id, next_gen)) = need_reclaim {
        self.flush_stage_locked().await?;
        self.reclaim_region_locked(next_id, next_gen).await?;
      }
      let mut state = self.state.borrow_mut();
      let Some(key) = state.pending_tombstones.pop_front() else {
        return Ok(());
      };
      let active_id = state.active_id;
      let epoch = state.region_li[active_id].epoch;
      if state.stage_buf.is_empty() {
        state.stage_buf.resize(BATCH_HDR_LEN, 0);
      }
      if encode_tombstone_into(active_id as u32, epoch, &key, &mut state.stage_buf).is_some() {
        state.dirty_stage = true;
        state.stage_entry_cnt = state.stage_entry_cnt.saturating_add(1);
      }
    }
  }

  async fn put_one_locked(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    let frame_len = ENTRY_HDR_LEN
      .checked_add(key.len())
      .and_then(|n| n.checked_add(val.len()))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    if frame_len > MAX_FRAME_LEN {
      return Err(DiskCacheErr::EntryTooLarge);
    }
    let min_batch_raw = BATCH_HDR_LEN
      .checked_add(frame_len)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    let min_batch_aligned = round_up(min_batch_raw, self.align);
    if (self.align as u64).saturating_add(min_batch_aligned as u64) > self.effective_region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }

    let need_reclaim = {
      let state = self.state.borrow();
      let cur_prefix = if state.stage_buf.is_empty() {
        BATCH_HDR_LEN
      } else {
        state.stage_buf.len()
      };
      let needed_aligned = round_up(cur_prefix + frame_len + BATCH_TAIL_LEN, self.align);
      if state.stage_base_off.saturating_add(needed_aligned as u64) > self.effective_region_byte {
        let next_id = (state.active_id + 1) % self.cfg.region_cnt;
        Some((next_id, state.next_gen))
      } else {
        None
      }
    };

    if let Some((next_id, next_gen)) = need_reclaim {
      self.flush_stage_locked().await?;
      self.reclaim_region_locked(next_id, next_gen).await?;
    }

    let should_flush = {
      let mut state = self.state.borrow_mut();
      let active_id = state.active_id;
      let epoch = state.region_li[active_id].epoch;
      if state.stage_buf.is_empty() {
        state.stage_buf.resize(BATCH_HDR_LEN, 0);
      }
      let off = state.stage_base_off + state.stage_buf.len() as u64;
      let off_u32 = u32::try_from(off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let actual_len = encode_entry_into(active_id as u32, epoch, key, val, &mut state.stage_buf)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      let new_slot = Slot::new(off_u32, actual_len, active_id as u32, epoch)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      state.dirty_stage = true;
      state.stage_entry_cnt = state.stage_entry_cnt.saturating_add(1);
      state.insert_slot(KeyHash::from_bytes(key), new_slot);
      state.stage_buf.len() + BATCH_TAIL_LEN >= self.cfg.write_buf_byte
    };

    if should_flush {
      self.flush_stage_locked().await?;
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
    let kh = KeyHash::from_bytes(key);
    let (slot, file, epoch) = {
      let state = self.state.borrow();
      let Some(&slot) = state.index.get(&kh) else {
        return Ok(None);
      };
      let rid = slot.region_id();
      let cur_epoch = state.region_li[rid].epoch;
      if cur_epoch != u64::from(slot.epoch()) {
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
    let val = match outcome {
      io::ReadOutcome::Hit(val) => val,
      io::ReadOutcome::KeyMismatch => return Ok(None),
      io::ReadOutcome::Corrupt => {
        self
          .corrupt_cnt
          .set(self.corrupt_cnt.get().saturating_add(1));
        self.state.borrow_mut().remove_if_same(kh, slot);
        return Err(DiskCacheErr::Corrupt);
      }
      io::ReadOutcome::IoErr => {
        self.state.borrow_mut().remove_if_same(kh, slot);
        return Ok(None);
      }
    };
    let still_live = {
      let state = self.state.borrow();
      state.is_slot_live(slot)
        && state.index.get(&kh).is_some_and(|cur| {
          cur.region_id() == slot.region_id()
            && cur.epoch() == slot.epoch()
            && cur.off() == slot.off()
        })
    };
    if !still_live {
      return Ok(None);
    }
    Ok(Some(val))
  }

  /// Reads `key`, returning owned `Vec<u8>` on hit or `Ok(None)` on miss/corruption.
  pub async fn get(&self, key: &[u8]) -> DiskCacheResult<Option<Vec<u8>>> {
    Ok(self.get_rc(key).await?.map(|rc| rc.as_ref().to_vec()))
  }

  async fn flush_stage_locked(&self) -> DiskCacheResult<()> {
    struct FlushFlagGuard<'a, D: FsExtDriver>(&'a RefCell<CacheState<D>>);
    impl<D: FsExtDriver> Drop for FlushFlagGuard<'_, D> {
      fn drop(&mut self) {
        self.0.borrow_mut().flushing_stage = false;
      }
    }

    let (file, base_off, write_len, batch, active_id, epoch) = {
      let mut state = self.state.borrow_mut();
      if !state.dirty_stage || state.stage_entry_cnt == 0 {
        return Ok(());
      }
      let active_id = state.active_id;
      let Some(file) = state.region_li[active_id].file.as_ref().map(Rc::clone) else {
        return Ok(());
      };
      let epoch = state.region_li[active_id].epoch;
      let prev_batch_crc = state.region_li[active_id].last_batch_crc;
      let write_len = round_up(state.stage_buf.len() + BATCH_TAIL_LEN, self.align);
      let batch = io::prepare_batch_write_buf(
        self.fixed_pool.as_ref(),
        &state.stage_buf,
        io::BatchWriteReq {
          region_id: active_id as u32,
          epoch,
          prev_batch_crc,
          entry_cnt: state.stage_entry_cnt,
          write_len,
        },
      )?;
      state.flushing_stage = true;
      (
        file,
        state.stage_base_off,
        write_len,
        batch,
        active_id,
        epoch,
      )
    };
    let _flush_guard = FlushFlagGuard(&self.state);

    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    io::submit_prepared_write(&file, base_off, batch.write).await?;
    if batch.used_fixed {
      self.fixed_write_cnt.set(self.fixed_write_cnt.get() + 1);
    }

    let mut state = self.state.borrow_mut();
    if state.active_id == active_id && state.region_li[active_id].epoch == epoch {
      state.stage_buf.clear();
      state.stage_entry_cnt = 0;
      state.stage_base_off = state.stage_base_off.saturating_add(write_len as u64);
      state.region_li[active_id].write_off = state.stage_base_off;
      state.region_li[active_id].last_batch_crc = batch.batch_crc;
      state.dirty_stage = false;
    }
    Ok(())
  }

  async fn reclaim_region_locked(&self, region_id: usize, new_gen: u64) -> DiskCacheResult<()> {
    if new_gen > u64::from(u32::MAX) {
      return Err(DiskCacheErr::InvalidCfg);
    }
    let direct_req = self.state.borrow().direct_active;
    let file = io::init_region(
      &self.driver,
      io::InitRegionReq {
        root: &self.cfg.root,
        region_id: region_id as u32,
        epoch: new_gen,
        region_byte: self.effective_region_byte,
        direct: direct_req,
        align: self.align,
      },
    )
    .await?;

    let mut state = self.state.borrow_mut();
    state.next_gen = new_gen.saturating_add(1);
    let old_epoch = state.region_li[region_id].epoch;
    if old_epoch > 0 {
      let evicted_bytes = state.region_li[region_id].live_bytes;
      let evicted_cnt = state.region_li[region_id].live_entries;
      state.total_live_bytes = state.total_live_bytes.saturating_sub(evicted_bytes);
      state.total_live_entries = state.total_live_entries.saturating_sub(evicted_cnt);
      state.evicted_entry_cnt = state.evicted_entry_cnt.saturating_add(evicted_cnt);
      state.evicted_region_cnt = state.evicted_region_cnt.saturating_add(1);
    }
    state.active_id = region_id;
    state.region_li[region_id] = RegionMeta {
      epoch: new_gen,
      write_off: self.align as u64,
      last_batch_crc: 0,
      live_bytes: 0,
      live_entries: 0,
      file: Some(Rc::new(file)),
    };
    state.compact_if_oversized();
    state.stage_base_off = self.align as u64;
    state.stage_buf.clear();
    state.stage_entry_cnt = 0;
    state.dirty_stage = false;
    Ok(())
  }
}
