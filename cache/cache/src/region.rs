//! Append-only fixed-size region cache with FIFO reclamation and `hio_fs` acceleration.

use core::{
  cell::{Cell, RefCell},
  mem::take,
  num::NonZeroU64,
};
use std::{io::Error as StdIoError, rc::Rc};

use hio_buf::io_align;
use hio_fs::{
  DEFAULT_MAX_INFLIGHT_COST, File, FixedBufPool, IoClass, IoOpKind, IoSched, create_dir_all,
};
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};

use crate::format::{ENTRY_HDR_LEN, REGION_HDR_LEN, crc32, decode_entry_hdr, encode_entry_into};

mod cfg;
mod io;
mod queue;

pub use cfg::{DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg};

const MIN_REGION_CNT: usize = 2;
const MIN_REGION_BYTE: u64 = 4096;
const DEFAULT_SCHED_COST: NonZeroU64 = match NonZeroU64::new(DEFAULT_MAX_INFLIGHT_COST) {
  Some(val) => val,
  None => NonZeroU64::MIN,
};

#[derive(Clone, Copy)]
struct Slot {
  region_id: u32,
  epoch: u64,
  off: u64,
  frame_len: u32,
  val_len: u32,
}

struct RegionMeta<D: FsExtDriver> {
  epoch: u64,
  write_off: u64,
  file: Option<Rc<File<D>>>,
  keys: Vec<Rc<[u8]>>,
}

struct CacheState<D: FsExtDriver> {
  region_li: Vec<RegionMeta<D>>,
  index: HashMap<Rc<[u8]>, Slot>,
  active_id: usize,
  next_gen: u64,
  live_bytes: u64,
  evicted_region_cnt: u64,
  evicted_entry_cnt: u64,
  last_recover_peak_bytes: usize,
  last_reclaim_touched_keys: usize,
  stage_base_off: u64,
  stage_buf: Vec<u8>,
  dirty_stage: bool,
  direct_active: bool,
}

/// Single-threaded append-only region cache with resident handles, single-read
/// indexed lookups, per-region reverse-index reclamation, and `IoSched` prioritization.
pub struct RegionCache<D: FsExtDriver> {
  driver: Rc<D>,
  cfg: Rc<RegionCfg>,
  align: usize,
  effective_region_byte: u64,
  fixed_pool: Option<FixedBufPool<D>>,
  io_sched: Rc<IoSched>,
  write_queue: Rc<queue::WriteQueue>,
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
    if cfg.region_cnt < MIN_REGION_CNT || cfg.region_byte < MIN_REGION_BYTE {
      return Err(DiskCacheErr::InvalidCfg);
    }
    create_dir_all(&*driver, &cfg.root).await.map_err(map_io)?;

    let io_sched = cfg
      .io_sched
      .clone()
      .unwrap_or_else(|| Rc::new(IoSched::new(DEFAULT_SCHED_COST)));
    let align = io_align().max(4096);
    let fixed_pool = injected_pool.or_else(|| {
      if cfg.fixed_buf_slots > 0 && driver.fixed_buf() {
        let block_size = round_up(cfg.fixed_buf_block_size.max(align), align);
        FixedBufPool::new(Rc::clone(&driver), cfg.fixed_buf_slots, block_size).ok()
      } else {
        None
      }
    });

    let mut region_li = Vec::with_capacity(cfg.region_cnt);
    let mut replay_order = Vec::new();
    let mut max_gen = 0_u64;
    let direct_active = cfg.direct;
    if direct_active && cfg.region_byte < align as u64 {
      return Err(DiskCacheErr::InvalidCfg);
    }

    if cfg.recover_mode == RecoverMode::None {
      for _ in 0..cfg.region_cnt {
        region_li.push(RegionMeta {
          epoch: 0,
          write_off: REGION_HDR_LEN as u64,
          file: None,
          keys: Vec::new(),
        });
      }
    } else {
      for id in 0..cfg.region_cnt {
        let path = io::region_path(&cfg.root, id);
        let (epoch, file) =
          io::open_and_read_epoch(&driver, &path, direct_active, cfg.recover_mode).await?;
        if epoch > max_gen {
          max_gen = epoch;
        }
        if epoch > 0 {
          replay_order.push((epoch, id));
        }
        region_li.push(RegionMeta {
          epoch,
          write_off: REGION_HDR_LEN as u64,
          file,
          keys: Vec::new(),
        });
      }
    }

    let effective_region_byte = if direct_active {
      cfg.region_byte - (cfg.region_byte % align as u64)
    } else {
      cfg.region_byte
    };
    if effective_region_byte < MIN_REGION_BYTE {
      return Err(DiskCacheErr::InvalidCfg);
    }

    replay_order.sort_by_key(|&(epoch, id)| (epoch, id));
    let mut index = HashMap::new();
    let mut active_id = 0_usize;
    let mut peak_recover_bytes = 0_usize;
    let mut scan_ctx = io::ScanCtx {
      region_id: 0,
      epoch: 0,
      region_byte: effective_region_byte,
      window_byte: cfg.recover_window_byte.max(align),
      mode: cfg.recover_mode,
      direct: direct_active,
      align,
    };
    for &(epoch, id) in &replay_order {
      if let Some(file) = region_li[id].file.clone() {
        scan_ctx.region_id = id as u32;
        scan_ctx.epoch = epoch;
        let (end_off, peak) =
          io::scan_region_into_index(&file, scan_ctx, &mut index, &mut region_li[id].keys).await?;
        peak_recover_bytes = peak_recover_bytes.max(peak);
        region_li[id].write_off = end_off;
        active_id = id;
      }
    }

    let (next_gen, stage_base_off, stage_buf) = if max_gen == 0 {
      let path = io::region_path(&cfg.root, 0);
      let (file, hdr_stage) = io::init_region(&driver, &path, 1, direct_active, align).await?;
      region_li[0] = RegionMeta {
        epoch: 1,
        write_off: REGION_HDR_LEN as u64,
        file: Some(Rc::new(file)),
        keys: Vec::new(),
      };
      active_id = 0;
      let base = if direct_active {
        0
      } else {
        REGION_HDR_LEN as u64
      };
      (2, base, hdr_stage)
    } else {
      let active_off = region_li[active_id].write_off;
      let (base, stage) = if direct_active {
        let tail = (active_off % align as u64) as usize;
        if tail > 0 {
          let base = active_off - tail as u64;
          let file = region_li[active_id]
            .file
            .as_ref()
            .ok_or(DiskCacheErr::Corrupt)?;
          let sector_buf = io::load_tail_sector(file, base, tail, align).await?;
          (base, sector_buf)
        } else {
          (active_off, Vec::new())
        }
      } else {
        (active_off, Vec::new())
      };
      (max_gen.saturating_add(1), base, stage)
    };

    let live_bytes = index
      .values()
      .filter(|slot| region_li[slot.region_id as usize].epoch == slot.epoch)
      .map(|slot| u64::from(slot.val_len))
      .sum();

    Ok(Self {
      driver,
      cfg: Rc::new(cfg),
      align,
      effective_region_byte,
      fixed_pool,
      io_sched,
      write_queue: Rc::new(queue::WriteQueue::new()),
      fixed_read_cnt: Rc::new(Cell::new(0)),
      fixed_write_cnt: Rc::new(Cell::new(0)),
      corrupt_cnt: Rc::new(Cell::new(0)),
      state: Rc::new(RefCell::new(CacheState {
        region_li,
        index,
        active_id,
        next_gen,
        live_bytes,
        evicted_region_cnt: 0,
        evicted_entry_cnt: 0,
        last_recover_peak_bytes: peak_recover_bytes,
        last_reclaim_touched_keys: 0,
        stage_base_off,
        stage_buf,
        dirty_stage: false,
        direct_active,
      })),
    })
  }

  /// Number of live indexed keys across valid regions.
  #[must_use]
  pub fn len(&self) -> usize {
    self.state.borrow().index.len()
  }

  /// Returns `true` when no valid entries are indexed.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().index.is_empty()
  }

  /// Reports whether `key` has a live slot in the index without issuing I/O.
  #[must_use]
  pub fn contains(&self, key: &[u8]) -> bool {
    let state = self.state.borrow();
    state
      .index
      .get(key)
      .is_some_and(|slot| state.region_li[slot.region_id as usize].epoch == slot.epoch)
  }

  /// Total live payload bytes currently indexed across valid regions.
  #[must_use]
  pub fn live_bytes(&self) -> u64 {
    self.state.borrow().live_bytes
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

  /// Removes `key` from the in-memory region index immediately, returning `true` if live.
  pub fn remove(&self, key: &[u8]) -> bool {
    let mut state = self.state.borrow_mut();
    let Some(removed) = state.index.remove(key) else {
      return false;
    };
    if state.region_li[removed.region_id as usize].epoch == removed.epoch {
      state.live_bytes = state.live_bytes.saturating_sub(u64::from(removed.val_len));
      true
    } else {
      false
    }
  }

  /// Peak temporary buffer bytes allocated during startup recovery.
  #[must_use]
  pub fn last_recover_peak_bytes(&self) -> usize {
    self.state.borrow().last_recover_peak_bytes
  }

  /// Number of reverse-index keys visited during the most recent region reclamation.
  #[must_use]
  pub fn last_reclaim_touched_keys(&self) -> usize {
    self.state.borrow().last_reclaim_touched_keys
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

  /// Flushes all staged bytes in the active region to disk via `IoSched::BACKGROUND`.
  pub async fn flush(&self) -> DiskCacheResult<()> {
    let _guard = self.write_queue.acquire().await;
    self.flush_stage_locked().await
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
    let frame_len = ENTRY_HDR_LEN
      .checked_add(key.len())
      .and_then(|n| n.checked_add(val.len()))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    if (REGION_HDR_LEN as u64).saturating_add(frame_len as u64) > self.effective_region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }

    let _guard = self.write_queue.acquire().await;
    let need_reclaim = {
      let state = self.state.borrow();
      let cur_off = state.stage_base_off + state.stage_buf.len() as u64;
      if cur_off.saturating_add(frame_len as u64) > self.effective_region_byte {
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
      let off = state.stage_base_off + state.stage_buf.len() as u64;
      let actual_len =
        encode_entry_into(key, val, &mut state.stage_buf).ok_or(DiskCacheErr::EntryTooLarge)?;
      state.dirty_stage = true;
      state.region_li[active_id].write_off = off.saturating_add(actual_len as u64);
      let val_len = u32::try_from(val.len()).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let key_rc: Rc<[u8]> = Rc::from(key);
      state.region_li[active_id].keys.push(Rc::clone(&key_rc));
      if let Some(prev) = state.index.insert(
        key_rc,
        Slot {
          region_id: active_id as u32,
          epoch,
          off,
          frame_len: actual_len as u32,
          val_len,
        },
      ) && state.region_li[prev.region_id as usize].epoch == prev.epoch
      {
        state.live_bytes = state.live_bytes.saturating_sub(u64::from(prev.val_len));
      }
      state.live_bytes = state.live_bytes.saturating_add(u64::from(val_len));
      state.stage_buf.len() >= self.cfg.write_buf_byte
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
    let (slot, file, direct_active) = {
      let state = self.state.borrow();
      let Some(&slot) = state.index.get(key) else {
        return Ok(None);
      };
      let rid = slot.region_id as usize;
      if state.region_li[rid].epoch != slot.epoch {
        drop(state);
        self.state.borrow_mut().index.remove(key);
        return Ok(None);
      }
      if rid == state.active_id && slot.off >= state.stage_base_off {
        let rel = (slot.off - state.stage_base_off) as usize;
        let flen = slot.frame_len as usize;
        if let Some(frame) = state.stage_buf.get(rel..rel + flen) {
          return match decode_verified_val(frame, key) {
            Some(val) => Ok(Some(Rc::<[u8]>::from(val))),
            None => {
              drop(state);
              self
                .corrupt_cnt
                .set(self.corrupt_cnt.get().saturating_add(1));
              self.invalidate_if_same(key, slot);
              Err(DiskCacheErr::Corrupt)
            }
          };
        }
      }
      let Some(file) = state.region_li[rid].file.as_ref().map(Rc::clone) else {
        return Ok(None);
      };
      (slot, file, state.direct_active)
    };

    let flen = slot.frame_len as usize;
    let (read_off, read_len, delta) = if direct_active {
      let mask = (self.align - 1) as u64;
      let aligned_off = slot.off & !mask;
      let delta = (slot.off - aligned_off) as usize;
      (aligned_off, round_up(delta + flen, self.align), delta)
    } else {
      (slot.off, flen, 0)
    };

    let _permit = self
      .io_sched
      .acquire(IoClass::LATENCY, IoOpKind::Read, read_len)
      .await;
    let (outcome, used_fixed) = io::read_and_verify_rc(
      &file,
      self.fixed_pool.as_ref(),
      io::ReadVerifyReq {
        read_off,
        read_len,
        delta,
        frame_len: flen,
        direct: direct_active,
      },
      key,
    )
    .await;
    if used_fixed {
      self.fixed_read_cnt.set(self.fixed_read_cnt.get() + 1);
    }
    let val = match outcome {
      io::ReadOutcome::Hit(val) => val,
      io::ReadOutcome::Corrupt => {
        self
          .corrupt_cnt
          .set(self.corrupt_cnt.get().saturating_add(1));
        self.invalidate_if_same(key, slot);
        return Err(DiskCacheErr::Corrupt);
      }
      io::ReadOutcome::IoErr => {
        self.invalidate_if_same(key, slot);
        return Ok(None);
      }
    };
    let still_live = {
      let state = self.state.borrow();
      state.region_li[slot.region_id as usize].epoch == slot.epoch
        && state.index.get(key).is_some_and(|cur| {
          cur.region_id == slot.region_id && cur.epoch == slot.epoch && cur.off == slot.off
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

  fn invalidate_if_same(&self, key: &[u8], expected: Slot) {
    let mut state = self.state.borrow_mut();
    if let Some(cur) = state.index.get(key)
      && cur.region_id == expected.region_id
      && cur.epoch == expected.epoch
      && cur.off == expected.off
      && let Some(removed) = state.index.remove(key)
      && state.region_li[removed.region_id as usize].epoch == removed.epoch
    {
      state.live_bytes = state.live_bytes.saturating_sub(u64::from(removed.val_len));
    }
  }

  async fn flush_stage_locked(&self) -> DiskCacheResult<()> {
    let (
      file,
      base_off,
      logical_len,
      write_len,
      prepared,
      used_fixed,
      active_id,
      epoch,
      direct_active,
    ) = {
      let state = self.state.borrow();
      if !state.dirty_stage || state.stage_buf.is_empty() {
        return Ok(());
      }
      let active_id = state.active_id;
      let Some(file) = state.region_li[active_id].file.as_ref().map(Rc::clone) else {
        return Ok(());
      };
      let epoch = state.region_li[active_id].epoch;
      let logical_len = state.stage_buf.len();
      let write_len = if state.direct_active {
        round_up(logical_len, self.align)
      } else {
        logical_len
      };
      let (prepared, used_fixed) = io::prepare_write_buf(
        self.fixed_pool.as_ref(),
        &state.stage_buf,
        write_len,
        state.direct_active,
      );
      (
        file,
        state.stage_base_off,
        logical_len,
        write_len,
        prepared,
        used_fixed,
        active_id,
        epoch,
        state.direct_active,
      )
    };

    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    io::submit_prepared_write(&file, base_off, prepared).await?;
    if used_fixed {
      self.fixed_write_cnt.set(self.fixed_write_cnt.get() + 1);
    }

    let mut state = self.state.borrow_mut();
    if state.active_id == active_id && state.region_li[active_id].epoch == epoch {
      if direct_active {
        let consumed = (logical_len / self.align) * self.align;
        if consumed > 0 {
          state.stage_buf.drain(..consumed);
          state.stage_base_off = state.stage_base_off.saturating_add(consumed as u64);
        }
      } else {
        state.stage_buf.drain(..logical_len);
        state.stage_base_off = state.stage_base_off.saturating_add(logical_len as u64);
      }
      state.dirty_stage = false;
    }
    Ok(())
  }

  async fn reclaim_region_locked(&self, region_id: usize, new_gen: u64) -> DiskCacheResult<()> {
    let direct_req = self.state.borrow().direct_active;
    let path = io::region_path(&self.cfg.root, region_id);
    let (file, hdr_stage) =
      io::init_region(&self.driver, &path, new_gen, direct_req, self.align).await?;

    let mut state = self.state.borrow_mut();
    state.next_gen = new_gen.saturating_add(1);
    let old_epoch = state.region_li[region_id].epoch;
    let old_keys = take(&mut state.region_li[region_id].keys);
    state.last_reclaim_touched_keys = old_keys.len();
    if old_epoch > 0 {
      for key in old_keys {
        let is_stale = state
          .index
          .get(key.as_ref())
          .is_some_and(|slot| slot.region_id as usize == region_id && slot.epoch == old_epoch);
        if is_stale && let Some(removed) = state.index.remove(key.as_ref()) {
          state.live_bytes = state.live_bytes.saturating_sub(u64::from(removed.val_len));
          state.evicted_entry_cnt = state.evicted_entry_cnt.saturating_add(1);
        }
      }
      state.evicted_region_cnt = state.evicted_region_cnt.saturating_add(1);
    }
    state.active_id = region_id;
    state.region_li[region_id] = RegionMeta {
      epoch: new_gen,
      write_off: REGION_HDR_LEN as u64,
      file: Some(Rc::new(file)),
      keys: Vec::new(),
    };
    state.stage_base_off = if state.direct_active {
      0
    } else {
      REGION_HDR_LEN as u64
    };
    state.stage_buf = hdr_stage;
    state.dirty_stage = false;
    Ok(())
  }
}

#[inline]
fn decode_verified_val<'a>(frame: &'a [u8], expected_key: &[u8]) -> Option<&'a [u8]> {
  if frame.len() < ENTRY_HDR_LEN {
    return None;
  }
  let hdr = decode_entry_hdr(&frame[..ENTRY_HDR_LEN])?;
  let k_len = hdr.key_len as usize;
  let v_len = hdr.val_len as usize;
  let total = ENTRY_HDR_LEN.checked_add(k_len)?.checked_add(v_len)?;
  if frame.len() != total {
    return None;
  }
  let k_end = ENTRY_HDR_LEN + k_len;
  if &frame[ENTRY_HDR_LEN..k_end] != expected_key {
    return None;
  }
  let val = &frame[k_end..];
  if crc32(val) != hdr.val_crc {
    return None;
  }
  Some(val)
}
