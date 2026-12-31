//! Locked region write staging, direct-batch cancellation guards, flushing, and reclamation.

use core::{cell::RefCell, slice::from_ref};
use std::{io::Error as StdIoError, rc::Rc};

use hio_fs::{File, IoClass, IoOpKind};
use hio_trait::FsExtDriver;

use super::{
  DiskCacheErr, DiskCacheResult, REGION_SCRATCH_HIGH_WATER_CAP, RegionCache,
  index::{CacheState, InflightDirect, KeyHash, MAX_FRAME_LEN, RegionMeta, Slot},
  io, map_io, round_up, trim_vec_cap,
};
use crate::{
  CacheBytes,
  format::{
    BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryHdr, decode_entry_hdr,
    encode_data_entry_hdr, encode_entry_into, encode_tombstone_into,
  },
  key::BLOCK_KEY_LEN,
};

#[derive(Clone, Copy)]
pub(super) struct DirectGuardSlot {
  pub(super) key_idx: usize,
  pub(super) kh: KeyHash,
  pub(super) slot: Slot,
}

#[inline]
fn clear_stage_buf<D: FsExtDriver>(state: &mut CacheState<D>, write_buf_byte: usize, align: usize) {
  state.stage_buf.clear();
  trim_vec_cap(
    &mut state.stage_buf,
    write_buf_byte.max(align).saturating_mul(2),
  );
  state.stage_entry_cnt = 0;
  state.dirty_stage = false;
}

enum DirectKeySrc<'a> {
  Single(&'a [u8], DirectGuardSlot),
  Batch(&'a [[u8; BLOCK_KEY_LEN]], &'a [DirectGuardSlot]),
}

impl DirectKeySrc<'_> {
  #[inline]
  fn entries(&self) -> &[DirectGuardSlot] {
    match self {
      Self::Single(_, slot) => from_ref(slot),
      Self::Batch(_, slots) => slots,
    }
  }

  #[inline]
  fn key_at(&self, slot: DirectGuardSlot) -> &[u8] {
    match self {
      Self::Single(key, _) => key,
      Self::Batch(keys, _) => &keys[slot.key_idx],
    }
  }
}

struct DirectBatchGuard<'a, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  src: DirectKeySrc<'a>,
  active_id: usize,
  epoch: u64,
  base_off: u64,
  write_len: usize,
  submitted: bool,
  completed: bool,
}

fn take_inflight_removed<D: FsExtDriver>(
  state: &mut CacheState<D>,
  kh: KeyHash,
  active_id: usize,
  epoch: u64,
) -> bool {
  let pos = state
    .inflight_direct
    .iter()
    .position(|d| d.kh == kh && d.region_id == active_id && d.epoch == epoch);
  pos.is_some_and(|pos| state.inflight_direct.swap_remove(pos).removed)
}

fn mark_cancel_tainted<D: FsExtDriver>(
  state: &mut CacheState<D>,
  active_id: usize,
  base_off: u64,
  write_len: usize,
) {
  let next_off = base_off.saturating_add(write_len as u64);
  state.stage_base_off = state.stage_base_off.max(next_off);
  state.region_li[active_id].write_off = state.stage_base_off;
  state.active_tainted = true;
}

impl<D: FsExtDriver> Drop for DirectBatchGuard<'_, D> {
  fn drop(&mut self) {
    if self.completed {
      return;
    }
    let mut state = self.state.borrow_mut();
    let active_ok =
      state.active_id == self.active_id && state.region_li[self.active_id].epoch == self.epoch;
    if self.submitted && active_ok {
      mark_cancel_tainted(&mut state, self.active_id, self.base_off, self.write_len);
      for &slot in self.src.entries() {
        let key = self.src.key_at(slot);
        if take_inflight_removed(&mut state, slot.kh, self.active_id, self.epoch) {
          state.pending_tombstones.push_back(Box::from(key));
        } else {
          state
            .unconfirmed_direct
            .push((slot.kh, self.active_id, self.epoch));
        }
      }
    }
    state.inflight_direct.clear();
    trim_vec_cap(&mut state.inflight_direct, REGION_SCRATCH_HIGH_WATER_CAP);
  }
}

struct FlushFlagGuard<'a, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  active_id: usize,
  epoch: u64,
  base_off: u64,
  write_len: usize,
  submitted: bool,
  completed: bool,
}

impl<D: FsExtDriver> Drop for FlushFlagGuard<'_, D> {
  fn drop(&mut self) {
    let mut state = self.state.borrow_mut();
    state.flushing_stage = false;
    if self.completed
      || !self.submitted
      || state.active_id != self.active_id
      || state.region_li[self.active_id].epoch != self.epoch
    {
      return;
    }
    mark_cancel_tainted(&mut state, self.active_id, self.base_off, self.write_len);
    let hdr_len = BATCH_HDR_LEN.min(state.stage_buf.len());
    let payload = state.stage_buf.split_off(hdr_len);
    state.stage_buf.clear();
    state.stage_entry_cnt = 0;
    state.dirty_stage = false;
    let mut cursor = 0_usize;
    while let Some(ehdr) = payload.get(cursor..).and_then(decode_entry_hdr) {
      let Some(flen) = ehdr.frame_len() else {
        break;
      };
      let Some(frame) = payload.get(cursor..cursor + flen) else {
        break;
      };
      let k_end = ENTRY_HDR_LEN + ehdr.key_len() as usize;
      let key = &frame[ENTRY_HDR_LEN..k_end];
      if ehdr.is_tombstone() {
        state.pending_tombstones.push_back(Box::from(key));
      } else if let Some(slot_off) =
        u32::try_from(self.base_off + (BATCH_HDR_LEN + cursor) as u64).ok()
        && let Some(expected) = Slot::new(slot_off, flen, self.active_id as u32, self.epoch)
      {
        let kh = KeyHash::from_bytes(key);
        let matched = state.index.get(&kh).is_some_and(|&cur| {
          cur.region_id() == expected.region_id()
            && cur.epoch_lo() == expected.epoch_lo()
            && cur.off() == expected.off()
        });
        if matched {
          state.remove_if_same(kh, expected);
          state
            .unconfirmed_direct
            .push((kh, self.active_id, self.epoch));
        }
      }
      cursor += flen;
    }
  }
}

fn all_quarantined_err() -> DiskCacheErr {
  DiskCacheErr::Io(Box::new(StdIoError::other("all cache regions quarantined")))
}

fn invalidate_region_for_reclaim<D: FsExtDriver>(
  state: &mut CacheState<D>,
  region_id: usize,
  new_gen: u64,
  align: usize,
) {
  let meta = &mut state.region_li[region_id];
  if meta.epoch > 0 {
    state.total_live_bytes = state.total_live_bytes.saturating_sub(meta.live_bytes);
    state.total_live_entries = state.total_live_entries.saturating_sub(meta.live_entries);
    state.evicted_entry_cnt = state.evicted_entry_cnt.saturating_add(meta.live_entries);
    state.evicted_region_cnt = state.evicted_region_cnt.saturating_add(1);
  }
  let quarantined = meta.quarantined;
  let existing = meta.file.take();
  *meta = RegionMeta {
    file: existing,
    quarantined,
    ..RegionMeta::empty(align as u64)
  };
  if region_id == state.active_id {
    state.active_tainted = true;
    state.stage_base_off = align as u64;
    state.stage_buf.clear();
    state.stage_entry_cnt = 0;
    state.dirty_stage = false;
  }
  state.purge_before_epoch_wrap(region_id, new_gen);
  state
    .unconfirmed_direct
    .retain(|&(_, rid, _)| rid != region_id);
}

fn checked_entry_frame_len(key: &[u8], val: &[u8]) -> DiskCacheResult<usize> {
  if key.is_empty() || val.is_empty() {
    return Err(DiskCacheErr::InvalidCfg);
  }
  ENTRY_HDR_LEN
    .checked_add(key.len())
    .and_then(|n| n.checked_add(val.len()))
    .filter(|&len| len <= MAX_FRAME_LEN)
    .ok_or(DiskCacheErr::EntryTooLarge)
}

fn build_direct_entry_meta(
  active_id: usize,
  epoch: u64,
  entry_off: u64,
  key: &[u8],
  val: &[u8],
) -> DiskCacheResult<(usize, Slot)> {
  let frame_len = checked_entry_frame_len(key, val)?;
  let off_u32 = u32::try_from(entry_off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
  let slot =
    Slot::new(off_u32, frame_len, active_id as u32, epoch).ok_or(DiskCacheErr::EntryTooLarge)?;
  Ok((frame_len, slot))
}

struct ActiveWriteCtx<D: FsExtDriver> {
  active_id: usize,
  epoch: u64,
  prev_batch_crc: u32,
  base_off: u64,
  file: Rc<File<D>>,
}

impl<D: FsExtDriver> ActiveWriteCtx<D> {
  #[inline]
  fn batch_req(&self, entry_cnt: u32, write_len: usize) -> io::BatchWriteReq {
    io::BatchWriteReq {
      region_id: self.active_id as u32,
      epoch: self.epoch,
      prev_batch_crc: self.prev_batch_crc,
      entry_cnt,
      write_len,
    }
  }
}

impl<D: FsExtDriver> RegionCache<D> {
  fn active_write_ctx(&self) -> DiskCacheResult<ActiveWriteCtx<D>> {
    let state = self.state.borrow();
    let active_id = state.active_id;
    let meta = &state.region_li[active_id];
    let Some(file) = meta.file.as_ref().map(Rc::clone) else {
      return Err(DiskCacheErr::InvalidCfg);
    };
    Ok(ActiveWriteCtx {
      active_id,
      epoch: meta.epoch,
      prev_batch_crc: meta.last_batch_crc,
      base_off: state.stage_base_off,
      file,
    })
  }

  fn direct_write_len(&self, base_off: u64, payload_len: usize) -> DiskCacheResult<usize> {
    let raw_len = BATCH_HDR_LEN
      .checked_add(payload_len)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    let write_len = round_up(raw_len, self.align);
    if base_off.saturating_add(write_len as u64) > self.effective_region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }
    Ok(write_len)
  }

  fn next_reclaim_target(&self) -> DiskCacheResult<(usize, u64)> {
    let state = self.state.borrow();
    let next_id = state
      .next_writable_region()
      .ok_or_else(all_quarantined_err)?;
    Ok((next_id, state.next_gen))
  }

  pub(super) async fn reclaim_if_tainted_locked(&self) -> DiskCacheResult<()> {
    loop {
      let needs_reclaim = {
        let state = self.state.borrow();
        let active = &state.region_li[state.active_id];
        state.active_tainted
          || active.epoch == 0
          || active.quarantined
          || active.recover_quarantined
      };
      if !needs_reclaim {
        return Ok(());
      }
      let (next_id, next_gen) = self.next_reclaim_target()?;
      self.reclaim_region_locked(next_id, next_gen).await?;
    }
  }

  pub(super) async fn drain_pending_tombstones_locked(&self) -> DiskCacheResult<()> {
    enum TombstoneStep {
      DropFront,
      FlushOnly,
      FlushAndReclaim,
      Append,
    }

    loop {
      self.reclaim_if_tainted_locked().await?;
      let Some(key) = self.state.borrow().pending_tombstones.front().cloned() else {
        return Ok(());
      };
      let Some(frame_len) = ENTRY_HDR_LEN.checked_add(key.len()) else {
        drop(self.state.borrow_mut().pending_tombstones.pop_front());
        continue;
      };
      let step: DiskCacheResult<TombstoneStep> = {
        let state = self.state.borrow();
        let cur_prefix = if state.stage_buf.is_empty() {
          BATCH_HDR_LEN
        } else {
          state.stage_buf.len()
        };
        if let Some(raw_total) = cur_prefix
          .checked_add(frame_len)
          .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
        {
          let needed_aligned = round_up(raw_total, self.align);
          if !state.dirty_stage
            && (self.align as u64).saturating_add(needed_aligned as u64)
              > self.effective_region_byte
          {
            Ok(TombstoneStep::DropFront)
          } else if state.dirty_stage && raw_total > self.cfg.write_buf_byte {
            Ok(TombstoneStep::FlushOnly)
          } else if state.stage_base_off.saturating_add(needed_aligned as u64)
            > self.effective_region_byte
          {
            state
              .next_writable_region()
              .map(|_| TombstoneStep::FlushAndReclaim)
              .ok_or_else(all_quarantined_err)
          } else {
            Ok(TombstoneStep::Append)
          }
        } else {
          Ok(TombstoneStep::DropFront)
        }
      };
      match step? {
        TombstoneStep::DropFront => drop(self.state.borrow_mut().pending_tombstones.pop_front()),
        TombstoneStep::FlushOnly => self.flush_stage_locked().await?,
        TombstoneStep::FlushAndReclaim => {
          self.flush_stage_locked().await?;
          let (next_id, next_gen) = self.next_reclaim_target()?;
          self.reclaim_region_locked(next_id, next_gen).await?;
        }
        TombstoneStep::Append => {
          let should_flush = {
            let mut state = self.state.borrow_mut();
            let Some(key) = state.pending_tombstones.pop_front() else {
              return Ok(());
            };
            let active_id = state.active_id;
            let epoch = state.region_li[active_id].epoch;
            let was_empty = state.stage_buf.is_empty();
            if was_empty {
              state.stage_buf.resize(BATCH_HDR_LEN, 0);
            }
            if encode_tombstone_into(active_id as u32, epoch, &key, &mut state.stage_buf).is_none()
            {
              if was_empty {
                state.stage_buf.clear();
              }
              return Err(DiskCacheErr::InvalidCfg);
            }
            state.dirty_stage = true;
            state.stage_entry_cnt = state.stage_entry_cnt.saturating_add(1);
            state.dirty_stage && state.stage_buf.len() + BATCH_TAIL_LEN >= self.cfg.write_buf_byte
          };
          if should_flush {
            self.flush_stage_locked().await?;
          }
        }
      }
    }
  }

  async fn submit_direct_batch_locked(
    &self,
    ctx: &ActiveWriteCtx<D>,
    src: DirectKeySrc<'_>,
    batch: io::PreparedBatch<D>,
    write_len: usize,
  ) -> DiskCacheResult<()> {
    {
      let mut state = self.state.borrow_mut();
      state.inflight_direct.clear();
      for &slot in src.entries() {
        state.inflight_direct.push(InflightDirect {
          kh: slot.kh,
          region_id: ctx.active_id,
          epoch: ctx.epoch,
          removed: false,
        });
      }
    }
    let mut guard = DirectBatchGuard {
      state: &self.state,
      src,
      active_id: ctx.active_id,
      epoch: ctx.epoch,
      base_off: ctx.base_off,
      write_len,
      submitted: false,
      completed: false,
    };
    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    guard.submitted = true;
    io::submit_prepared_write(&ctx.file, ctx.base_off, batch.write).await?;
    self
      .fixed_write_cnt
      .set(self.fixed_write_cnt.get() + u64::from(batch.used_fixed));
    self.direct_write_cnt.set(self.direct_write_cnt.get() + 1);
    guard.completed = true;
    let mut state = self.state.borrow_mut();
    let active_ok =
      state.active_id == ctx.active_id && state.region_li[ctx.active_id].epoch == ctx.epoch;
    if active_ok {
      state.stage_base_off = ctx.base_off.saturating_add(write_len as u64);
      state.region_li[ctx.active_id].write_off = state.stage_base_off;
      state.region_li[ctx.active_id].last_batch_crc = batch.batch_crc;
    }
    for &item in guard.src.entries() {
      let removed = take_inflight_removed(&mut state, item.kh, ctx.active_id, ctx.epoch);
      if !active_ok {
        continue;
      }
      if removed {
        state.stage_tombstone(
          guard.src.key_at(item),
          self.align,
          self.effective_region_byte,
          self.cfg.write_buf_byte,
        );
      } else {
        state.insert_slot(item.kh, item.slot);
      }
    }
    state.inflight_direct.clear();
    trim_vec_cap(&mut state.inflight_direct, REGION_SCRATCH_HIGH_WATER_CAP);
    Ok(())
  }

  pub(super) async fn write_direct_single_locked(
    &self,
    key: &[u8],
    val: &[u8],
  ) -> DiskCacheResult<()> {
    let ctx = self.active_write_ctx()?;
    let entry_off = ctx
      .base_off
      .checked_add(BATCH_HDR_LEN as u64)
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    let (frame_len, slot) = build_direct_entry_meta(ctx.active_id, ctx.epoch, entry_off, key, val)?;
    let write_len = self.direct_write_len(ctx.base_off, frame_len)?;
    let batch = io::prepare_single_entry_write_buf(
      self.fixed_pool.as_ref(),
      key,
      val,
      frame_len,
      ctx.batch_req(1, write_len),
    )?;
    let slot = DirectGuardSlot {
      key_idx: 0,
      kh: KeyHash::from_bytes(key),
      slot,
    };
    self
      .submit_direct_batch_locked(&ctx, DirectKeySrc::Single(key, slot), batch, write_len)
      .await
  }

  pub(super) async fn write_direct_batch_locked(
    &self,
    keys: &[[u8; BLOCK_KEY_LEN]],
    collected: &[(usize, CacheBytes)],
    guard_li: &mut Vec<DirectGuardSlot>,
    hdr_li: &mut Vec<EntryHdr>,
  ) -> DiskCacheResult<()> {
    if collected.is_empty() {
      return Ok(());
    }
    let ctx = self.active_write_ctx()?;
    guard_li.clear();
    hdr_li.clear();
    let mut payload_len = 0_usize;
    for &(key_idx, ref val) in collected {
      let key = &keys[key_idx];
      let val_slice = val.as_slice();
      let entry_off = ctx
        .base_off
        .checked_add(BATCH_HDR_LEN as u64)
        .and_then(|n| n.checked_add(payload_len as u64))
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      let (frame_len, slot) =
        build_direct_entry_meta(ctx.active_id, ctx.epoch, entry_off, key, val_slice)?;
      let (hdr, hdr_len) = encode_data_entry_hdr(ctx.active_id as u32, ctx.epoch, key, val_slice)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      if hdr_len != frame_len {
        return Err(DiskCacheErr::EntryTooLarge);
      }
      guard_li.push(DirectGuardSlot {
        key_idx,
        kh: KeyHash::from_bytes(key),
        slot,
      });
      hdr_li.push(hdr);
      payload_len = payload_len
        .checked_add(frame_len)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
    }
    let write_len = self.direct_write_len(ctx.base_off, payload_len)?;
    let entry_cnt = u32::try_from(collected.len()).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    let batch = io::prepare_direct_entries_write_buf(
      self.fixed_pool.as_ref(),
      io::DirectBatchData {
        keys,
        collected,
        hdr_li,
        payload_len,
      },
      ctx.batch_req(entry_cnt, write_len),
    )?;
    self
      .submit_direct_batch_locked(&ctx, DirectKeySrc::Batch(keys, guard_li), batch, write_len)
      .await
  }

  pub(super) async fn put_one_locked(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    let frame_len = checked_entry_frame_len(key, val)?;
    let _ = self.direct_write_len(self.align as u64, frame_len)?;

    self.reclaim_if_tainted_locked().await?;

    let need_reclaim = {
      let state = self.state.borrow();
      let cur_prefix = if state.stage_buf.is_empty() {
        BATCH_HDR_LEN
      } else {
        state.stage_buf.len()
      };
      let needed_aligned = round_up(cur_prefix + frame_len + BATCH_TAIL_LEN, self.align);
      state.stage_base_off.saturating_add(needed_aligned as u64) > self.effective_region_byte
    };

    if need_reclaim {
      let _ = self.next_reclaim_target()?;
      self.flush_stage_locked().await?;
      let (next_id, next_gen) = self.next_reclaim_target()?;
      self.reclaim_region_locked(next_id, next_gen).await?;
    }

    let direct_batch = {
      let state = self.state.borrow();
      let active_id = state.active_id;
      state.stage_buf.is_empty()
        && !state.dirty_stage
        && BATCH_HDR_LEN + frame_len + BATCH_TAIL_LEN >= self.cfg.write_buf_byte
        && state.region_li[active_id].file.is_some()
    };
    if direct_batch {
      return self.write_direct_single_locked(key, val).await;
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

  pub(super) async fn flush_stage_locked(&self) -> DiskCacheResult<()> {
    let (ctx, write_len, batch) = {
      let mut state = self.state.borrow_mut();
      if !state.dirty_stage || state.stage_entry_cnt == 0 {
        return Ok(());
      }
      let active_id = state.active_id;
      if state.region_li[active_id].quarantined || state.region_li[active_id].recover_quarantined {
        clear_stage_buf(&mut state, self.cfg.write_buf_byte, self.align);
        return Ok(());
      }
      let Some(file) = state.region_li[active_id].file.as_ref().map(Rc::clone) else {
        return Ok(());
      };
      let ctx = ActiveWriteCtx {
        active_id,
        epoch: state.region_li[active_id].epoch,
        prev_batch_crc: state.region_li[active_id].last_batch_crc,
        base_off: state.stage_base_off,
        file,
      };
      let write_len = round_up(state.stage_buf.len() + BATCH_TAIL_LEN, self.align);
      let batch = io::prepare_batch_write_buf(
        self.fixed_pool.as_ref(),
        &state.stage_buf,
        ctx.batch_req(state.stage_entry_cnt, write_len),
      )?;
      state.flushing_stage = true;
      (ctx, write_len, batch)
    };
    let mut flush_guard = FlushFlagGuard {
      state: &self.state,
      active_id: ctx.active_id,
      epoch: ctx.epoch,
      base_off: ctx.base_off,
      write_len,
      submitted: false,
      completed: false,
    };

    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    flush_guard.submitted = true;
    io::submit_prepared_write(&ctx.file, ctx.base_off, batch.write).await?;
    self
      .fixed_write_cnt
      .set(self.fixed_write_cnt.get() + u64::from(batch.used_fixed));
    flush_guard.completed = true;

    let mut state = self.state.borrow_mut();
    if state.active_id == ctx.active_id && state.region_li[ctx.active_id].epoch == ctx.epoch {
      clear_stage_buf(&mut state, self.cfg.write_buf_byte, self.align);
      state.stage_base_off = state.stage_base_off.saturating_add(write_len as u64);
      state.region_li[ctx.active_id].write_off = state.stage_base_off;
      state.region_li[ctx.active_id].last_batch_crc = batch.batch_crc;
    }
    Ok(())
  }

  async fn reclaim_region_locked(&self, region_id: usize, new_gen: u64) -> DiskCacheResult<()> {
    if new_gen == 0 {
      return Err(DiskCacheErr::InvalidCfg);
    }
    let (direct_req, existing_file) = {
      let state = self.state.borrow();
      if state.region_li[region_id].quarantined {
        return Err(all_quarantined_err());
      }
      (
        state.direct_active,
        state.region_li[region_id].file.as_ref().map(Rc::clone),
      )
    };
    let next_gen = new_gen.checked_add(1).ok_or(DiskCacheErr::InvalidCfg)?;
    let req = io::InitRegionReq {
      root: &self.cfg.root,
      region_id: region_id as u32,
      epoch: new_gen,
      region_byte: self.effective_region_byte,
      direct: direct_req,
      align: self.align,
      dataset_id: self.cfg.dataset_id.as_ref(),
    };
    let new_file = if let Some(file) = existing_file {
      if file.stat().await.map_err(map_io)?.size == self.effective_region_byte {
        {
          let mut state = self.state.borrow_mut();
          if state.region_li[region_id].quarantined {
            return Err(all_quarantined_err());
          }
          invalidate_region_for_reclaim(&mut state, region_id, new_gen, self.align);
        }
        io::reclaim_region_in_place(&file, req).await?;
        None
      } else {
        Some(io::init_region_fresh(&self.driver, req).await?)
      }
    } else {
      Some(io::init_region(&self.driver, req).await?)
    };

    let rejected_file = {
      let mut state = self.state.borrow_mut();
      if state.region_li[region_id].quarantined {
        new_file
      } else {
        if let Some(file) = new_file {
          invalidate_region_for_reclaim(&mut state, region_id, new_gen, self.align);
          state.region_li[region_id].file = Some(Rc::new(file));
        }
        state.next_gen = next_gen;
        state.region_li[region_id].epoch = new_gen;
        state.active_id = region_id;
        state.active_tainted = false;
        state.compact_if_oversized();
        state.stage_base_off = self.align as u64;
        clear_stage_buf(&mut state, self.cfg.write_buf_byte, self.align);
        None
      }
    };
    if let Some(rejected) = rejected_file {
      let _ = rejected.close().await;
      return Err(all_quarantined_err());
    }
    Ok(())
  }
}
