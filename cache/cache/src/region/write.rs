//! Locked region write staging, direct-batch cancellation guards, flushing, and reclamation.

use core::cell::RefCell;
use std::{io::Error as StdIoError, rc::Rc};

use hio_fs::{IoClass, IoOpKind};
use hio_trait::FsExtDriver;

use super::{
  DiskCacheErr, DiskCacheResult, RegionCache,
  index::{CacheState, InflightDirect, KeyHash, MAX_FRAME_LEN, RegionMeta, Slot},
  io, round_up,
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryHdr, decode_entry_hdr, encode_data_entry_hdr,
  encode_entry_into, encode_tombstone_into,
};

struct DirectBatchGuard<'a, 'b, 'c, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  entries: &'b [(&'c [u8], KeyHash, Slot)],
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

impl<D: FsExtDriver> Drop for DirectBatchGuard<'_, '_, '_, D> {
  fn drop(&mut self) {
    if self.completed {
      return;
    }
    let mut state = self.state.borrow_mut();
    let active_ok =
      state.active_id == self.active_id && state.region_li[self.active_id].epoch == self.epoch;
    if self.submitted && active_ok {
      let next_off = self.base_off.saturating_add(self.write_len as u64);
      state.stage_base_off = state.stage_base_off.max(next_off);
      state.region_li[self.active_id].write_off = state.stage_base_off;
      state.active_tainted = true;
      for &(key, kh, _slot) in self.entries {
        if take_inflight_removed(&mut state, kh, self.active_id, self.epoch) {
          state.pending_tombstones.push_back(Box::from(key));
        } else {
          state
            .unconfirmed_direct
            .push((kh, self.active_id, self.epoch));
        }
      }
    }
    state.inflight_direct.clear();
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
    let next_off = self.base_off.saturating_add(self.write_len as u64);
    state.stage_base_off = state.stage_base_off.max(next_off);
    state.region_li[self.active_id].write_off = state.stage_base_off;
    state.active_tainted = true;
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

impl<D: FsExtDriver> RegionCache<D> {
  pub(super) async fn reclaim_if_tainted_locked(&self) -> DiskCacheResult<()> {
    loop {
      let target = {
        let state = self.state.borrow();
        let active = &state.region_li[state.active_id];
        if state.active_tainted || active.quarantined || active.recover_quarantined {
          let next_id = state
            .next_writable_region()
            .ok_or_else(all_quarantined_err)?;
          Some((next_id, state.next_gen))
        } else {
          None
        }
      };
      let Some((next_id, next_gen)) = target else {
        return Ok(());
      };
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
            if state.next_writable_region().is_some() {
              Ok(TombstoneStep::FlushAndReclaim)
            } else {
              Err(all_quarantined_err())
            }
          } else {
            Ok(TombstoneStep::Append)
          }
        } else {
          Ok(TombstoneStep::DropFront)
        }
      };
      match step? {
        TombstoneStep::DropFront => {
          drop(self.state.borrow_mut().pending_tombstones.pop_front());
        }
        TombstoneStep::FlushOnly => {
          self.flush_stage_locked().await?;
        }
        TombstoneStep::FlushAndReclaim => {
          self.flush_stage_locked().await?;
          let (next_id, next_gen) = {
            let state = self.state.borrow();
            let next_id = state
              .next_writable_region()
              .ok_or_else(all_quarantined_err)?;
            (next_id, state.next_gen)
          };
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

  pub(super) async fn write_direct_entries_locked(
    &self,
    entries: &[(&[u8], &[u8])],
  ) -> DiskCacheResult<()> {
    let Some((&(first_key, first_val), rest)) = entries.split_first() else {
      return Ok(());
    };
    let (active_id, epoch, prev_batch_crc, base_off, file) = {
      let state = self.state.borrow();
      let active_id = state.active_id;
      let meta = &state.region_li[active_id];
      let Some(file) = meta.file.as_ref().map(Rc::clone) else {
        return Err(DiskCacheErr::InvalidCfg);
      };
      (
        active_id,
        meta.epoch,
        meta.last_batch_crc,
        state.stage_base_off,
        file,
      )
    };
    let single = rest.is_empty();
    let mut guard_li: Vec<(&[u8], KeyHash, Slot)> = Vec::with_capacity(entries.len());
    let mut prepared_li: Vec<(&[u8], &[u8], EntryHdr)> = Vec::new();
    if !single {
      prepared_li.reserve(entries.len());
    }
    let mut payload_len = 0_usize;
    let mut cursor = 0_usize;
    for &(key, val) in entries {
      if key.is_empty() || val.is_empty() {
        return Err(DiskCacheErr::InvalidCfg);
      }
      let frame_len = ENTRY_HDR_LEN
        .checked_add(key.len())
        .and_then(|n| n.checked_add(val.len()))
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      if frame_len > MAX_FRAME_LEN {
        return Err(DiskCacheErr::EntryTooLarge);
      }
      let off = base_off
        .checked_add(BATCH_HDR_LEN as u64)
        .and_then(|n| n.checked_add(cursor as u64))
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      let off_u32 = u32::try_from(off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let slot = Slot::new(off_u32, frame_len, active_id as u32, epoch)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      guard_li.push((key, KeyHash::from_bytes(key), slot));
      if !single {
        let (hdr, hdr_len) = encode_data_entry_hdr(active_id as u32, epoch, key, val)
          .ok_or(DiskCacheErr::EntryTooLarge)?;
        if hdr_len != frame_len {
          return Err(DiskCacheErr::EntryTooLarge);
        }
        prepared_li.push((key, val, hdr));
      }
      payload_len = payload_len
        .checked_add(frame_len)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      cursor = cursor
        .checked_add(frame_len)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
    }
    let raw_len = BATCH_HDR_LEN
      .checked_add(payload_len)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    let write_len = round_up(raw_len, self.align);
    if base_off.saturating_add(write_len as u64) > self.effective_region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }
    let req = io::BatchWriteReq {
      region_id: active_id as u32,
      epoch,
      prev_batch_crc,
      entry_cnt: u32::try_from(entries.len()).map_err(|_| DiskCacheErr::EntryTooLarge)?,
      write_len,
    };
    let batch = if single {
      io::prepare_single_entry_write_buf(
        self.fixed_pool.as_ref(),
        first_key,
        first_val,
        payload_len,
        req,
      )?
    } else {
      io::prepare_direct_entries_write_buf(
        self.fixed_pool.as_ref(),
        &prepared_li,
        req,
        payload_len,
      )?
    };
    {
      let mut state = self.state.borrow_mut();
      state.inflight_direct.clear();
      for &(_, kh, _) in &guard_li {
        state.inflight_direct.push(InflightDirect {
          kh,
          region_id: active_id,
          epoch,
          removed: false,
        });
      }
    }
    let mut guard = DirectBatchGuard {
      state: &self.state,
      entries: &guard_li,
      active_id,
      epoch,
      base_off,
      write_len,
      submitted: false,
      completed: false,
    };
    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    guard.submitted = true;
    io::submit_prepared_write(&file, base_off, batch.write).await?;
    if batch.used_fixed {
      self.fixed_write_cnt.set(self.fixed_write_cnt.get() + 1);
    }
    self.direct_write_cnt.set(self.direct_write_cnt.get() + 1);
    guard.completed = true;
    let mut state = self.state.borrow_mut();
    let active_ok = state.active_id == active_id && state.region_li[active_id].epoch == epoch;
    if active_ok {
      state.stage_base_off = base_off.saturating_add(write_len as u64);
      state.region_li[active_id].write_off = state.stage_base_off;
      state.region_li[active_id].last_batch_crc = batch.batch_crc;
    }
    for &(key, kh, slot) in &guard_li {
      let removed = take_inflight_removed(&mut state, kh, active_id, epoch);
      if !active_ok {
        continue;
      }
      if removed {
        state.stage_tombstone(
          key,
          self.align,
          self.effective_region_byte,
          self.cfg.write_buf_byte,
        );
      } else {
        state.insert_slot(kh, slot);
      }
    }
    state.inflight_direct.clear();
    Ok(())
  }

  pub(super) async fn put_one_locked(&self, key: &[u8], val: &[u8]) -> DiskCacheResult<()> {
    if key.is_empty() || val.is_empty() {
      return Err(DiskCacheErr::InvalidCfg);
    }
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

    self.reclaim_if_tainted_locked().await?;

    let need_reclaim = {
      let state = self.state.borrow();
      let cur_prefix = if state.stage_buf.is_empty() {
        BATCH_HDR_LEN
      } else {
        state.stage_buf.len()
      };
      let needed_aligned = round_up(cur_prefix + frame_len + BATCH_TAIL_LEN, self.align);
      if state.stage_base_off.saturating_add(needed_aligned as u64) > self.effective_region_byte {
        if state.next_writable_region().is_none() {
          return Err(all_quarantined_err());
        }
        true
      } else {
        false
      }
    };

    if need_reclaim {
      self.flush_stage_locked().await?;
      let (next_id, next_gen) = {
        let state = self.state.borrow();
        let next_id = state
          .next_writable_region()
          .ok_or_else(all_quarantined_err)?;
        (next_id, state.next_gen)
      };
      self.reclaim_region_locked(next_id, next_gen).await?;
    } else {
      self.reclaim_if_tainted_locked().await?;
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
      self.write_direct_entries_locked(&[(key, val)]).await?;
      return Ok(());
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
    let (file, base_off, write_len, batch, active_id, epoch) = {
      let mut state = self.state.borrow_mut();
      if !state.dirty_stage || state.stage_entry_cnt == 0 {
        return Ok(());
      }
      let active_id = state.active_id;
      if state.region_li[active_id].quarantined || state.region_li[active_id].recover_quarantined {
        state.stage_buf.clear();
        state.stage_entry_cnt = 0;
        state.dirty_stage = false;
        return Ok(());
      }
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
    let mut flush_guard = FlushFlagGuard {
      state: &self.state,
      active_id,
      epoch,
      base_off,
      write_len,
      submitted: false,
      completed: false,
    };

    let _permit = self
      .io_sched
      .acquire(IoClass::BACKGROUND, IoOpKind::Write, write_len)
      .await;
    flush_guard.submitted = true;
    io::submit_prepared_write(&file, base_off, batch.write).await?;
    if batch.used_fixed {
      self.fixed_write_cnt.set(self.fixed_write_cnt.get() + 1);
    }
    flush_guard.completed = true;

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
    if new_gen == 0 {
      return Err(DiskCacheErr::InvalidCfg);
    }
    let direct_req = {
      let state = self.state.borrow();
      if state.region_li[region_id].quarantined {
        return Err(all_quarantined_err());
      }
      state.direct_active
    };
    let next_gen = new_gen.checked_add(1).ok_or(DiskCacheErr::InvalidCfg)?;
    let file = io::init_region(
      &self.driver,
      io::InitRegionReq {
        root: &self.cfg.root,
        region_id: region_id as u32,
        epoch: new_gen,
        region_byte: self.effective_region_byte,
        direct: direct_req,
        align: self.align,
        dataset_id: self.cfg.dataset_id.as_ref(),
      },
    )
    .await?;

    let rejected_file = {
      let mut state = self.state.borrow_mut();
      if state.region_li[region_id].quarantined {
        Some(file)
      } else {
        state.next_gen = next_gen;
        let old_epoch = state.region_li[region_id].epoch;
        if old_epoch > 0 {
          let evicted_bytes = state.region_li[region_id].live_bytes;
          let evicted_cnt = state.region_li[region_id].live_entries;
          state.total_live_bytes = state.total_live_bytes.saturating_sub(evicted_bytes);
          state.total_live_entries = state.total_live_entries.saturating_sub(evicted_cnt);
          state.evicted_entry_cnt = state.evicted_entry_cnt.saturating_add(evicted_cnt);
          state.evicted_region_cnt = state.evicted_region_cnt.saturating_add(1);
        }
        state.purge_before_epoch_wrap(region_id, new_gen);
        state.active_id = region_id;
        state.active_tainted = false;
        state
          .unconfirmed_direct
          .retain(|&(_, rid, _)| rid != region_id);
        state.region_li[region_id] = RegionMeta {
          epoch: new_gen,
          write_off: self.align as u64,
          last_batch_crc: 0,
          live_bytes: 0,
          live_entries: 0,
          file: Some(Rc::new(file)),
          quarantined: false,
          recover_quarantined: false,
        };
        state.compact_if_oversized();
        state.stage_base_off = self.align as u64;
        state.stage_buf.clear();
        state.stage_entry_cnt = 0;
        state.dirty_stage = false;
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
