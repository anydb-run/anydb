//! Locked region write staging, direct-batch cancellation guards, flushing, and reclamation.

use core::cell::RefCell;
use std::rc::Rc;

use hio_fs::{IoClass, IoOpKind};
use hio_trait::FsExtDriver;

use super::{
  DiskCacheErr, DiskCacheResult, RegionCache,
  index::{CacheState, InflightDirect, KeyHash, MAX_FRAME_LEN, RegionMeta, Slot},
  io, round_up,
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, decode_entry_hdr, encode_entry_into,
  encode_tombstone_into,
};

struct DirectWriteGuard<'a, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  key: &'a [u8],
  kh: KeyHash,
  active_id: usize,
  epoch: u64,
  base_off: u64,
  write_len: usize,
  submitted: bool,
  completed: bool,
}

impl<D: FsExtDriver> Drop for DirectWriteGuard<'_, D> {
  fn drop(&mut self) {
    if self.completed {
      return;
    }
    let mut state = self.state.borrow_mut();
    let removed = state
      .inflight_direct
      .take()
      .is_some_and(|d| d.kh == self.kh && d.removed);
    if self.submitted
      && state.active_id == self.active_id
      && state.region_li[self.active_id].epoch == self.epoch
    {
      let next_off = self.base_off.saturating_add(self.write_len as u64);
      state.stage_base_off = state.stage_base_off.max(next_off);
      state.region_li[self.active_id].write_off = state.stage_base_off;
      state.active_tainted = true;
      if removed {
        state.pending_tombstones.push_back(Box::from(self.key));
      } else {
        state.unconfirmed_direct = Some((self.kh, self.active_id, self.epoch));
      }
    }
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
        state.remove_if_same(KeyHash::from_bytes(key), expected);
      }
      cursor += flen;
    }
  }
}

impl<D: FsExtDriver> RegionCache<D> {
  pub(super) async fn reclaim_if_tainted_locked(&self) -> DiskCacheResult<()> {
    let target = {
      let state = self.state.borrow();
      if state.active_tainted {
        let next_id = (state.active_id + 1) % self.cfg.region_cnt;
        Some((next_id, state.next_gen))
      } else {
        None
      }
    };
    if let Some((next_id, next_gen)) = target {
      self.reclaim_region_locked(next_id, next_gen).await?;
    }
    Ok(())
  }

  pub(super) async fn drain_pending_tombstones_locked(&self) -> DiskCacheResult<()> {
    enum TombstoneStep {
      DropFront,
      FlushOnly,
      FlushAndReclaim(usize, u64),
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
      let step = {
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
            TombstoneStep::DropFront
          } else if state.dirty_stage && raw_total > self.cfg.write_buf_byte {
            TombstoneStep::FlushOnly
          } else if state.stage_base_off.saturating_add(needed_aligned as u64)
            > self.effective_region_byte
          {
            let next_id = (state.active_id + 1) % self.cfg.region_cnt;
            TombstoneStep::FlushAndReclaim(next_id, state.next_gen)
          } else {
            TombstoneStep::Append
          }
        } else {
          TombstoneStep::DropFront
        }
      };
      match step {
        TombstoneStep::DropFront => {
          drop(self.state.borrow_mut().pending_tombstones.pop_front());
        }
        TombstoneStep::FlushOnly => {
          self.flush_stage_locked().await?;
        }
        TombstoneStep::FlushAndReclaim(next_id, next_gen) => {
          self.flush_stage_locked().await?;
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

    let direct_batch = {
      let state = self.state.borrow();
      let active_id = state.active_id;
      if state.stage_buf.is_empty()
        && !state.dirty_stage
        && BATCH_HDR_LEN + frame_len + BATCH_TAIL_LEN >= self.cfg.write_buf_byte
      {
        state.region_li[active_id].file.as_ref().map(|file| {
          (
            active_id,
            state.region_li[active_id].epoch,
            state.region_li[active_id].last_batch_crc,
            state.stage_base_off,
            Rc::clone(file),
          )
        })
      } else {
        None
      }
    };
    if let Some((active_id, epoch, prev_batch_crc, base_off, file)) = direct_batch {
      let write_len = round_up(BATCH_HDR_LEN + frame_len + BATCH_TAIL_LEN, self.align);
      let off_u32 =
        u32::try_from(base_off + BATCH_HDR_LEN as u64).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let new_slot = Slot::new(off_u32, frame_len, active_id as u32, epoch)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      let batch = io::prepare_single_entry_write_buf(
        self.fixed_pool.as_ref(),
        key,
        val,
        frame_len,
        io::BatchWriteReq {
          region_id: active_id as u32,
          epoch,
          prev_batch_crc,
          entry_cnt: 1,
          write_len,
        },
      )?;
      let kh = KeyHash::from_bytes(key);
      self.state.borrow_mut().inflight_direct = Some(InflightDirect {
        kh,
        region_id: active_id,
        epoch,
        removed: false,
      });
      let mut guard = DirectWriteGuard {
        state: &self.state,
        key,
        kh,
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
      guard.completed = true;
      let mut state = self.state.borrow_mut();
      let was_removed = state
        .inflight_direct
        .take()
        .is_some_and(|d| d.kh == kh && d.removed);
      if state.active_id == active_id && state.region_li[active_id].epoch == epoch {
        state.stage_base_off = base_off.saturating_add(write_len as u64);
        state.region_li[active_id].write_off = state.stage_base_off;
        state.region_li[active_id].last_batch_crc = batch.batch_crc;
        if was_removed {
          state.stage_tombstone(
            key,
            self.align,
            self.effective_region_byte,
            self.cfg.write_buf_byte,
          );
        } else {
          state.insert_slot(kh, new_slot);
        }
      }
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
    let next_gen = new_gen.checked_add(1).ok_or(DiskCacheErr::InvalidCfg)?;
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
    state.unconfirmed_direct = None;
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
