//! Contiguous small-item packing pool (`SmallBoxPool`) coalescing small cache items
//! into aligned page batches without per-entry sector padding.

use hio_trait::FsExtDriver;

use super::{
  DiskCacheErr, DiskCacheResult, RegionCache,
  index::{CacheState, KeyHash, Slot},
  round_up,
};
use crate::{
  CacheBytes,
  format::{BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, decode_entry_hdr, encode_entry_into},
  key::BLOCK_KEY_LEN,
};

/// Maximum single-entry frame length eligible for dense small-item boxing (`2 KiB`).
pub const SMALL_PACK_MAX_BYTES: usize = 2048;

pub(super) struct SmallBoxEntry {
  pub(super) kh: KeyHash,
  pub(super) rel_off: usize,
  pub(super) frame_len: usize,
}

/// Reusable staging slab that packs small entries contiguously inside a single batch payload.
pub(super) struct SmallBoxPool {
  buf: Vec<u8>,
  entries: Vec<SmallBoxEntry>,
  max_payload_bytes: usize,
}

impl SmallBoxPool {
  pub(super) fn new(max_payload_bytes: usize) -> Self {
    Self {
      buf: Vec::new(),
      entries: Vec::new(),
      max_payload_bytes,
    }
  }

  #[inline]
  pub(super) fn is_eligible(key: &[u8], val: &[u8]) -> bool {
    !key.is_empty()
      && !val.is_empty()
      && ENTRY_HDR_LEN
        .checked_add(key.len())
        .and_then(|n| n.checked_add(val.len()))
        .is_some_and(|frame| frame <= SMALL_PACK_MAX_BYTES)
  }

  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  #[inline]
  pub(super) fn clear(&mut self) {
    self.buf.clear();
    self.entries.clear();
  }

  pub(super) fn push(
    &mut self,
    region_id: u32,
    epoch: u64,
    key: &[u8],
    val: &[u8],
  ) -> DiskCacheResult<bool> {
    let frame_len = ENTRY_HDR_LEN
      .checked_add(key.len())
      .and_then(|n| n.checked_add(val.len()))
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    if !self.entries.is_empty() && self.buf.len().saturating_add(frame_len) > self.max_payload_bytes
    {
      return Ok(false);
    }
    let rel_off = self.buf.len();
    let encoded_len = encode_entry_into(region_id, epoch, key, val, &mut self.buf)
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    if encoded_len != frame_len {
      self.buf.truncate(rel_off);
      return Err(DiskCacheErr::EntryTooLarge);
    }
    self.entries.push(SmallBoxEntry {
      kh: KeyHash::from_bytes(key),
      rel_off,
      frame_len,
    });
    Ok(true)
  }

  pub(super) fn flush_into_stage<D: hio_trait::FsExtDriver>(
    &mut self,
    state: &mut CacheState<D>,
    active_id: usize,
    epoch: u64,
    align: usize,
    effective_region_byte: u64,
  ) -> DiskCacheResult<(usize, usize)> {
    if self.entries.is_empty() {
      return Ok((0, 0));
    }
    if state.stage_buf.is_empty() {
      state.stage_buf.resize(BATCH_HDR_LEN, 0);
    }
    let batch_start = state.stage_buf.len();
    let needed = round_up(
      batch_start
        .saturating_add(self.buf.len())
        .saturating_add(BATCH_TAIL_LEN),
      align,
    );
    let needed_u64 = u64::try_from(needed).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    if state.stage_base_off.saturating_add(needed_u64) > effective_region_byte {
      return Err(DiskCacheErr::EntryTooLarge);
    }

    let batch_start_u64 = u64::try_from(batch_start).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    let payload_base_off = state.stage_base_off.saturating_add(batch_start_u64);
    state.stage_buf.extend_from_slice(&self.buf);

    let rid_u32 = u32::try_from(active_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
    for entry in &self.entries {
      let rel_u64 = u64::try_from(entry.rel_off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let abs_off = payload_base_off
        .checked_add(rel_u64)
        .ok_or(DiskCacheErr::EntryTooLarge)?;
      let off_u32 = u32::try_from(abs_off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      let slot =
        Slot::new(off_u32, entry.frame_len, rid_u32, epoch).ok_or(DiskCacheErr::EntryTooLarge)?;
      state.insert_slot(entry.kh, slot);
    }
    let count = self.entries.len();
    let packed_bytes = self.buf.len();
    let entry_cnt_u32 = u32::try_from(count).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    state.stage_entry_cnt = state.stage_entry_cnt.saturating_add(entry_cnt_u32);
    state.dirty_stage = true;
    self.clear();
    Ok((count, packed_bytes))
  }
}

impl<D: FsExtDriver> RegionCache<D> {
  /// Packs small items (`frame_len <= SMALL_PACK_MAX_BYTES`) contiguously into aligned
  /// batch pages with zero per-entry sector padding, reducing small-write amplification.
  pub async fn put_packed_small_items(&self, items: &[(&[u8], &[u8])]) -> DiskCacheResult<usize> {
    let _guard = self.write_queue.lock().await;
    self.pack_small_items_locked(items).await
  }

  pub(super) async fn pack_small_items_locked(
    &self,
    items: &[(&[u8], &[u8])],
  ) -> DiskCacheResult<usize> {
    self.drain_pending_tombstones_locked().await?;
    let max_pack = self
      .cfg
      .write_buf_byte
      .max(self.align)
      .saturating_sub(BATCH_HDR_LEN + BATCH_TAIL_LEN)
      .max(SMALL_PACK_MAX_BYTES);
    let mut pool = SmallBoxPool::new(max_pack);
    let mut written = 0_usize;

    for &(key, val) in items {
      if !SmallBoxPool::is_eligible(key, val) {
        if !pool.is_empty() {
          written = written.saturating_add(self.commit_small_box_locked(&mut pool).await?);
        }
        self.put_one_locked(key, val).await?;
        written = written.saturating_add(1);
        continue;
      }
      let (rid_u32, epoch) = {
        let state = self.state.borrow();
        let active_id = state.active_id;
        let rid_u32 = u32::try_from(active_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
        (rid_u32, state.region_li[active_id].epoch)
      };
      if !pool.push(rid_u32, epoch, key, val)? {
        written = written.saturating_add(self.commit_small_box_locked(&mut pool).await?);
        let (rid_u32, epoch) = {
          let state = self.state.borrow();
          let active_id = state.active_id;
          let rid_u32 = u32::try_from(active_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
          (rid_u32, state.region_li[active_id].epoch)
        };
        if !pool.push(rid_u32, epoch, key, val)? {
          self.put_one_locked(key, val).await?;
          written = written.saturating_add(1);
        }
      }
    }
    if !pool.is_empty() {
      written = written.saturating_add(self.commit_small_box_locked(&mut pool).await?);
    }
    Ok(written)
  }

  async fn commit_small_box_locked(&self, pool: &mut SmallBoxPool) -> DiskCacheResult<usize> {
    if pool.is_empty() {
      return Ok(0);
    }
    self.drain_pending_tombstones_locked().await?;
    // Flush an existing dirty stage buffer before merging so the combined batch never exceeds
    // recovery's `max_batch_bytes` bound (`write_buf_byte` / `MAX_FRAME_LEN`).
    let need_flush_first = {
      let state = self.state.borrow();
      state.dirty_stage
        && state
          .stage_buf
          .len()
          .saturating_add(pool.buf.len())
          .saturating_add(BATCH_TAIL_LEN)
          > self.cfg.write_buf_byte.max(self.align)
    };
    if need_flush_first {
      self.flush_stage_locked().await?;
    }
    let need_reclaim = {
      let state = self.state.borrow();
      let base_len = if state.stage_buf.is_empty() {
        BATCH_HDR_LEN
      } else {
        state.stage_buf.len()
      };
      let total = base_len
        .saturating_add(pool.buf.len())
        .saturating_add(BATCH_TAIL_LEN);
      let aligned = round_up(total, self.align);
      let aligned_u64 = u64::try_from(aligned).map_err(|_| DiskCacheErr::EntryTooLarge)?;
      state.stage_base_off.saturating_add(aligned_u64) > self.effective_region_byte
    };
    if need_reclaim {
      self.flush_stage_locked().await?;
      let (next_id, next_gen) = self.next_reclaim_target()?;
      let reserve = round_up(BATCH_HDR_LEN + pool.buf.len() + BATCH_TAIL_LEN, self.align);
      self
        .reclaim_region_locked(next_id, next_gen, reserve)
        .await?;
      // Re-stamp entry headers against the newly activated region/epoch before committing.
      let (new_rid, new_epoch) = {
        let state = self.state.borrow();
        let active_id = state.active_id;
        (
          u32::try_from(active_id).map_err(|_| DiskCacheErr::InvalidCfg)?,
          state.region_li[active_id].epoch,
        )
      };
      let mut rebuilt = Vec::with_capacity(pool.buf.len());
      for entry in &mut pool.entries {
        let frame = &pool.buf[entry.rel_off..entry.rel_off + entry.frame_len];
        let hdr = decode_entry_hdr(frame).ok_or(DiskCacheErr::Corrupt)?;
        let k_start = ENTRY_HDR_LEN;
        let k_end = k_start + usize::try_from(hdr.key_len()).map_err(|_| DiskCacheErr::Corrupt)?;
        let v_end = k_end + usize::try_from(hdr.val_len()).map_err(|_| DiskCacheErr::Corrupt)?;
        let rel = rebuilt.len();
        encode_entry_into(
          new_rid,
          new_epoch,
          &frame[k_start..k_end],
          &frame[k_end..v_end],
          &mut rebuilt,
        )
        .ok_or(DiskCacheErr::EntryTooLarge)?;
        entry.rel_off = rel;
      }
      pool.buf = rebuilt;
    }

    let (count, should_flush) = {
      let mut state = self.state.borrow_mut();
      let active_id = state.active_id;
      let epoch = state.region_li[active_id].epoch;
      let (cnt, _) = pool.flush_into_stage(
        &mut state,
        active_id,
        epoch,
        self.align,
        self.effective_region_byte,
      )?;
      let flush_now = state.stage_buf.len() + BATCH_TAIL_LEN >= self.cfg.write_buf_byte;
      (cnt, flush_now)
    };
    if should_flush {
      self.flush_stage_locked().await?;
    }
    Ok(count)
  }

  pub(super) async fn finish_collected_batch_locked(
    &self,
    keys: &[[u8; BLOCK_KEY_LEN]],
    collected: &mut Vec<(usize, CacheBytes)>,
    out: &mut Vec<DiskCacheResult<bool>>,
  ) {
    if !collected.is_empty()
      && self.cfg.write_buf_byte > 0
      && collected
        .iter()
        .all(|&(item_idx, ref val)| SmallBoxPool::is_eligible(&keys[item_idx], val.as_slice()))
    {
      let small_items: Vec<(&[u8], &[u8])> = collected
        .iter()
        .map(|&(item_idx, ref val)| (keys[item_idx].as_slice(), val.as_slice()))
        .collect();
      let cnt = small_items.len();
      let res = self.pack_small_items_locked(&small_items).await;
      collected.clear();
      for _ in 0..cnt {
        out.push(match &res {
          Ok(_) => Ok(true),
          Err(err) => Err(err.clone_err()),
        });
      }
      return;
    }
    for (item_idx, val) in collected.drain(..) {
      let raw_key = &keys[item_idx];
      match self.put_one_locked(raw_key, val.as_slice()).await {
        Ok(()) => out.push(Ok(true)),
        Err(err) => out.push(Err(err)),
      }
    }
  }
}
