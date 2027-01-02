//! Bounded victim hot-block scanning, verification, and active-region reinsertion.

use core::{cell::RefCell, cmp::Reverse};
use std::rc::Rc;

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBufPool, IoClass, IoOpKind};
use hio_trait::FsExtDriver;
use ihash::{HashSet, HashSetExt};

use super::{
  DiskCacheErr, DiskCacheResult, REGION_SCRATCH_HIGH_WATER_CAP, RegionCache,
  index::{CacheState, InflightReinsert, KeyHash, Slot},
  io, map_io, round_up, trim_vec_cap,
  write::{all_quarantined_err, clear_stage_buf},
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, decode_entry_hdr, encode_entry_into,
  verify_entry_crc,
};

struct HotCandidate {
  kh: KeyHash,
  slot: Slot,
}

pub(super) struct ReinsertItem {
  kh: KeyHash,
  slot: Slot,
  key: Box<[u8]>,
  val: Box<[u8]>,
}

pub(super) struct ReinsertGuard<'a, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  pending_evict_cnt: u64,
  completed: bool,
}

impl<'a, D: FsExtDriver> ReinsertGuard<'a, D> {
  pub(super) fn enter(state: &'a RefCell<CacheState<D>>) -> Self {
    state.borrow_mut().reclaiming = true;
    Self {
      state,
      pending_evict_cnt: 0,
      completed: false,
    }
  }

  pub(super) fn arm_and_invalidate(
    &mut self,
    state: &mut CacheState<D>,
    region_id: usize,
    new_gen: u64,
    align: usize,
    items: &mut Vec<ReinsertItem>,
  ) {
    let victim_epoch = state.region_li[region_id].epoch;
    items.retain(|item| {
      victim_epoch != 0
        && (victim_epoch as u32) == item.slot.epoch_lo()
        && state
          .index
          .get(&item.kh)
          .is_some_and(|cur| cur.same_entry(item.slot))
    });
    let deferred = items.len() as u64;
    state.invalidate_region_for_reclaim(region_id, new_gen, align, deferred);
    state.reinsert_inflight.clear();
    for item in items.iter() {
      state.reinsert_inflight.push(InflightReinsert {
        kh: item.kh,
        removed: false,
      });
    }
    self.pending_evict_cnt = deferred;
  }

  #[inline]
  fn drop_removed(&mut self) {
    self.pending_evict_cnt = self.pending_evict_cnt.saturating_sub(1);
  }

  #[inline]
  fn consume_one(&mut self) {
    self.pending_evict_cnt = self.pending_evict_cnt.saturating_sub(1);
  }

  fn finish(&mut self, state: &mut CacheState<D>) {
    if self.completed {
      return;
    }
    self.completed = true;
    state.reclaiming = false;
    if self.pending_evict_cnt > 0 {
      state.evicted_entry_cnt = state
        .evicted_entry_cnt
        .saturating_add(self.pending_evict_cnt);
      self.pending_evict_cnt = 0;
    }
    state.reinsert_inflight.clear();
    trim_vec_cap(&mut state.reinsert_inflight, REGION_SCRATCH_HIGH_WATER_CAP);
  }
}

impl<D: FsExtDriver> Drop for ReinsertGuard<'_, D> {
  fn drop(&mut self) {
    if !self.completed {
      let mut state = self.state.borrow_mut();
      self.finish(&mut state);
    }
  }
}

type ReinsertPayload = (Box<[u8]>, Box<[u8]>);

const COALESCE_GAP_BYTE: usize = 4096;
const MAX_COALESCE_SPAN_BYTE: usize = 256 * 1024;

fn parse_victim_entry(
  slice: &[u8],
  delta: usize,
  flen: usize,
  slot: Slot,
  expected_epoch: u64,
) -> Option<ReinsertPayload> {
  let frame_end = delta.checked_add(flen)?;
  let frame = slice.get(delta..frame_end)?;
  let hdr = decode_entry_hdr(frame)?;
  if hdr.region_id() != slot.region_id() as u32
    || hdr.epoch() != expected_epoch
    || hdr.is_tombstone()
    || hdr.frame_len() != Some(flen)
    || !verify_entry_crc(frame, &hdr)
  {
    return None;
  }
  let k_end = ENTRY_HDR_LEN + hdr.key_len() as usize;
  let key = Box::from(frame.get(ENTRY_HDR_LEN..k_end)?);
  let val = Box::from(frame.get(k_end..)?);
  Some((key, val))
}

enum SpanBuf<D: FsExtDriver> {
  Fixed(hio_fs::FixedBuf<D>),
  Aligned(AlignedBuf),
}

impl<D: FsExtDriver> SpanBuf<D> {
  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Fixed(buf) => buf.as_slice(),
      Self::Aligned(buf) => buf.as_slice(),
    }
  }
}

async fn read_victim_span<D: FsExtDriver>(
  file: &File<D>,
  pool: Option<&FixedBufPool<D>>,
  align: usize,
  aligned_off: u64,
  read_len: usize,
) -> Option<SpanBuf<D>> {
  if let Some(pool) = pool
    && read_len <= pool.block_size()
    && let Some(fbuf) = pool.try_acquire()
    && let Ok(view) = Slice::new_mut(fbuf, 0, read_len)
  {
    let (res, back) = file.read_exact_at(view, aligned_off).await;
    res.ok()?;
    return Some(SpanBuf::Fixed(back.into_inner()));
  }

  let alloc_len = round_up(read_len.max(1), align);
  let abuf = AlignedBuf::with_zeroed(alloc_len);
  let view = Slice::new_mut(abuf, 0, read_len).ok()?;
  let (res, back) = file.read_exact_at(view, aligned_off).await;
  res.ok()?;
  Some(SpanBuf::Aligned(back.into_inner()))
}

struct TmpReplaceGuard<'a, D: FsExtDriver> {
  state: &'a RefCell<CacheState<D>>,
  region_id: usize,
  armed_quarantine: bool,
  tmp_pending: bool,
}

impl<D: FsExtDriver> Drop for TmpReplaceGuard<'_, D> {
  fn drop(&mut self) {
    if self.armed_quarantine || self.tmp_pending {
      let mut state = self.state.borrow_mut();
      if let Some(meta) = state.region_li.get_mut(self.region_id) {
        if self.armed_quarantine {
          meta.recover_quarantined = true;
        }
        if self.tmp_pending {
          meta.pending_tmp_cleanup = true;
        }
      }
    }
  }
}

impl<D: FsExtDriver> RegionCache<D> {
  pub(super) async fn collect_hot_reinserts(
    &self,
    victim_id: usize,
    file: &File<D>,
    reserve_bytes: usize,
  ) -> Vec<ReinsertItem> {
    let payload_cap = self.effective_region_byte.saturating_sub(self.align as u64);
    let max_for_reserve = payload_cap.saturating_sub(reserve_bytes as u64);
    let budget = self.cfg.reinsert_max_bytes.min(max_for_reserve as usize);
    if budget == 0 {
      return Vec::new();
    }

    let (victim_epoch, mut candidates) = {
      let state = self.state.borrow();
      if victim_id == state.active_id {
        return Vec::new();
      }
      let meta = &state.region_li[victim_id];
      if meta.quarantined || meta.epoch == 0 || meta.live_entries == 0 || meta.hot_keys.is_empty() {
        return Vec::new();
      }
      let victim_epoch = meta.epoch;
      let victim_write_off = meta.write_off;
      let threshold = self.cfg.hot_hit_threshold;
      let mut seen = HashSet::with_capacity(meta.hot_keys.len());
      let mut candidates = Vec::with_capacity(meta.hot_keys.len());
      for &kh in &meta.hot_keys {
        if !seen.insert(kh) {
          continue;
        }
        let Some(&slot) = state.index.get(&kh) else {
          continue;
        };
        if slot.region_id() == victim_id
          && (victim_epoch as u32) == slot.epoch_lo()
          && slot.hits() >= threshold
          && (slot.frame_len() as usize) <= budget
          && u64::from(slot.off()).saturating_add(u64::from(slot.frame_len())) <= victim_write_off
        {
          candidates.push(HotCandidate { kh, slot });
        }
      }
      (victim_epoch, candidates)
    };
    if candidates.is_empty() {
      return Vec::new();
    }
    candidates.sort_by_key(|c| (Reverse(c.slot.hits()), c.slot.off()));

    let mut selected = Vec::new();
    let mut used_bytes = 0_usize;
    for cand in candidates {
      let flen = cand.slot.frame_len() as usize;
      if used_bytes.saturating_add(flen) > budget {
        continue;
      }
      used_bytes = used_bytes.saturating_add(flen);
      selected.push(cand);
    }
    if selected.is_empty() {
      return Vec::new();
    }
    selected.sort_by_key(|c| c.slot.off());

    let mut out = Vec::with_capacity(selected.len());
    let mask = (self.align - 1) as u64;
    let coalesce_gap = COALESCE_GAP_BYTE.max(self.align) as u64;
    let max_span_bytes = MAX_COALESCE_SPAN_BYTE.max(self.align) as u64;

    let mut idx = 0_usize;
    while idx < selected.len() {
      let first = &selected[idx];
      let first_off = u64::from(first.slot.off());
      let first_aligned = first_off & !mask;
      let first_end = first_aligned
        + round_up(
          (first_off - first_aligned) as usize + first.slot.frame_len() as usize,
          self.align,
        ) as u64;
      let mut span_start = first_aligned;
      let mut span_end = first_end;
      let group_start = idx;
      idx += 1;

      while idx < selected.len() {
        let next = &selected[idx];
        let next_off = u64::from(next.slot.off());
        let next_aligned = next_off & !mask;
        let next_end = next_aligned
          + round_up(
            (next_off - next_aligned) as usize + next.slot.frame_len() as usize,
            self.align,
          ) as u64;
        if next_aligned <= span_end.saturating_add(coalesce_gap)
          && next_end.saturating_sub(span_start) <= max_span_bytes
        {
          span_end = span_end.max(next_end);
          idx += 1;
        } else {
          break;
        }
      }

      let group = &selected[group_start..idx];
      let mut live_group = Vec::with_capacity(group.len());
      {
        let state = self.state.borrow();
        if !state.region_li[victim_id].quarantined
          && state.region_li[victim_id].epoch == victim_epoch
        {
          for cand in group {
            if state
              .index
              .get(&cand.kh)
              .is_some_and(|cur| cur.same_entry(cand.slot))
            {
              live_group.push(cand);
            }
          }
        }
      }
      if live_group.is_empty() {
        continue;
      }
      // Tighten the physical read bounds to surviving candidates in this span.
      let first_live = live_group[0];
      let last_live = live_group[live_group.len() - 1];
      span_start = u64::from(first_live.slot.off()) & !mask;
      let last_off = u64::from(last_live.slot.off());
      let last_aligned = last_off & !mask;
      span_end = last_aligned
        + round_up(
          (last_off - last_aligned) as usize + last_live.slot.frame_len() as usize,
          self.align,
        ) as u64;
      let read_len = (span_end - span_start) as usize;
      let _permit = self
        .io_sched
        .acquire(IoClass::BACKGROUND, IoOpKind::Read, read_len)
        .await;
      let Some(span_buf) = read_victim_span(
        file,
        self.fixed_pool.as_ref(),
        self.align,
        span_start,
        read_len,
      )
      .await
      else {
        continue;
      };
      let slice = span_buf.as_slice();
      for cand in live_group {
        let flen = cand.slot.frame_len() as usize;
        let delta = (u64::from(cand.slot.off()) - span_start) as usize;
        let Some((key, val)) = parse_victim_entry(slice, delta, flen, cand.slot, victim_epoch)
        else {
          continue;
        };
        if KeyHash::from_bytes(&key) != cand.kh {
          continue;
        }
        let still_live_after = {
          let state = self.state.borrow();
          !state.region_li[victim_id].quarantined
            && state.region_li[victim_id].epoch == victim_epoch
            && state
              .index
              .get(&cand.kh)
              .is_some_and(|cur| cur.same_entry(cand.slot))
        };
        if !still_live_after {
          continue;
        }
        out.push(ReinsertItem {
          kh: cand.kh,
          slot: cand.slot,
          key,
          val,
        });
      }
    }
    out
  }

  pub(super) async fn commit_reinserts_locked(
    &self,
    guard: &mut ReinsertGuard<'_, D>,
    items: Vec<ReinsertItem>,
    reserve_bytes: usize,
  ) -> DiskCacheResult<()> {
    if items.is_empty() {
      let mut state = self.state.borrow_mut();
      guard.finish(&mut state);
      return Ok(());
    }
    let max_end_off = self
      .effective_region_byte
      .saturating_sub(reserve_bytes as u64);
    let target_id = self.state.borrow().active_id;

    for item in items {
      let flen = ENTRY_HDR_LEN + item.key.len() + item.val.len();
      let need_flush_first = {
        let state = self.state.borrow();
        if state.active_tainted
          || state.active_id != target_id
          || state.region_li[target_id].quarantined
        {
          break;
        }
        if !state.dirty_stage {
          false
        } else {
          let raw_total = state.stage_buf.len() + flen + BATCH_TAIL_LEN;
          let needed_aligned = round_up(raw_total, self.align);
          raw_total > self.cfg.write_buf_byte
            || state.stage_base_off.saturating_add(needed_aligned as u64) > max_end_off
        }
      };
      if need_flush_first {
        self.flush_stage_locked().await?;
      }

      enum Step {
        SkipRemoved,
        StopFull,
        Direct,
        StageFlush(bool),
      }
      let step = {
        let mut state = self.state.borrow_mut();
        if state.active_tainted
          || state.active_id != target_id
          || state.region_li[target_id].quarantined
        {
          break;
        }
        let Some(pos) = state.reinsert_inflight.iter().position(|r| r.kh == item.kh) else {
          continue;
        };
        if state.reinsert_inflight[pos].removed {
          state.reinsert_inflight.swap_remove(pos);
          guard.drop_removed();
          Step::SkipRemoved
        } else {
          let cur_prefix = if state.stage_buf.is_empty() {
            BATCH_HDR_LEN
          } else {
            state.stage_buf.len()
          };
          let needed_aligned = round_up(cur_prefix + flen + BATCH_TAIL_LEN, self.align);
          if state.stage_base_off.saturating_add(needed_aligned as u64) > max_end_off {
            Step::StopFull
          } else if state.stage_buf.is_empty()
            && !state.dirty_stage
            && BATCH_HDR_LEN + flen + BATCH_TAIL_LEN >= self.cfg.write_buf_byte
            && state.region_li[target_id].file.is_some()
          {
            state.reinsert_inflight.swap_remove(pos);
            guard.consume_one();
            Step::Direct
          } else {
            state.reinsert_inflight.swap_remove(pos);
            guard.consume_one();
            let epoch = state.region_li[target_id].epoch;
            if state.stage_buf.is_empty() {
              state.stage_buf.resize(BATCH_HDR_LEN, 0);
            }
            let off = state.stage_base_off + state.stage_buf.len() as u64;
            let off_u32 = u32::try_from(off).map_err(|_| DiskCacheErr::EntryTooLarge)?;
            let actual_len = encode_entry_into(
              target_id as u32,
              epoch,
              &item.key,
              &item.val,
              &mut state.stage_buf,
            )
            .ok_or(DiskCacheErr::EntryTooLarge)?;
            let new_slot = Slot::new(off_u32, actual_len, target_id as u32, epoch)
              .ok_or(DiskCacheErr::EntryTooLarge)?;
            state.dirty_stage = true;
            state.stage_entry_cnt = state.stage_entry_cnt.saturating_add(1);
            state.insert_slot(item.kh, new_slot);
            state.reinserted_entry_cnt = state.reinserted_entry_cnt.saturating_add(1);
            state.reinserted_bytes = state.reinserted_bytes.saturating_add(actual_len as u64);
            Step::StageFlush(state.stage_buf.len() + BATCH_TAIL_LEN >= self.cfg.write_buf_byte)
          }
        }
      };
      match step {
        Step::SkipRemoved => continue,
        Step::StopFull => break,
        Step::Direct => {
          self
            .write_direct_single_locked(&item.key, &item.val)
            .await?;
          let mut state = self.state.borrow_mut();
          if state
            .index
            .get(&item.kh)
            .is_some_and(|cur| cur.region_id() == target_id && state.is_slot_live(*cur))
          {
            state.reinserted_entry_cnt = state.reinserted_entry_cnt.saturating_add(1);
            state.reinserted_bytes = state.reinserted_bytes.saturating_add(flen as u64);
          }
        }
        Step::StageFlush(true) => {
          self.flush_stage_locked().await?;
        }
        Step::StageFlush(false) => {}
      }
    }

    if self.state.borrow().dirty_stage {
      self.flush_stage_locked().await?;
    }
    let mut state = self.state.borrow_mut();
    guard.finish(&mut state);
    if state.active_id == target_id && !state.dirty_stage {
      clear_stage_buf(&mut state, self.cfg.write_buf_byte, self.align);
    }
    Ok(())
  }

  pub(super) async fn reclaim_region_locked(
    &self,
    region_id: usize,
    new_gen: u64,
    reserve_bytes: usize,
  ) -> DiskCacheResult<()> {
    if new_gen == 0 {
      return Err(DiskCacheErr::InvalidCfg);
    }
    let next_gen = new_gen.checked_add(1).ok_or(DiskCacheErr::InvalidCfg)?;
    let (direct_req, existing_file, need_tmp_cleanup) = {
      let state = self.state.borrow();
      if state.region_li[region_id].quarantined {
        return Err(all_quarantined_err());
      }
      (
        state.direct_active,
        state.region_li[region_id].file.as_ref().map(Rc::clone),
        state.region_li[region_id].pending_tmp_cleanup,
      )
    };
    if need_tmp_cleanup {
      io::unlink_if_exists(
        &self.driver,
        &io::region_tmp_path(&self.cfg.root, region_id),
      )
      .await?;
      self.state.borrow_mut().region_li[region_id].pending_tmp_cleanup = false;
    }
    let mut reinsert_guard = ReinsertGuard::enter(&self.state);
    let mut reinserts = if let Some(ref file) = existing_file {
      self
        .collect_hot_reinserts(region_id, file, reserve_bytes)
        .await
    } else {
      Vec::new()
    };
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
          // Advance next_gen before writing the new superblock epoch so faults never reuse new_gen.
          state.next_gen = state.next_gen.max(next_gen);
          reinsert_guard.arm_and_invalidate(
            &mut state,
            region_id,
            new_gen,
            self.align,
            &mut reinserts,
          );
        }
        io::reclaim_region_in_place(&file, req).await?;
        None
      } else {
        {
          let mut state = self.state.borrow_mut();
          if state.region_li[region_id].quarantined {
            return Err(all_quarantined_err());
          }
          state.next_gen = state.next_gen.max(next_gen);
        }
        let mut tmp_guard = TmpReplaceGuard {
          state: &self.state,
          region_id,
          armed_quarantine: false,
          tmp_pending: false,
        };
        // Prepare `.tmp` first so faults keep the existing region intact, then close local
        // handles to the target path before renaming (required by Windows `MoveFileExW`).
        let tmp_file = io::prepare_tmp_region(&self.driver, req).await?;
        tmp_guard.tmp_pending = true;
        let mut quarantined = false;
        let old_rc = {
          let mut state = self.state.borrow_mut();
          if state.region_li[region_id].quarantined {
            quarantined = true;
            None
          } else {
            reinsert_guard.arm_and_invalidate(
              &mut state,
              region_id,
              new_gen,
              self.align,
              &mut reinserts,
            );
            tmp_guard.armed_quarantine = true;
            state.region_li[region_id].file.take()
          }
        };
        if quarantined {
          tmp_guard.tmp_pending = false;
          tmp_guard.armed_quarantine = false;
          io::abort_tmp_region(&self.driver, req, tmp_file).await?;
          return Err(all_quarantined_err());
        }
        drop(file);
        if let Some(old_rc) = old_rc
          && let Ok(old_file) = Rc::try_unwrap(old_rc)
          && let Err(io_err) = old_file.close().await
        {
          // reason: preserve original close error after best-effort tmp cleanup
          let _ = io::abort_tmp_region(&self.driver, req, tmp_file).await;
          tmp_guard.tmp_pending = false;
          return Err(map_io(io_err));
        }
        let committed = io::commit_tmp_region(&self.driver, req, tmp_file).await;
        // commit_tmp_region already unlinks `.tmp` via cleanup_failed_tmp on error.
        tmp_guard.tmp_pending = false;
        let committed_file = committed?;
        tmp_guard.armed_quarantine = false;
        Some(committed_file)
      }
    } else {
      reinserts.clear();
      {
        let mut state = self.state.borrow_mut();
        if state.region_li[region_id].quarantined {
          return Err(all_quarantined_err());
        }
        state.next_gen = state.next_gen.max(next_gen);
      }
      Some(io::init_region(&self.driver, req).await?)
    };

    let rejected_file = {
      let mut state = self.state.borrow_mut();
      if state.region_li[region_id].quarantined {
        new_file
      } else {
        if let Some(file) = new_file {
          state.invalidate_region_for_reclaim(region_id, new_gen, self.align, 0);
          state.region_li[region_id].file = Some(Rc::new(file));
        }
        state.next_gen = state.next_gen.max(next_gen);
        state.region_li[region_id].epoch = new_gen;
        state.region_li[region_id].recover_quarantined = false;
        state.region_li[region_id].pending_tmp_cleanup = false;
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
    self
      .commit_reinserts_locked(&mut reinsert_guard, reinserts, reserve_bytes)
      .await
  }
}
