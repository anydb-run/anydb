//! Compact zero-heap-allocation `(KeyHash, Slot)` index and per-region live accounting.

use core::mem::{size_of, take};
use std::{collections::VecDeque, rc::Rc};

use hio_fs::File;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashSet, HashSetExt, hash64};

use super::round_up;
use crate::format::{BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, encode_tombstone_into};

pub(super) const MAX_REGION_CNT: usize = 1024;
pub(super) const MAX_FRAME_LEN: usize = (1 << 22) - 1;
const COMPACT_MIN_INDEX_LEN: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct KeyHash([u8; 8]);

impl KeyHash {
  #[inline]
  pub(super) fn from_bytes(key: &[u8]) -> Self {
    Self(hash64(key).to_le_bytes())
  }
}

#[derive(Clone, Copy)]
#[repr(C, packed)]
pub(super) struct Slot {
  off: u32,
  len_and_rid: u32,
  epoch_lo: u32,
  hits: u8,
}

const _: () = assert!(size_of::<Slot>() == 13);
const _: () = assert!(size_of::<(KeyHash, Slot)>() == 21);

impl Slot {
  #[inline]
  pub(super) fn new(off: u32, frame_len: usize, region_id: u32, epoch: u64) -> Option<Self> {
    if frame_len > MAX_FRAME_LEN || region_id as usize >= MAX_REGION_CNT || epoch == 0 {
      return None;
    }
    Some(Self {
      off,
      len_and_rid: (frame_len as u32) | (region_id << 22),
      epoch_lo: epoch as u32,
      hits: 0,
    })
  }

  #[inline]
  pub(super) const fn off(self) -> u32 {
    self.off
  }

  #[inline]
  pub(super) const fn frame_len(self) -> u32 {
    self.len_and_rid & (MAX_FRAME_LEN as u32)
  }

  #[inline]
  pub(super) const fn region_id(self) -> usize {
    (self.len_and_rid >> 22) as usize
  }

  #[inline]
  pub(super) const fn epoch_lo(self) -> u32 {
    self.epoch_lo
  }

  #[inline]
  pub(super) const fn hits(self) -> u8 {
    self.hits
  }

  #[inline]
  pub(super) fn bump_hit(&mut self) {
    self.hits = self.hits.saturating_add(1);
  }

  #[inline]
  pub(super) const fn same_entry(self, other: Self) -> bool {
    self.region_id() == other.region_id()
      && self.epoch_lo() == other.epoch_lo()
      && self.off() == other.off()
  }
}

pub(super) struct RegionMeta<D: FsExtDriver> {
  pub(super) epoch: u64,
  pub(super) write_off: u64,
  pub(super) last_batch_crc: u32,
  pub(super) live_bytes: u64,
  pub(super) live_entries: u64,
  pub(super) file: Option<Rc<File<D>>>,
  pub(super) quarantined: bool,
  pub(super) recover_quarantined: bool,
  pub(super) pending_tmp_cleanup: bool,
  pub(super) hot_keys: Vec<KeyHash>,
}

impl<D: FsExtDriver> RegionMeta<D> {
  pub(super) const fn empty(write_off: u64) -> Self {
    Self {
      epoch: 0,
      write_off,
      last_batch_crc: 0,
      live_bytes: 0,
      live_entries: 0,
      file: None,
      quarantined: false,
      recover_quarantined: false,
      pending_tmp_cleanup: false,
      hot_keys: Vec::new(),
    }
  }
}

pub(super) struct InflightDirect {
  pub(super) kh: KeyHash,
  pub(super) region_id: usize,
  pub(super) epoch: u64,
  pub(super) removed: bool,
}

pub(super) struct InflightReinsert {
  pub(super) kh: KeyHash,
  pub(super) removed: bool,
}

pub(super) struct CacheState<D: FsExtDriver> {
  pub(super) region_li: Vec<RegionMeta<D>>,
  pub(super) index: HashMap<KeyHash, Slot>,
  pub(super) active_id: usize,
  pub(super) next_gen: u64,
  pub(super) last_wrap_purge_gen: u64,
  pub(super) total_live_bytes: u64,
  pub(super) total_live_entries: u64,
  pub(super) evicted_region_cnt: u64,
  pub(super) evicted_entry_cnt: u64,
  pub(super) reinserted_entry_cnt: u64,
  pub(super) reinserted_bytes: u64,
  pub(super) recover_corrupt_region_cnt: u64,
  pub(super) last_recover_peak_bytes: usize,
  pub(super) stage_base_off: u64,
  pub(super) stage_buf: Vec<u8>,
  pub(super) stage_entry_cnt: u32,
  pub(super) dirty_stage: bool,
  pub(super) flushing_stage: bool,
  pub(super) reclaiming: bool,
  pub(super) active_tainted: bool,
  pub(super) inflight_direct: Vec<InflightDirect>,
  pub(super) reinsert_inflight: Vec<InflightReinsert>,
  pub(super) unconfirmed_direct: Vec<(KeyHash, usize, u64)>,
  pub(super) pending_tombstones: VecDeque<Box<[u8]>>,
  pub(super) direct_active: bool,
}

impl<D: FsExtDriver> CacheState<D> {
  #[inline]
  pub(super) fn is_all_quarantined(&self) -> bool {
    self.region_li.iter().all(|meta| meta.quarantined)
  }

  pub(super) fn next_writable_region(&self, align: usize, invalid_ratio_pct: u8) -> Option<usize> {
    let cnt = self.region_li.len();
    let threshold = u128::from(invalid_ratio_pct);
    let align_u64 = align as u64;
    let mut fallback: Option<usize> = None;
    let mut best_rid: Option<usize> = None;
    let mut best_invalid = 0_u128;
    let mut best_written = 1_u128;

    for step in 1..cnt {
      let rid = (self.active_id + step) % cnt;
      let Some(meta) = self.region_li.get(rid) else {
        continue;
      };
      if meta.quarantined {
        continue;
      }
      if fallback.is_none() {
        fallback = Some(rid);
      }
      let (invalid, written) = if meta.epoch == 0 || meta.write_off <= align_u64 {
        (1_u128, 1_u128)
      } else {
        let written = meta.write_off.saturating_sub(align_u64);
        let invalid = written.saturating_sub(meta.live_bytes);
        (u128::from(invalid), u128::from(written))
      };
      if invalid.saturating_mul(100) < written.saturating_mul(threshold) {
        continue;
      }
      if best_rid.is_none()
        || invalid.saturating_mul(best_written) > best_invalid.saturating_mul(written)
      {
        best_rid = Some(rid);
        best_invalid = invalid;
        best_written = written;
      }
    }

    if let Some(rid) = best_rid {
      return Some(rid);
    }
    if let Some(rid) = fallback {
      return Some(rid);
    }
    self
      .region_li
      .get(self.active_id)
      .filter(|meta| !meta.quarantined)
      .map(|_| self.active_id)
  }

  #[inline]
  pub(super) fn is_slot_live(&self, slot: Slot) -> bool {
    let cur = self.region_li[slot.region_id()].epoch;
    cur != 0 && (cur as u32) == slot.epoch_lo()
  }

  pub(super) fn insert_slot(&mut self, kh: KeyHash, new_slot: Slot) {
    if let Some(prev) = self.index.insert(kh, new_slot)
      && self.is_slot_live(prev)
    {
      let prev_rid = prev.region_id();
      let prev_len = u64::from(prev.frame_len());
      self.region_li[prev_rid].live_bytes =
        self.region_li[prev_rid].live_bytes.saturating_sub(prev_len);
      self.region_li[prev_rid].live_entries =
        self.region_li[prev_rid].live_entries.saturating_sub(1);
      self.total_live_bytes = self.total_live_bytes.saturating_sub(prev_len);
      self.total_live_entries = self.total_live_entries.saturating_sub(1);
    }
    let rid = new_slot.region_id();
    let flen = u64::from(new_slot.frame_len());
    self.region_li[rid].live_bytes = self.region_li[rid].live_bytes.saturating_add(flen);
    self.region_li[rid].live_entries = self.region_li[rid].live_entries.saturating_add(1);
    self.total_live_bytes = self.total_live_bytes.saturating_add(flen);
    self.total_live_entries = self.total_live_entries.saturating_add(1);
  }

  pub(super) fn remove_live(&mut self, kh: KeyHash) -> bool {
    let Some(removed) = self.index.remove(&kh) else {
      return false;
    };
    if self.is_slot_live(removed) {
      let rid = removed.region_id();
      let flen = u64::from(removed.frame_len());
      self.region_li[rid].live_bytes = self.region_li[rid].live_bytes.saturating_sub(flen);
      self.region_li[rid].live_entries = self.region_li[rid].live_entries.saturating_sub(1);
      self.total_live_bytes = self.total_live_bytes.saturating_sub(flen);
      self.total_live_entries = self.total_live_entries.saturating_sub(1);
      true
    } else {
      false
    }
  }

  pub(super) fn bump_hit_if_same(&mut self, kh: KeyHash, expected: Slot, hot_hit_threshold: u8) {
    let mut crossed_threshold = None;
    if let Some(cur) = self.index.get_mut(&kh)
      && cur.same_entry(expected)
    {
      let rid = cur.region_id();
      let epoch = self.region_li[rid].epoch;
      if epoch != 0 && (epoch as u32) == cur.epoch_lo() {
        let prev_hits = cur.hits();
        cur.bump_hit();
        if prev_hits < hot_hit_threshold && cur.hits() >= hot_hit_threshold {
          crossed_threshold = Some((rid, epoch));
        }
      }
    }
    if let Some((rid, epoch)) = crossed_threshold {
      self.region_li[rid].hot_keys.push(kh);
      let prune_cap = (self.region_li[rid].live_entries as usize)
        .saturating_mul(2)
        .max(1024);
      if self.region_li[rid].hot_keys.len() > prune_cap {
        let mut seen = HashSet::with_capacity(self.region_li[rid].live_entries as usize);
        let index = &self.index;
        let mut hot = take(&mut self.region_li[rid].hot_keys);
        hot.retain(|&cand_kh| {
          index.get(&cand_kh).is_some_and(|slot| {
            slot.region_id() == rid
              && (epoch as u32) == slot.epoch_lo()
              && slot.hits() >= hot_hit_threshold
              && seen.insert(cand_kh)
          })
        });
        self.region_li[rid].hot_keys = hot;
      }
    }
  }

  pub(super) fn remove_if_same(&mut self, kh: KeyHash, expected: Slot) {
    if let Some(&cur) = self.index.get(&kh)
      && cur.same_entry(expected)
    {
      self.remove_live(kh);
    }
  }

  pub(super) fn evict_stale_if_same(&mut self, kh: KeyHash, expected: Slot) {
    if let Some(&cur) = self.index.get(&kh)
      && cur.same_entry(expected)
      && !self.is_slot_live(cur)
    {
      self.index.remove(&kh);
    }
  }

  pub(super) fn invalidate_region_for_reclaim(
    &mut self,
    region_id: usize,
    new_gen: u64,
    align: usize,
    deferred_evict_cnt: u64,
  ) {
    let meta = &mut self.region_li[region_id];
    if meta.epoch > 0 {
      self.total_live_bytes = self.total_live_bytes.saturating_sub(meta.live_bytes);
      self.total_live_entries = self.total_live_entries.saturating_sub(meta.live_entries);
      self.evicted_entry_cnt = self
        .evicted_entry_cnt
        .saturating_add(meta.live_entries.saturating_sub(deferred_evict_cnt));
      self.evicted_region_cnt = self.evicted_region_cnt.saturating_add(1);
    }
    let quarantined = meta.quarantined;
    let pending_tmp_cleanup = meta.pending_tmp_cleanup;
    let existing = meta.file.take();
    *meta = RegionMeta {
      file: existing,
      quarantined,
      pending_tmp_cleanup,
      ..RegionMeta::empty(align as u64)
    };
    if region_id == self.active_id {
      self.active_tainted = true;
      self.stage_base_off = align as u64;
      self.stage_buf.clear();
      self.stage_entry_cnt = 0;
      self.dirty_stage = false;
    }
    self.purge_before_epoch_wrap(region_id, new_gen);
    self
      .unconfirmed_direct
      .retain(|&(_, rid, _)| rid != region_id);
  }

  pub(super) fn purge_before_epoch_wrap(&mut self, reclaiming_rid: usize, new_gen: u64) {
    if new_gen.saturating_sub(self.last_wrap_purge_gen) >= (1_u64 << 31) {
      let regions = &self.region_li;
      self.index.retain(|_, slot| {
        let rid = slot.region_id();
        rid != reclaiming_rid
          && regions[rid].epoch != 0
          && (regions[rid].epoch as u32) == slot.epoch_lo()
      });
      self.last_wrap_purge_gen = new_gen;
    }
  }

  pub(super) fn compact_if_oversized(&mut self) {
    let compact_floor = (self.total_live_entries as usize)
      .saturating_mul(2)
      .max(COMPACT_MIN_INDEX_LEN);
    if self.index.len() > compact_floor {
      let regions = &self.region_li;
      self.index.retain(|_, slot| {
        let cur = regions[slot.region_id()].epoch;
        cur != 0 && (cur as u32) == slot.epoch_lo()
      });
    }
  }

  pub(super) fn stage_tombstone(
    &mut self,
    key: &[u8],
    align: usize,
    effective_region_byte: u64,
    write_buf_byte: usize,
  ) {
    if key.is_empty() {
      return;
    }
    if self.flushing_stage
      || self.active_tainted
      || self.reclaiming
      || self.region_li[self.active_id].recover_quarantined
    {
      self.pending_tombstones.push_back(Box::from(key));
      return;
    }
    let Some(frame_len) = ENTRY_HDR_LEN.checked_add(key.len()) else {
      return;
    };
    let cur_prefix = if self.stage_buf.is_empty() {
      BATCH_HDR_LEN
    } else {
      self.stage_buf.len()
    };
    let Some(raw_total) = cur_prefix
      .checked_add(frame_len)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
    else {
      self.pending_tombstones.push_back(Box::from(key));
      return;
    };
    if raw_total > write_buf_byte {
      self.pending_tombstones.push_back(Box::from(key));
      return;
    }
    let needed_aligned = round_up(raw_total, align);
    if self.stage_base_off.saturating_add(needed_aligned as u64) > effective_region_byte {
      self.pending_tombstones.push_back(Box::from(key));
      return;
    }
    let active_id = self.active_id;
    let epoch = self.region_li[active_id].epoch;
    let was_empty = self.stage_buf.is_empty();
    if was_empty {
      self.stage_buf.resize(BATCH_HDR_LEN, 0);
    }
    if encode_tombstone_into(active_id as u32, epoch, key, &mut self.stage_buf).is_some() {
      self.dirty_stage = true;
      self.stage_entry_cnt = self.stage_entry_cnt.saturating_add(1);
    } else {
      if was_empty {
        self.stage_buf.clear();
      }
      self.pending_tombstones.push_back(Box::from(key));
    }
  }

  #[inline]
  pub(super) fn index_memory_bytes(&self) -> usize {
    let cap = self.index.capacity();
    if cap == 0 {
      return 0;
    }
    let buckets = ((cap.saturating_mul(8) / 7).max(cap + 1)).next_power_of_two();
    buckets.saturating_mul(size_of::<(KeyHash, Slot)>() + 1)
  }
}
