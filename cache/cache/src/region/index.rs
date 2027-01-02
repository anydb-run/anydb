//! Compact zero-heap-allocation `(KeyHash, Slot)` index and per-region live accounting.

use core::mem::{size_of, take};
use std::{collections::VecDeque, rc::Rc};

use hio_fs::File;
use hio_trait::FsExtDriver;
use ihash::{HashSet, HashSetExt, hash64};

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

  #[inline]
  pub(super) const fn from_raw(raw: [u8; 8]) -> Self {
    Self(raw)
  }

  #[inline]
  pub(super) const fn as_bytes(self) -> [u8; 8] {
    self.0
  }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(super) struct Slot {
  epoch: u64,
  off: u32,
  len_and_rid: u32,
  hits: u8,
}

const _: () = assert!(size_of::<Slot>() == 24);

impl Slot {
  #[inline]
  pub(super) fn new(off: u32, frame_len: usize, region_id: u32, epoch: u64) -> Option<Self> {
    if frame_len > MAX_FRAME_LEN || region_id as usize >= MAX_REGION_CNT || epoch == 0 {
      return None;
    }
    Some(Self {
      epoch,
      off,
      len_and_rid: (frame_len as u32) | (region_id << 22),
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
  pub(super) const fn epoch(self) -> u64 {
    self.epoch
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
      && self.epoch() == other.epoch()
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
  pub(super) tail_index_written: bool,
  pub(super) tail_index_dirty: bool,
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
      tail_index_written: false,
      tail_index_dirty: false,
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

#[derive(Clone, Copy)]
#[repr(C)]
struct SlotEntry {
  kh: KeyHash,
  slot: Slot,
}

const _: () = assert!(size_of::<SlotEntry>() == 32);

const BUCKET_EMPTY: u32 = u32::MAX;
const BUCKET_TOMB: u32 = u32::MAX - 1;
const MIN_BUCKETS: usize = 64;

/// Compact flat open-addressed index keeping 1M live 64-bit-epoch entries <= 42 B/entry.
#[derive(Default)]
pub(super) struct SlotTable {
  entries: Vec<SlotEntry>,
  buckets: Vec<u32>,
  free: Vec<u32>,
  live_cnt: usize,
  used_buckets: usize,
}

impl SlotTable {
  #[inline]
  fn mix_kh(kh: KeyHash) -> usize {
    let v = u64::from_le_bytes(kh.0);
    let mixed = v.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut out = 0_usize;
    if let Ok(v) = usize::try_from((mixed ^ (mixed >> 32)) & 0xFFFF_FFFF) {
      out = v;
    }
    out
  }

  #[inline]
  pub(super) fn len(&self) -> usize {
    self.live_cnt
  }

  fn maybe_grow_buckets(&mut self) {
    let needed = self.used_buckets.saturating_add(1);
    if !self.buckets.is_empty() && needed.saturating_mul(4) < self.buckets.len().saturating_mul(3) {
      return;
    }
    let min_for_live = self.live_cnt.saturating_mul(4) / 3 + 2;
    let new_cap = min_for_live.max(MIN_BUCKETS).next_power_of_two();
    self.rebuild_buckets(new_cap);
  }

  fn rebuild_buckets(&mut self, new_cap: usize) {
    let cap = new_cap.max(MIN_BUCKETS).next_power_of_two();
    let mask = cap - 1;
    let mut new_buckets = vec![BUCKET_EMPTY; cap];
    let mut used = 0_usize;
    for (idx, entry) in self.entries.iter().enumerate() {
      if entry.slot.epoch() == 0 {
        continue;
      }
      let Ok(idx_u32) = u32::try_from(idx) else {
        continue;
      };
      let mut b = Self::mix_kh(entry.kh) & mask;
      while new_buckets[b] != BUCKET_EMPTY {
        b = (b + 1) & mask;
      }
      new_buckets[b] = idx_u32;
      used = used.saturating_add(1);
    }
    self.buckets = new_buckets;
    self.used_buckets = used;
  }

  fn find_bucket(&self, kh: KeyHash) -> Option<(usize, usize)> {
    if self.buckets.is_empty() {
      return None;
    }
    let mask = self.buckets.len() - 1;
    let mut b = Self::mix_kh(kh) & mask;
    loop {
      let raw = self.buckets[b];
      if raw == BUCKET_EMPTY {
        return None;
      }
      if raw != BUCKET_TOMB
        && let Ok(idx) = usize::try_from(raw)
        && let Some(entry) = self.entries.get(idx)
        && entry.slot.epoch() != 0
        && entry.kh == kh
      {
        return Some((b, idx));
      }
      b = (b + 1) & mask;
    }
  }

  pub(super) fn get(&self, kh: &KeyHash) -> Option<&Slot> {
    let (_, idx) = self.find_bucket(*kh)?;
    Some(&self.entries[idx].slot)
  }

  pub(super) fn get_mut(&mut self, kh: &KeyHash) -> Option<&mut Slot> {
    let (_, idx) = self.find_bucket(*kh)?;
    Some(&mut self.entries[idx].slot)
  }

  pub(super) fn insert(&mut self, kh: KeyHash, slot: Slot) -> Option<Slot> {
    self.maybe_grow_buckets();
    let mask = self.buckets.len() - 1;
    let mut b = Self::mix_kh(kh) & mask;
    let mut first_tomb: Option<usize> = None;
    loop {
      let raw = self.buckets[b];
      if raw == BUCKET_EMPTY {
        let target_b = match first_tomb {
          Some(tomb_b) => tomb_b,
          None => b,
        };
        if first_tomb.is_none() {
          self.used_buckets = self.used_buckets.saturating_add(1);
        }
        let idx = if let Some(free_idx) = self.free.pop()
          && let Ok(i) = usize::try_from(free_idx)
        {
          self.entries[i] = SlotEntry { kh, slot };
          free_idx
        } else {
          if self.entries.len() == self.entries.capacity() && self.entries.len() >= 1024 {
            let extra = (self.entries.len() / 16).max(16);
            self.entries.reserve_exact(extra);
          }
          let i = self.entries.len();
          let Ok(idx_u32) = u32::try_from(i) else {
            return None;
          };
          self.entries.push(SlotEntry { kh, slot });
          idx_u32
        };
        self.buckets[target_b] = idx;
        self.live_cnt = self.live_cnt.saturating_add(1);
        return None;
      }
      if raw == BUCKET_TOMB {
        if first_tomb.is_none() {
          first_tomb = Some(b);
        }
      } else if let Ok(idx) = usize::try_from(raw)
        && let Some(entry) = self.entries.get_mut(idx)
        && entry.slot.epoch() != 0
        && entry.kh == kh
      {
        let prev = entry.slot;
        entry.slot = slot;
        return Some(prev);
      }
      b = (b + 1) & mask;
    }
  }

  #[inline]
  fn needs_compact_after_remove(&self) -> bool {
    if self.entries.len() > 64 && self.free.len().saturating_mul(4) >= self.entries.len() {
      return true;
    }
    if self.live_cnt == 0 && self.entries.capacity() > 64 {
      return true;
    }
    self.free.len() >= (self.live_cnt / 16).max(64)
      && self.memory_bytes() > self.live_cnt.saturating_mul(47).max(4096)
  }

  fn finish_compact(&mut self, write_idx: usize) {
    self.entries.truncate(write_idx);
    self.free.clear();
    self.free.shrink_to_fit();
    self.live_cnt = write_idx;
    if write_idx == 0 {
      self.entries.shrink_to_fit();
    } else {
      let target_cap = write_idx.saturating_add(write_idx / 16).max(16);
      if self.entries.capacity() > target_cap {
        self.entries.shrink_to(target_cap);
      }
    }
    let min_for_live = write_idx.saturating_mul(4) / 3 + 2;
    let new_cap = min_for_live.max(MIN_BUCKETS).next_power_of_two();
    self.rebuild_buckets(new_cap);
  }

  fn compact_and_shrink(&mut self) {
    let mut write_idx = 0_usize;
    for read_idx in 0..self.entries.len() {
      let entry = self.entries[read_idx];
      if entry.slot.epoch() == 0 {
        continue;
      }
      self.entries[write_idx] = entry;
      write_idx = write_idx.saturating_add(1);
    }
    self.finish_compact(write_idx);
  }

  pub(super) fn remove(&mut self, kh: &KeyHash) -> Option<Slot> {
    let (b, idx) = self.find_bucket(*kh)?;
    let prev = self.entries[idx].slot;
    self.entries[idx].slot.epoch = 0;
    self.buckets[b] = BUCKET_TOMB;
    self.live_cnt = self.live_cnt.saturating_sub(1);
    if let Ok(idx_u32) = u32::try_from(idx) {
      self.free.push(idx_u32);
    }
    if self.needs_compact_after_remove() {
      self.compact_and_shrink();
    }
    Some(prev)
  }

  pub(super) fn retain(&mut self, mut pred: impl FnMut(&KeyHash, &mut Slot) -> bool) {
    let mut write_idx = 0_usize;
    for read_idx in 0..self.entries.len() {
      let mut entry = self.entries[read_idx];
      if entry.slot.epoch() == 0 {
        continue;
      }
      if pred(&entry.kh, &mut entry.slot) {
        self.entries[write_idx] = entry;
        write_idx = write_idx.saturating_add(1);
      }
    }
    self.finish_compact(write_idx);
  }

  pub(super) fn iter(&self) -> impl Iterator<Item = (&KeyHash, &Slot)> {
    self
      .entries
      .iter()
      .filter(|entry| entry.slot.epoch() != 0)
      .map(|entry| (&entry.kh, &entry.slot))
  }

  #[inline]
  pub(super) fn memory_bytes(&self) -> usize {
    self
      .entries
      .capacity()
      .saturating_mul(size_of::<SlotEntry>())
      .saturating_add(self.buckets.capacity().saturating_mul(size_of::<u32>()))
      .saturating_add(self.free.capacity().saturating_mul(size_of::<u32>()))
  }
}

pub(super) struct CacheState<D: FsExtDriver> {
  pub(super) region_li: Vec<RegionMeta<D>>,
  pub(super) index: SlotTable,
  pub(super) active_id: usize,
  pub(super) next_gen: u64,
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
    cur != 0 && cur == slot.epoch()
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
      self.region_li[prev_rid].tail_index_dirty = true;
      self.total_live_bytes = self.total_live_bytes.saturating_sub(prev_len);
      self.total_live_entries = self.total_live_entries.saturating_sub(1);
    }
    let rid = new_slot.region_id();
    let flen = u64::from(new_slot.frame_len());
    self.region_li[rid].live_bytes = self.region_li[rid].live_bytes.saturating_add(flen);
    self.region_li[rid].live_entries = self.region_li[rid].live_entries.saturating_add(1);
    self.region_li[rid].tail_index_dirty = true;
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
      self.region_li[rid].tail_index_dirty = true;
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
      if epoch != 0 && epoch == cur.epoch() {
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
              && epoch == slot.epoch()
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
    self
      .unconfirmed_direct
      .retain(|&(_, rid, _)| rid != region_id);
  }

  pub(super) fn compact_if_oversized(&mut self) {
    let compact_floor = (self.total_live_entries as usize)
      .saturating_mul(2)
      .max(COMPACT_MIN_INDEX_LEN);
    if self.index.len() > compact_floor {
      let regions = &self.region_li;
      self.index.retain(|_, slot| {
        let cur = regions[slot.region_id()].epoch;
        cur != 0 && cur == slot.epoch()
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
    self.index.memory_bytes()
  }
}
