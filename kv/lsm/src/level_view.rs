//! Hierarchical level index organizing L0 (newest-first) and L1+ sorted runs for O(log M) reads.

use core::cmp::{Ordering, Reverse};
use std::rc::Rc;

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, Manifest, ManifestCheckpoint, ManifestHeaderRef, ManifestLimits,
  SstMeta, VersionEdit, apply_checkpoint_delta, validate_edit_against_header,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{LsmErr, LsmResult},
  keys::compare_domain_keys,
  point_cands::PointCands,
  scan::{PrefixScanReq, sst_overlaps},
};

const DEL_SET_THRESHOLD: usize = 8;
/// SST ID reservation batch size persisted before writing L0 SST objects.
pub(crate) const SST_ID_RESERVE_BATCH: u64 = 16;

const EDIT_SEQ_OVERFLOW: &str = "manifest edit_seq u64 overflow";
fn edit_seq_overflow() -> LsmErr {
  LsmErr::Format(FormatErr::InvalidBlock(EDIT_SEQ_OVERFLOW.into()))
}

/// Compact header metadata for the committed Manifest without duplicating `sst_li`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestHead {
  pub(crate) shard_id: u64,
  pub(crate) epoch: u64,
  pub(crate) edit_seq: u64,
  pub(crate) next_sst_id: u64,
  pub(crate) reserved_sst_floor: u64,
  alloc_sst_next: u64,
  pub(crate) reserved_sst_end: u64,
  pub(crate) wal_flushed_seq: u64,
  pub(crate) wal_replay_seq: u64,
  pub(crate) low_watermark_seq: u64,
  pub(crate) checkpoints: Vec<ManifestCheckpoint>,
}

impl ManifestHead {
  pub(crate) fn from_manifest(manifest: &Manifest) -> Self {
    Self::from_manifest_with_reservation(manifest, manifest.next_sst_id)
  }

  pub(crate) fn from_manifest_with_reservation(manifest: &Manifest, alloc_sst_next: u64) -> Self {
    let reserved_sst_end = manifest.next_sst_id;
    Self {
      shard_id: manifest.shard_id,
      epoch: manifest.epoch,
      edit_seq: manifest.edit_seq,
      next_sst_id: manifest.next_sst_id,
      reserved_sst_floor: manifest.reserved_sst_floor,
      alloc_sst_next: alloc_sst_next.min(reserved_sst_end),
      reserved_sst_end,
      wal_flushed_seq: manifest.wal_flushed_seq,
      wal_replay_seq: manifest.wal_replay_seq,
      low_watermark_seq: manifest.low_watermark_seq,
      checkpoints: manifest.checkpoints.clone(),
    }
  }

  pub(crate) fn to_manifest(&self, sst_li: Vec<SstMeta>) -> Manifest {
    Manifest {
      shard_id: self.shard_id,
      epoch: self.epoch,
      edit_seq: self.edit_seq,
      next_sst_id: self.next_sst_id,
      wal_flushed_seq: self.wal_flushed_seq,
      wal_replay_seq: self.wal_replay_seq,
      low_watermark_seq: self.low_watermark_seq,
      sst_li,
      checkpoints: self.checkpoints.clone(),
      reserved_sst_floor: self.reserved_sst_floor,
    }
  }

  pub(crate) fn new_edit(&self, epoch: u64) -> LsmResult<VersionEdit> {
    let edit_seq = self.edit_seq.checked_add(1).ok_or_else(edit_seq_overflow)?;
    Ok(VersionEdit {
      shard_id: self.shard_id,
      edit_seq,
      epoch,
      next_sst_id: self.next_sst_id,
      wal_flushed_seq: self.wal_flushed_seq,
      low_watermark_seq: self.low_watermark_seq,
      add_sst_li: Vec::new(),
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: self.reserved_sst_floor,
      wal_replay_seq: self.wal_replay_seq,
    })
  }

  #[inline]
  pub(crate) fn has_reserved_sst_id(&self) -> bool {
    self.alloc_sst_next < self.reserved_sst_end
  }

  #[inline]
  pub(crate) fn take_reserved_sst_id(&mut self) -> Option<u64> {
    if self.alloc_sst_next < self.reserved_sst_end {
      let id = self.alloc_sst_next;
      self.alloc_sst_next = id.saturating_add(1);
      Some(id)
    } else {
      None
    }
  }

  #[inline]
  pub(crate) fn grant_reserved_range(&mut self, start: u64) {
    self.alloc_sst_next = self.alloc_sst_next.max(start).min(self.next_sst_id);
    self.reserved_sst_end = self.next_sst_id;
  }

  pub(crate) fn build_reserve_sst_id_edit(
    &self,
    epoch: u64,
    batch_len: u64,
    min_start: u64,
    pending_flush: bool,
  ) -> LsmResult<(u64, VersionEdit)> {
    let start = self.next_sst_id.max(min_start).max(1);
    let mut edit = self.new_edit(epoch)?;
    edit.next_sst_id = start.saturating_add(batch_len.max(1));
    if !pending_flush {
      edit.reserved_sst_floor = self.reserved_sst_floor.max(start);
    }
    Ok((start, edit))
  }

  /// Persist the post-publication cursor used by apply_edit_tail. A pending flush
  /// can still own an earlier ID, so keep its entire reservation until it commits.
  pub(crate) fn record_sst_output(&self, edit: &mut VersionEdit, max_id: u64, pending_flush: bool) {
    let next = max_id.saturating_add(1);
    edit.next_sst_id = self.next_sst_id.max(next);
    if !pending_flush {
      edit.reserved_sst_floor = self.reserved_sst_floor.max(self.alloc_sst_next).max(next);
    }
  }

  pub(crate) fn build_flush_edit(
    &self,
    epoch: u64,
    flushed_seq: u64,
    wal_replay_seq: u64,
    metas: Vec<SstMeta>,
  ) -> LsmResult<VersionEdit> {
    let mut edit = self.new_edit(epoch)?;
    let max_id = metas.iter().map(|m| m.sst_id).max().unwrap_or(0);
    if max_id > 0 {
      self.record_sst_output(&mut edit, max_id, false);
    }
    edit.wal_flushed_seq = self.wal_flushed_seq.max(flushed_seq);
    edit.wal_replay_seq = self.wal_replay_seq.max(wal_replay_seq);
    edit.add_sst_li = metas;
    Ok(edit)
  }

  /// Builds the edit that registers a read-view checkpoint identified by the next published
  /// monotonic `edit_seq` of this shard manifest. The persisted sequence spans generations,
  /// is never derived from the live SST set, and refuses to issue on overflow.
  pub(crate) fn build_register_checkpoint_edit(
    &self,
    epoch: u64,
    live_sst_ids: &HashSet<u64>,
    ttl_ms: u64,
    now_wall_ms: u64,
  ) -> LsmResult<(VersionEdit, ManifestCheckpoint)> {
    let mut edit = self.new_edit(epoch)?;
    let version = edit.edit_seq;
    // Refuse to reuse any already issued identity at or above the next edit sequence.
    if self.checkpoints.iter().any(|cp| cp.id >= version) {
      return Err(LsmErr::ManifestConflict { version });
    }
    let mut sst_id_li: Vec<u64> = live_sst_ids.iter().copied().collect();
    sst_id_li.sort_unstable();
    let ckpt = ManifestCheckpoint {
      id: edit.edit_seq,
      manifest_seq: self.edit_seq,
      expire_wall_ms: now_wall_ms.saturating_add(ttl_ms.max(1)),
      sst_id_li,
    };
    edit.del_checkpoint_id_li = self
      .checkpoints
      .iter()
      .filter(|cp| now_wall_ms >= cp.expire_wall_ms)
      .map(|cp| cp.id)
      .collect();
    edit.add_checkpoints = vec![ckpt.clone()];
    Ok((edit, ckpt))
  }

  pub(crate) fn apply_edit_tail(&mut self, edit: &VersionEdit, max_added: u64) {
    self.edit_seq = edit.edit_seq;
    self.epoch = edit.epoch;
    self.next_sst_id = self
      .next_sst_id
      .max(edit.next_sst_id)
      .max(max_added.saturating_add(1));
    self.reserved_sst_floor = self.reserved_sst_floor.max(edit.reserved_sst_floor);
    if max_added > 0 {
      self.alloc_sst_next = self.alloc_sst_next.max(max_added.saturating_add(1));
      if self.alloc_sst_next > self.reserved_sst_end {
        self.reserved_sst_end = self.alloc_sst_next;
      }
    }
    self.wal_flushed_seq = self.wal_flushed_seq.max(edit.wal_flushed_seq);
    self.wal_replay_seq = self.wal_replay_seq.max(edit.wal_replay_seq);
    self.low_watermark_seq = self.low_watermark_seq.max(edit.low_watermark_seq);
    apply_checkpoint_delta(&mut self.checkpoints, edit);
  }
}

/// Diagnostic snapshot of level-view COW backing pointers and edit comparison count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelViewStats {
  /// Raw pointer address of the L0 `Rc<Vec<Rc<SstMeta>>>` allocation.
  pub l0_vec_ptr: usize,
  /// `(level, ptr_addr)` pairs for each non-empty L1+ `Rc<Vec<Rc<SstMeta>>>` allocation.
  pub level_vec_ptrs: Vec<(u8, usize)>,
  /// Total active SST entries stored in the level view.
  pub total_sst_cnt: usize,
  /// Cumulative `sst_id` and key comparisons executed inside `LevelView::apply_edit`.
  pub edit_cmp_cnt: u64,
  /// `(rc_meta_ptr, min_key_ptr, strong_cnt)` for the first L1+ SST entry, if any.
  pub first_l1_meta_info: Option<(usize, usize, usize)>,
}

#[derive(Clone, Debug)]
struct SortedRunLevel {
  level: u8,
  sst_li: Rc<Vec<Rc<SstMeta>>>,
  non_overlapping: bool,
}

impl SortedRunLevel {
  fn new(level: u8) -> Self {
    Self {
      level,
      sst_li: Rc::new(Vec::new()),
      non_overlapping: true,
    }
  }

  fn sort_and_check(&mut self, domain: FilterKeyDomain, cmp_cnt: &mut u64) {
    Rc::make_mut(&mut self.sst_li).sort_by(|a, b| {
      *cmp_cnt = cmp_cnt.saturating_add(1);
      compare_domain_keys(domain, &a.min_key, &b.min_key).then_with(|| b.sst_id.cmp(&a.sst_id))
    });
    self.recompute_non_overlapping(domain, cmp_cnt);
  }

  fn recompute_non_overlapping(&mut self, domain: FilterKeyDomain, cmp_cnt: &mut u64) {
    self.non_overlapping = self.sst_li.windows(2).all(|w| {
      *cmp_cnt = cmp_cnt.saturating_add(1);
      compare_domain_keys(domain, &w[0].max_key, &w[1].min_key) == Ordering::Less
    });
  }
}

/// Authoritative in-memory level view holding shared `Rc<SstMeta>` entries with per-level COW.
#[derive(Clone, Debug, Default)]
pub(crate) struct LevelView {
  domain: FilterKeyDomain,
  l0_li: Rc<Vec<Rc<SstMeta>>>,
  levels: Vec<SortedRunLevel>,
  edit_cmp_cnt: u64,
}

impl LevelView {
  /// Builds the authoritative level view by moving `SstMeta` entries under explicit key `domain`.
  pub(crate) fn from_sst_li_with_domain(sst_li: Vec<SstMeta>, domain: FilterKeyDomain) -> Self {
    let mut view = Self {
      domain,
      ..Self::default()
    };
    let mut l0 = Vec::new();
    for meta in sst_li {
      let rc = Rc::new(meta);
      if rc.level == 0 {
        l0.push(rc);
      } else {
        match view.levels.binary_search_by_key(&rc.level, |l| l.level) {
          Ok(idx) => Rc::make_mut(&mut view.levels[idx].sst_li).push(rc),
          Err(idx) => {
            let mut lvl = SortedRunLevel::new(rc.level);
            Rc::make_mut(&mut lvl.sst_li).push(rc);
            view.levels.insert(idx, lvl);
          }
        }
      }
    }
    l0.sort_by_key(|a| Reverse(a.sst_id));
    view.l0_li = Rc::new(l0);
    let mut dummy_cmp = 0_u64;
    for lvl in &mut view.levels {
      lvl.sort_and_check(domain, &mut dummy_cmp);
    }
    view
  }

  /// Exports a cloned flat `Vec<SstMeta>` snapshot on demand for callers or Manifest checkpoints.
  pub(crate) fn export_sst_li(&self) -> Vec<SstMeta> {
    let mut out = Vec::with_capacity(self.total_sst_cnt());
    for meta in self.l0_li.iter() {
      out.push((**meta).clone());
    }
    for lvl in &self.levels {
      for meta in lvl.sst_li.iter() {
        out.push((**meta).clone());
      }
    }
    out
  }

  /// Returns diagnostic COW slice pointers, SST counts, and cumulative edit comparisons.
  pub(crate) fn stats(&self) -> LevelViewStats {
    let level_vec_ptrs: Vec<(u8, usize)> = self
      .levels
      .iter()
      .map(|lvl| (lvl.level, Rc::as_ptr(&lvl.sst_li) as usize))
      .collect();
    let first_l1_meta_info = self
      .levels
      .first()
      .and_then(|lvl| lvl.sst_li.first())
      .map(|meta| {
        (
          Rc::as_ptr(meta) as usize,
          meta.min_key.as_ptr() as usize,
          Rc::strong_count(meta),
        )
      });
    LevelViewStats {
      l0_vec_ptr: Rc::as_ptr(&self.l0_li) as usize,
      level_vec_ptrs,
      total_sst_cnt: self.total_sst_cnt(),
      edit_cmp_cnt: self.edit_cmp_cnt,
      first_l1_meta_info,
    }
  }

  fn total_sst_cnt(&self) -> usize {
    let mut total = self.l0_li.len();
    for lvl in &self.levels {
      total = total.saturating_add(lvl.sst_li.len());
    }
    total
  }

  /// Incrementally applies an owned edit batch using per-level COW and `O(N + M)` batch deletion.
  pub(crate) fn apply_edit_owned(&mut self, add_sst_li: Vec<SstMeta>, del_sst_id_li: &[u64]) {
    if !del_sst_id_li.is_empty() {
      let del_set = if del_sst_id_li.len() > DEL_SET_THRESHOLD {
        let mut set = HashSet::with_capacity(del_sst_id_li.len());
        for &id in del_sst_id_li {
          set.insert(id);
        }
        Some(set)
      } else {
        None
      };

      let _ = Self::retain_sst_list(
        &mut self.l0_li,
        del_sst_id_li,
        del_set.as_ref(),
        &mut self.edit_cmp_cnt,
      );
      for lvl in &mut self.levels {
        let changed = Self::retain_sst_list(
          &mut lvl.sst_li,
          del_sst_id_li,
          del_set.as_ref(),
          &mut self.edit_cmp_cnt,
        );
        if changed && !lvl.non_overlapping {
          lvl.recompute_non_overlapping(self.domain, &mut self.edit_cmp_cnt);
        }
      }
      self.levels.retain(|lvl| !lvl.sst_li.is_empty());
    }

    if add_sst_li.is_empty() {
      return;
    }

    let mut l0_added: Vec<Rc<SstMeta>> = Vec::new();
    let mut sorted_added: Vec<Rc<SstMeta>> = Vec::new();
    for meta in add_sst_li {
      let rc = Rc::new(meta);
      if rc.level == 0 {
        l0_added.push(rc);
      } else {
        sorted_added.push(rc);
      }
    }

    if !l0_added.is_empty() {
      self.apply_l0_additions(l0_added);
    }
    if !sorted_added.is_empty() {
      self.apply_sorted_additions(sorted_added);
    }
  }

  fn retain_sst_list(
    list: &mut Rc<Vec<Rc<SstMeta>>>,
    del_li: &[u64],
    del_set: Option<&HashSet<u64>>,
    cmp_cnt: &mut u64,
  ) -> bool {
    let is_deleted = |id: u64, cnt: &mut u64| -> bool {
      if let Some(set) = del_set {
        *cnt = cnt.saturating_add(1);
        set.contains(&id)
      } else {
        for &del_id in del_li {
          *cnt = cnt.saturating_add(1);
          if id == del_id {
            return true;
          }
        }
        false
      }
    };

    if Rc::strong_count(list) == 1 {
      let vec = Rc::make_mut(list);
      let before = vec.len();
      vec.retain(|m| !is_deleted(m.sst_id, cmp_cnt));
      return vec.len() != before;
    }

    // Only COW-clone a shared level slice when at least one entry is actually deleted.
    if !list.iter().any(|m| is_deleted(m.sst_id, cmp_cnt)) {
      return false;
    }
    let next: Vec<Rc<SstMeta>> = list
      .iter()
      .filter(|m| !is_deleted(m.sst_id, cmp_cnt))
      .cloned()
      .collect();
    *list = Rc::new(next);
    true
  }

  fn apply_l0_additions(&mut self, mut added: Vec<Rc<SstMeta>>) {
    let vec = Rc::make_mut(&mut self.l0_li);
    if added.len() == 1
      && let Some(meta) = added.pop()
    {
      if vec.first().is_none_or(|head| {
        self.edit_cmp_cnt = self.edit_cmp_cnt.saturating_add(1);
        meta.sst_id > head.sst_id
      }) {
        vec.insert(0, meta);
      } else {
        let cmp_cnt = &mut self.edit_cmp_cnt;
        let pos = vec.partition_point(|m| {
          *cmp_cnt = cmp_cnt.saturating_add(1);
          m.sst_id > meta.sst_id
        });
        vec.insert(pos, meta);
      }
      return;
    }
    vec.extend(added);
    let cmp_cnt = &mut self.edit_cmp_cnt;
    vec.sort_by(|a, b| {
      *cmp_cnt = cmp_cnt.saturating_add(1);
      b.sst_id.cmp(&a.sst_id)
    });
  }

  fn apply_sorted_additions(&mut self, mut added: Vec<Rc<SstMeta>>) {
    if added.len() == 1
      && let Some(meta) = added.pop()
    {
      self.insert_single_sorted(meta);
      return;
    }
    added.sort_by_key(|m| m.level);
    let mut iter = added.into_iter().peekable();
    while let Some(first) = iter.next() {
      let lvl_num = first.level;
      let mut batch = vec![first];
      while let Some(next_item) = iter.peek() {
        if next_item.level != lvl_num {
          break;
        }
        if let Some(item) = iter.next() {
          batch.push(item);
        }
      }
      if batch.len() == 1
        && let Some(single) = batch.pop()
      {
        self.insert_single_sorted(single);
        continue;
      }
      match self.levels.binary_search_by_key(&lvl_num, |l| l.level) {
        Ok(idx) => {
          let lvl = &mut self.levels[idx];
          Rc::make_mut(&mut lvl.sst_li).extend(batch);
          lvl.sort_and_check(self.domain, &mut self.edit_cmp_cnt);
        }
        Err(idx) => {
          let mut lvl = SortedRunLevel::new(lvl_num);
          lvl.sst_li = Rc::new(batch);
          lvl.sort_and_check(self.domain, &mut self.edit_cmp_cnt);
          self.levels.insert(idx, lvl);
        }
      }
    }
  }

  fn insert_single_sorted(&mut self, meta: Rc<SstMeta>) {
    let domain = self.domain;
    match self.levels.binary_search_by_key(&meta.level, |l| l.level) {
      Ok(idx) => {
        let lvl = &mut self.levels[idx];
        let vec = Rc::make_mut(&mut lvl.sst_li);
        let cmp_cnt = &mut self.edit_cmp_cnt;
        let pos = vec.partition_point(|m| {
          *cmp_cnt = cmp_cnt.saturating_add(1);
          match compare_domain_keys(domain, &m.min_key, &meta.min_key) {
            Ordering::Less => true,
            Ordering::Equal => m.sst_id > meta.sst_id,
            Ordering::Greater => false,
          }
        });
        vec.insert(pos, meta);
        if lvl.non_overlapping {
          if pos > 0 {
            self.edit_cmp_cnt = self.edit_cmp_cnt.saturating_add(1);
            if compare_domain_keys(domain, &vec[pos - 1].max_key, &vec[pos].min_key)
              != Ordering::Less
            {
              lvl.non_overlapping = false;
            }
          }
          if lvl.non_overlapping && pos + 1 < vec.len() {
            self.edit_cmp_cnt = self.edit_cmp_cnt.saturating_add(1);
            if compare_domain_keys(domain, &vec[pos].max_key, &vec[pos + 1].min_key)
              != Ordering::Less
            {
              lvl.non_overlapping = false;
            }
          }
        }
      }
      Err(idx) => {
        let mut lvl = SortedRunLevel::new(meta.level);
        lvl.sst_li = Rc::new(vec![meta]);
        self.levels.insert(idx, lvl);
      }
    }
  }

  /// Collects SST candidates covering `key` in strict read priority order:
  /// L0 (newest -> oldest), followed by L1, L2, ... via O(log M) binary search when disjoint.
  ///
  /// Returns the number of L0 candidates placed at the front of `out`.
  pub(crate) fn point_candidates<'a>(&'a self, key: &[u8]) -> (usize, PointCands<'a>) {
    let mut out = PointCands::new();
    let domain = self.domain;
    for meta in self.l0_li.iter() {
      if compare_domain_keys(domain, key, &meta.min_key) != Ordering::Less
        && compare_domain_keys(domain, key, &meta.max_key) != Ordering::Greater
      {
        out.push(meta.as_ref());
      }
    }
    let l0_cnt = out.len();
    for lvl in &self.levels {
      if lvl.non_overlapping {
        let idx = lvl
          .sst_li
          .partition_point(|m| compare_domain_keys(domain, &m.min_key, key) != Ordering::Greater);
        if idx > 0 {
          let meta = &lvl.sst_li[idx - 1];
          if compare_domain_keys(domain, key, &meta.max_key) != Ordering::Greater {
            out.push(meta.as_ref());
          }
        }
      } else {
        let base = out.len();
        for meta in lvl.sst_li.iter() {
          if compare_domain_keys(domain, &meta.min_key, key) == Ordering::Greater {
            break;
          }
          if compare_domain_keys(domain, key, &meta.max_key) != Ordering::Greater {
            out.push(meta.as_ref());
          }
        }
        out.sort_tail_desc_by_id(base);
      }
    }
    (l0_cnt, out)
  }

  /// Collects SST candidates overlapping `[eff_start, eff_end)` in strict read priority order.
  pub(crate) fn collect_scan_candidates<'a>(
    &'a self,
    eff_start: &[u8],
    eff_end: &[u8],
    reverse_cutoff: Option<&[u8]>,
    out: &mut Vec<&'a SstMeta>,
  ) {
    out.clear();
    let domain = self.domain;
    for meta in self.l0_li.iter() {
      if sst_overlaps(domain, meta, eff_start, eff_end)
        && !reverse_cutoff
          .is_some_and(|cut| compare_domain_keys(domain, &meta.max_key, cut) != Ordering::Greater)
      {
        out.push(meta.as_ref());
      }
    }
    for lvl in &self.levels {
      if lvl.non_overlapping {
        let start_idx = if eff_start.is_empty() {
          0
        } else {
          lvl.sst_li.partition_point(|m| {
            compare_domain_keys(domain, &m.max_key, eff_start) == Ordering::Less
          })
        };
        for meta in &lvl.sst_li[start_idx..] {
          if !eff_end.is_empty()
            && compare_domain_keys(domain, &meta.min_key, eff_end) != Ordering::Less
          {
            break;
          }
          if let Some(cut) = reverse_cutoff
            && compare_domain_keys(domain, &meta.max_key, cut) != Ordering::Greater
          {
            continue;
          }
          out.push(meta.as_ref());
        }
      } else {
        let base = out.len();
        for meta in lvl.sst_li.iter() {
          if !eff_end.is_empty()
            && compare_domain_keys(domain, &meta.min_key, eff_end) != Ordering::Less
          {
            break;
          }
          if sst_overlaps(domain, meta, eff_start, eff_end)
            && !reverse_cutoff.is_some_and(|cut| {
              compare_domain_keys(domain, &meta.max_key, cut) != Ordering::Greater
            })
          {
            out.push(meta.as_ref());
          }
        }
        out[base..].sort_by_key(|a| Reverse(a.sst_id));
      }
    }
  }

  /// Collects SST candidates for an ordered batch of prefix scan requests using monotonic cursors
  /// across non-overlapping sorted runs and a pre-filtered L0 envelope.
  pub(crate) fn collect_batch_scan_candidates(
    &self,
    reqs: &[PrefixScanReq<'_>],
    order: &[usize],
    out: &mut [Vec<Rc<SstMeta>>],
  ) {
    for list in out.iter_mut() {
      list.clear();
    }
    if order.is_empty() {
      return;
    }
    let domain = self.domain;
    if !self.l0_li.is_empty() {
      let batch_min_start = reqs[order[0]].seek_start;
      let batch_max_end = order
        .iter()
        .try_fold(&[][..], |acc, &idx| {
          let end = reqs[idx].range_end;
          if end.is_empty() {
            None
          } else if acc.is_empty() || compare_domain_keys(domain, end, acc) == Ordering::Greater {
            Some(end)
          } else {
            Some(acc)
          }
        })
        .unwrap_or(&[]);
      let active_l0: Vec<&Rc<SstMeta>> = self
        .l0_li
        .iter()
        .filter(|meta| sst_overlaps(domain, meta, batch_min_start, batch_max_end))
        .collect();
      if !active_l0.is_empty() {
        for &idx in order {
          let req = &reqs[idx];
          if !is_nonempty_range(domain, req) {
            continue;
          }
          for &meta in &active_l0 {
            if sst_overlaps(domain, meta, req.seek_start, req.range_end) {
              out[idx].push(Rc::clone(meta));
            }
          }
        }
      }
    }

    for lvl in &self.levels {
      let mut cursor = 0_usize;
      for &idx in order {
        let req = &reqs[idx];
        if !is_nonempty_range(domain, req) {
          continue;
        }
        if lvl.non_overlapping {
          if cursor < lvl.sst_li.len()
            && compare_domain_keys(domain, &lvl.sst_li[cursor].max_key, req.seek_start)
              == Ordering::Less
          {
            cursor += lvl.sst_li[cursor..].partition_point(|m| {
              compare_domain_keys(domain, &m.max_key, req.seek_start) == Ordering::Less
            });
          }
          for meta in &lvl.sst_li[cursor..] {
            if !req.range_end.is_empty()
              && compare_domain_keys(domain, &meta.min_key, req.range_end) != Ordering::Less
            {
              break;
            }
            out[idx].push(Rc::clone(meta));
          }
        } else {
          let base = out[idx].len();
          for meta in lvl.sst_li.iter() {
            if !req.range_end.is_empty()
              && compare_domain_keys(domain, &meta.min_key, req.range_end) != Ordering::Less
            {
              break;
            }
            if sst_overlaps(domain, meta, req.seek_start, req.range_end) {
              out[idx].push(Rc::clone(meta));
            }
          }
          out[idx][base..].sort_by_key(|a| Reverse(a.sst_id));
        }
      }
    }
  }
}

#[inline]
fn is_nonempty_range(domain: FilterKeyDomain, req: &PrefixScanReq<'_>) -> bool {
  req.range_end.is_empty()
    || compare_domain_keys(domain, req.seek_start, req.range_end) == Ordering::Less
}

/// Validates a [`VersionEdit`] against `(head, live_ids)` in `O(|edit|)` without cloning `Manifest`.
pub(crate) fn validate_edit_against_state(
  head: &ManifestHead,
  live_ids: &HashSet<u64>,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> LsmResult<()> {
  validate_edit_against_header(
    ManifestHeaderRef {
      shard_id: head.shard_id,
      edit_seq: head.edit_seq,
      epoch: head.epoch,
      checkpoints: head.checkpoints.as_slice(),
    },
    live_ids,
    edit,
    limits,
  )
  .map_err(LsmErr::Format)
}
