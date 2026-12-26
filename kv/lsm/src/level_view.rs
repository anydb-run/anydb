//! Hierarchical level index organizing L0 (newest-first) and L1+ sorted runs for O(log M) reads.

use core::cmp::{Ordering, Reverse};
use std::rc::Rc;

use anydb_kv_format::{
  DEFAULT_MAX_MANIFEST_CHECKPOINTS, FilterKeyDomain, FormatErr, Manifest, ManifestCheckpoint,
  ManifestLimits, SstMeta, VersionEdit, apply_checkpoint_delta,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{LsmErr, LsmResult},
  keys::compare_domain_keys,
  scan::sst_overlaps,
};

const DEL_SET_THRESHOLD: usize = 8;

/// Compact header metadata for the committed Manifest without duplicating `sst_li`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestHead {
  pub(crate) shard_id: u64,
  pub(crate) epoch: u64,
  pub(crate) edit_seq: u64,
  pub(crate) next_sst_id: u64,
  pub(crate) wal_flushed_seq: u64,
  pub(crate) low_watermark_seq: u64,
  pub(crate) checkpoints: Vec<ManifestCheckpoint>,
}

impl ManifestHead {
  pub(crate) fn from_manifest(manifest: &Manifest) -> Self {
    Self {
      shard_id: manifest.shard_id,
      epoch: manifest.epoch,
      edit_seq: manifest.edit_seq,
      next_sst_id: manifest.next_sst_id,
      wal_flushed_seq: manifest.wal_flushed_seq,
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
      low_watermark_seq: self.low_watermark_seq,
      sst_li,
      checkpoints: self.checkpoints.clone(),
    }
  }

  pub(crate) fn new_edit(&self, epoch: u64) -> VersionEdit {
    VersionEdit {
      shard_id: self.shard_id,
      edit_seq: self.edit_seq.saturating_add(1),
      epoch,
      next_sst_id: self.next_sst_id,
      wal_flushed_seq: self.wal_flushed_seq,
      low_watermark_seq: self.low_watermark_seq,
      add_sst_li: Vec::new(),
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
    }
  }

  pub(crate) fn build_register_checkpoint_edit(
    &self,
    epoch: u64,
    live_sst_ids: &HashSet<u64>,
    ttl_ms: u64,
    now_wall_ms: u64,
  ) -> (VersionEdit, ManifestCheckpoint) {
    let mut sst_id_li: Vec<u64> = live_sst_ids.iter().copied().collect();
    sst_id_li.sort_unstable();
    let next_id = self
      .checkpoints
      .iter()
      .map(|cp| cp.id)
      .fold(0_u64, u64::max)
      .saturating_add(1);
    let ckpt = ManifestCheckpoint {
      id: next_id,
      manifest_seq: self.edit_seq,
      expire_wall_ms: now_wall_ms.saturating_add(ttl_ms.max(1)),
      sst_id_li,
    };
    let mut edit = self.new_edit(epoch);
    edit.del_checkpoint_id_li = self
      .checkpoints
      .iter()
      .filter(|cp| now_wall_ms >= cp.expire_wall_ms)
      .map(|cp| cp.id)
      .collect();
    edit.add_checkpoints = vec![ckpt.clone()];
    (edit, ckpt)
  }

  pub(crate) fn apply_edit_tail(&mut self, edit: &VersionEdit, max_added: u64) {
    self.edit_seq = edit.edit_seq;
    self.epoch = edit.epoch;
    self.next_sst_id = self
      .next_sst_id
      .max(edit.next_sst_id)
      .max(max_added.saturating_add(1));
    self.wal_flushed_seq = self.wal_flushed_seq.max(edit.wal_flushed_seq);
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
  pub(crate) fn point_candidates<'a>(&'a self, key: &[u8], out: &mut Vec<&'a SstMeta>) {
    out.clear();
    let domain = self.domain;
    for meta in self.l0_li.iter() {
      if compare_domain_keys(domain, key, &meta.min_key) != Ordering::Less
        && compare_domain_keys(domain, key, &meta.max_key) != Ordering::Greater
      {
        out.push(meta.as_ref());
      }
    }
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
        out[base..].sort_by_key(|a| Reverse(a.sst_id));
      }
    }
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
}

/// Validates a [`VersionEdit`] against `(head, live_ids)` in `O(|edit|)` without cloning `Manifest`.
pub(crate) fn validate_edit_against_state(
  domain: FilterKeyDomain,
  head: &ManifestHead,
  live_ids: &HashSet<u64>,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> LsmResult<()> {
  if edit.shard_id != head.shard_id {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!(
        "version edit shard mismatch: expected {}, got {}",
        head.shard_id, edit.shard_id
      )
      .into(),
    )));
  }
  let expected_seq = head.edit_seq.saturating_add(1);
  if edit.edit_seq != expected_seq {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!(
        "non-monotonic version edit seq: expected {expected_seq}, got {}",
        edit.edit_seq
      )
      .into(),
    )));
  }
  if edit.epoch < head.epoch {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!(
        "version edit epoch regression: current {}, got {}",
        head.epoch, edit.epoch
      )
      .into(),
    )));
  }

  let mut del_set = HashSet::with_capacity(edit.del_sst_id_li.len());
  for &del_id in &edit.del_sst_id_li {
    if !del_set.insert(del_id) {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("duplicate deleted sst_id {del_id} in version edit").into(),
      )));
    }
    if !live_ids.contains(&del_id) {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(Box::from(
        "version edit references missing deleted SST",
      ))));
    }
  }

  if edit.add_sst_li.len() > limits.max_sst_cnt {
    return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
      len: edit.add_sst_li.len(),
      limit: limits.max_sst_cnt,
    }));
  }
  let mut add_set = HashSet::with_capacity(edit.add_sst_li.len());
  let mut expanded = 0_usize;
  for meta in &edit.add_sst_li {
    if meta.min_key.len() > limits.max_key_bytes {
      return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: meta.min_key.len(),
        limit: limits.max_key_bytes,
      }));
    }
    if meta.max_key.len() > limits.max_key_bytes {
      return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: meta.max_key.len(),
        limit: limits.max_key_bytes,
      }));
    }
    if compare_domain_keys(domain, &meta.min_key, &meta.max_key) == Ordering::Greater {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("sst {} min_key exceeds max_key", meta.sst_id).into(),
      )));
    }
    if meta.min_ts != 0 && meta.max_ts != 0 && meta.min_ts > meta.max_ts {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("sst {} min_ts exceeds max_ts", meta.sst_id).into(),
      )));
    }
    if meta.smallest_seq != 0 && meta.largest_seq != 0 && meta.smallest_seq > meta.largest_seq {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("sst {} smallest_seq exceeds largest_seq", meta.sst_id).into(),
      )));
    }
    let key_bytes = meta
      .min_key
      .len()
      .checked_add(meta.max_key.len())
      .ok_or(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: usize::MAX,
        limit: limits.max_total_bytes,
      }))?;
    expanded =
      expanded
        .checked_add(key_bytes)
        .ok_or(LsmErr::Format(FormatErr::PayloadTooLarge {
          len: usize::MAX,
          limit: limits.max_total_bytes,
        }))?;
    if expanded > limits.max_total_bytes {
      return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: expanded,
        limit: limits.max_total_bytes,
      }));
    }
    if !add_set.insert(meta.sst_id)
      || (!del_set.contains(&meta.sst_id) && live_ids.contains(&meta.sst_id))
    {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("duplicate added sst_id {}", meta.sst_id).into(),
      )));
    }
  }

  let resulting_len = live_ids
    .len()
    .saturating_sub(del_set.len())
    .saturating_add(add_set.len());
  if resulting_len > limits.max_sst_cnt {
    return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
      len: resulting_len,
      limit: limits.max_sst_cnt,
    }));
  }
  if !edit.add_checkpoints.is_empty() || !edit.del_checkpoint_id_li.is_empty() {
    for cp in &edit.add_checkpoints {
      if cp.sst_id_li.len() > limits.max_sst_cnt {
        return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
          len: cp.sst_id_li.len(),
          limit: limits.max_sst_cnt,
        }));
      }
    }
    let mut after_cp = head.checkpoints.clone();
    apply_checkpoint_delta(&mut after_cp, edit);
    if after_cp.len() > DEFAULT_MAX_MANIFEST_CHECKPOINTS {
      return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: after_cp.len(),
        limit: DEFAULT_MAX_MANIFEST_CHECKPOINTS,
      }));
    }
  }
  Ok(())
}
