//! Hierarchical level index organizing L0 (newest-first) and L1+ sorted runs for O(log M) reads.

use core::cmp::Reverse;

use anydb_kv_format::{Manifest, SstMeta, VersionEdit};

use crate::scan::sst_overlaps;

#[derive(Clone, Debug)]
struct SortedRunLevel {
  level: u8,
  sst_li: Vec<SstMeta>,
  non_overlapping: bool,
}

impl SortedRunLevel {
  fn new(level: u8) -> Self {
    Self {
      level,
      sst_li: Vec::new(),
      non_overlapping: true,
    }
  }

  fn sort_and_check(&mut self) {
    self.sst_li.sort_by(|a, b| {
      a.min_key
        .cmp(&b.min_key)
        .then_with(|| b.sst_id.cmp(&a.sst_id))
    });
    self.recompute_non_overlapping();
  }

  fn recompute_non_overlapping(&mut self) {
    self.non_overlapping = self.sst_li.windows(2).all(|w| w[0].max_key < w[1].min_key);
  }
}

/// Authoritative in-memory level view synchronized with `Manifest` mutations.
#[derive(Clone, Debug, Default)]
pub(crate) struct LevelView {
  l0_li: Vec<SstMeta>,
  levels: Vec<SortedRunLevel>,
}

impl LevelView {
  /// Rebuilds the level view from a persisted `Manifest` snapshot.
  pub(crate) fn from_manifest(manifest: &Manifest) -> Self {
    let mut view = Self::default();
    for meta in &manifest.sst_li {
      view.insert_unsorted(meta.clone());
    }
    view.sort_all();
    view
  }

  /// Incrementally applies a committed `VersionEdit` in place.
  pub(crate) fn apply_edit(&mut self, edit: &VersionEdit) {
    if !edit.del_sst_id_li.is_empty() {
      self
        .l0_li
        .retain(|m| !edit.del_sst_id_li.contains(&m.sst_id));
      for lvl in &mut self.levels {
        let before = lvl.sst_li.len();
        lvl
          .sst_li
          .retain(|m| !edit.del_sst_id_li.contains(&m.sst_id));
        if lvl.sst_li.len() != before {
          lvl.recompute_non_overlapping();
        }
      }
      self.levels.retain(|lvl| !lvl.sst_li.is_empty());
    }

    if edit.add_sst_li.is_empty() {
      return;
    }

    let mut l0_dirty = false;
    let mut dirty_levels: Vec<u8> = Vec::new();
    for meta in &edit.add_sst_li {
      if meta.level == 0 {
        self.l0_li.push(meta.clone());
        l0_dirty = true;
      } else {
        let lvl = meta.level;
        self.insert_sorted_level_unsorted(meta.clone());
        if !dirty_levels.contains(&lvl) {
          dirty_levels.push(lvl);
        }
      }
    }
    if l0_dirty {
      self.l0_li.sort_by_key(|a| Reverse(a.sst_id));
    }
    for lvl_num in dirty_levels {
      if let Ok(idx) = self.levels.binary_search_by_key(&lvl_num, |l| l.level) {
        self.levels[idx].sort_and_check();
      }
    }
  }

  /// Collects SST candidates covering `key` in strict read priority order:
  /// L0 (newest -> oldest), followed by L1, L2, ... via O(log M) binary search when disjoint.
  pub(crate) fn point_candidates<'a>(&'a self, key: &[u8], out: &mut Vec<&'a SstMeta>) {
    out.clear();
    for meta in &self.l0_li {
      if key >= meta.min_key.as_slice() && key <= meta.max_key.as_slice() {
        out.push(meta);
      }
    }
    for lvl in &self.levels {
      if lvl.non_overlapping {
        let idx = lvl.sst_li.partition_point(|m| m.min_key.as_slice() <= key);
        if idx > 0 {
          let meta = &lvl.sst_li[idx - 1];
          if key <= meta.max_key.as_slice() {
            out.push(meta);
          }
        }
      } else {
        let base = out.len();
        for meta in &lvl.sst_li {
          if meta.min_key.as_slice() > key {
            break;
          }
          if key <= meta.max_key.as_slice() {
            out.push(meta);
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
    for meta in &self.l0_li {
      if sst_overlaps(meta, eff_start, eff_end)
        && !reverse_cutoff.is_some_and(|cut| meta.max_key.as_slice() <= cut)
      {
        out.push(meta);
      }
    }
    for lvl in &self.levels {
      if lvl.non_overlapping {
        let start_idx = if eff_start.is_empty() {
          0
        } else {
          lvl
            .sst_li
            .partition_point(|m| m.max_key.as_slice() < eff_start)
        };
        for meta in &lvl.sst_li[start_idx..] {
          if !eff_end.is_empty() && meta.min_key.as_slice() >= eff_end {
            break;
          }
          if let Some(cut) = reverse_cutoff
            && meta.max_key.as_slice() <= cut
          {
            continue;
          }
          out.push(meta);
        }
      } else {
        let base = out.len();
        for meta in &lvl.sst_li {
          if !eff_end.is_empty() && meta.min_key.as_slice() >= eff_end {
            break;
          }
          if sst_overlaps(meta, eff_start, eff_end)
            && !reverse_cutoff.is_some_and(|cut| meta.max_key.as_slice() <= cut)
          {
            out.push(meta);
          }
        }
        out[base..].sort_by_key(|a| Reverse(a.sst_id));
      }
    }
  }

  fn insert_unsorted(&mut self, meta: SstMeta) {
    if meta.level == 0 {
      self.l0_li.push(meta);
    } else {
      self.insert_sorted_level_unsorted(meta);
    }
  }

  fn insert_sorted_level_unsorted(&mut self, meta: SstMeta) {
    match self.levels.binary_search_by_key(&meta.level, |l| l.level) {
      Ok(idx) => self.levels[idx].sst_li.push(meta),
      Err(idx) => {
        let mut lvl = SortedRunLevel::new(meta.level);
        lvl.sst_li.push(meta);
        self.levels.insert(idx, lvl);
      }
    }
  }

  fn sort_all(&mut self) {
    self.l0_li.sort_by_key(|a| Reverse(a.sst_id));
    for lvl in &mut self.levels {
      lvl.sort_and_check();
    }
  }
}
