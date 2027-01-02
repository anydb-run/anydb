//! Key-range compaction planning and chunked yielding multi-way merge for catalog LSM segments.

use std::{
  cell::Cell,
  cmp::Ordering,
  collections::VecDeque,
  fs,
  io::{Error as StdIoError, ErrorKind},
  mem::take,
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use anydb_spi_obj::ObjResult;
use hio_exec::yield_now;
use hio_fs::remove_file;
use loser_tree::LoserTree;

use crate::{
  catalog::{
    CatalogIndex, CatalogScanStats, CheckpointMeta,
    format::CatalogSlot,
    index::SortedSegmentWriter,
    lsm::{LsmSegment, seg_file_name, seg_staged_tmp_file_name},
  },
  cfg::SyncPolicy,
};

pub(crate) const L0_MAX_SEGMENTS: usize = 4;
pub(crate) const L1_TARGET_BYTES: u64 = 2 * 1024 * 1024;
const LEVEL_SIZE_RATIO: u64 = 10;
const MAX_COMPACTION_INPUT_BYTES: u64 = 64 * 1024 * 1024;
const COMPACT_YIELD_EVERY: usize = 256;
const L0_TOMBSTONE_COMPACT_MIN: u64 = 16;
const SMALL_SEG_COALESCE_MIN: usize = 4;
const SMALL_SEG_COALESCE_MIN_TARGET: u64 = 64 * 1024;

thread_local! {
  static NEXT_COMPACT_STAGE_SEQ: Cell<u64> = const { Cell::new(1) };
}

#[inline]
fn next_compact_stage_seq() -> u64 {
  NEXT_COMPACT_STAGE_SEQ
    .try_with(|cell| {
      let seq = cell.get();
      cell.set(seq.wrapping_add(1).max(1));
      seq
    })
    .unwrap_or(1)
}

#[derive(Clone, Debug)]
enum KeyRange {
  Empty,
  Unbounded,
  Bounded { min: Vec<u8>, max: Vec<u8> },
}

impl KeyRange {
  fn from_seg(seg: &LsmSegment) -> Self {
    if seg.idx.leaf_cnt() == 0 {
      return Self::Empty;
    }
    if seg.has_unbounded_keys() {
      return Self::Unbounded;
    }
    Self::Bounded {
      min: seg.min_key.clone(),
      max: seg.max_key.clone(),
    }
  }

  fn union_with(&mut self, other: &LsmSegment) {
    let o = Self::from_seg(other);
    match (&*self, o) {
      (_, Self::Empty) | (Self::Unbounded, _) => {}
      (Self::Empty, next) => *self = next,
      (_, Self::Unbounded) => *self = Self::Unbounded,
      (
        Self::Bounded { min, max },
        Self::Bounded {
          min: omin,
          max: omax,
        },
      ) => {
        let new_min = if omin < *min { omin } else { min.clone() };
        let new_max = if omax > *max { omax } else { max.clone() };
        *self = Self::Bounded {
          min: new_min,
          max: new_max,
        };
      }
    }
  }

  fn overlaps_seg(&self, seg: &LsmSegment) -> bool {
    if seg.idx.leaf_cnt() == 0 {
      return false;
    }
    match self {
      Self::Empty => false,
      Self::Unbounded => true,
      Self::Bounded { min, max } => {
        if seg.has_unbounded_keys() {
          return true;
        }
        seg.max_key.as_slice() >= min.as_slice() && seg.min_key.as_slice() <= max.as_slice()
      }
    }
  }
}

pub(crate) fn level_budget_bytes(level: u8, l1_target_bytes: u64) -> u64 {
  let mut limit = l1_target_bytes.max(1);
  for _ in 1..level {
    limit = limit.saturating_mul(LEVEL_SIZE_RATIO);
  }
  limit
}

/// Planned single-step range compaction over a frozen snapshot of LSM segments.
pub(crate) struct CompactionPlan {
  pub(crate) target_level: u8,
  pub(crate) inputs: Vec<LsmSegment>,
  pub(crate) input_gens: Vec<u64>,
  pub(crate) drop_tombstones: bool,
  pub(crate) target_bytes: u64,
}

fn has_deeper_overlap(segments: &[LsmSegment], target_level: u8, range: &KeyRange) -> bool {
  segments
    .iter()
    .any(|seg| seg.level > target_level && range.overlaps_seg(seg))
}

fn build_plan(
  segments: &[LsmSegment],
  target_level: u8,
  mut inputs: Vec<LsmSegment>,
  target_bytes: u64,
) -> CompactionPlan {
  // Newest-first tie-breaking order for `LoserTree`:
  // lower level first, and within the same level (L0) higher `seg_gen` first.
  inputs.sort_by(|a, b| {
    a.level
      .cmp(&b.level)
      .then_with(|| b.seg_gen.cmp(&a.seg_gen))
  });
  let mut full_range = KeyRange::Empty;
  for seg in &inputs {
    full_range.union_with(seg);
  }
  let input_gens = inputs.iter().map(|s| s.seg_gen).collect();
  let drop_tombstones = !has_deeper_overlap(segments, target_level, &full_range);
  CompactionPlan {
    target_level,
    inputs,
    input_gens,
    drop_tombstones,
    target_bytes,
  }
}

fn plan_l0_compaction(segments: &[LsmSegment], target_bytes: u64) -> Option<CompactionPlan> {
  let mut l0_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == 0).collect();
  if l0_segs.is_empty() {
    return None;
  }
  let l0_tomb: u64 = l0_segs.iter().map(|s| s.tombstone_cnt).sum();
  let l0_total: u64 = l0_segs
    .iter()
    .map(|s| s.idx.checkpoint_stats().entry_cnt)
    .sum();
  let l0_live = l0_total.saturating_sub(l0_tomb);
  let high_tombstone =
    l0_tomb > l0_live && (l0_tomb >= L0_TOMBSTONE_COMPACT_MIN || l0_segs.len() >= 2);
  if l0_segs.len() < L0_MAX_SEGMENTS && !high_tombstone {
    return None;
  }
  // Pick from oldest L0 upward so any unpicked L0 remains strictly newer than picked L0.
  l0_segs.sort_by_key(|s| s.seg_gen);
  let l1_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == 1).collect();

  let mut picked_l0: Vec<LsmSegment> = Vec::new();
  let mut range = KeyRange::Empty;
  let mut l0_bytes = 0_u64;
  let mut picked_l1: Vec<LsmSegment> = Vec::new();

  for seg in l0_segs {
    let mut trial_range = range.clone();
    trial_range.union_with(seg);
    let trial_l0_bytes = l0_bytes.saturating_add(seg.idx.file_bytes());
    let trial_l1: Vec<&LsmSegment> = l1_segs
      .iter()
      .copied()
      .filter(|s| trial_range.overlaps_seg(s))
      .collect();
    let trial_l1_bytes: u64 = trial_l1.iter().map(|s| s.idx.file_bytes()).sum();
    let total = trial_l0_bytes.saturating_add(trial_l1_bytes);
    if !picked_l0.is_empty() && total > MAX_COMPACTION_INPUT_BYTES {
      break;
    }
    range = trial_range;
    l0_bytes = trial_l0_bytes;
    picked_l0.push(seg.clone());
    picked_l1 = trial_l1.into_iter().cloned().collect();
  }

  if picked_l0.is_empty() {
    return None;
  }
  let mut inputs = picked_l0;
  inputs.extend(picked_l1);
  Some(build_plan(segments, 1, inputs, target_bytes))
}

type LevelScore = (bool, u64, u64, u64);

fn cmp_level_candidate(a: LevelScore, b: LevelScore) -> Ordering {
  // Tuple: (fits_budget, overlap_bytes, seg_bytes, seg_gen).
  // Prefer fitting the 64 MiB cap, then largest overlap ratio, then oldest `seg_gen`.
  match a.0.cmp(&b.0) {
    Ordering::Equal => {}
    other => return other,
  }
  let lhs = u128::from(a.1).saturating_mul(u128::from(b.2.max(1)));
  let rhs = u128::from(b.1).saturating_mul(u128::from(a.2.max(1)));
  match lhs.cmp(&rhs) {
    Ordering::Equal => b.3.cmp(&a.3),
    other => other,
  }
}

fn plan_level_compaction(
  segments: &[LsmSegment],
  level: u8,
  target_bytes: u64,
) -> Option<CompactionPlan> {
  let level_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == level).collect();
  let level_bytes: u64 = level_segs.iter().map(|s| s.idx.file_bytes()).sum();
  if level_bytes <= level_budget_bytes(level, target_bytes) || level_segs.is_empty() {
    return None;
  }
  let next_level = level.saturating_add(1);
  let next_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == next_level).collect();

  let mut best: Option<(LevelScore, &LsmSegment, Vec<LsmSegment>)> = None;
  for seg in level_segs {
    let range = KeyRange::from_seg(seg);
    let overlapping: Vec<LsmSegment> = next_segs
      .iter()
      .copied()
      .filter(|t| range.overlaps_seg(t))
      .cloned()
      .collect();
    let s_bytes = seg.idx.file_bytes();
    let ov_bytes: u64 = overlapping.iter().map(|t| t.idx.file_bytes()).sum();
    let fits = s_bytes.saturating_add(ov_bytes) <= MAX_COMPACTION_INPUT_BYTES;
    let score = (fits, ov_bytes, s_bytes, seg.seg_gen);
    let replace = match &best {
      None => true,
      Some((best_score, ..)) => cmp_level_candidate(score, *best_score) == Ordering::Greater,
    };
    if replace {
      best = Some((score, seg, overlapping));
    }
  }

  let (_, seg, overlapping) = best?;
  let mut inputs = Vec::with_capacity(1 + overlapping.len());
  inputs.push(seg.clone());
  inputs.extend(overlapping);
  Some(build_plan(segments, next_level, inputs, target_bytes))
}

/// Selects the next bounded key-range compaction plan without mutating disk state.
pub(crate) fn plan_compaction(
  segments: &[LsmSegment],
  target_bytes: u64,
) -> Option<CompactionPlan> {
  if segments.is_empty() {
    return None;
  }
  let eff_target = target_bytes.max(1);
  if let Some(plan) = plan_l0_compaction(segments, eff_target) {
    return Some(plan);
  }
  let max_level = segments.iter().map(|s| s.level).max().unwrap_or(0);
  for level in 1..=max_level {
    if let Some(plan) = plan_level_compaction(segments, level, eff_target) {
      return Some(plan);
    }
  }
  for level in 1..=max_level {
    if let Some(plan) = plan_tombstone_level_compaction(segments, level, eff_target) {
      return Some(plan);
    }
  }
  for level in 1..=max_level {
    if let Some(plan) = plan_small_segment_coalesce(segments, level, eff_target) {
      return Some(plan);
    }
  }
  None
}

fn has_same_level_overlap(segments: &[LsmSegment], target: &LsmSegment) -> bool {
  let range = KeyRange::from_seg(target);
  segments.iter().any(|seg| {
    seg.level == target.level && seg.seg_gen != target.seg_gen && range.overlaps_seg(seg)
  })
}

struct TombstoneCandidate<'a> {
  fits: bool,
  tombstone_cnt: u64,
  seg_gen: u64,
  seg: &'a LsmSegment,
  self_drop: bool,
  overlapping: Vec<LsmSegment>,
}

fn plan_tombstone_level_compaction(
  segments: &[LsmSegment],
  level: u8,
  target_bytes: u64,
) -> Option<CompactionPlan> {
  let level_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == level).collect();
  if level_segs.is_empty() {
    return None;
  }
  let next_level = level.saturating_add(1);
  let next_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == next_level).collect();
  let mut best: Option<TombstoneCandidate<'_>> = None;
  for seg in level_segs {
    let live = seg.live_entries();
    if seg.tombstone_cnt == 0 || seg.tombstone_cnt <= live {
      continue;
    }
    let range = KeyRange::from_seg(seg);
    let self_drop =
      !has_deeper_overlap(segments, level, &range) && !has_same_level_overlap(segments, seg);
    let (fits, overlapping) = if self_drop {
      (
        seg.idx.file_bytes() <= MAX_COMPACTION_INPUT_BYTES,
        Vec::new(),
      )
    } else {
      let overlapping: Vec<LsmSegment> = next_segs
        .iter()
        .copied()
        .filter(|t| range.overlaps_seg(t))
        .cloned()
        .collect();
      let total_bytes = seg
        .idx
        .file_bytes()
        .saturating_add(overlapping.iter().map(|t| t.idx.file_bytes()).sum::<u64>());
      (total_bytes <= MAX_COMPACTION_INPUT_BYTES, overlapping)
    };
    let replace = match &best {
      None => true,
      Some(cur) => {
        (fits, seg.tombstone_cnt) > (cur.fits, cur.tombstone_cnt)
          || ((fits, seg.tombstone_cnt) == (cur.fits, cur.tombstone_cnt)
            && seg.seg_gen < cur.seg_gen)
      }
    };
    if replace {
      best = Some(TombstoneCandidate {
        fits,
        tombstone_cnt: seg.tombstone_cnt,
        seg_gen: seg.seg_gen,
        seg,
        self_drop,
        overlapping,
      });
    }
  }
  let picked = best?;
  if picked.self_drop {
    return Some(build_plan(
      segments,
      level,
      vec![picked.seg.clone()],
      target_bytes,
    ));
  }
  let mut inputs = Vec::with_capacity(1 + picked.overlapping.len());
  inputs.push(picked.seg.clone());
  inputs.extend(picked.overlapping);
  Some(build_plan(segments, next_level, inputs, target_bytes))
}

fn plan_small_segment_coalesce(
  segments: &[LsmSegment],
  level: u8,
  target_bytes: u64,
) -> Option<CompactionPlan> {
  if target_bytes < SMALL_SEG_COALESCE_MIN_TARGET {
    return None;
  }
  let small_threshold = target_bytes / 2;
  let mut level_segs: Vec<&LsmSegment> = segments.iter().filter(|s| s.level == level).collect();
  if level_segs.len() < SMALL_SEG_COALESCE_MIN {
    return None;
  }
  level_segs.sort_by(|a, b| match a.min_key.cmp(&b.min_key) {
    Ordering::Equal => b.seg_gen.cmp(&a.seg_gen),
    other => other,
  });
  let small_cnt = level_segs
    .iter()
    .filter(|s| s.idx.file_bytes() < small_threshold)
    .count();
  if small_cnt < SMALL_SEG_COALESCE_MIN {
    return None;
  }
  let mut idx = 0_usize;
  while idx < level_segs.len() {
    if level_segs[idx].idx.file_bytes() >= small_threshold {
      idx += 1;
      continue;
    }
    let start = idx;
    let mut total_bytes = 0_u64;
    while idx < level_segs.len() && level_segs[idx].idx.file_bytes() < small_threshold {
      let next_bytes = level_segs[idx].idx.file_bytes();
      if idx > start && total_bytes.saturating_add(next_bytes) > MAX_COMPACTION_INPUT_BYTES {
        break;
      }
      total_bytes = total_bytes.saturating_add(next_bytes);
      idx += 1;
    }
    if idx - start >= 2 {
      let inputs: Vec<LsmSegment> = level_segs[start..idx].iter().copied().cloned().collect();
      let mut range = KeyRange::Empty;
      for seg in &inputs {
        range.union_with(seg);
      }
      let overlaps_other = level_segs
        .iter()
        .enumerate()
        .any(|(pos, seg)| (pos < start || pos >= idx) && range.overlaps_seg(seg));
      if !overlaps_other {
        return Some(build_plan(segments, level, inputs, target_bytes));
      }
    }
  }
  None
}

struct LeafStreamReader {
  idx: Rc<CatalogIndex>,
  next_leaf_id: u32,
  buf: VecDeque<(Vec<u8>, CatalogSlot)>,
}

impl LeafStreamReader {
  fn new(idx: Rc<CatalogIndex>) -> Self {
    Self {
      idx,
      next_leaf_id: 0,
      buf: VecDeque::new(),
    }
  }

  async fn pop_next(&mut self) -> ObjResult<Option<(Vec<u8>, CatalogSlot)>> {
    while self.buf.is_empty() {
      if self.next_leaf_id >= self.idx.leaf_cnt() {
        return Ok(None);
      }
      let mut stats = CatalogScanStats::default();
      let leaf = self.idx.load_leaf(self.next_leaf_id, &mut stats).await?;
      self.next_leaf_id = self.next_leaf_id.saturating_add(1);
      let block = leaf.block_ref()?;
      let mut c = block.iter();
      let mut row_idx = 0_usize;
      while c.valid() {
        if let Some(k) = c.key() {
          let slot = leaf.slot_at(row_idx, k.len())?;
          self.buf.push_back((k.to_vec(), slot));
        }
        row_idx += 1;
        if !c.advance() {
          break;
        }
      }
    }
    Ok(self.buf.pop_front())
  }
}

pub(crate) struct ChunkedCompactJob<'a> {
  pub(crate) catalog_dir: &'a Path,
  pub(crate) inputs: Vec<LsmSegment>,
  pub(crate) target_level: u8,
  pub(crate) target_bytes: u64,
  pub(crate) drop_tombstones: bool,
  pub(crate) fences: &'a [(String, u64)],
  pub(crate) meta: CheckpointMeta,
  pub(crate) sync_policy: SyncPolicy,
  pub(crate) abort_flag: Option<&'a Cell<bool>>,
}

/// Output segment staged under a handle/process-unique temp name awaiting locked Phase 3 publish.
pub(crate) struct StagedSegment {
  pub(crate) level: u8,
  pub(crate) seg_gen: u64,
  pub(crate) min_key: Vec<u8>,
  pub(crate) max_key: Vec<u8>,
  pub(crate) tombstone_cnt: u64,
  pub(crate) staged_path: PathBuf,
  pub(crate) final_path: PathBuf,
}

/// Drop guard removing uncommitted compaction files synchronously when a future is cancelled/dropped.
pub(crate) struct TempFilesGuard {
  paths: Vec<PathBuf>,
  committed: Rc<Cell<bool>>,
}

impl TempFilesGuard {
  pub(crate) fn new() -> Self {
    Self {
      paths: Vec::new(),
      committed: Rc::new(Cell::new(false)),
    }
  }

  pub(crate) fn committed_flag(&self) -> Rc<Cell<bool>> {
    Rc::clone(&self.committed)
  }

  pub(crate) fn push(&mut self, path: PathBuf) {
    self.paths.push(path);
  }

  pub(crate) fn remove(&mut self, path: &Path) {
    if let Some(pos) = self.paths.iter().position(|p| p == path) {
      let _ = self.paths.swap_remove(pos);
    }
  }

  pub(crate) fn disarm(&mut self) {
    self.committed.set(true);
    self.paths.clear();
  }

  pub(crate) async fn cleanup_async(&mut self) {
    if self.committed.get() {
      self.paths.clear();
      return;
    }
    let paths = take(&mut self.paths);
    remove_segment_files_best_effort(&paths).await;
  }
}

impl Drop for TempFilesGuard {
  fn drop(&mut self) {
    if self.committed.get() {
      return;
    }
    for path in self.paths.drain(..) {
      let _ = fs::remove_file(&path);
    }
  }
}

type InitLeafItem = Option<(Vec<u8>, CatalogSlot)>;

pub(crate) async fn remove_segment_files_best_effort(paths: &[PathBuf]) {
  let driver = hio::current_driver();
  for path in paths {
    match remove_file(&*driver, path).await {
      Ok(()) => {}
      Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
      Err(_) => {}
    }
  }
}

struct ActiveStagedWriter {
  seg_gen: u64,
  staged_path: PathBuf,
  final_path: PathBuf,
  writer: SortedSegmentWriter,
}

async fn finish_staged_chunk(
  active: ActiveStagedWriter,
  job: &ChunkedCompactJob<'_>,
) -> ObjResult<StagedSegment> {
  let meta = CheckpointMeta {
    checkpoint_lsn: job.meta.checkpoint_lsn,
    max_version: job.meta.max_version,
    idx_gen: active.seg_gen,
  };
  let (bounds, tombstone_cnt) = active
    .writer
    .finish_staged(job.fences, meta, job.sync_policy)
    .await?;
  let (min_key, max_key) = bounds.unwrap_or_default();
  Ok(StagedSegment {
    level: job.target_level,
    seg_gen: active.seg_gen,
    min_key,
    max_key,
    tombstone_cnt,
    staged_path: active.staged_path,
    final_path: active.final_path,
  })
}

async fn create_staged_chunk_writer(
  catalog_dir: &Path,
  seg_gen: u64,
) -> ObjResult<ActiveStagedWriter> {
  let seq = next_compact_stage_seq();
  let staged_path = catalog_dir.join(seg_staged_tmp_file_name(seg_gen, process::id(), seq));
  let final_path = catalog_dir.join(seg_file_name(seg_gen));
  let writer = SortedSegmentWriter::create_staged(staged_path.clone()).await?;
  Ok(ActiveStagedWriter {
    seg_gen,
    staged_path,
    final_path,
    writer,
  })
}

/// Merges `job.inputs` (ordered newest-first) into unique staged segment files split by `target_bytes`.
///
/// Never renames into final `lsm_<gen>.idx` while unlocked. Yields cooperatively via
/// `hio_exec::yield_now()` every `COMPACT_YIELD_EVERY` processed keys, and tracks all created
/// staged paths in `staged_guard` so cancellation/drop cleans them up immediately.
pub(crate) async fn compact_segments_chunked(
  job: ChunkedCompactJob<'_>,
  staged_guard: &mut TempFilesGuard,
  mut alloc_gen: impl FnMut() -> u64,
) -> ObjResult<Vec<StagedSegment>> {
  let mut readers: Vec<LeafStreamReader> = job
    .inputs
    .iter()
    .map(|seg| LeafStreamReader::new(Rc::clone(&seg.idx)))
    .collect();
  let mut init_items: Vec<InitLeafItem> = Vec::with_capacity(readers.len());
  for reader in &mut readers {
    init_items.push(reader.pop_next().await?);
  }
  let mut tree = LoserTree::new(
    init_items,
    |a: &(Vec<u8>, CatalogSlot), b: &(Vec<u8>, CatalogSlot)| a.0.cmp(&b.0),
  );

  let split_limit = if job.target_bytes == 0 {
    u64::MAX
  } else {
    job.target_bytes
  };
  let mut outputs: Vec<StagedSegment> = Vec::new();
  let mut cur_writer: Option<ActiveStagedWriter> = None;
  let mut processed = 0_usize;

  while let Some((winner_idx, _)) = tree.peek_winner() {
    if job.abort_flag.is_some_and(Cell::get) {
      if let Some(active) = cur_writer.take() {
        active.writer.abort().await;
      }
      staged_guard.cleanup_async().await;
      return Ok(Vec::new());
    }
    let next_item = match readers[winner_idx].pop_next().await {
      Ok(v) => v,
      Err(err) => {
        if let Some(active) = cur_writer.take() {
          active.writer.abort().await;
        }
        staged_guard.cleanup_async().await;
        return Err(err);
      }
    };
    let Some((_, (cur_key, winner_slot))) = tree.replace_winner(next_item) else {
      break;
    };

    // Drain any older segment duplicates for the exact same key.
    while tree.peek_winner().is_some_and(|(_, (k, _))| k == &cur_key) {
      let Some((dup_idx, _)) = tree.peek_winner() else {
        break;
      };
      let dup_next = match readers[dup_idx].pop_next().await {
        Ok(v) => v,
        Err(err) => {
          if let Some(active) = cur_writer.take() {
            active.writer.abort().await;
          }
          staged_guard.cleanup_async().await;
          return Err(err);
        }
      };
      let _ = tree.replace_winner(dup_next);
    }

    processed = processed.saturating_add(1);
    if processed >= COMPACT_YIELD_EVERY {
      processed = 0;
      yield_now().await;
      if job.abort_flag.is_some_and(Cell::get) {
        if let Some(active) = cur_writer.take() {
          active.writer.abort().await;
        }
        staged_guard.cleanup_async().await;
        return Ok(Vec::new());
      }
    }

    if job.drop_tombstones && matches!(winner_slot, CatalogSlot::Tombstone { .. }) {
      continue;
    }

    if let Some(active) = cur_writer.take() {
      if active.writer.has_entries() && active.writer.approx_bytes() >= split_limit {
        match finish_staged_chunk(active, &job).await {
          Ok(seg) => outputs.push(seg),
          Err(err) => {
            staged_guard.cleanup_async().await;
            return Err(err);
          }
        }
      } else {
        cur_writer = Some(active);
      }
    }

    if cur_writer.is_none() {
      let seg_gen = alloc_gen();
      match create_staged_chunk_writer(job.catalog_dir, seg_gen).await {
        Ok(active) => {
          staged_guard.push(active.staged_path.clone());
          cur_writer = Some(active);
        }
        Err(err) => {
          staged_guard.cleanup_async().await;
          return Err(err);
        }
      }
    }

    if let Some(active) = cur_writer.as_mut()
      && let Err(err) = active.writer.push(&cur_key, &winner_slot).await
    {
      if let Some(active) = cur_writer.take() {
        active.writer.abort().await;
      }
      staged_guard.cleanup_async().await;
      return Err(err);
    }
  }

  if let Some(active) = cur_writer.take() {
    match finish_staged_chunk(active, &job).await {
      Ok(seg) => outputs.push(seg),
      Err(err) => {
        staged_guard.cleanup_async().await;
        return Err(err);
      }
    }
  }

  Ok(outputs)
}
