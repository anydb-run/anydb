//! Bounded-window, concurrent, generation-deduplicated EC bitrot and missing-shard healer (`O08`).

use core::{
  cell::RefCell,
  fmt::Display,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  rc::Rc,
};

use anydb_obj_ec::EcCodec;
use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE,
  ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};

use crate::{
  error::{HealErr, HealResult},
  switch::verify_dst_stream_matches,
};

/// Budget limits applied per healing pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealCfg {
  /// Maximum objects inspected per pass.
  pub max_obj_per_pass: usize,
  /// Maximum reconstructed bytes written per pass.
  pub max_byte_per_pass: u64,
}

impl Default for HealCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 64,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Windowed stripe concurrency and byte-budget settings for large-object healing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowHealCfg {
  /// Maximum stripe-aligned payload bytes processed per healing window.
  pub stripe_window_byte: usize,
  /// Maximum concurrent drive I/O operations allowed in flight simultaneously.
  pub max_inflight: usize,
  /// Maximum bytes reconstructed per healing pass.
  pub max_byte_per_pass: u64,
}

impl Default for WindowHealCfg {
  fn default() -> Self {
    Self {
      stripe_window_byte: 4 * 1024 * 1024,
      max_inflight: 8,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

type ScanKey = (Box<str>, u64);

/// Bounded generation deduplicator preventing redundant healing of identical `(key, gen)` pairs
/// and tracking completed window-scan cursors across multi-pass budgeted rebuilds.
#[derive(Debug)]
pub struct HealDeduplicator {
  cap: usize,
  order: VecDeque<ScanKey>,
  seen: BTreeSet<ScanKey>,
  in_progress: BTreeMap<ScanKey, (u64, Vec<bool>)>,
}

impl HealDeduplicator {
  /// Creates a deduplicator retaining at most `cap` recent `(key, generation)` entries.
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self {
      cap: cap.max(1),
      order: VecDeque::new(),
      seen: BTreeSet::new(),
      in_progress: BTreeMap::new(),
    }
  }

  /// Records `(key, gen_id)`, returning `true` if unseen and `false` if already healed.
  pub fn mark_if_new(&mut self, key: &str, gen_id: u64) -> bool {
    let entry: (Box<str>, u64) = (key.into(), gen_id);
    self.in_progress.remove(&entry);
    if self.seen.contains(&entry) {
      return false;
    }
    while self.order.len() >= self.cap {
      if let Some(old) = self.order.pop_front() {
        self.seen.remove(&old);
      }
    }
    self.order.push_back(entry.clone());
    self.seen.insert(entry);
    true
  }

  fn get_in_progress(&self, key: &str, gen_id: u64) -> Option<(u64, &[bool])> {
    let k: (Box<str>, u64) = (key.into(), gen_id);
    self
      .in_progress
      .get(&k)
      .map(|(off, bad)| (*off, bad.as_slice()))
  }

  fn save_in_progress(&mut self, key: &str, gen_id: u64, off: u64, bad: Vec<bool>) {
    let k: (Box<str>, u64) = (key.into(), gen_id);
    while self.in_progress.len() >= self.cap && !self.in_progress.contains_key(&k) {
      self.in_progress.pop_first();
    }
    self.in_progress.insert(k, (off, bad));
  }

  /// Returns `true` when `(key, gen_id)` has already completed healing in this window.
  #[must_use]
  pub fn contains(&self, key: &str, gen_id: u64) -> bool {
    let entry: (Box<str>, u64) = (key.into(), gen_id);
    self.seen.contains(&entry)
  }

  /// Number of tracked generations currently cached.
  #[must_use]
  pub fn len(&self) -> usize {
    self.seen.len()
  }

  /// Whether no generation is cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.seen.is_empty()
  }
}

/// Request descriptor for bounded stripe-windowed healing.
pub struct WindowHealReq<'a, S> {
  /// Ordered erasure set drives (`data_cnt + parity_cnt`).
  pub drive_li: &'a [S],
  /// Shard keys aligned 1-to-1 with `drive_li`.
  pub shard_key_li: &'a [ObjKey],
  /// Original logical object length in bytes.
  pub orig_len: u64,
  /// Object generation/version identifier for deduplication.
  pub generation: u64,
  /// Resumable shard byte offset cursor (updated as windows complete).
  pub resume_shard_off: u64,
}

/// Summary counters returned by [`BitrotHealer::heal_object`] and windowed passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealStats {
  /// Shards inspected across drives.
  pub scanned: usize,
  /// Shards found corrupt or missing.
  pub corrupt_or_missing: usize,
  /// Damaged shards successfully rewritten.
  pub rebuilt_shard: usize,
  /// `1` when the object required repair and was healed cleanly.
  pub rebuilt_obj: usize,
  /// Payload bytes rewritten to damaged drives.
  pub bytes_rebuilt: u64,
  /// Windows verified during a windowed pass.
  pub windows_processed: usize,
  /// True when healing paused at `max_byte_per_pass` and can resume from `resume_shard_off`.
  pub paused_for_budget: bool,
  /// True when skipped due to generation deduplication.
  pub deduplicated: bool,
}

type ActiveSlot<Fut> = (usize, Pin<Box<Fut>>);

async fn join_bounded_window<Fut: Future<Output = Out>, Out>(
  futs: impl IntoIterator<Item = Fut>,
  max_inflight: usize,
) -> Vec<Out> {
  let mut pending: VecDeque<Pin<Box<Fut>>> = futs.into_iter().map(Box::pin).collect();
  let total = pending.len();
  if total == 0 {
    return Vec::new();
  }
  let limit = max_inflight.max(1);
  let mut active: Vec<ActiveSlot<Fut>> = Vec::with_capacity(limit.min(total));
  let mut results: Vec<Option<Out>> = (0..total).map(|_| None).collect();
  let mut next_idx = 0_usize;
  poll_fn(|cx| {
    loop {
      while active.len() < limit
        && let Some(fut) = pending.pop_front()
      {
        active.push((next_idx, fut));
        next_idx += 1;
      }
      let (mut progressed, mut idx) = (false, 0_usize);
      while idx < active.len() {
        if let Poll::Ready(out) = active[idx].1.as_mut().poll(cx) {
          let (orig_idx, _) = active.swap_remove(idx);
          results[orig_idx] = Some(out);
          progressed = true;
        } else {
          idx += 1;
        }
      }
      if active.is_empty() && pending.is_empty() {
        return Poll::Ready(());
      }
      if !progressed {
        return Poll::Pending;
      }
    }
  })
  .await;
  results.into_iter().flatten().collect()
}

/// Repairs corrupt or missing EC shards using surviving drives and `EcCodec`.
pub struct BitrotHealer {
  codec: EcCodec,
  cfg: HealCfg,
}

struct RebuildSpec<'a> {
  target_idx: usize,
  bad_set: Rc<RefCell<Vec<bool>>>,
  total_shard_len: u64,
  window_shard_step: u64,
  window_cfg: WindowHealCfg,
  checksum_alg: ChecksumAlg,
  staged: &'a [(u64, u64, ObjKey)],
}

fn obj_err(e: impl Display) -> HealErr {
  HealErr::Obj(e.to_string().into())
}

fn stage_prefix(generation: u64, target_idx: usize, key: &ObjKey) -> String {
  format!(
    "sys/heal/stage/{generation:016x}/{target_idx}/{}/",
    key.as_str()
  )
}

async fn load_staged_parts<S: ObjStore>(
  drive: &S,
  generation: u64,
  target_idx: usize,
  key: &ObjKey,
) -> HealResult<(Vec<(u64, u64, ObjKey)>, u64)> {
  let prefix: Box<str> = stage_prefix(generation, target_idx, key).into();
  let (mut cursor, mut raw) = (None, Vec::new());
  loop {
    let req = ListPageReq {
      prefix: prefix.clone(),
      start_after: cursor,
      limit: 256,
    };
    let page = drive.list_page(&req).await.map_err(obj_err)?;
    for m in page.item_li {
      if let Some(off) = m
        .key
        .as_str()
        .rsplit('/')
        .next()
        .and_then(|s| u64::from_str_radix(s, 16).ok())
        && m.size_byte > 0
      {
        raw.push((off, m.size_byte, m.key));
      }
    }
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  raw.sort_by_key(|p| p.0);
  let (mut contiguous, mut expected) = (Vec::new(), 0_u64);
  for part in raw {
    if part.0 == expected {
      expected = expected.saturating_add(part.1);
      contiguous.push(part);
    }
  }
  Ok((contiguous, expected))
}

async fn delete_staged_parts<S: ObjStore>(
  drive: &S,
  parts: &[(u64, u64, ObjKey)],
) -> HealResult<()> {
  let mut first_err: Option<HealErr> = None;
  for (_, _, pkey) in parts {
    if let Err(err) = drive.delete(pkey).await
      && first_err.is_none()
    {
      first_err = Some(HealErr::Obj(
        format!("stage cleanup failed for {}: {err}", pkey.as_str()).into(),
      ));
    }
  }
  first_err.map_or(Ok(()), Err)
}

fn merge_bad(dst: &mut [bool], src: &[bool]) {
  for (d, &s) in dst.iter_mut().zip(src) {
    *d |= s;
  }
}

async fn reconstruct_shard_window<S: ObjStore>(
  codec: &EcCodec,
  req: &WindowHealReq<'_, S>,
  target_idx: usize,
  bad_set: &RefCell<Vec<bool>>,
  range: (u64, u64, usize),
) -> HealResult<Vec<u8>> {
  let (cur_off, win_len, max_inflight) = range;
  let profile = codec.profile();
  let (total, data_cnt) = (profile.total_cnt(), usize::from(profile.data_cnt));
  let (unit, stripe_byte) = (
    profile.shard_stripe_byte() as u64,
    u64::from(profile.stripe_byte),
  );
  let len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
    limit: u64::from(u32::MAX),
    actual: win_len,
  })?;
  let win_orig_max = req
    .orig_len
    .saturating_sub((cur_off / unit).saturating_mul(stripe_byte));
  let win_orig_len =
    usize::try_from(win_orig_max.min(win_len.div_ceil(unit).saturating_mul(stripe_byte)))
      .map_err(|_| HealErr::Ec("window length overflow".into()))?;
  let read_indices: Vec<usize> = {
    let g = bad_set.borrow();
    (0..total).filter(|&i| i != target_idx && !g[i]).collect()
  };
  if read_indices.len() < data_cnt {
    return Err(HealErr::Unrecoverable);
  }
  let spec = RangeSpec {
    off: cur_off,
    len: len_u32,
  };
  let read_res = join_bounded_window(
    read_indices
      .iter()
      .map(|&i| req.drive_li[i].range_read(&req.shard_key_li[i], spec)),
    max_inflight,
  )
  .await;
  let (mut window_shards, mut healthy) = (vec![None; total], 0_usize);
  {
    let mut g = bad_set.borrow_mut();
    for (idx, res) in read_indices.into_iter().zip(read_res) {
      match res {
        Ok(b) if b.len() == win_len as usize => {
          window_shards[idx] = Some(b);
          healthy += 1;
        }
        Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
          g[idx] = true
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
    }
  }
  if healthy < data_cnt {
    return Err(HealErr::Unrecoverable);
  }
  codec
    .reconstruct_shards(&mut window_shards, win_orig_len)
    .map_err(|e| HealErr::Ec(e.to_string().into()))?;
  window_shards[target_idx]
    .take()
    .ok_or_else(|| HealErr::Ec("reconstructed shard missing".into()))
}

impl BitrotHealer {
  /// Constructs a healer for the given erasure profile and rate limits.
  pub fn new(codec: EcCodec, cfg: HealCfg) -> Self {
    Self { codec, cfg }
  }

  /// Inspects all shards of one EC object concurrently and repairs only corrupt or missing drives.
  pub async fn heal_object<S: ObjStore>(
    &self,
    drive_li: &[S],
    shard_key_li: &[ObjKey],
    orig_len: usize,
  ) -> HealResult<HealStats> {
    let total = self.codec.profile().total_cnt();
    if drive_li.len() != total || shard_key_li.len() != total {
      return Err(HealErr::Ec(Box::from("drive/shard count mismatch")));
    }

    let read_results = join_bounded_window(
      (0..total).map(|idx| drive_li[idx].get(&shard_key_li[idx])),
      total,
    )
    .await;

    let mut stats = HealStats::default();
    let mut shard_li: Vec<Option<Vec<u8>>> = Vec::with_capacity(total);
    let mut bad_idx_li = Vec::new();

    for (idx, res) in read_results.into_iter().enumerate() {
      stats.scanned += 1;
      match res {
        Ok(obj) => shard_li.push(Some(obj.data)),
        Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => {
          stats.corrupt_or_missing += 1;
          bad_idx_li.push(idx);
          shard_li.push(None);
        }
        Err(err) => return Err(obj_err(err)),
      }
    }
    if bad_idx_li.is_empty() {
      return Ok(stats);
    }
    let data_cnt = usize::from(self.codec.profile().data_cnt);
    if total - bad_idx_li.len() < data_cnt {
      return Err(HealErr::Unrecoverable);
    }
    self
      .codec
      .reconstruct_shards(&mut shard_li, orig_len)
      .map_err(|e| HealErr::Ec(e.to_string().into()))?;
    let mut planned_bytes = 0_u64;
    for &idx in &bad_idx_li {
      planned_bytes =
        planned_bytes.saturating_add(shard_li[idx].as_deref().map_or(0, |b| b.len() as u64));
      if planned_bytes > self.cfg.max_byte_per_pass {
        return Err(HealErr::BudgetExceeded {
          limit: self.cfg.max_byte_per_pass,
          actual: planned_bytes,
        });
      }
    }
    let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
    let outcomes = join_bounded_window(
      bad_idx_li.iter().map(|&idx| {
        drive_li[idx].put(
          &shard_key_li[idx],
          shard_li[idx].as_deref().unwrap_or(&[]),
          cond.clone(),
        )
      }),
      total,
    )
    .await;
    for (idx, res) in bad_idx_li.into_iter().zip(outcomes) {
      res.map_err(obj_err)?;
      stats.rebuilt_shard += 1;
      stats.bytes_rebuilt = stats
        .bytes_rebuilt
        .saturating_add(shard_li[idx].as_deref().map_or(0, |b| b.len() as u64));
    }
    stats.rebuilt_obj = usize::from(stats.rebuilt_shard > 0);
    Ok(stats)
  }

  /// Verifies and reconstructs a large EC object in bounded stripe windows with
  /// concurrency capping (`max_inflight`), generation deduplication, and batch resumption.
  ///
  /// Reconstructed shards are durably streamed back to damaged drives via
  /// [`ObjStreamStore::put_stream`] and verified before counters, cursors, or
  /// `dedup` advance.
  pub async fn heal_object_windowed<S: ObjStore + ObjStreamStore>(
    &self,
    req: &mut WindowHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
  ) -> HealResult<HealStats> {
    let profile = self.codec.profile();
    let total = profile.total_cnt();
    if req.drive_li.len() != total || req.shard_key_li.len() != total {
      return Err(HealErr::Ec(Box::from("drive/shard count mismatch")));
    }

    let dedup_key = req.shard_key_li[0].as_str();
    if dedup.contains(dedup_key, req.generation) {
      return Ok(HealStats {
        deduplicated: true,
        ..HealStats::default()
      });
    }

    let unit = profile.shard_stripe_byte() as u64;
    let stripe_byte = u64::from(profile.stripe_byte);
    let total_shard_len = profile.shard_len(req.orig_len);
    let max_window_stripes = ((MAX_SMALL_OBJ_BYTE as u64) / unit).max(1);
    let window_stripes = (window_cfg.stripe_window_byte as u64 / stripe_byte)
      .max(1)
      .min(max_window_stripes);
    let window_shard_step = window_stripes.saturating_mul(unit).max(1);
    let data_cnt = usize::from(profile.data_cnt);

    let mut stats = HealStats::default();
    let bad_set = Rc::new(RefCell::new(vec![false; total]));
    let mut src_checksum_alg: Option<ChecksumAlg> = None;

    let (drive_li, key_li, generation) = (req.drive_li, req.shard_key_li, req.generation);
    let probe_res = join_bounded_window(
      (0..total).map(|idx| async move {
        let head = drive_li[idx].head(&key_li[idx]).await;
        let staged = load_staged_parts(&drive_li[idx], generation, idx, &key_li[idx]).await?;
        Ok::<_, HealErr>((head, staged))
      }),
      window_cfg.max_inflight,
    )
    .await;
    let mut staged_li = Vec::with_capacity(total);
    for (idx, res) in probe_res.into_iter().enumerate() {
      let (head, staged) = res?;
      match head {
        Ok(meta) if meta.size_byte == total_shard_len => {
          src_checksum_alg.get_or_insert(meta.checksum.alg);
        }
        Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => bad_set.borrow_mut()[idx] = true,
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
      staged_li.push(staged);
    }
    let mut off = req.resume_shard_off;
    if let Some((prev_off, prev_bad)) = dedup.get_in_progress(dedup_key, req.generation)
      && prev_bad.len() == total
    {
      merge_bad(&mut bad_set.borrow_mut(), prev_bad);
      off = off.max(prev_off);
    }
    off = off.min(total_shard_len);
    if bad_set.borrow().iter().filter(|&&b| !b).count() < data_cnt {
      return Err(HealErr::Unrecoverable);
    }
    let mut clean_resume_off = off;
    let mut any_bad_yet = bad_set.borrow().iter().any(|&b| b);

    while off < total_shard_len {
      let win_len = (total_shard_len - off).min(window_shard_step);
      let win_len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let scan_indices: Vec<usize> = {
        let guard = bad_set.borrow();
        (0..total).filter(|&idx| !guard[idx]).collect()
      };
      let scan_spec = RangeSpec {
        off,
        len: win_len_u32,
      };
      let read_res = join_bounded_window(
        scan_indices
          .iter()
          .map(|&idx| req.drive_li[idx].range_read(&req.shard_key_li[idx], scan_spec)),
        window_cfg.max_inflight,
      )
      .await;
      let mut win_new_bad = 0_usize;
      {
        let mut guard = bad_set.borrow_mut();
        for (idx, res) in scan_indices.into_iter().zip(read_res) {
          stats.scanned += 1;
          match res {
            Ok(bytes) if bytes.len() == win_len as usize => {}
            Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
              guard[idx] = true;
              win_new_bad += 1;
            }
            Err(err) => return Err(obj_err(err)),
          }
        }
        if guard.iter().filter(|&&b| !b).count() < data_cnt {
          return Err(HealErr::Unrecoverable);
        }
      }
      stats.windows_processed += 1;
      off = off.saturating_add(win_len);
      if !any_bad_yet && win_new_bad == 0 {
        clean_resume_off = off;
      } else {
        any_bad_yet = true;
      }
    }

    let mut observed_bad = bad_set.borrow().clone();
    if !observed_bad.iter().any(|&b| b) {
      let mut orphan_err: Option<HealErr> = None;
      for (idx, (parts, _)) in staged_li.iter().enumerate() {
        if !parts.is_empty() {
          let res = delete_staged_parts(&req.drive_li[idx], parts).await;
          orphan_err = orphan_err.or(res.err());
        }
      }
      if let Some(err) = orphan_err {
        return Err(err);
      }
      req.resume_shard_off = total_shard_len;
      dedup.mark_if_new(dedup_key, req.generation);
      return Ok(stats);
    }

    let min_unit = unit.min(total_shard_len);
    if total_shard_len > 0 && window_cfg.max_byte_per_pass < min_unit {
      req.resume_shard_off = clean_resume_off;
      return Err(HealErr::BudgetExceeded {
        limit: window_cfg.max_byte_per_pass,
        actual: min_unit,
      });
    }

    let mut budget_left = window_cfg.max_byte_per_pass;
    let mut stage_cleanup_err: Option<HealErr> = None;
    let rebuild_alg = src_checksum_alg.unwrap_or_default();
    while let Some(target_idx) = {
      let guard = bad_set.borrow();
      (0..total).find(|&idx| guard[idx])
    } {
      let (staged_parts, staged_len) = &staged_li[target_idx];
      let remaining = total_shard_len.saturating_sub(*staged_len);
      if remaining <= budget_left {
        let spec = RebuildSpec {
          target_idx,
          bad_set: Rc::clone(&bad_set),
          total_shard_len,
          window_shard_step,
          window_cfg,
          checksum_alg: rebuild_alg,
          staged: staged_parts,
        };
        let res = self.stream_rebuild_shard(req, &spec).await;
        merge_bad(&mut observed_bad, &bad_set.borrow());
        res?;
        let del_res = delete_staged_parts(&req.drive_li[target_idx], staged_parts).await;
        stage_cleanup_err = stage_cleanup_err.or(del_res.err());
        bad_set.borrow_mut()[target_idx] = false;
        budget_left = budget_left.saturating_sub(remaining);
        stats.rebuilt_shard += 1;
        stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(remaining);
        stats.rebuilt_obj = 1;
      } else if budget_left < min_unit.min(remaining) {
        break;
      } else {
        let cap = (budget_left / unit)
          .saturating_mul(unit)
          .max(min_unit.min(remaining))
          .min(remaining);
        let step = window_shard_step.min(MAX_SMALL_OBJ_BYTE as u64).max(1);
        let (mut cur_off, end_off) = (*staged_len, staged_len.saturating_add(cap));
        let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
        while cur_off < end_off {
          let win_len = (end_off - cur_off).min(step);
          let range = (cur_off, win_len, window_cfg.max_inflight);
          let res = reconstruct_shard_window(&self.codec, req, target_idx, &bad_set, range).await;
          merge_bad(&mut observed_bad, &bad_set.borrow());
          let chunk = res?;
          let prefix = stage_prefix(req.generation, target_idx, &req.shard_key_li[target_idx]);
          let key = ObjKey::parse(&format!("{prefix}{cur_off:016x}")).map_err(obj_err)?;
          req.drive_li[target_idx]
            .put(&key, &chunk, cond.clone())
            .await
            .map_err(obj_err)?;
          cur_off = cur_off.saturating_add(win_len);
          budget_left = budget_left.saturating_sub(win_len);
          stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(win_len);
        }
        break;
      }
    }

    stats.corrupt_or_missing = observed_bad.iter().filter(|&&b| b).count();
    if let Some(err) = stage_cleanup_err {
      return Err(err);
    }
    if bad_set.borrow().iter().any(|&b| b) {
      stats.paused_for_budget = true;
      dedup.save_in_progress(
        dedup_key,
        req.generation,
        total_shard_len,
        bad_set.borrow().clone(),
      );
      req.resume_shard_off = clean_resume_off;
    } else {
      req.resume_shard_off = total_shard_len;
      dedup.mark_if_new(dedup_key, req.generation);
    }

    Ok(stats)
  }

  async fn stream_rebuild_shard<S: ObjStore + ObjStreamStore>(
    &self,
    req: &WindowHealReq<'_, S>,
    spec: &RebuildSpec<'_>,
  ) -> HealResult<()> {
    let chunk_byte = usize::try_from(spec.window_shard_step).unwrap_or(MAX_SMALL_OBJ_BYTE);
    let max_inflight = spec.window_cfg.max_inflight;
    let mut init = StreamPutInit::new(
      req.shard_key_li[spec.target_idx].clone(),
      PutCond::overwrite().with_codec(CodecKind::Raw),
    );
    init.chunk_byte = chunk_byte;
    init.max_inflight = max_inflight.clamp(1, MAX_INFLIGHT_CHUNKS);
    init.checksum_alg = spec.checksum_alg;
    let state = Rc::new(RefCell::new((
      0_u64,
      ChecksumHasher::new(init.checksum_alg),
      None::<HealErr>,
    )));
    let put_res = req.drive_li[spec.target_idx]
      .put_stream(init, || {
        let (st, bad_ref) = (Rc::clone(&state), Rc::clone(&spec.bad_set));
        async move {
          let cur_off = st.borrow().0;
          if cur_off >= spec.total_shard_len {
            return Ok(None);
          }
          let part = spec
            .staged
            .iter()
            .find(|(poff, plen, _)| cur_off >= *poff && cur_off < poff.saturating_add(*plen));
          let mut staged_hit = None;
          let win_len = if let Some((poff, plen, pkey)) = part {
            let take = poff
              .saturating_add(*plen)
              .saturating_sub(cur_off)
              .min(spec.window_shard_step);
            if let Ok(len) = u32::try_from(take)
              && let Ok(b) = req.drive_li[spec.target_idx]
                .range_read(
                  pkey,
                  RangeSpec {
                    off: cur_off - poff,
                    len,
                  },
                )
                .await
              && b.len() == take as usize
            {
              staged_hit = Some(b);
            }
            take
          } else {
            (spec.total_shard_len - cur_off).min(spec.window_shard_step)
          };
          let chunk = match staged_hit {
            Some(b) => b,
            None => reconstruct_shard_window(
              &self.codec,
              req,
              spec.target_idx,
              &bad_ref,
              (cur_off, win_len, max_inflight),
            )
            .await
            .map_err(|err| {
              st.borrow_mut().2 = Some(err);
              ObjErr::NotFound
            })?,
          };
          let mut guard = st.borrow_mut();
          guard.0 = cur_off.saturating_add(chunk.len() as u64);
          guard.1.update(&chunk);
          Ok(Some(chunk))
        }
      })
      .await;
    let dst_meta = put_res.map_err(|e| {
      state
        .borrow_mut()
        .2
        .take()
        .unwrap_or_else(|| HealErr::Obj(e.to_string().into()))
    })?;
    let expected_digest = state.borrow().1.clone().finalize();
    if dst_meta.size_byte != spec.total_shard_len || dst_meta.checksum != expected_digest {
      return Err(HealErr::Obj(
        "rebuilt shard metadata or digest mismatch".into(),
      ));
    }
    verify_dst_stream_matches(
      &req.drive_li[spec.target_idx],
      &req.shard_key_li[spec.target_idx],
      spec.total_shard_len,
      expected_digest,
      chunk_byte,
    )
    .await?
    .ok_or_else(|| HealErr::Obj("rebuilt shard readback verification failed".into()))?;
    Ok(())
  }
}
