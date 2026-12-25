//! Bounded-window, concurrent, generation-deduplicated EC bitrot and missing-shard healer (`O08`).

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{
  collections::{BTreeSet, VecDeque},
  rc::Rc,
};

use anydb_obj_ec::EcCodec;
use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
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

/// Bounded generation deduplicator preventing redundant healing of identical `(key, gen)` pairs.
#[derive(Debug)]
pub struct HealDeduplicator {
  cap: usize,
  order: VecDeque<(Box<str>, u64)>,
  seen: BTreeSet<(Box<str>, u64)>,
}

impl HealDeduplicator {
  /// Creates a deduplicator retaining at most `cap` recent `(key, generation)` entries.
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self {
      cap: cap.max(1),
      order: VecDeque::new(),
      seen: BTreeSet::new(),
    }
  }

  /// Records `(key, gen_id)`, returning `true` if unseen and `false` if already healed.
  pub fn mark_if_new(&mut self, key: &str, gen_id: u64) -> bool {
    let entry: (Box<str>, u64) = (key.into(), gen_id);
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

async fn join_bounded_window<Fut, Out>(
  futs: impl IntoIterator<Item = Fut>,
  max_inflight: usize,
) -> Vec<Out>
where
  Fut: Future<Output = Out>,
{
  let mut pending: VecDeque<Pin<Box<Fut>>> = futs.into_iter().map(Box::pin).collect();
  let total = pending.len();
  if total == 0 {
    return Vec::new();
  }
  let limit = max_inflight.max(1);
  let mut active: Vec<ActiveSlot<Fut>> = Vec::with_capacity(limit.min(total));
  let mut results: Vec<Option<Out>> = (0..total).map(|_| None).collect();
  let mut next_idx = 0_usize;

  while active.len() < limit
    && let Some(fut) = pending.pop_front()
  {
    active.push((next_idx, fut));
    next_idx += 1;
  }

  poll_fn(|cx| {
    loop {
      let mut made_progress = false;
      let mut idx = 0_usize;
      while idx < active.len() {
        let poll_res = active[idx].1.as_mut().poll(cx);
        if let Poll::Ready(out) = poll_res {
          let (orig_idx, _) = active.swap_remove(idx);
          results[orig_idx] = Some(out);
          made_progress = true;
          if let Some(next_fut) = pending.pop_front() {
            active.push((next_idx, next_fut));
            next_idx += 1;
          }
        } else {
          idx += 1;
        }
      }
      if active.is_empty() && pending.is_empty() {
        return Poll::Ready(());
      }
      if !made_progress {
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
  bad_set: &'a [bool],
  total_shard_len: u64,
  window_shard_step: u64,
  window_cfg: WindowHealCfg,
  checksum_alg: ChecksumAlg,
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
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
    }

    if bad_idx_li.is_empty() {
      return Ok(stats);
    }

    let data_cnt = usize::from(self.codec.profile().data_cnt);
    let healthy_cnt = total - bad_idx_li.len();
    if healthy_cnt < data_cnt {
      return Err(HealErr::Unrecoverable);
    }

    self
      .codec
      .reconstruct_shards(&mut shard_li, orig_len)
      .map_err(|e| HealErr::Ec(e.to_string().into()))?;

    let mut repair_jobs = Vec::with_capacity(bad_idx_li.len());
    let mut planned_bytes = 0_u64;
    for idx in bad_idx_li {
      let Some(bytes) = shard_li[idx].as_deref() else {
        continue;
      };
      let next_total = planned_bytes.saturating_add(bytes.len() as u64);
      if next_total > self.cfg.max_byte_per_pass {
        return Err(HealErr::BudgetExceeded {
          limit: self.cfg.max_byte_per_pass,
          actual: next_total,
        });
      }
      planned_bytes = next_total;
      repair_jobs.push((idx, bytes));
    }

    let put_outcomes = join_bounded_window(
      repair_jobs.iter().map(|&(idx, bytes)| {
        drive_li[idx].put(
          &shard_key_li[idx],
          bytes,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
      }),
      total,
    )
    .await;

    for ((_, bytes), res) in repair_jobs.into_iter().zip(put_outcomes) {
      res.map_err(|e| HealErr::Obj(e.to_string().into()))?;
      stats.rebuilt_shard += 1;
      stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(bytes.len() as u64);
    }
    if stats.rebuilt_shard > 0 {
      stats.rebuilt_obj = 1;
    }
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
    let mut bad_set = vec![false; total];
    let mut src_checksum_alg: Option<ChecksumAlg> = None;

    let head_res = join_bounded_window(
      (0..total).map(|idx| req.drive_li[idx].head(&req.shard_key_li[idx])),
      window_cfg.max_inflight,
    )
    .await;
    for (idx, res) in head_res.into_iter().enumerate() {
      match res {
        Ok(meta) if meta.size_byte == total_shard_len => {
          if src_checksum_alg.is_none() {
            src_checksum_alg = Some(meta.checksum.alg);
          }
        }
        Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => {
          bad_set[idx] = true;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
    }

    if bad_set.iter().filter(|&&b| !b).count() < data_cnt {
      return Err(HealErr::Unrecoverable);
    }

    let mut off = req.resume_shard_off.min(total_shard_len);
    let mut clean_resume_off = off;
    let mut any_bad_yet = bad_set.iter().any(|&b| b);

    while off < total_shard_len {
      let win_len = (total_shard_len - off).min(window_shard_step);
      let win_len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let scan_indices: Vec<usize> = (0..total).filter(|&idx| !bad_set[idx]).collect();
      if scan_indices.len() < data_cnt {
        return Err(HealErr::Unrecoverable);
      }
      let read_res = join_bounded_window(
        scan_indices.iter().map(|&idx| {
          req.drive_li[idx].range_read(
            &req.shard_key_li[idx],
            RangeSpec {
              off,
              len: win_len_u32,
            },
          )
        }),
        window_cfg.max_inflight,
      )
      .await;

      let mut win_new_bad = 0_usize;
      for (idx, res) in scan_indices.into_iter().zip(read_res) {
        stats.scanned += 1;
        let damaged = match res {
          Ok(bytes) => bytes.len() != win_len as usize,
          Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => true,
          Err(err) => return Err(HealErr::Obj(err.to_string().into())),
        };
        if damaged {
          bad_set[idx] = true;
          win_new_bad += 1;
        }
      }

      if bad_set.iter().filter(|&&b| !b).count() < data_cnt {
        return Err(HealErr::Unrecoverable);
      }

      stats.windows_processed += 1;
      off = off.saturating_add(win_len);
      if !any_bad_yet && win_new_bad == 0 {
        clean_resume_off = off;
      } else {
        any_bad_yet = true;
      }
    }

    let bad_idx_li: Vec<usize> = bad_set
      .iter()
      .enumerate()
      .filter_map(|(idx, &is_bad)| is_bad.then_some(idx))
      .collect();
    stats.corrupt_or_missing = bad_idx_li.len();

    if bad_idx_li.is_empty() {
      req.resume_shard_off = total_shard_len;
      dedup.mark_if_new(dedup_key, req.generation);
      return Ok(stats);
    }

    if total_shard_len > window_cfg.max_byte_per_pass {
      req.resume_shard_off = clean_resume_off;
      return Err(HealErr::BudgetExceeded {
        limit: window_cfg.max_byte_per_pass,
        actual: total_shard_len,
      });
    }

    let fit_cnt = window_cfg
      .max_byte_per_pass
      .checked_div(total_shard_len)
      .map_or(bad_idx_li.len(), |v| {
        usize::try_from(v).unwrap_or(bad_idx_li.len())
      });
    let repair_cnt = fit_cnt.min(bad_idx_li.len());
    let paused = repair_cnt < bad_idx_li.len();

    let rebuild_alg = src_checksum_alg.unwrap_or_default();
    for &target_idx in &bad_idx_li[..repair_cnt] {
      let spec = RebuildSpec {
        target_idx,
        bad_set: &bad_set,
        total_shard_len,
        window_shard_step,
        window_cfg,
        checksum_alg: rebuild_alg,
      };
      self.stream_rebuild_shard(req, spec).await?;
      stats.rebuilt_shard += 1;
      stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(total_shard_len);
      stats.rebuilt_obj = 1;
    }

    if paused {
      stats.paused_for_budget = true;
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
    spec: RebuildSpec<'_>,
  ) -> HealResult<()> {
    let RebuildSpec {
      target_idx,
      bad_set,
      total_shard_len,
      window_shard_step,
      window_cfg,
      checksum_alg,
    } = spec;
    let profile = self.codec.profile();
    let total = profile.total_cnt();
    let data_cnt = usize::from(profile.data_cnt);
    let unit = profile.shard_stripe_byte() as u64;
    let stripe_byte = u64::from(profile.stripe_byte);
    let chunk_byte = usize::try_from(window_shard_step).unwrap_or(MAX_SMALL_OBJ_BYTE);
    let max_inflight = window_cfg.max_inflight;

    let mut init = StreamPutInit::new(
      req.shard_key_li[target_idx].clone(),
      PutCond::overwrite().with_codec(CodecKind::Raw),
    );
    init.chunk_byte = chunk_byte;
    init.max_inflight = max_inflight.clamp(1, MAX_INFLIGHT_CHUNKS);
    init.checksum_alg = checksum_alg;

    let state = Rc::new(RefCell::new((
      0_u64,
      ChecksumHasher::new(init.checksum_alg),
      None::<HealErr>,
    )));

    let put_res = req.drive_li[target_idx]
      .put_stream(init, || {
        let st = Rc::clone(&state);
        async move {
          let cur_off = st.borrow().0;
          if cur_off >= total_shard_len {
            return Ok(None);
          }

          let win_len = (total_shard_len - cur_off).min(window_shard_step);
          let win_len_u32 = match u32::try_from(win_len) {
            Ok(v) => v,
            Err(_) => {
              st.borrow_mut().2 = Some(HealErr::BudgetExceeded {
                limit: u64::from(u32::MAX),
                actual: win_len,
              });
              return Err(ObjErr::InvalidArg("shard window exceeds u32".into()));
            }
          };
          let stripe_start = cur_off / unit;
          let win_stripes = win_len.div_ceil(unit);
          let win_orig_max = req
            .orig_len
            .saturating_sub(stripe_start.saturating_mul(stripe_byte));
          let win_orig_len =
            match usize::try_from(win_orig_max.min(win_stripes.saturating_mul(stripe_byte))) {
              Ok(v) => v,
              Err(_) => {
                st.borrow_mut().2 = Some(HealErr::Ec(Box::from("window length overflow")));
                return Err(ObjErr::InvalidArg("window length overflow".into()));
              }
            };

          let read_indices: Vec<usize> = (0..total)
            .filter(|&idx| idx != target_idx && !bad_set[idx])
            .collect();
          if read_indices.len() < data_cnt {
            st.borrow_mut().2 = Some(HealErr::Unrecoverable);
            return Err(ObjErr::NotFound);
          }
          let read_res = join_bounded_window(
            read_indices.iter().map(|&idx| {
              req.drive_li[idx].range_read(
                &req.shard_key_li[idx],
                RangeSpec {
                  off: cur_off,
                  len: win_len_u32,
                },
              )
            }),
            max_inflight,
          )
          .await;

          let mut window_shards: Vec<Option<Vec<u8>>> = vec![None; total];
          let mut healthy_cnt = 0_usize;
          for (idx, res) in read_indices.into_iter().zip(read_res) {
            match res {
              Ok(bytes) if bytes.len() == win_len as usize => {
                window_shards[idx] = Some(bytes);
                healthy_cnt += 1;
              }
              Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {}
              Err(err) => return Err(err),
            }
          }

          if healthy_cnt < data_cnt {
            st.borrow_mut().2 = Some(HealErr::Unrecoverable);
            return Err(ObjErr::NotFound);
          }

          if let Err(err) = self
            .codec
            .reconstruct_shards(&mut window_shards, win_orig_len)
          {
            st.borrow_mut().2 = Some(HealErr::Ec(err.to_string().into()));
            return Err(ObjErr::InvalidArg("shard reconstruction failed".into()));
          }

          let Some(chunk) = window_shards[target_idx].take() else {
            st.borrow_mut().2 = Some(HealErr::Ec(Box::from("reconstructed shard missing")));
            return Err(ObjErr::NotFound);
          };
          {
            let mut guard = st.borrow_mut();
            guard.0 = cur_off.saturating_add(chunk.len() as u64);
            guard.1.update(&chunk);
          }
          Ok(Some(chunk))
        }
      })
      .await;

    let dst_meta = match put_res {
      Ok(meta) => meta,
      Err(err) => {
        if let Some(heal_err) = state.borrow_mut().2.take() {
          return Err(heal_err);
        }
        return Err(HealErr::Obj(err.to_string().into()));
      }
    };

    let expected_digest = state.borrow().1.clone().finalize();
    if dst_meta.size_byte != total_shard_len || dst_meta.checksum != expected_digest {
      return Err(HealErr::Obj(Box::from(
        "rebuilt shard metadata or digest mismatch",
      )));
    }

    if verify_dst_stream_matches(
      &req.drive_li[target_idx],
      &req.shard_key_li[target_idx],
      total_shard_len,
      expected_digest,
      chunk_byte,
    )
    .await?
    .is_none()
    {
      return Err(HealErr::Obj(Box::from(
        "rebuilt shard readback verification failed",
      )));
    }

    Ok(())
  }
}
