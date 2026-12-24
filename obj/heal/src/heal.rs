//! Bounded-window, concurrent, generation-deduplicated EC bitrot and missing-shard healer (`O08`).

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::collections::{BTreeSet, VecDeque};

use anydb_obj_ec::EcCodec;
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec};

use crate::error::{HealErr, HealResult};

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
  pub async fn heal_object_windowed<S: ObjStore>(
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
    if !dedup.mark_if_new(dedup_key, req.generation) {
      return Ok(HealStats {
        deduplicated: true,
        ..HealStats::default()
      });
    }

    let unit = profile.shard_stripe_byte() as u64;
    let stripe_byte = u64::from(profile.stripe_byte);
    let total_stripes = req.orig_len.div_ceil(stripe_byte);
    let total_shard_len = total_stripes.saturating_mul(unit);
    let window_stripes = (window_cfg.stripe_window_byte as u64 / stripe_byte).max(1);
    let window_shard_step = window_stripes.saturating_mul(unit);

    let mut stats = HealStats::default();
    let mut off = req.resume_shard_off;
    let data_cnt = usize::from(profile.data_cnt);

    while off < total_shard_len {
      let win_len = (total_shard_len - off).min(window_shard_step);
      let win_len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let stripe_start = off / unit;
      let win_orig_max = req
        .orig_len
        .saturating_sub(stripe_start.saturating_mul(stripe_byte));
      let win_orig_len = usize::try_from(
        win_orig_max.min((win_len / unit).saturating_mul(stripe_byte)),
      )
      .map_err(|_| HealErr::Ec(Box::from("window length overflow")))?;

      let mut bad_idx_li = Vec::new();
      let mut window_shards: Vec<Option<Vec<u8>>> = vec![None; total];
      let read_res = join_bounded_window(
        (0..total).map(|idx| {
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

      for (idx, res) in read_res.into_iter().enumerate() {
        stats.scanned += 1;
        match res {
          Ok(bytes) => window_shards[idx] = Some(bytes),
          Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => {
            stats.corrupt_or_missing += 1;
            bad_idx_li.push(idx);
          }
          Err(err) => return Err(HealErr::Obj(err.to_string().into())),
        }
      }

      if !bad_idx_li.is_empty() {
        if total - bad_idx_li.len() < data_cnt {
          return Err(HealErr::Unrecoverable);
        }
        let add_bytes = (bad_idx_li.len() as u64).saturating_mul(win_len);
        if stats.bytes_rebuilt.saturating_add(add_bytes) > window_cfg.max_byte_per_pass {
          if stats.windows_processed == 0 {
            return Err(HealErr::BudgetExceeded {
              limit: window_cfg.max_byte_per_pass,
              actual: add_bytes,
            });
          }
          stats.paused_for_budget = true;
          break;
        }
        self
          .codec
          .reconstruct_shards(&mut window_shards, win_orig_len)
          .map_err(|e| HealErr::Ec(e.to_string().into()))?;
        stats.rebuilt_shard += bad_idx_li.len();
        stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(add_bytes);
        stats.rebuilt_obj = 1;
      }

      stats.windows_processed += 1;
      off = off.saturating_add(win_len);
      req.resume_shard_off = off;
    }

    Ok(stats)
  }
}
