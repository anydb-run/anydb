//! Bounded-window, concurrent, generation-deduplicated EC bitrot and missing-shard healer (`O08`).

mod state;
mod windowed;

use core::{
  fmt::Display,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use bounded_dedup::BoundedDedup;
use ec_stripe::{EcCodec, EcProfile};
pub use state::{purge_obj_stage, sweep_stale_stage};
use windowed::{WindowPassOpt, build_report};

use crate::{
  budget::{BudgetClock, BudgetExhausted, HealBudget, IoPressureHook},
  error::{HealErr, HealResult},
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

/// Bounded generation deduplicator preventing redundant healing of identical `(key, gen)` pairs.
#[derive(Debug, Clone)]
pub struct HealDeduplicator {
  dedup: BoundedDedup<ScanKey>,
}

impl HealDeduplicator {
  /// Creates a deduplicator retaining at most `cap` recent `(key, generation)` entries.
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self::new_with_cap(cap.max(1))
  }

  /// Creates a bounded generation window retaining up to `cap` entries (`0` disables retention).
  #[must_use]
  pub(crate) fn new_with_cap(cap: usize) -> Self {
    Self {
      dedup: BoundedDedup::new(cap),
    }
  }

  /// Records `(key, gen_id)`, returning `true` if unseen and `false` if already healed.
  pub fn mark_if_new(&mut self, key: &str, gen_id: u64) -> bool {
    self.dedup.insert((key.into(), gen_id))
  }

  /// Returns `true` when `(key, gen_id)` has already completed healing in this window.
  #[must_use]
  pub fn contains(&self, key: &str, gen_id: u64) -> bool {
    self.dedup.contains(&(key.into(), gen_id))
  }

  /// Returns `true` when the owned `(key, gen_id)` pair is retained in this window.
  #[must_use]
  pub(crate) fn contains_pair(&self, pair: &(Box<str>, u64)) -> bool {
    self.dedup.contains(pair)
  }

  /// Iterates over retained `(key, gen_id)` pairs in FIFO eviction order.
  pub(crate) fn iter_fifo(&self) -> impl Iterator<Item = &(Box<str>, u64)> {
    self.dedup.iter()
  }

  /// Number of tracked generations currently cached.
  #[must_use]
  pub fn len(&self) -> usize {
    self.dedup.len()
  }

  /// Whether no generation is cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.dedup.is_empty()
  }
}

/// Request descriptor for bounded stripe-windowed healing.
pub struct WindowHealReq<'a, S> {
  /// Ordered erasure set drives (`data_cnt + parity_cnt`).
  pub drive_li: &'a [S],
  /// Shard keys aligned 1-to-1 with `drive_li`.
  pub shard_key_li: &'a [ObjKey],
  /// Stored payload length encoded into EC shards (post-compression for compressed chunks).
  pub orig_len: u64,
  /// Optional CRC32C checksum over the stored payload used to disambiguate silent corruption.
  pub stored_crc32c: Option<u32>,
  /// Object generation/version identifier for deduplication.
  pub generation: u64,
  /// Resumable shard byte offset cursor (updated as windows complete).
  pub resume_shard_off: u64,
}

/// Summary counters returned by windowed [`BitrotHealer`] passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealStats {
  /// Shards inspected across drives.
  pub scanned: usize,
  /// Shards found corrupt or missing.
  pub corrupt_or_missing: usize,
  /// Silent corruption events detected via parity recomputation or payload CRC32C checks.
  pub silent_corrupt_detected: usize,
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

/// Exact resume checkpoint produced by a budgeted healing pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealCheckpoint {
  /// Next shard byte offset to verify/scan (`== total_shard_len` once scan completes).
  pub scan_shard_off: u64,
  /// Byte offset rebuilt or staged on `next_target_idx` (`0..=total_shard_len`).
  pub rebuild_shard_off: u64,
  /// Total shard byte length of this chunk/object.
  pub total_shard_len: u64,
  /// Index of the next damaged shard awaiting repair (or total shard count when completed).
  pub next_target_idx: usize,
  /// Number of damaged shards still awaiting repair (`0` when completed).
  pub remaining_bad_shard: usize,
  /// True once verification scan reached `total_shard_len`.
  pub scan_completed: bool,
  /// True when every shard of this chunk/object is healthy or repaired.
  pub completed: bool,
  /// Exhaustion cause when `completed` is `false`.
  pub paused_reason: Option<BudgetExhausted>,
}

/// Combined stats, resume checkpoint, and remaining budget status from a budgeted pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WindowHealReport {
  /// Per-call repair and scan statistics.
  pub stats: HealStats,
  /// Exact resume checkpoint after this call.
  pub checkpoint: HealCheckpoint,
  /// Remaining rebuild byte budget in the shared [`HealBudget`].
  pub budget_remaining_byte: u64,
  /// Whether the shared pass budget is now exhausted.
  pub budget_exhausted: bool,
  /// Exhaustion cause, if `budget_exhausted` is `true`.
  pub exhausted_reason: Option<BudgetExhausted>,
}

/// One EC chunk descriptor for multi-chunk budgeted healing.
pub struct ChunkHealSpec<'a, S> {
  /// Ordered erasure set drives (`data_cnt + parity_cnt`).
  pub drive_li: &'a [S],
  /// Shard keys aligned 1-to-1 with `drive_li`.
  pub shard_key_li: &'a [ObjKey],
  /// Stored chunk payload length encoded into EC shards (post-compression for compressed chunks).
  pub orig_len: u64,
  /// Optional CRC32C checksum over the stored chunk payload, if known.
  pub stored_crc32c: Option<u32>,
}

/// Multi-chunk resumable progress cursor for a multi-chunk EC object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjHealCursor {
  /// Index of the current chunk within `chunk_li`.
  pub chunk_idx: usize,
  /// Resumable shard byte offset within `chunk_idx`.
  pub resume_shard_off: u64,
  /// Latest chunk checkpoint.
  pub checkpoint: HealCheckpoint,
}

/// Multi-chunk resumable healing request for one EC object.
pub struct ObjHealReq<'a, S> {
  /// Ordered chunks belonging to the object.
  pub chunk_li: &'a [ChunkHealSpec<'a, S>],
  /// Object generation/version identifier for deduplication.
  pub generation: u64,
  /// Resumable chunk and shard offset cursor updated as progress advances.
  pub cursor: ObjHealCursor,
}

type ActiveSlot<Fut> = (usize, Pin<Box<Fut>>);

pub(crate) async fn join_bounded_window<Fut: Future<Output = Out>, Out>(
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

pub(crate) fn obj_err(e: impl Display) -> HealErr {
  HealErr::Obj(e.to_string().into())
}

pub(crate) fn merge_bad(dst: &mut [bool], src: &[bool]) {
  for (d, &s) in dst.iter_mut().zip(src) {
    *d |= s;
  }
}

type LiveCheckFn = Rc<dyn Fn() -> Pin<Box<dyn Future<Output = HealResult<bool>>>>>;

/// Repairs corrupt or missing EC shards using surviving drives and `EcCodec`.
pub struct BitrotHealer {
  codec: EcCodec,
  cfg: HealCfg,
  live_check: Option<LiveCheckFn>,
}

impl BitrotHealer {
  /// Constructs a healer for the given erasure profile and rate limits.
  pub fn new(codec: EcCodec, cfg: HealCfg) -> Self {
    Self {
      codec,
      cfg,
      live_check: None,
    }
  }

  /// Returns the pass budget limits configured for this healer.
  #[must_use]
  pub const fn cfg(&self) -> HealCfg {
    self.cfg
  }

  /// Attaches an async liveness predicate evaluated immediately before shard writeback.
  ///
  /// Returning `Ok(false)` aborts writeback because the target extent is no longer live.
  #[must_use]
  pub fn with_live_check<F, Fut>(mut self, check: F) -> Self
  where
    F: Fn() -> Fut + 'static,
    Fut: Future<Output = HealResult<bool>> + 'static,
  {
    self.live_check = Some(Rc::new(move || Box::pin(check())));
    self
  }

  pub(super) async fn check_extent_live(&self) -> HealResult<bool> {
    match self.live_check.as_ref() {
      Some(check) => check().await,
      None => Ok(true),
    }
  }

  /// Constructs a healer directly from an [`EcProfile`].
  pub fn from_profile(profile: EcProfile, cfg: HealCfg) -> HealResult<Self> {
    let codec = EcCodec::new(profile).map_err(|e| HealErr::Ec(e.to_string().into()))?;
    Ok(Self::new(codec, cfg))
  }

  /// Heals a multi-chunk EC object across shared pass budget and resumable [`ObjHealCursor`].
  ///
  /// Stops immediately when `budget` is exhausted and updates `req.cursor` to the exact paused
  /// `(chunk_idx, resume_shard_off)` checkpoint so subsequent passes resume without rescanning or
  /// duplicating completed chunks/shards.
  pub async fn heal_chunks_windowed_with_budget<
    S: ObjStore + ObjStreamStore,
    P: IoPressureHook,
    C: BudgetClock,
  >(
    &self,
    req: &mut ObjHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
    budget: &mut HealBudget<P, C>,
  ) -> HealResult<WindowHealReport> {
    self
      .heal_chunks_windowed_with_budget_online(req, window_cfg, dedup, budget, &[])
      .await
  }

  /// Heals a multi-chunk EC object while skipping offline/unhealthy drives listed in `drive_online`.
  pub async fn heal_chunks_windowed_with_budget_online<
    S: ObjStore + ObjStreamStore,
    P: IoPressureHook,
    C: BudgetClock,
  >(
    &self,
    req: &mut ObjHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
    budget: &mut HealBudget<P, C>,
    drive_online: &[bool],
  ) -> HealResult<WindowHealReport> {
    let mut agg = HealStats::default();
    let chunk_cnt = req.chunk_li.len();
    if req.cursor.chunk_idx >= chunk_cnt {
      let mut done_ckpt = req.cursor.checkpoint;
      done_ckpt.completed = true;
      done_ckpt.paused_reason = None;
      return Ok(build_report(agg, done_ckpt, budget));
    }

    if let Some(reason) = budget.check_exhausted() {
      agg.paused_for_budget = true;
      let mut ckpt = req.cursor.checkpoint;
      ckpt.scan_shard_off = req.cursor.resume_shard_off;
      ckpt.completed = false;
      ckpt.paused_reason = Some(reason);
      req.cursor.checkpoint = ckpt;
      return Ok(build_report(agg, ckpt, budget));
    }

    let mut all_dedup = chunk_cnt > 0;
    while req.cursor.chunk_idx < chunk_cnt {
      let idx = req.cursor.chunk_idx;
      let chunk = &req.chunk_li[idx];
      let mut chunk_req = WindowHealReq {
        drive_li: chunk.drive_li,
        shard_key_li: chunk.shard_key_li,
        orig_len: chunk.orig_len,
        stored_crc32c: chunk.stored_crc32c,
        generation: req.generation,
        resume_shard_off: req.cursor.resume_shard_off,
      };
      let report = self
        .heal_windowed_inner(
          &mut chunk_req,
          window_cfg,
          dedup,
          budget,
          WindowPassOpt {
            enforce_entry_budget: true,
            count_obj_on_complete: false,
            drive_online,
          },
        )
        .await?;

      all_dedup &= report.stats.deduplicated;
      agg.scanned += report.stats.scanned;
      agg.corrupt_or_missing += report.stats.corrupt_or_missing;
      agg.silent_corrupt_detected += report.stats.silent_corrupt_detected;
      agg.rebuilt_shard += report.stats.rebuilt_shard;
      agg.bytes_rebuilt = agg.bytes_rebuilt.saturating_add(report.stats.bytes_rebuilt);
      agg.windows_processed += report.stats.windows_processed;
      if report.stats.rebuilt_obj > 0 {
        agg.rebuilt_obj = 1;
      }

      if !report.checkpoint.completed {
        agg.paused_for_budget = true;
        req.cursor.resume_shard_off = chunk_req.resume_shard_off;
        req.cursor.checkpoint = report.checkpoint;
        return Ok(build_report(agg, req.cursor.checkpoint, budget));
      }

      req.cursor.chunk_idx = idx + 1;
      req.cursor.resume_shard_off = 0;
      req.cursor.checkpoint = report.checkpoint;

      if req.cursor.chunk_idx < chunk_cnt
        && let Some(reason) = budget.check_exhausted()
      {
        agg.paused_for_budget = true;
        let paused_ckpt = HealCheckpoint {
          scan_shard_off: 0,
          rebuild_shard_off: 0,
          total_shard_len: 0,
          next_target_idx: 0,
          remaining_bad_shard: 0,
          scan_completed: false,
          completed: false,
          paused_reason: Some(reason),
        };
        req.cursor.checkpoint = paused_ckpt;
        return Ok(build_report(agg, paused_ckpt, budget));
      }
    }

    agg.deduplicated = all_dedup;
    if !all_dedup {
      budget.record_obj_done();
    }
    let mut final_ckpt = req.cursor.checkpoint;
    final_ckpt.completed = true;
    final_ckpt.paused_reason = None;
    req.cursor.checkpoint = final_ckpt;
    Ok(build_report(agg, final_ckpt, budget))
  }
}
