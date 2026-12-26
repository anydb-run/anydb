//! Bounded-window, concurrent, generation-deduplicated EC bitrot and missing-shard healer (`O08`).

mod state;
mod windowed;

use core::{
  fmt::Display,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::collections::{BTreeSet, VecDeque};

use anydb_obj_ec::{EcCodec, EcProfile};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};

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

type ScanKey = (Box<str>, u64);

/// Bounded generation deduplicator preventing redundant healing of identical `(key, gen)` pairs.
#[derive(Debug)]
pub struct HealDeduplicator {
  cap: usize,
  order: VecDeque<ScanKey>,
  seen: BTreeSet<ScanKey>,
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

  /// Constructs a healer directly from an [`EcProfile`].
  pub fn from_profile(profile: EcProfile, cfg: HealCfg) -> HealResult<Self> {
    let codec = EcCodec::new(profile).map_err(|e| HealErr::Ec(e.to_string().into()))?;
    Ok(Self::new(codec, cfg))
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
    let mut put_payload_li = Vec::with_capacity(bad_idx_li.len());
    let mut planned_bytes = 0_u64;
    for &idx in &bad_idx_li {
      let data = shard_li[idx]
        .as_deref()
        .ok_or_else(|| HealErr::Ec("reconstructed shard missing".into()))?;
      planned_bytes = planned_bytes.saturating_add(data.len() as u64);
      if planned_bytes > self.cfg.max_byte_per_pass {
        return Err(HealErr::BudgetExceeded {
          limit: self.cfg.max_byte_per_pass,
          actual: planned_bytes,
        });
      }
      put_payload_li.push((idx, data));
    }
    let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
    let outcomes = join_bounded_window(
      put_payload_li
        .iter()
        .map(|&(idx, data)| drive_li[idx].put(&shard_key_li[idx], data, cond.clone())),
      total,
    )
    .await;
    for ((idx, data), res) in put_payload_li.into_iter().zip(outcomes) {
      res.map_err(obj_err)?;
      stats.rebuilt_shard += 1;
      stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(data.len() as u64);
      let _ = idx;
    }
    stats.rebuilt_obj = usize::from(stats.rebuilt_shard > 0);
    Ok(stats)
  }
}
