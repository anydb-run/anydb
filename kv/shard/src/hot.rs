//! Constant-memory HeavyKeeper-backed sliding-window prefix heat tracker.

use core::cmp::Reverse;

use heavy_keeper::HeavyKeeper;
use ihash::{HashMap, HashMapExt, hash64};

use crate::error::{ShardErr, ShardResult};

/// Upper bound on exact candidate buckets kept alongside the HeavyKeeper sketch.
const MAX_CANDIDATE_CAP: usize = 256;
/// HeavyKeeper min-heap slots tracking nominated prefixes.
const SKETCH_TOP_K: usize = 64;

/// Threshold configuration controlling hot-prefix isolation detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HotCfg {
  /// Sliding window duration in milliseconds.
  pub window_ms: u64,
  /// Minimum operations per window to classify a prefix as hot.
  pub op_threshold: u64,
  /// Minimum logical bytes per window to classify a prefix as hot.
  pub byte_threshold: u64,
  /// Byte prefix length aggregated per bucket.
  pub prefix_len: usize,
}

impl HotCfg {
  /// Validates non-zero sliding window and prefix length.
  pub fn validate(&self) -> ShardResult<()> {
    if self.window_ms == 0 {
      return Err(ShardErr::InvalidCfg(Box::from("window_ms must be > 0")));
    }
    if self.prefix_len == 0 {
      return Err(ShardErr::InvalidCfg(Box::from("prefix_len must be > 0")));
    }
    Ok(())
  }
}

impl Default for HotCfg {
  fn default() -> Self {
    Self {
      window_ms: 1_000,
      op_threshold: 500,
      byte_threshold: 4 * 1024 * 1024,
      prefix_len: 8,
    }
  }
}

/// Detected hot key prefix exceeding configured traffic thresholds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotPrefix {
  /// Aggregated key prefix bytes.
  pub prefix: Vec<u8>,
  /// Operations observed during the current window.
  pub op_cnt: u64,
  /// Bytes observed during the current window.
  pub byte_cnt: u64,
}

#[derive(Debug, Clone, Copy)]
struct Bucket {
  window_start_ms: u64,
  op_cnt: u64,
  byte_cnt: u64,
}

/// Per-node `!Send` bounded sliding-window prefix traffic monitor.
///
/// A fixed-memory `HeavyKeeper` sketch nominates hot prefixes under random-key
/// floods, while a strictly bounded candidate map verifies exact window start,
/// operation count, and byte count for deterministic ranking and tie-breaking.
#[derive(Clone)]
pub struct HotTracker {
  cfg: HotCfg,
  sketch: HeavyKeeper,
  bucket_map: HashMap<Box<[u8]>, Bucket>,
}

impl HotTracker {
  /// Creates a new tracker governed by `cfg`, rejecting zero window or prefix length.
  pub fn try_new(cfg: HotCfg) -> ShardResult<Self> {
    cfg.validate()?;
    Ok(Self {
      cfg,
      sketch: HeavyKeeper::with_k(SKETCH_TOP_K),
      bucket_map: HashMap::new(),
    })
  }

  /// Records one read or write access for `key`.
  pub fn record(&mut self, key: &[u8], byte_len: u64, now_ms: u64) {
    let take = key.len().min(self.cfg.prefix_len);
    if take == 0 {
      return;
    }
    let prefix = &key[..take];
    let hash = hash64(prefix);
    let est = self.sketch.record_with_hash(hash, prefix);

    if let Some(b) = self.bucket_map.get_mut(prefix) {
      if now_ms.saturating_sub(b.window_start_ms) < self.cfg.window_ms {
        b.op_cnt = b.op_cnt.saturating_add(1);
        b.byte_cnt = b.byte_cnt.saturating_add(byte_len);
      } else {
        b.window_start_ms = now_ms;
        b.op_cnt = 1;
        b.byte_cnt = byte_len;
      }
      return;
    }

    // Admit new candidate if under cap, or if it already clears the byte
    // threshold or matches/beats the sketch nomination bar.
    if self.bucket_map.len() < MAX_CANDIDATE_CAP {
      self.bucket_map.insert(
        Box::from(prefix),
        Bucket {
          window_start_ms: now_ms,
          op_cnt: 1,
          byte_cnt: byte_len,
        },
      );
      return;
    }

    let qualifies = byte_len >= self.cfg.byte_threshold
      || self.cfg.op_threshold <= 1
      || est >= self.sketch.min_top_count().max(2);
    if !qualifies {
      return;
    }

    // Reclaim expired entries first before displacing the weakest live bucket.
    let window_ms = self.cfg.window_ms;
    self
      .bucket_map
      .retain(|_, b| now_ms.saturating_sub(b.window_start_ms) < window_ms);
    if self.bucket_map.len() >= MAX_CANDIDATE_CAP
      && let Some(victim) = self
        .bucket_map
        .iter()
        .min_by_key(|&(p, b)| (b.op_cnt, b.byte_cnt, Reverse(p.as_ref())))
        .map(|(p, _)| p.clone())
    {
      self.bucket_map.remove(&victim);
    }
    self.bucket_map.insert(
      Box::from(prefix),
      Bucket {
        window_start_ms: now_ms,
        op_cnt: 1,
        byte_cnt: byte_len,
      },
    );
  }

  /// Current number of tracked exact candidate buckets (never exceeds `MAX_CANDIDATE_CAP`).
  #[inline]
  pub fn candidate_len(&self) -> usize {
    self.bucket_map.len()
  }

  /// Fixed byte footprint of the underlying `HeavyKeeper` sketch.
  #[inline]
  pub fn sketch_bytes(&self) -> usize {
    self.sketch.memory_bytes()
  }

  fn active(&self, now_ms: u64) -> impl Iterator<Item = (&[u8], &Bucket)> {
    self.bucket_map.iter().filter_map(move |(prefix, b)| {
      (now_ms.saturating_sub(b.window_start_ms) < self.cfg.window_ms
        && (b.op_cnt >= self.cfg.op_threshold || b.byte_cnt >= self.cfg.byte_threshold))
        .then_some((prefix.as_ref(), b))
    })
  }

  /// Borrow the winning prefix without copying or sorting the candidate set.
  pub fn hottest(&self, now_ms: u64) -> Option<&[u8]> {
    self
      .active(now_ms)
      .max_by_key(|&(prefix, b)| (b.op_cnt, b.byte_cnt, Reverse(prefix)))
      .map(|(prefix, _)| prefix)
  }

  /// Rank by operations, then bytes, then ascending prefix for deterministic ties.
  pub fn detect_hot_li(&self, now_ms: u64) -> Vec<HotPrefix> {
    let mut out: Vec<_> = self
      .active(now_ms)
      .map(|(prefix, b)| HotPrefix {
        prefix: prefix.to_vec(),
        op_cnt: b.op_cnt,
        byte_cnt: b.byte_cnt,
      })
      .collect();
    out.sort_unstable_by(|a, b| {
      (b.op_cnt, b.byte_cnt)
        .cmp(&(a.op_cnt, a.byte_cnt))
        .then_with(|| a.prefix.cmp(&b.prefix))
    });
    out
  }
}
