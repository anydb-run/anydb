//! Sliding-window prefix heat tracker detecting hot tenants or tables.

use ihash::{HashMap, HashMapExt};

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

/// Per-node `!Send` sliding-window prefix traffic monitor.
#[derive(Debug, Clone)]
pub struct HotTracker {
  cfg: HotCfg,
  bucket_map: HashMap<Vec<u8>, Bucket>,
}

impl HotTracker {
  /// Creates a new tracker governed by `cfg`.
  pub fn new(cfg: HotCfg) -> Self {
    Self {
      cfg: HotCfg {
        window_ms: cfg.window_ms.max(1),
        prefix_len: cfg.prefix_len.max(1),
        ..cfg
      },
      bucket_map: HashMap::new(),
    }
  }

  /// Records one read or write access for `key`.
  pub fn record(&mut self, key: &[u8], byte_len: u64, now_ms: u64) {
    let take = key.len().min(self.cfg.prefix_len);
    if take == 0 {
      return;
    }
    let prefix = key[..take].to_vec();
    match self.bucket_map.get_mut(&prefix) {
      Some(b) if now_ms.saturating_sub(b.window_start_ms) < self.cfg.window_ms => {
        b.op_cnt = b.op_cnt.saturating_add(1);
        b.byte_cnt = b.byte_cnt.saturating_add(byte_len);
      }
      Some(b) => {
        b.window_start_ms = now_ms;
        b.op_cnt = 1;
        b.byte_cnt = byte_len;
      }
      None => {
        self.bucket_map.insert(
          prefix,
          Bucket {
            window_start_ms: now_ms,
            op_cnt: 1,
            byte_cnt: byte_len,
          },
        );
      }
    }
  }

  /// Returns all active prefixes currently exceeding `op_threshold` or `byte_threshold`.
  pub fn detect_hot_li(&self, now_ms: u64) -> Vec<HotPrefix> {
    let mut out = Vec::new();
    for (prefix, b) in &self.bucket_map {
      if now_ms.saturating_sub(b.window_start_ms) >= self.cfg.window_ms {
        continue;
      }
      if b.op_cnt >= self.cfg.op_threshold || b.byte_cnt >= self.cfg.byte_threshold {
        out.push(HotPrefix {
          prefix: prefix.clone(),
          op_cnt: b.op_cnt,
          byte_cnt: b.byte_cnt,
        });
      }
    }
    out.sort_by(|a, b| b.op_cnt.cmp(&a.op_cnt).then_with(|| b.byte_cnt.cmp(&a.byte_cnt)));
    out
  }
}
