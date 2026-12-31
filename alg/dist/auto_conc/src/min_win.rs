//! 2-minute three-bucket sliding minimum filter for baseline TTFT tracking.

/// Total window length (2 minutes).
const WIN_MS: u64 = 120_000;
/// Single bucket span (40 seconds; 3 buckets cover 2 minutes).
const BUCKET_MS: u64 = 40_000;

/// Single sliding bucket storing minimum sample and timestamp.
#[derive(Debug, Clone, Copy)]
struct Bucket {
  val: u32,
  ts: u64,
}

impl Default for Bucket {
  fn default() -> Self {
    Self {
      val: u32::MAX,
      ts: 0,
    }
  }
}

/// Fixed-size sliding minimum over the last 2 minutes in O(1) time and space.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MinWin {
  bucket_li: [Bucket; 3],
  idx: usize,
}

impl MinWin {
  /// Record a new positive latency sample in milliseconds.
  pub(crate) fn push(&mut self, now_ms: u64, raw_ms: u32) {
    let val = raw_ms.max(1);
    for b in &mut self.bucket_li {
      if b.val != u32::MAX && now_ms.saturating_sub(b.ts) > WIN_MS {
        b.val = u32::MAX;
      }
    }
    let cur = self.idx;
    if self.bucket_li[cur].val == u32::MAX
      || now_ms.saturating_sub(self.bucket_li[cur].ts) >= BUCKET_MS
    {
      let next = (cur + 1) % self.bucket_li.len();
      self.idx = next;
      self.bucket_li[next] = Bucket { val, ts: now_ms };
    } else if val < self.bucket_li[cur].val {
      self.bucket_li[cur] = Bucket { val, ts: now_ms };
    }
  }

  /// Return the minimum valid sample within the active 2-minute window.
  pub(crate) fn min(&self, now_ms: u64) -> Option<u32> {
    self
      .bucket_li
      .iter()
      .filter(|b| b.val != u32::MAX && now_ms.saturating_sub(b.ts) <= WIN_MS)
      .map(|b| b.val)
      .min()
  }
}
