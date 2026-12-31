//! Integer fixed-point token-bucket byte throttling.

use core::cell::Cell;

/// Integer fixed-point token-bucket bandwidth throttle.
///
/// A zero `bytes_per_sec` disables throttling cleanly without checking clocks.
/// Requests exceeding `burst_byte` may execute once on a full bucket by carrying
/// bounded negative token debt paid back at `bytes_per_sec`. Sub-byte refill
/// stays in nanosecond-scaled fixed-point remainder, and any refill that fills
/// the bucket discards that remainder. Retry delays subtract the held remainder
/// from the exact deficit before rounding up to whole milliseconds. All time
/// readings arrive as monotonic nanosecond timestamps, so the throttle never
/// reads the host clock itself.
#[derive(Debug)]
pub struct ByteThrottle {
  bytes_per_sec: u64,
  burst_byte: u64,
  tokens: Cell<i128>,
  rem_scaled: Cell<u128>,
  last_ns: Cell<Option<u64>>,
}

impl ByteThrottle {
  /// Creates an unlimited throttle.
  #[inline]
  #[must_use]
  pub const fn unlimited() -> Self {
    Self::new(0, 0)
  }

  /// Creates a throttle allowing `bytes_per_sec` sustained and `burst_byte` peak burst.
  #[inline]
  #[must_use]
  pub const fn new(bytes_per_sec: u64, burst_byte: u64) -> Self {
    let cap = if burst_byte == 0 {
      bytes_per_sec
    } else {
      burst_byte
    };
    Self {
      bytes_per_sec,
      burst_byte: cap,
      tokens: Cell::new(cap as i128),
      rem_scaled: Cell::new(0),
      last_ns: Cell::new(None),
    }
  }

  /// Attempts to consume `byte_len` tokens at monotonic `now_ns`.
  #[inline]
  pub fn try_consume(&self, byte_len: usize, now_ns: u64) -> bool {
    self.try_consume_or_retry_ms(byte_len, now_ns).is_none()
  }

  /// Attempts to consume `byte_len` tokens at `now_ns`, returning `Some(retry_ms)`
  /// computed from the exact token deficit when throttled.
  #[inline]
  pub fn try_consume_or_retry_ms(&self, byte_len: usize, now_ns: u64) -> Option<u64> {
    if self.bytes_per_sec == 0 {
      return None;
    }
    let cap = i128::from(self.burst_byte);
    let need = i128::try_from(byte_len).unwrap_or(i128::MAX);
    match self.last_ns.get() {
      None => self.last_ns.set(Some(now_ns)),
      Some(prev) if now_ns > prev => {
        let elapsed_ns = u128::from(now_ns - prev);
        self.last_ns.set(Some(now_ns));
        let scaled = elapsed_ns
          .saturating_mul(u128::from(self.bytes_per_sec))
          .saturating_add(self.rem_scaled.get());
        let added = i128::try_from(scaled / 1_000_000_000).unwrap_or(i128::MAX);
        let cur = self.tokens.get().saturating_add(added);
        if cur >= cap {
          // A full bucket drops the fractional remainder so it never carries over.
          self.tokens.set(cap);
          self.rem_scaled.set(0);
        } else {
          self.tokens.set(cur);
          self.rem_scaled.set(scaled % 1_000_000_000);
        }
      }
      Some(_) => {}
    }
    let cur = self.tokens.get();
    let target = if need > cap { cap } else { need };
    if cur >= target {
      self.tokens.set(cur.saturating_sub(need));
      return None;
    }
    let deficit = u128::try_from(target - cur).unwrap_or(u128::MAX);
    let missing_scaled = deficit
      .saturating_mul(1_000_000_000)
      .saturating_sub(self.rem_scaled.get());
    let per_ms = u128::from(self.bytes_per_sec) * 1_000_000;
    let retry_ms = u64::try_from(missing_scaled.div_ceil(per_ms))
      .unwrap_or(u64::MAX)
      .max(1);
    Some(retry_ms)
  }
}

impl Default for ByteThrottle {
  #[inline]
  fn default() -> Self {
    Self::unlimited()
  }
}
