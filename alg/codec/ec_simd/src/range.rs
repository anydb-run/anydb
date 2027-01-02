//! Exact byte-range to erasure stripe/shard sub-slice planner.

use crate::{
  error::{EcErr, EcResult},
  stripe::EcProfile,
};

/// Half-open byte range `[off, off + len)` requested from an encoded object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
  /// Starting byte offset within the original object.
  pub off: u64,
  /// Number of bytes requested.
  pub len: u64,
}

impl ByteRange {
  /// Creates a byte range starting at `off` spanning `len` bytes.
  #[inline]
  #[must_use]
  pub const fn new(off: u64, len: u64) -> Self {
    Self { off, len }
  }

  /// Creates a byte range from half-open object offsets `[start, end)`.
  #[inline]
  pub const fn from_bounds(start: u64, end: u64) -> EcResult<Self> {
    if end <= start {
      return Err(EcErr::InvalidRange);
    }
    Ok(Self {
      off: start,
      len: end - start,
    })
  }

  /// Validates `[off, off + len)` against `total` object bytes.
  ///
  /// Returns `(start, end)` offsets when the range is non-empty and fits within `total`.
  #[inline]
  pub const fn resolve(self, total: u64) -> EcResult<(u64, u64)> {
    if self.len == 0 {
      return Err(EcErr::InvalidRange);
    }
    let Some(end) = self.off.checked_add(self.len) else {
      return Err(EcErr::InvalidRange);
    };
    if end > total {
      return Err(EcErr::InvalidRange);
    }
    Ok((self.off, end))
  }
}

/// One contiguous sub-slice to read from a data shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardSlice {
  /// Data shard index (`0..data_cnt`).
  pub shard_idx: usize,
  /// Byte offset within that shard.
  pub shard_off: u64,
  /// Number of bytes to read from that shard.
  pub len: usize,
  /// Destination byte offset within the assembled range output buffer.
  pub out_off: usize,
}

/// All shard slices touched within one erasure stripe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StripePlan {
  /// Zero-based stripe index.
  pub stripe_idx: u64,
  /// Sub-slices to read from data shards of this stripe.
  pub slice_li: Vec<ShardSlice>,
}

/// Maps an exact byte range `[off, off + len)` to minimal data-shard slices.
///
/// Only touches the stripes and data shards intersecting the requested range,
/// keeping small block reads (4 KiB - 64 KiB) free of whole-object amplification.
pub fn map_range(profile: &EcProfile, obj_len: u64, range: ByteRange) -> EcResult<Vec<StripePlan>> {
  let profile = EcProfile::new(profile.data_cnt, profile.parity_cnt, profile.stripe_byte)?;
  let _ = usize::try_from(range.len).map_err(|_| EcErr::InvalidRange)?;
  let (start, end) = range.resolve(obj_len)?;
  let stripe_byte = u64::from(profile.stripe_byte);
  let unit = u64::try_from(profile.shard_stripe_byte()).map_err(|_| EcErr::InvalidRange)?;
  let tail_unit =
    u64::try_from(profile.tail_shard_stripe_byte(obj_len)).map_err(|_| EcErr::InvalidRange)?;
  let total_stripes = obj_len.div_ceil(stripe_byte);
  let k = u64::from(profile.data_cnt);

  let first_stripe = start / stripe_byte;
  let last_stripe = (end - 1) / stripe_byte;
  let cap = usize::try_from(last_stripe - first_stripe + 1).map_err(|_| EcErr::InvalidRange)?;
  let mut plan_li = Vec::with_capacity(cap);

  for stripe_idx in first_stripe..=last_stripe {
    let step = if stripe_idx + 1 == total_stripes {
      tail_unit
    } else {
      unit
    };
    let stripe_base = stripe_idx * stripe_byte;
    let s_start = start.max(stripe_base) - stripe_base;
    let s_end = end.saturating_sub(stripe_base).min(stripe_byte);

    let first_shard = s_start / step;
    let last_shard = (s_end - 1) / step;
    let slice_cap =
      usize::try_from(last_shard - first_shard + 1).map_err(|_| EcErr::InvalidRange)?;
    let mut slice_li = Vec::with_capacity(slice_cap);

    for shard in first_shard..=last_shard.min(k - 1) {
      let shard_base = shard * step;
      let inner_start = s_start.max(shard_base) - shard_base;
      let inner_end = s_end.min(shard_base + step) - shard_base;
      let abs_start = stripe_base + shard_base + inner_start;
      slice_li.push(ShardSlice {
        shard_idx: usize::try_from(shard).map_err(|_| EcErr::InvalidRange)?,
        shard_off: stripe_idx * unit + inner_start,
        len: usize::try_from(inner_end - inner_start).map_err(|_| EcErr::InvalidRange)?,
        out_off: usize::try_from(abs_start - start).map_err(|_| EcErr::InvalidRange)?,
      });
    }
    plan_li.push(StripePlan {
      stripe_idx,
      slice_li,
    });
  }
  Ok(plan_li)
}
