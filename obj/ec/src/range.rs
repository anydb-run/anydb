//! Exact byte-range to erasure stripe/shard sub-slice planner.

use anydb_spi_obj::RangeSpec;

use crate::{
  codec::EcProfile,
  error::{EcErr, EcResult},
};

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
pub fn map_range(profile: &EcProfile, obj_len: u64, range: RangeSpec) -> EcResult<Vec<StripePlan>> {
  let (start, end) = range.resolve(obj_len).map_err(|_| EcErr::InvalidRange)?;
  let stripe_byte = u64::from(profile.stripe_byte);
  let unit = profile.shard_stripe_byte() as u64;
  let tail_unit = profile.tail_shard_stripe_byte(obj_len) as u64;
  let total_stripes = obj_len.div_ceil(stripe_byte);
  let k = u64::from(profile.data_cnt);

  let first_stripe = start / stripe_byte;
  let last_stripe = (end - 1) / stripe_byte;
  let mut plan_li = Vec::with_capacity((last_stripe - first_stripe + 1) as usize);

  for stripe_idx in first_stripe..=last_stripe {
    let step = if stripe_idx + 1 == total_stripes {
      tail_unit
    } else {
      unit
    };
    let stripe_base = stripe_idx * stripe_byte;
    let s_start = start.max(stripe_base) - stripe_base;
    let s_end = end.min(stripe_base + stripe_byte) - stripe_base;

    let first_shard = s_start / step;
    let last_shard = (s_end - 1) / step;
    let mut slice_li = Vec::with_capacity((last_shard - first_shard + 1) as usize);

    for shard in first_shard..=last_shard.min(k - 1) {
      let shard_base = shard * step;
      let inner_start = s_start.max(shard_base) - shard_base;
      let inner_end = s_end.min(shard_base + step) - shard_base;
      let abs_start = stripe_base + shard_base + inner_start;
      slice_li.push(ShardSlice {
        shard_idx: shard as usize,
        shard_off: stripe_idx * unit + inner_start,
        len: (inner_end - inner_start) as usize,
        out_off: (abs_start - start) as usize,
      });
    }
    plan_li.push(StripePlan {
      stripe_idx,
      slice_li,
    });
  }
  Ok(plan_li)
}
