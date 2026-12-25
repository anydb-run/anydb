//! Systematic Cauchy Reed-Solomon encoder and reconstructor backed by `ec_simd`.

use ec_simd::{Codec as SimdCodec, Error as SimdErr};

use crate::error::{EcErr, EcResult};

/// Immutable erasure coding layout for one storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EcProfile {
  /// Number of data shards per stripe.
  pub data_cnt: u8,
  /// Number of parity shards per stripe.
  pub parity_cnt: u8,
  /// Bytes of user data packed into one full stripe (must be divisible by `data_cnt`).
  pub stripe_byte: u32,
}

impl EcProfile {
  /// Creates and validates an erasure profile.
  pub fn new(data_cnt: u8, parity_cnt: u8, stripe_byte: u32) -> EcResult<Self> {
    let total = u16::from(data_cnt) + u16::from(parity_cnt);
    if data_cnt == 0 || parity_cnt == 0 || total > 255 || stripe_byte < 64 {
      return Err(EcErr::InvalidProfile);
    }
    if !stripe_byte.is_multiple_of(u32::from(data_cnt)) {
      return Err(EcErr::InvalidProfile);
    }
    Ok(Self {
      data_cnt,
      parity_cnt,
      stripe_byte,
    })
  }

  /// Total shard count (`data_cnt + parity_cnt`).
  #[inline]
  pub fn total_cnt(self) -> usize {
    usize::from(self.data_cnt) + usize::from(self.parity_cnt)
  }

  /// Bytes stored on each data or parity shard for one stripe.
  #[inline]
  pub fn shard_stripe_byte(self) -> usize {
    (self.stripe_byte / u32::from(self.data_cnt)) as usize
  }
}

/// Systematic Cauchy Reed-Solomon codec delegating GF(2^8) SIMD math to `ec_simd`.
#[derive(Debug, Clone)]
pub struct EcCodec {
  profile: EcProfile,
  inner: SimdCodec,
}

impl EcCodec {
  /// Builds a codec for `profile`.
  pub fn new(profile: EcProfile) -> EcResult<Self> {
    EcProfile::new(profile.data_cnt, profile.parity_cnt, profile.stripe_byte)?;
    let inner = SimdCodec::new(
      usize::from(profile.data_cnt),
      usize::from(profile.parity_cnt),
    )
    .map_err(map_simd_err)?;
    Ok(Self { profile, inner })
  }

  /// Profile owned by this codec.
  #[inline]
  pub fn profile(&self) -> EcProfile {
    self.profile
  }

  /// Encodes `data` into `data_cnt + parity_cnt` equal-length shards.
  pub fn encode(&self, data: &[u8]) -> EcResult<Vec<Vec<u8>>> {
    let k = usize::from(self.profile.data_cnt);
    let m = usize::from(self.profile.parity_cnt);
    let unit = self.profile.shard_stripe_byte();
    let stripe_len = self.profile.stripe_byte as usize;
    let stripe_cnt = data.len().div_ceil(stripe_len);
    let shard_len = stripe_cnt * unit;

    let mut shard_li = vec![vec![0_u8; shard_len]; k + m];
    if stripe_cnt == 0 {
      return Ok(shard_li);
    }

    for s in 0..stripe_cnt {
      let src_base = s * stripe_len;
      let dst_off = s * unit;
      for (d, slot) in shard_li.iter_mut().enumerate().take(k) {
        let start = src_base + d * unit;
        if start >= data.len() {
          break;
        }
        let copy_len = (data.len() - start).min(unit);
        slot[dst_off..dst_off + copy_len].copy_from_slice(&data[start..start + copy_len]);
      }
    }

    let (data_part, parity_part) = shard_li.split_at_mut(k);
    let data_ref: Vec<&[u8]> = data_part.iter().map(Vec::as_slice).collect();
    let mut parity_mut: Vec<&mut [u8]> = parity_part.iter_mut().map(Vec::as_mut_slice).collect();
    self
      .inner
      .encode(&data_ref, &mut parity_mut)
      .map_err(map_simd_err)?;
    Ok(shard_li)
  }

  /// Reconstructs all missing shards in `shard_li` in place without cloning present shards.
  pub fn reconstruct_shards(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<()> {
    let k = usize::from(self.profile.data_cnt);
    let total = self.profile.total_cnt();
    if shard_li.len() != total {
      return Err(EcErr::ShardCountMismatch);
    }

    let mut shard_len = None;
    let mut missing = 0;
    let mut present_li = Vec::with_capacity(total);
    for slot in shard_li.iter() {
      match slot {
        Some(buf) => {
          match shard_len {
            None => shard_len = Some(buf.len()),
            Some(expected) if expected != buf.len() => return Err(EcErr::ShardLenMismatch),
            Some(_) => {}
          }
          present_li.push(true);
        }
        None => {
          missing += 1;
          present_li.push(false);
        }
      }
    }

    let unit = self.profile.shard_stripe_byte();
    let max_parity = total - k;
    if missing > max_parity {
      return Err(EcErr::TooManyMissing {
        missing,
        max_parity,
      });
    }
    let Some(shard_len) = shard_len else {
      return Err(EcErr::TooManyMissing {
        missing,
        max_parity,
      });
    };
    if !shard_len.is_multiple_of(unit) {
      return Err(EcErr::ShardLenMismatch);
    }

    let stripe_len = self.profile.stripe_byte as usize;
    let stripe_cnt = shard_len / unit;
    if orig_len > isize::MAX as usize || orig_len.div_ceil(stripe_len) > stripe_cnt {
      return Err(EcErr::InvalidRange);
    }

    if missing != 0 {
      for (idx, slot) in shard_li.iter_mut().enumerate() {
        if !present_li[idx] {
          *slot = Some(vec![0_u8; shard_len]);
        }
      }
      let mut refs: Vec<&mut [u8]> = shard_li
        .iter_mut()
        .filter_map(|slot| slot.as_deref_mut())
        .collect();
      if let Err(err) = self.inner.reconstruct(&mut refs, &present_li) {
        for (idx, slot) in shard_li.iter_mut().enumerate() {
          if !present_li[idx] {
            *slot = None;
          }
        }
        return Err(map_simd_err(err));
      }
    }
    Ok(())
  }

  /// Reconstructs missing data shards needed for `orig_len` without allocating or repairing parity shards.
  pub fn reconstruct_data_only(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<Vec<u8>> {
    let k = usize::from(self.profile.data_cnt);
    let total = self.profile.total_cnt();
    if shard_li.len() != total {
      return Err(EcErr::ShardCountMismatch);
    }

    let mut shard_len = None;
    let mut missing = 0_usize;
    let mut present_li = Vec::with_capacity(total);
    for slot in shard_li.iter() {
      match slot {
        Some(buf) => {
          match shard_len {
            None => shard_len = Some(buf.len()),
            Some(expected) if expected != buf.len() => return Err(EcErr::ShardLenMismatch),
            Some(_) => {}
          }
          present_li.push(true);
        }
        None => {
          missing += 1;
          present_li.push(false);
        }
      }
    }

    let unit = self.profile.shard_stripe_byte();
    let max_parity = total - k;
    if missing > max_parity {
      return Err(EcErr::TooManyMissing {
        missing,
        max_parity,
      });
    }
    let Some(shard_len) = shard_len else {
      return Err(EcErr::TooManyMissing {
        missing,
        max_parity,
      });
    };
    if !shard_len.is_multiple_of(unit) {
      return Err(EcErr::ShardLenMismatch);
    }

    let stripe_len = self.profile.stripe_byte as usize;
    let stripe_cnt = shard_len / unit;
    if orig_len > isize::MAX as usize || orig_len.div_ceil(stripe_len) > stripe_cnt {
      return Err(EcErr::InvalidRange);
    }
    if orig_len == 0 {
      return Ok(Vec::new());
    }

    let needed_data_cnt = if orig_len >= stripe_len {
      k
    } else {
      orig_len.div_ceil(unit).min(k)
    };
    let mut allocated_data = Vec::new();
    for (idx, slot) in shard_li.iter_mut().enumerate().take(needed_data_cnt) {
      if !present_li[idx] {
        *slot = Some(vec![0_u8; shard_len]);
        allocated_data.push(idx);
      }
    }

    if !allocated_data.is_empty() {
      let mut refs: Vec<&mut [u8]> = shard_li
        .iter_mut()
        .map(|slot| slot.as_deref_mut().unwrap_or(&mut []))
        .collect();
      if let Err(err) = self.inner.reconstruct_data(&mut refs, &present_li) {
        for idx in allocated_data {
          shard_li[idx] = None;
        }
        return Err(map_simd_err(err));
      }
    }

    Ok(assemble_data_shards(
      shard_li, k, unit, stripe_len, orig_len,
    ))
  }

  /// Reconstructs any missing shards (up to `parity_cnt`) and returns the
  /// original `orig_len` bytes.
  pub fn reconstruct(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<Vec<u8>> {
    self.reconstruct_shards(shard_li, orig_len)?;
    let k = usize::from(self.profile.data_cnt);
    let unit = self.profile.shard_stripe_byte();
    let stripe_len = self.profile.stripe_byte as usize;
    Ok(assemble_data_shards(
      shard_li, k, unit, stripe_len, orig_len,
    ))
  }
}

fn assemble_data_shards(
  shard_li: &[Option<Vec<u8>>],
  k: usize,
  unit: usize,
  stripe_len: usize,
  orig_len: usize,
) -> Vec<u8> {
  let stripe_cnt = orig_len.div_ceil(stripe_len);
  let mut out = Vec::with_capacity(orig_len);
  for s in 0..stripe_cnt {
    let src_off = s * unit;
    let base = s * stripe_len;
    for (d, slot) in shard_li.iter().enumerate().take(k) {
      let pos = base + d * unit;
      if pos >= orig_len {
        return out;
      }
      let copy_len = (orig_len - pos).min(unit);
      if let Some(buf) = slot.as_deref() {
        out.extend_from_slice(&buf[src_off..src_off + copy_len]);
      }
    }
  }
  out
}

fn map_simd_err(err: SimdErr) -> EcErr {
  match err {
    SimdErr::InvalidProfile => EcErr::InvalidProfile,
    SimdErr::ShardCountMismatch { .. } => EcErr::ShardCountMismatch,
    SimdErr::ShardLenMismatch { .. } => EcErr::ShardLenMismatch,
    SimdErr::TooManyMissing {
      missing,
      max_parity,
    } => EcErr::TooManyMissing {
      missing,
      max_parity,
    },
  }
}
