//! Systematic Cauchy Reed-Solomon encoder and reconstructor.

use crate::{
  error::{EcErr, EcResult},
  gf,
};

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

/// Systematic Cauchy Reed-Solomon codec.
#[derive(Debug, Clone)]
pub struct EcCodec {
  profile: EcProfile,
  /// Row-major `total_cnt x data_cnt` coding matrix (top `data_cnt` rows = identity).
  matrix: Vec<u8>,
}

impl EcCodec {
  /// Builds a codec for `profile`.
  pub fn new(profile: EcProfile) -> EcResult<Self> {
    EcProfile::new(profile.data_cnt, profile.parity_cnt, profile.stripe_byte)?;
    let k = usize::from(profile.data_cnt);
    let m = usize::from(profile.parity_cnt);
    let total = k + m;
    let mut matrix = vec![0_u8; total * k];
    for r in 0..k {
      matrix[r * k + r] = 1;
    }
    // Cauchy block: row i in 0..m, col j in 0..k => 1 / (x_i ^ y_j)
    // with disjoint x_i = i and y_j = m + j.
    for i in 0..m {
      let x = i as u8;
      for j in 0..k {
        let y = (m + j) as u8;
        matrix[(k + i) * k + j] = gf::inv(x ^ y);
      }
    }
    Ok(Self { profile, matrix })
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
      for p in 0..m {
        let row_off = (k + p) * k;
        let (data_part, parity_part) = shard_li.split_at_mut(k);
        let dst = &mut parity_part[p][dst_off..dst_off + unit];
        for (d, d_shard) in data_part.iter().enumerate() {
          let coeff = self.matrix[row_off + d];
          gf::mul_add_slice(dst, &d_shard[dst_off..dst_off + unit], coeff);
        }
      }
    }
    Ok(shard_li)
  }

  /// Reconstructs any missing shards (up to `parity_cnt`) and returns the
  /// original `orig_len` bytes.
  pub fn reconstruct(&self, shard_li: &mut [Option<Vec<u8>>], orig_len: usize) -> EcResult<Vec<u8>> {
    let k = usize::from(self.profile.data_cnt);
    let m = usize::from(self.profile.parity_cnt);
    let total = k + m;
    if shard_li.len() != total {
      return Err(EcErr::ShardCountMismatch);
    }

    let mut present_li = Vec::with_capacity(k);
    let mut missing_li = Vec::new();
    let mut shard_len = None;
    for (idx, slot) in shard_li.iter().enumerate() {
      match slot {
        Some(buf) => {
          match shard_len {
            None => shard_len = Some(buf.len()),
            Some(expected) if expected != buf.len() => return Err(EcErr::ShardLenMismatch),
            Some(_) => {}
          }
          if present_li.len() < k {
            present_li.push(idx);
          }
        }
        None => missing_li.push(idx),
      }
    }

    if missing_li.len() > m {
      return Err(EcErr::TooManyMissing {
        missing: missing_li.len(),
        max_parity: m,
      });
    }

    let unit = self.profile.shard_stripe_byte();
    let shard_len = shard_len.unwrap_or(0);
    if !shard_len.is_multiple_of(unit) {
      return Err(EcErr::ShardLenMismatch);
    }

    if !missing_li.is_empty() {
      let mut sub = Vec::with_capacity(k * k);
      for &row_idx in &present_li {
        let base = row_idx * k;
        sub.extend_from_slice(&self.matrix[base..base + k]);
      }
      let inv_sub = gf::invert_matrix(&sub, k)?;

      let missing_data_li: Vec<usize> = missing_li.iter().copied().filter(|&i| i < k).collect();
      if !missing_data_li.is_empty() {
        let mut rebuilt_data = vec![vec![0_u8; shard_len]; missing_data_li.len()];
        for (out_pos, &d_idx) in missing_data_li.iter().enumerate() {
          for (col_pos, &src_idx) in present_li.iter().enumerate() {
            let coeff = inv_sub[d_idx * k + col_pos];
            if let Some(src_buf) = shard_li[src_idx].as_deref() {
              gf::mul_add_slice(&mut rebuilt_data[out_pos], src_buf, coeff);
            }
          }
        }
        for (d_idx, buf) in missing_data_li.into_iter().zip(rebuilt_data) {
          shard_li[d_idx] = Some(buf);
        }
      }

      let missing_parity_li: Vec<usize> = missing_li.into_iter().filter(|&i| i >= k).collect();
      for p_idx in missing_parity_li {
        let mut parity_buf = vec![0_u8; shard_len];
        let row_off = p_idx * k;
        for d in 0..k {
          let coeff = self.matrix[row_off + d];
          if let Some(src_buf) = shard_li[d].as_deref() {
            gf::mul_add_slice(&mut parity_buf, src_buf, coeff);
          }
        }
        shard_li[p_idx] = Some(parity_buf);
      }
    }

    let stripe_len = self.profile.stripe_byte as usize;
    let stripe_cnt = shard_len / unit;
    let mut out = Vec::with_capacity(orig_len);
    for s in 0..stripe_cnt {
      let src_off = s * unit;
      let base = s * stripe_len;
      for (d, slot) in shard_li.iter().enumerate().take(k) {
        let pos = base + d * unit;
        if pos >= orig_len {
          return Ok(out);
        }
        let copy_len = (orig_len - pos).min(unit);
        if let Some(buf) = slot.as_deref() {
          out.extend_from_slice(&buf[src_off..src_off + copy_len]);
        }
      }
    }
    Ok(out)
  }
}
