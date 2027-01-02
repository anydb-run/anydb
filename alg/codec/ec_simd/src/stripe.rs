//! Striped Cauchy Reed-Solomon encoder and reconstructor with short-tail support.

use crate::{
  Codec,
  codec::MAX_SHARD,
  error::{EcErr, EcResult},
};

/// Immutable erasure coding layout for one stripe pool.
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
  #[must_use]
  pub fn total_cnt(self) -> usize {
    usize::from(self.data_cnt) + usize::from(self.parity_cnt)
  }

  /// Bytes stored on each data or parity shard for one full stripe.
  #[inline]
  #[must_use]
  pub fn shard_stripe_byte(self) -> usize {
    let unit = self.stripe_byte / u32::from(self.data_cnt);
    if let Ok(v) = usize::try_from(unit) {
      v
    } else {
      usize::MAX
    }
  }

  /// Per-shard byte length of the final stripe for an object of `orig_len` bytes as `u64`.
  #[inline]
  fn tail_shard_stripe_byte_u64(self, orig_len: u64) -> u64 {
    if orig_len == 0 {
      return 0;
    }
    let stripe_len = u64::from(self.stripe_byte);
    let rem = orig_len % stripe_len;
    let unit = u64::from(self.stripe_byte / u32::from(self.data_cnt));
    if rem == 0 {
      unit
    } else {
      let ceil = rem.div_ceil(u64::from(self.data_cnt));
      ceil.next_multiple_of(16).min(unit)
    }
  }

  /// Per-shard byte length of the final stripe for an object of `orig_len` bytes.
  ///
  /// Full stripes store `self.shard_stripe_byte()`; partial tail stripes store only
  /// `ceil(tail_len / data_cnt)` rounded up to 16-byte alignment (capped at full unit),
  /// avoiding writing all-zero tail padding to disk.
  #[inline]
  #[must_use]
  pub fn tail_shard_stripe_byte(self, orig_len: u64) -> usize {
    let tail = self.tail_shard_stripe_byte_u64(orig_len);
    if let Ok(v) = usize::try_from(tail) {
      v
    } else {
      self.shard_stripe_byte()
    }
  }

  /// Exact physical byte length stored on each shard for an object of `orig_len` bytes.
  #[inline]
  #[must_use]
  pub fn shard_len(self, orig_len: u64) -> u64 {
    if orig_len == 0 {
      return 0;
    }
    let stripe_len = u64::from(self.stripe_byte);
    let full_stripes = orig_len.div_ceil(stripe_len) - 1;
    let unit = u64::from(self.stripe_byte / u32::from(self.data_cnt));
    full_stripes * unit + self.tail_shard_stripe_byte_u64(orig_len)
  }
}

/// Striped Cauchy Reed-Solomon codec delegating GF(2^8) SIMD math to [`Codec`].
#[derive(Debug, Clone)]
pub struct EcCodec {
  profile: EcProfile,
  inner: Codec,
}

impl EcCodec {
  /// Builds a codec for `profile`.
  pub fn new(profile: EcProfile) -> EcResult<Self> {
    EcProfile::new(profile.data_cnt, profile.parity_cnt, profile.stripe_byte)?;
    let inner = Codec::new(
      usize::from(profile.data_cnt),
      usize::from(profile.parity_cnt),
    )?;
    Ok(Self { profile, inner })
  }

  /// Profile owned by this codec.
  #[inline]
  #[must_use]
  pub fn profile(&self) -> EcProfile {
    self.profile
  }

  /// Encodes `data` into `data_cnt + parity_cnt` equal-length shards using a short tail stripe.
  pub fn encode(&self, data: &[u8]) -> EcResult<Vec<Vec<u8>>> {
    let k = usize::from(self.profile.data_cnt);
    let m = usize::from(self.profile.parity_cnt);
    if data.is_empty() {
      return Ok(vec![Vec::new(); k + m]);
    }

    let unit = self.profile.shard_stripe_byte();
    let stripe_len = usize::try_from(self.profile.stripe_byte).map_err(|_| EcErr::InvalidRange)?;
    let stripe_cnt = data.len().div_ceil(stripe_len);
    let full_stripes = stripe_cnt - 1;
    let tail_unit = self.profile.tail_shard_stripe_byte(data.len() as u64);
    let shard_len = full_stripes * unit + tail_unit;

    let mut shard_li = vec![vec![0_u8; shard_len]; k + m];
    for s in 0..stripe_cnt {
      let step = if s == full_stripes { tail_unit } else { unit };
      let src_base = s * stripe_len;
      let dst_off = s * unit;
      for (d, slot) in shard_li.iter_mut().enumerate().take(k) {
        let start = src_base + d * step;
        if start >= data.len() {
          break;
        }
        let copy_len = (data.len() - start).min(step);
        slot[dst_off..dst_off + copy_len].copy_from_slice(&data[start..start + copy_len]);
      }
    }

    let (data_part, parity_part) = shard_li.split_at_mut(k);
    let mut data_ref: [&[u8]; MAX_SHARD] = [&[]; MAX_SHARD];
    for (slot, shard) in data_ref[..k].iter_mut().zip(data_part.iter()) {
      *slot = shard.as_slice();
    }
    let mut empty_parity = [[0_u8; 0]; MAX_SHARD];
    let mut parity_mut = empty_parity.each_mut().map(<[u8; 0]>::as_mut_slice);
    for (slot, shard) in parity_mut[..m].iter_mut().zip(parity_part.iter_mut()) {
      *slot = shard.as_mut_slice();
    }
    self.inner.encode(&data_ref[..k], &mut parity_mut[..m])?;
    Ok(shard_li)
  }

  /// Encodes `data` directly into a pooled contiguous buffer `out` (`shard_cnt * shard_len`).
  ///
  /// Returns `(shard_cnt, shard_len)` with zero per-shard heap allocations.
  pub fn encode_into_slab(&self, data: &[u8], out: &mut Vec<u8>) -> EcResult<(usize, usize)> {
    let total = self.profile.total_cnt();
    if data.is_empty() {
      out.clear();
      return Ok((total, 0));
    }
    let data_len_u64 = u64::try_from(data.len()).map_err(|_| EcErr::InvalidRange)?;
    let shard_len =
      usize::try_from(self.profile.shard_len(data_len_u64)).map_err(|_| EcErr::InvalidRange)?;
    let total_bytes = total.checked_mul(shard_len).ok_or(EcErr::InvalidRange)?;
    out.clear();
    out.resize(total_bytes, 0);
    let written = self.encode_into_strided_slice(data, out, shard_len, 0)?;
    Ok((total, written))
  }

  /// Encodes `data` directly into a strided contiguous slab buffer `dst`.
  ///
  /// Each shard slot `i` occupies `dst[i * shard_stride + shard_off .. + shard_len]`.
  /// Returns the byte length written per shard (`shard_len`).
  pub fn encode_into_strided_slice(
    &self,
    data: &[u8],
    dst: &mut [u8],
    shard_stride: usize,
    shard_off: usize,
  ) -> EcResult<usize> {
    let k = usize::from(self.profile.data_cnt);
    let m = usize::from(self.profile.parity_cnt);
    let total = k + m;
    if data.is_empty() {
      return Ok(0);
    }

    let unit = self.profile.shard_stripe_byte();
    let stripe_len = usize::try_from(self.profile.stripe_byte).map_err(|_| EcErr::InvalidRange)?;
    let data_len_u64 = u64::try_from(data.len()).map_err(|_| EcErr::InvalidRange)?;
    let stripe_cnt = data.len().div_ceil(stripe_len);
    let full_stripes = stripe_cnt - 1;
    let tail_unit = self.profile.tail_shard_stripe_byte(data_len_u64);
    let shard_len = full_stripes
      .checked_mul(unit)
      .and_then(|v| v.checked_add(tail_unit))
      .ok_or(EcErr::InvalidRange)?;

    let end_off = shard_off
      .checked_add(shard_len)
      .filter(|&end| end <= shard_stride)
      .ok_or(EcErr::ShardLenMismatch)?;
    let required = total
      .checked_mul(shard_stride)
      .ok_or(EcErr::ShardLenMismatch)?;
    if dst.len() < required {
      return Err(EcErr::ShardLenMismatch);
    }

    for s in 0..stripe_cnt {
      let step = if s == full_stripes { tail_unit } else { unit };
      let src_base = s * stripe_len;
      let dst_inner = shard_off + s * unit;
      for d in 0..k {
        let start = src_base + d * step;
        let slot_start = d * shard_stride + dst_inner;
        if start >= data.len() {
          dst[slot_start..slot_start + step].fill(0);
          continue;
        }
        let copy_len = (data.len() - start).min(step);
        dst[slot_start..slot_start + copy_len].copy_from_slice(&data[start..start + copy_len]);
        if copy_len < step {
          dst[slot_start + copy_len..slot_start + step].fill(0);
        }
      }
    }

    let (data_part, parity_part) = dst.split_at_mut(k * shard_stride);
    let mut data_ref: [&[u8]; MAX_SHARD] = [&[]; MAX_SHARD];
    for (slot, chunk) in data_ref[..k].iter_mut().zip(data_part.chunks(shard_stride)) {
      *slot = &chunk[shard_off..end_off];
    }
    let mut empty_parity = [[0_u8; 0]; MAX_SHARD];
    let mut parity_mut = empty_parity.each_mut().map(<[u8; 0]>::as_mut_slice);
    for (slot, chunk) in parity_mut[..m]
      .iter_mut()
      .zip(parity_part.chunks_mut(shard_stride))
    {
      *slot = &mut chunk[shard_off..end_off];
    }
    self.inner.encode(&data_ref[..k], &mut parity_mut[..m])?;
    Ok(shard_len)
  }

  fn reconstruct_shards_inner(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<usize> {
    let info = inspect_shards(self.profile, shard_li, orig_len)?;
    let present_li = &info.present_buf[..info.total];

    if info.missing != 0 {
      for (slot, &present) in shard_li.iter_mut().zip(present_li) {
        if !present {
          *slot = Some(vec![0_u8; info.shard_len]);
        }
      }
      let mut refs: Vec<&mut [u8]> = shard_li
        .iter_mut()
        .filter_map(|slot| slot.as_deref_mut())
        .collect();
      if let Err(err) = self.inner.reconstruct(&mut refs, present_li) {
        for (slot, &present) in shard_li.iter_mut().zip(present_li) {
          if !present {
            *slot = None;
          }
        }
        return Err(EcErr::from(err));
      }
    }
    Ok(info.tail_unit)
  }

  /// Reconstructs all missing shards in `shard_li` in place without cloning present shards.
  pub fn reconstruct_shards(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<()> {
    self.reconstruct_shards_inner(shard_li, orig_len)?;
    Ok(())
  }

  /// Reconstructs missing data shards needed for `orig_len` without allocating or repairing parity shards.
  pub fn reconstruct_data_only(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<Vec<u8>> {
    let info = inspect_shards(self.profile, shard_li, orig_len)?;
    if orig_len == 0 {
      return Ok(Vec::new());
    }

    let k = usize::from(self.profile.data_cnt);
    let present_li = &info.present_buf[..info.total];
    let stripe_len = usize::try_from(self.profile.stripe_byte).map_err(|_| EcErr::InvalidRange)?;
    let needed_data_cnt = if orig_len >= stripe_len {
      k
    } else {
      orig_len.div_ceil(info.tail_unit.max(1)).min(k)
    };
    let mut allocated_buf = [false; MAX_SHARD];
    let mut allocated_any = false;
    for ((slot, &present), allocated) in shard_li
      .iter_mut()
      .zip(present_li)
      .zip(allocated_buf[..needed_data_cnt].iter_mut())
    {
      if !present {
        *slot = Some(vec![0_u8; info.shard_len]);
        *allocated = true;
        allocated_any = true;
      }
    }

    if allocated_any {
      let mut refs: Vec<&mut [u8]> = shard_li
        .iter_mut()
        .map(|slot| slot.as_deref_mut().unwrap_or(&mut []))
        .collect();
      if let Err(err) = self.inner.reconstruct_data(&mut refs, present_li) {
        for (slot, &allocated) in shard_li
          .iter_mut()
          .zip(allocated_buf[..needed_data_cnt].iter())
        {
          if allocated {
            *slot = None;
          }
        }
        return Err(EcErr::from(err));
      }
    }

    let unit = self.profile.shard_stripe_byte();
    Ok(assemble_data_shards(
      shard_li,
      k,
      unit,
      info.tail_unit,
      stripe_len,
      orig_len,
    ))
  }

  /// Reconstructs any missing shards (up to `parity_cnt`) and returns the
  /// original `orig_len` bytes.
  pub fn reconstruct(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> EcResult<Vec<u8>> {
    let tail_unit = self.reconstruct_shards_inner(shard_li, orig_len)?;
    if orig_len == 0 {
      return Ok(Vec::new());
    }
    let k = usize::from(self.profile.data_cnt);
    let unit = self.profile.shard_stripe_byte();
    let stripe_len = usize::try_from(self.profile.stripe_byte).map_err(|_| EcErr::InvalidRange)?;
    Ok(assemble_data_shards(
      shard_li, k, unit, tail_unit, stripe_len, orig_len,
    ))
  }
}

struct ShardInspect {
  present_buf: [bool; MAX_SHARD],
  total: usize,
  shard_len: usize,
  missing: usize,
  tail_unit: usize,
}

fn inspect_shards(
  profile: EcProfile,
  shard_li: &[Option<Vec<u8>>],
  orig_len: usize,
) -> EcResult<ShardInspect> {
  let k = usize::from(profile.data_cnt);
  let total = profile.total_cnt();
  if shard_li.len() != total {
    return Err(EcErr::ShardCountMismatch);
  }

  let mut shard_len = None;
  let mut missing = 0_usize;
  let mut present_buf = [false; MAX_SHARD];
  for (slot, present) in shard_li.iter().zip(present_buf[..total].iter_mut()) {
    match slot {
      Some(buf) => {
        match shard_len {
          None => shard_len = Some(buf.len()),
          Some(expected) if expected != buf.len() => return Err(EcErr::ShardLenMismatch),
          Some(_) => {}
        }
        *present = true;
      }
      None => {
        missing += 1;
      }
    }
  }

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
  let tail_unit = resolve_tail_unit(profile, shard_len, orig_len)?;
  Ok(ShardInspect {
    present_buf,
    total,
    shard_len,
    missing,
    tail_unit,
  })
}

fn resolve_tail_unit(profile: EcProfile, shard_len: usize, orig_len: usize) -> EcResult<usize> {
  if let Ok(max_len) = usize::try_from(isize::MAX)
    && orig_len > max_len
  {
    return Err(EcErr::InvalidRange);
  }
  if orig_len == 0 {
    return if shard_len == 0 {
      Ok(0)
    } else {
      Err(EcErr::ShardLenMismatch)
    };
  }
  let orig_u64 = u64::try_from(orig_len).map_err(|_| EcErr::InvalidRange)?;
  let expected_len = profile.shard_len(orig_u64);
  let shard_u64 = u64::try_from(shard_len).map_err(|_| EcErr::InvalidRange)?;
  if shard_u64 != expected_len {
    return Err(EcErr::ShardLenMismatch);
  }
  Ok(profile.tail_shard_stripe_byte(orig_u64))
}

fn assemble_data_shards(
  shard_li: &[Option<Vec<u8>>],
  k: usize,
  unit: usize,
  tail_unit: usize,
  stripe_len: usize,
  orig_len: usize,
) -> Vec<u8> {
  let stripe_cnt = orig_len.div_ceil(stripe_len);
  let mut out = Vec::with_capacity(orig_len);
  for s in 0..stripe_cnt {
    let step = if s + 1 == stripe_cnt { tail_unit } else { unit };
    let src_off = s * unit;
    let base = s * stripe_len;
    for (d, slot) in shard_li.iter().enumerate().take(k) {
      let pos = base + d * step;
      if pos >= orig_len {
        return out;
      }
      let copy_len = (orig_len - pos).min(step);
      if let Some(buf) = slot.as_deref() {
        out.extend_from_slice(&buf[src_off..src_off + copy_len]);
      }
    }
  }
  out
}
