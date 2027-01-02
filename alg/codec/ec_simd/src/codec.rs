//! Systematic Cauchy Reed-Solomon encoder and in-place reconstructor over GF(2^8).

use std::{iter::once, mem};

use fearless_simd::{Level, Simd, dispatch};

use crate::{
  error::{Error, Result},
  fused::{encode_2_tiled_impl, encode_3_tiled_impl},
  fused4::encode_4_tiled_impl,
  gf::{inv, mul},
  simd::{L1_TILE_BYTES, apply_with, dot2_impl, dot3_impl, dot4_impl},
};

pub(crate) const MAX_SHARD: usize = u8::MAX as usize;
const MAX_LOST_DATA: usize = MAX_SHARD / 2;

#[derive(Clone, Copy)]
struct RebuildPlan<'a> {
  data_ok: &'a [bool],
  parity_ok: &'a [bool],
  lost: usize,
  missing: usize,
}

/// Systematic Cauchy Reed-Solomon codec supporting any `data_cnt + parity_cnt <= 255`.
#[derive(Debug, Clone)]
pub struct Codec {
  data_cnt: usize,
  parity_cnt: usize,
}

fn check_count(expected: usize, actual: usize) -> Result<()> {
  if actual != expected {
    return Err(Error::ShardCountMismatch { expected, actual });
  }
  Ok(())
}

fn check_len(expected: usize, mut len_li: impl Iterator<Item = usize>) -> Result<()> {
  if let Some(actual) = len_li.find(|&len| len != expected) {
    return Err(Error::ShardLenMismatch { expected, actual });
  }
  Ok(())
}

#[inline(always)]
fn fill_recover_coeffs<const N: usize>(
  active: &[(u8, u8)],
  source_li: &[(u8, u8, u8)],
  coeffs: &mut [[u8; N]],
) {
  for (slot, &(_, z, weight)) in coeffs.iter_mut().zip(source_li.iter()) {
    for (col, &(t, scale)) in active.iter().enumerate() {
      slot[col] = mul(scale, mul(weight, inv(t ^ z)));
    }
  }
}

fn combine_with<'a, const XOR: bool, S: Simd>(
  simd: S,
  dst: &mut [u8],
  mut term_li: impl Iterator<Item = (u8, &'a [u8])>,
) {
  // Amortize setup over 2..=4 vectors in registers and overwrite on the first group.
  let mut initialized = false;
  if dst.len() >= 32 {
    while let Some(t0) = term_li.next() {
      let Some(t1) = term_li.next() else {
        if initialized {
          apply_with::<true, _>(simd, t0.0, t0.1, dst);
        } else {
          apply_with::<false, _>(simd, t0.0, t0.1, dst);
        }
        return;
      };
      let Some(t2) = term_li.next() else {
        if initialized {
          dot2_impl::<_, XOR, true>(simd, [t0, t1], dst);
        } else {
          dot2_impl::<_, XOR, false>(simd, [t0, t1], dst);
        }
        return;
      };
      let Some(t3) = term_li.next() else {
        if initialized {
          dot3_impl::<_, XOR, true>(simd, [t0, t1, t2], dst);
        } else {
          dot3_impl::<_, XOR, false>(simd, [t0, t1, t2], dst);
        }
        return;
      };
      if initialized {
        dot4_impl::<_, XOR, true>(simd, [t0, t1, t2, t3], dst);
      } else {
        dot4_impl::<_, XOR, false>(simd, [t0, t1, t2, t3], dst);
        initialized = true;
      }
    }
    return;
  }
  if let Some((coeff, src)) = term_li.next() {
    apply_with::<false, _>(simd, coeff, src, dst);
  }
  for (coeff, src) in term_li {
    apply_with::<true, _>(simd, coeff, src, dst);
  }
}

fn recover_group<const G: usize, S: Simd>(
  simd: S,
  shard_li: &mut [&mut [u8]],
  p: usize,
  group: &[(u8, u8)],
  source_li: &[(u8, u8, u8)],
) {
  let data_cnt = source_li.len();
  let mut rem: &mut [&mut [u8]] = shard_li;
  let mut dsts: [Option<&mut [u8]>; G] = [const { None }; G];
  let mut src_refs = [&[][..]; MAX_SHARD];
  let mut prev_idx = rem.len();

  for (k, &(t, _)) in group.iter().enumerate().rev() {
    let idx = t as usize - p;
    let (left, right) = mem::take(&mut rem).split_at_mut(idx);
    let Some((dst, after)) = right.split_first_mut() else {
      return;
    };
    dsts[k] = Some(dst);
    for (slot, &(i, ..)) in src_refs[..data_cnt].iter_mut().zip(source_li.iter()) {
      let i = i as usize;
      if i > idx && i < prev_idx {
        *slot = &after[i - idx - 1][..];
      }
    }
    prev_idx = idx;
    rem = left;
  }
  for (slot, &(i, ..)) in src_refs[..data_cnt].iter_mut().zip(source_li.iter()) {
    let i = i as usize;
    if i < prev_idx {
      *slot = &rem[i][..];
    }
  }

  let mut it = dsts.into_iter().flatten();
  match G {
    2 => {
      let mut coeffs = [[0_u8; 2]; MAX_SHARD];
      fill_recover_coeffs(group, source_li, &mut coeffs[..data_cnt]);
      let (Some(d0), Some(d1)) = (it.next(), it.next()) else {
        return;
      };
      encode_2_tiled_impl::<_, false>(simd, &src_refs[..data_cnt], &coeffs[..data_cnt], d0, d1);
    }
    3 => {
      let mut coeffs = [[0_u8; 3]; MAX_SHARD];
      fill_recover_coeffs(group, source_li, &mut coeffs[..data_cnt]);
      let (Some(d0), Some(d1), Some(d2)) = (it.next(), it.next(), it.next()) else {
        return;
      };
      encode_3_tiled_impl::<_, false>(simd, &src_refs[..data_cnt], &coeffs[..data_cnt], d0, d1, d2);
    }
    4 => {
      let mut coeffs = [[0_u8; 4]; MAX_SHARD];
      fill_recover_coeffs(group, source_li, &mut coeffs[..data_cnt]);
      let (Some(d0), Some(d1), Some(d2), Some(d3)) = (it.next(), it.next(), it.next(), it.next())
      else {
        return;
      };
      encode_4_tiled_impl::<_, false>(
        simd,
        &src_refs[..data_cnt],
        &coeffs[..data_cnt],
        [d0, d1, d2, d3],
      );
    }
    _ => {}
  }
}

// Evaluate a product of linear factors, omitting the vanishing factor at a root.
fn product(z: u8, root_li: &[u8]) -> u8 {
  root_li
    .iter()
    .filter(|&&r| r != z)
    .fold(1, |acc, &r| mul(acc, z ^ r))
}

impl Codec {
  /// Constructs a codec for `data_cnt` data shards and `parity_cnt` parity shards.
  pub fn new(data_cnt: usize, parity_cnt: usize) -> Result<Self> {
    if data_cnt == 0 || parity_cnt == 0 || data_cnt.saturating_add(parity_cnt) > MAX_SHARD {
      return Err(Error::InvalidProfile);
    }
    Ok(Self {
      data_cnt,
      parity_cnt,
    })
  }

  /// Number of data shards per stripe.
  #[inline]
  pub fn data_cnt(&self) -> usize {
    self.data_cnt
  }

  /// Number of parity shards per stripe.
  #[inline]
  pub fn parity_cnt(&self) -> usize {
    self.parity_cnt
  }

  /// Total shard count (`data_cnt + parity_cnt`).
  #[inline]
  pub fn total_cnt(&self) -> usize {
    self.data_cnt + self.parity_cnt
  }

  fn parity_row_with<S: Simd>(
    &self,
    simd: S,
    row: usize,
    data_li: &[impl AsRef<[u8]>],
    dst: &mut [u8],
  ) {
    if row == 0 {
      combine_with::<true, _>(simd, dst, data_li.iter().map(|s| (1, s.as_ref())));
      return;
    }
    // Parity and data occupy disjoint coordinates 0..p and p..p+k.
    combine_with::<false, _>(
      simd,
      dst,
      data_li.iter().enumerate().map(|(i, src)| {
        // Scale each Cauchy column by its data coordinate, making row zero all ones.
        let z = (self.parity_cnt + i) as u8;
        (mul(z, inv(row as u8 ^ z)), src.as_ref())
      }),
    );
  }

  #[inline]
  fn cauchy_coeff(&self, row: usize, data_idx: usize) -> u8 {
    if row == 0 {
      return 1;
    }
    let z = (self.parity_cnt + data_idx) as u8;
    mul(z, inv(row as u8 ^ z))
  }

  /// Encodes `data_li` into `parity_li` in place without allocating.
  pub fn encode(&self, data_li: &[&[u8]], parity_li: &mut [&mut [u8]]) -> Result<()> {
    check_count(self.data_cnt, data_li.len())?;
    check_count(self.parity_cnt, parity_li.len())?;
    let len = data_li[0].len();
    check_len(
      len,
      data_li[1..]
        .iter()
        .map(|s| s.len())
        .chain(parity_li.iter().map(|s| s.len())),
    )?;
    if len == 0 {
      return Ok(());
    }
    let level = Level::try_detect().unwrap_or_else(Level::baseline);
    dispatch!(level, simd => self.encode_with(simd, data_li, parity_li));
    Ok(())
  }

  fn encode_with<S: Simd>(&self, simd: S, data_li: &[&[u8]], parity_li: &mut [&mut [u8]]) {
    let mut row = 0_usize;
    let mut rest: &mut [&mut [u8]] = parity_li;
    while rest.len() >= 4 {
      let (grp, tail) = rest.split_at_mut(4);
      let (p0, r) = grp.split_at_mut(1);
      let (p1, r) = r.split_at_mut(1);
      let (p2, p3) = r.split_at_mut(1);
      let mut coeffs = [[0_u8; 4]; MAX_SHARD];
      for (j, slot) in coeffs[..self.data_cnt].iter_mut().enumerate() {
        slot[0] = self.cauchy_coeff(row, j);
        slot[1] = self.cauchy_coeff(row + 1, j);
        slot[2] = self.cauchy_coeff(row + 2, j);
        slot[3] = self.cauchy_coeff(row + 3, j);
      }
      if row == 0 {
        encode_4_tiled_impl::<_, true>(
          simd,
          data_li,
          &coeffs[..self.data_cnt],
          [p0[0], p1[0], p2[0], p3[0]],
        );
      } else {
        encode_4_tiled_impl::<_, false>(
          simd,
          data_li,
          &coeffs[..self.data_cnt],
          [p0[0], p1[0], p2[0], p3[0]],
        );
      }
      rest = tail;
      row += 4;
    }
    if rest.len() == 3 {
      let (p0, r) = rest.split_at_mut(1);
      let (p1, p2) = r.split_at_mut(1);
      let mut coeffs = [[0_u8; 3]; MAX_SHARD];
      for (j, slot) in coeffs[..self.data_cnt].iter_mut().enumerate() {
        slot[0] = self.cauchy_coeff(row, j);
        slot[1] = self.cauchy_coeff(row + 1, j);
        slot[2] = self.cauchy_coeff(row + 2, j);
      }
      if row == 0 {
        encode_3_tiled_impl::<_, true>(
          simd,
          data_li,
          &coeffs[..self.data_cnt],
          p0[0],
          p1[0],
          p2[0],
        );
      } else {
        encode_3_tiled_impl::<_, false>(
          simd,
          data_li,
          &coeffs[..self.data_cnt],
          p0[0],
          p1[0],
          p2[0],
        );
      }
      return;
    }
    if rest.len() == 2 {
      let (p0, p1) = rest.split_at_mut(1);
      let mut coeffs = [[0_u8; 2]; MAX_SHARD];
      for (j, slot) in coeffs[..self.data_cnt].iter_mut().enumerate() {
        slot[0] = self.cauchy_coeff(row, j);
        slot[1] = self.cauchy_coeff(row + 1, j);
      }
      if row == 0 {
        encode_2_tiled_impl::<_, true>(simd, data_li, &coeffs[..self.data_cnt], p0[0], p1[0]);
      } else {
        encode_2_tiled_impl::<_, false>(simd, data_li, &coeffs[..self.data_cnt], p0[0], p1[0]);
      }
      return;
    }
    if let Some(dst) = rest.first_mut() {
      self.parity_row_with(simd, row, data_li, dst);
    }
  }

  /// Reconstructs all absent shards marked `false` in `present_li` in place.
  pub fn reconstruct(&self, shard_li: &mut [&mut [u8]], present_li: &[bool]) -> Result<()> {
    self.rebuild::<true>(shard_li, present_li)
  }

  /// Recovers requested data for a degraded read, leaving parity untouched.
  ///
  /// Use empty slices for absent data that the read does not need and for
  /// absent parity. All present shards and requested outputs must cover the
  /// same byte range. The caller must verify each source before marking it present.
  pub fn reconstruct_data(&self, shard_li: &mut [&mut [u8]], present_li: &[bool]) -> Result<()> {
    self.rebuild::<false>(shard_li, present_li)
  }

  fn rebuild<const FULL: bool>(
    &self,
    shard_li: &mut [&mut [u8]],
    present_li: &[bool],
  ) -> Result<()> {
    let total = self.total_cnt();
    check_count(total, shard_li.len())?;
    check_count(total, present_li.len())?;
    let len = if FULL {
      let len = shard_li[0].len();
      check_len(len, shard_li[1..].iter().map(|s| s.len()))?;
      len
    } else {
      let mut used = shard_li
        .iter()
        .zip(present_li)
        .enumerate()
        .filter_map(|(i, (s, &ok))| {
          (ok || (i < self.data_cnt && !s.is_empty())).then_some(s.len())
        });
      let len = used.next().unwrap_or(0);
      check_len(len, used)?;
      len
    };

    let (data_ok, parity_ok) = present_li.split_at(self.data_cnt);
    let lost = data_ok.iter().filter(|&&ok| !ok).count();
    let missing = lost + parity_ok.iter().filter(|&&ok| !ok).count();
    if missing > self.parity_cnt {
      return Err(Error::TooManyMissing {
        missing,
        max_parity: self.parity_cnt,
      });
    }
    if missing == 0 || len == 0 {
      return Ok(());
    }

    if !FULL
      && !data_ok
        .iter()
        .zip(&shard_li[..self.data_cnt])
        .any(|(&ok, s)| !ok && !s.is_empty())
    {
      return Ok(());
    }
    let plan = RebuildPlan {
      data_ok,
      parity_ok,
      lost,
      missing,
    };
    let level = Level::try_detect().unwrap_or_else(Level::baseline);
    dispatch!(
      level,
      simd => self.rebuild_with::<FULL, _>(simd, shard_li, plan)
    );
    Ok(())
  }

  fn rebuild_with<const FULL: bool, S: Simd>(
    &self,
    simd: S,
    shard_li: &mut [&mut [u8]],
    plan: RebuildPlan<'_>,
  ) {
    let RebuildPlan {
      data_ok,
      parity_ok,
      lost,
      missing,
    } = plan;
    if lost == 1 && parity_ok[0] {
      let Some(idx) = data_ok.iter().position(|&ok| !ok) else {
        return;
      };
      let (data, parity) = shard_li.split_at_mut(self.data_cnt);
      let (before, rest) = data.split_at_mut(idx);
      let Some((dst, after)) = rest.split_first_mut() else {
        return;
      };
      let full_len = dst.len();
      for off in (0..full_len).step_by(L1_TILE_BYTES) {
        let end = (off + L1_TILE_BYTES).min(full_len);
        combine_with::<true, _>(
          simd,
          &mut dst[off..end],
          once(&parity[0])
            .chain(before.iter())
            .chain(after.iter())
            .map(|s| (1, &s[off..end])),
        );
      }
    } else if lost != 0 {
      self.recover_data_with(simd, shard_li, data_ok, parity_ok, lost);
    }
    if !FULL || missing == lost {
      return;
    }
    let (data_li, parity_li) = shard_li.split_at_mut(self.data_cnt);
    for (row, (dst, &ok)) in parity_li.iter_mut().zip(parity_ok).enumerate() {
      if !ok {
        self.parity_row_with(simd, row, data_li, dst);
      }
    }
  }

  fn recover_data_with<S: Simd>(
    &self,
    simd: S,
    shard_li: &mut [&mut [u8]],
    data_ok: &[bool],
    parity_ok: &[bool],
    lost: usize,
  ) {
    // At most min(k, p) data shards can be recovered. Pick one parity per loss.
    let mut y = [0; MAX_LOST_DATA];
    let mut x = [0; MAX_LOST_DATA];
    let (y, x) = (&mut y[..lost], &mut x[..lost]);
    let p = self.parity_cnt;
    for (slot, i) in y
      .iter_mut()
      .zip((0..self.data_cnt).filter(|&i| !data_ok[i]))
    {
      *slot = (p + i) as u8;
    }
    for (slot, i) in x.iter_mut().zip((0..p).filter(|&i| parity_ok[i])) {
      *slot = i as u8;
    }

    // F(t) = sum z*d_j/(t XOR z), where z is data coordinate p+j. Multiply F by
    // A(t)/B(t), where A and B have roots y and x respectively. The new poles
    // are exactly the k available sources. Their residues give the weights
    // below, using B' at a parity pole. Evaluate at a lost y and undo A'/B.
    let mut source_li = [(0, 0, 0); MAX_SHARD];
    let source_li = &mut source_li[..self.data_cnt];
    let data = (0..self.data_cnt)
      .filter(|&i| data_ok[i])
      .map(|i| (i, (p + i) as u8));
    let parity = x.iter().map(|&z| (self.data_cnt + z as usize, z));
    for (slot, (idx, z)) in source_li.iter_mut().zip(data.chain(parity)) {
      let weight = mul(product(z, y), inv(product(z, x)));
      *slot = (
        idx as u8,
        z,
        if idx < self.data_cnt {
          mul(z, weight)
        } else {
          weight
        },
      );
    }

    let mut needed = [(0_u8, 0_u8); MAX_LOST_DATA];
    let mut needed_cnt = 0_usize;
    for &t in y.iter() {
      let idx = t as usize - p;
      if !shard_li[idx].is_empty() {
        needed[needed_cnt] = (t, mul(product(t, x), inv(mul(t, product(t, y)))));
        needed_cnt += 1;
      }
    }
    let mut rest = &needed[..needed_cnt];
    while rest.len() >= 4 {
      let (grp, tail) = rest.split_at(4);
      recover_group::<4, _>(simd, shard_li, p, grp, source_li);
      rest = tail;
    }
    match rest.len() {
      3 => recover_group::<3, _>(simd, shard_li, p, rest, source_li),
      2 => recover_group::<2, _>(simd, shard_li, p, rest, source_li),
      1 => {
        let (t, scale) = rest[0];
        let idx = t as usize - p;
        let (before, rest_shards) = shard_li.split_at_mut(idx);
        let Some((dst, after)) = rest_shards.split_first_mut() else {
          return;
        };
        let full_len = dst.len();
        for off in (0..full_len).step_by(L1_TILE_BYTES) {
          let end = (off + L1_TILE_BYTES).min(full_len);
          combine_with::<false, _>(
            simd,
            &mut dst[off..end],
            source_li.iter().map(|&(i, z, weight)| {
              let i = i as usize;
              let src = if i < idx {
                &before[i][off..end]
              } else {
                &after[i - idx - 1][off..end]
              };
              (mul(scale, mul(weight, inv(t ^ z))), src)
            }),
          );
        }
      }
      _ => {}
    }
  }
}
