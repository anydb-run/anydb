//! Bumped Ribbon layer construction, threshold storage, and solution packing.

use alloc::{boxed::Box, vec, vec::Vec};

use crate::hash::{derive_row, layer_seed, mask_for_bits, window_len};

/// Maximum number of cascaded Ribbon layers before the exact fallback array.
pub(crate) const MAX_LAYERS: usize = 8;

/// Columns per bump bucket.
pub(crate) const BUCKET_SIZE: u32 = 128;

/// 4-bit bump threshold mapped to exclusive offset limits in `0..=128`.
/// Level 0 keeps all rows in the bucket; level 15 bumps the entire bucket.
const KEEP_LIMIT: [u32; 16] = [
  128, 120, 112, 104, 96, 88, 80, 72, 64, 56, 48, 40, 32, 24, 16, 0,
];

/// Owned solved Ribbon layer.
#[derive(Debug, Clone)]
pub(crate) struct Layer {
  pub(crate) seed: u64,
  pub(crate) slot_n: u32,
  pub(crate) bump: Box<[u8]>,
  pub(crate) data: Box<[u8]>,
}

/// Number of bump buckets for a layer of `slot_n` columns.
#[inline(always)]
pub(crate) const fn bucket_count(slot_n: u32) -> usize {
  window_len(slot_n).div_ceil(BUCKET_SIZE) as usize
}

/// Packed bump metadata length in bytes (4 bits per bucket).
#[inline(always)]
pub(crate) const fn bump_byte_len(slot_n: u32) -> usize {
  bucket_count(slot_n).div_ceil(2)
}

/// Packed solution data length in bytes (`ceil(slot_n * bits / 8)`).
#[inline(always)]
pub(crate) fn data_byte_len(slot_n: u32, bits: u8) -> Option<usize> {
  (slot_n as usize)
    .checked_mul(usize::from(bits))
    .map(|total_bits| total_bits.div_ceil(8))
}

/// Reads the 4-bit bump threshold for bucket `bucket_idx`.
#[inline(always)]
pub(crate) fn get_bump(bump: &[u8], bucket_idx: usize) -> u8 {
  let byte = bump[bucket_idx >> 1];
  if bucket_idx & 1 == 0 {
    byte & 0x0F
  } else {
    byte >> 4
  }
}

/// Returns whether a key starting at `start` is bumped to the next layer.
#[inline(always)]
pub(crate) fn is_bumped(bump: &[u8], start: u32) -> bool {
  let bucket_idx = (start / BUCKET_SIZE) as usize;
  let off = start % BUCKET_SIZE;
  let level = get_bump(bump, bucket_idx) as usize;
  off >= KEEP_LIMIT[level]
}

#[inline(always)]
fn set_bump(bump: &mut [u8], bucket_idx: usize, level: u8) {
  let byte = &mut bump[bucket_idx >> 1];
  if bucket_idx & 1 == 0 {
    *byte = (*byte & 0xF0) | (level & 0x0F);
  } else {
    *byte = (*byte & 0x0F) | ((level & 0x0F) << 4);
  }
}

/// Chooses the smallest threshold level `t` such that `KEEP_LIMIT[t] <= off`,
/// bumping `off` and every row at or after it within the same bucket.
#[inline(always)]
fn bump_level_for(off: u32) -> u8 {
  for (lvl, &limit) in KEEP_LIMIT.iter().enumerate() {
    if limit <= off {
      return lvl as u8;
    }
  }
  15
}

struct RowEntry {
  start: u32,
  coeff: u64,
  hash: u64,
  val: u64,
}

/// Builds a cascade of bumped Ribbon layers plus any tiny exact fallback tail.
///
/// Input `pair_li` must have strictly distinct hashes, with values already masked
/// to `bits`.
pub(crate) fn build_cascade(pair_li: &[(u64, u64)], bits: u8) -> (Vec<Layer>, Vec<(u64, u64)>) {
  if pair_li.is_empty() {
    return (Vec::new(), Vec::new());
  }
  let mut layer_li = Vec::new();
  let mut rem: Vec<(u64, u64)> = pair_li.to_vec();

  for layer_idx in 0..MAX_LAYERS {
    if rem.is_empty() {
      break;
    }
    let n = rem.len();
    let slot_n = choose_slot_n(n, layer_idx);
    // Try up to a few seeds for smaller layers to eliminate extra cascade depth.
    let attempt_max = if n <= 1024 { 8 } else { 1 };
    let mut best_layer: Option<Layer> = None;
    let mut best_overflow: Vec<(u64, u64)> = Vec::new();

    for attempt in 0..attempt_max {
      let seed = layer_seed(layer_idx, attempt as u64);
      let (layer, overflow) = build_layer(&rem, seed, slot_n, bits);
      let better = match &best_layer {
        None => true,
        Some(_) => overflow.len() < best_overflow.len(),
      };
      if better {
        best_layer = Some(layer);
        best_overflow = overflow;
        if best_overflow.is_empty() {
          break;
        }
      }
    }

    if let Some(layer) = best_layer {
      if best_overflow.len() < rem.len() {
        layer_li.push(layer);
        rem = best_overflow;
      } else {
        // Layer made no progress; stop cascading and store tail directly.
        break;
      }
    }
  }

  rem.sort_unstable_by_key(|&(h, _)| h);
  (layer_li, rem)
}

#[inline]
fn choose_slot_n(n: usize, layer_idx: usize) -> u32 {
  let n_u32 = n as u32;
  if n <= 64 {
    return n_u32.saturating_add(4);
  }
  if n <= 512 {
    return n_u32.saturating_add((n_u32 >> 4).max(4));
  }
  if layer_idx == 0 {
    // Slight overload leaves near-zero unused slots in layer 0 while keeping
    // the bumped fraction small enough for layer 1 to stay tiny.
    n_u32.saturating_add(n_u32 / 250)
  } else {
    n_u32.saturating_add((n_u32 >> 4).max(16))
  }
}

fn build_layer(
  pair_li: &[(u64, u64)],
  seed: u64,
  slot_n: u32,
  bits: u8,
) -> (Layer, Vec<(u64, u64)>) {
  let col_n = slot_n as usize;
  let mask = mask_for_bits(bits);
  let mut row_li = Vec::with_capacity(pair_li.len());
  for &(hash, val) in pair_li {
    let (start, coeff) = derive_row(hash, seed, slot_n);
    row_li.push(RowEntry {
      start,
      coeff,
      hash,
      val: val & mask,
    });
  }
  row_li.sort_unstable_by_key(|e| e.start);

  let mut pivot_li = vec![0u64; col_n];
  let mut rhs_li = vec![0u64; col_n];
  let mut bump = vec![0u8; bump_byte_len(slot_n)];
  let mut overflow = Vec::new();
  let mut inserted_p_li = Vec::with_capacity(BUCKET_SIZE as usize * 2);

  let mut i = 0;
  while i < row_li.len() {
    let bucket_idx = (row_li[i].start / BUCKET_SIZE) as usize;
    let mut j = i + 1;
    while j < row_li.len() && (row_li[j].start / BUCKET_SIZE) as usize == bucket_idx {
      j += 1;
    }
    let slice = &row_li[i..j];
    let mut level: u8 = 0;
    loop {
      let keep_limit = KEEP_LIMIT[level as usize];
      inserted_p_li.clear();
      let mut conflict_off: Option<u32> = None;

      for entry in slice {
        let off = entry.start % BUCKET_SIZE;
        if off >= keep_limit {
          break;
        }
        match try_insert(
          &mut pivot_li,
          &mut rhs_li,
          entry.start as usize,
          entry.coeff,
          entry.val,
        ) {
          Ok(Some(p)) => inserted_p_li.push(p),
          Ok(None) => {}
          Err(()) => {
            conflict_off = Some(off);
            break;
          }
        }
      }

      match conflict_off {
        None => {
          set_bump(&mut bump, bucket_idx, level);
          for entry in slice {
            let off = entry.start % BUCKET_SIZE;
            if off >= keep_limit {
              overflow.push((entry.hash, entry.val));
            }
          }
          break;
        }
        Some(off) => {
          for &p in &inserted_p_li {
            pivot_li[p] = 0;
            rhs_li[p] = 0;
          }
          let next_level = bump_level_for(off);
          level = if next_level > level {
            next_level
          } else {
            level.saturating_add(1).min(15)
          };
        }
      }
    }
    i = j;
  }

  let data = back_substitute(&pivot_li, &rhs_li, bits);
  (
    Layer {
      seed,
      slot_n,
      bump: bump.into_boxed_slice(),
      data,
    },
    overflow,
  )
}

/// Inserts one equation into the banded echelon matrix.
/// Returns `Ok(Some(p))` when pivot `p` was claimed, `Ok(None)` for a consistent
/// redundant row, or `Err(())` on an inconsistent row or out-of-range pivot.
#[inline]
fn try_insert(
  pivot_li: &mut [u64],
  rhs_li: &mut [u64],
  mut at: usize,
  mut row: u64,
  mut rhs: u64,
) -> Result<Option<usize>, ()> {
  let col_n = pivot_li.len();
  loop {
    if row == 0 {
      return if rhs == 0 { Ok(None) } else { Err(()) };
    }
    let k = row.trailing_zeros() as usize;
    let p = at + k;
    if p >= col_n {
      return Err(());
    }
    let pivot = pivot_li[p];
    if pivot == 0 {
      pivot_li[p] = row >> k;
      rhs_li[p] = rhs;
      return Ok(Some(p));
    }
    rhs ^= rhs_li[p];
    row = (row >> k) ^ pivot;
    at = p;
  }
}

/// Solves the upper-triangular banded system and packs the solution matrix.
fn back_substitute(pivot_li: &[u64], rhs_li: &[u64], bits: u8) -> Box<[u8]> {
  let col_n = pivot_li.len();
  let mut sol = vec![0u64; col_n];
  for p in (0..col_n).rev() {
    let row = pivot_li[p];
    if row == 0 {
      continue;
    }
    let mut acc = rhs_li[p];
    let mut rest = row >> 1;
    while rest != 0 {
      let j = rest.trailing_zeros() as usize + 1;
      if let Some(&v) = sol.get(p + j) {
        acc ^= v;
      }
      rest &= rest - 1;
    }
    sol[p] = acc;
  }

  let byte_n = data_byte_len(col_n as u32, bits).unwrap_or(0);
  let mut data = vec![0u8; byte_n];
  match bits {
    8 => {
      for (dst, &val) in data.iter_mut().zip(&sol) {
        *dst = val as u8;
      }
    }
    16 => {
      for (chunk, &val) in data.as_chunks_mut::<2>().0.iter_mut().zip(&sol) {
        *chunk = (val as u16).to_le_bytes();
      }
    }
    32 => {
      for (chunk, &val) in data.as_chunks_mut::<4>().0.iter_mut().zip(&sol) {
        *chunk = (val as u32).to_le_bytes();
      }
    }
    64 => {
      for (chunk, &val) in data.as_chunks_mut::<8>().0.iter_mut().zip(&sol) {
        *chunk = val.to_le_bytes();
      }
    }
    _ => {
      let bits_n = usize::from(bits);
      let bits_u32 = u32::from(bits);
      let len = data.len();
      for (p, &val) in sol.iter().enumerate() {
        if val == 0 {
          continue;
        }
        let bit_at = p * bits_n;
        let byte = bit_at >> 3;
        let shift = (bit_at & 7) as u32;
        let wide_lo = (val << shift).to_le_bytes();
        for (i, &w) in wide_lo.iter().enumerate() {
          if byte + i < len {
            data[byte + i] |= w;
          }
        }
        if shift > 0 && shift + bits_u32 > 64 && byte + 8 < len {
          data[byte + 8] |= (val >> (64 - shift)) as u8;
        }
      }
    }
  }
  data.into_boxed_slice()
}
