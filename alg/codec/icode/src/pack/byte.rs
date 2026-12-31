//! Byte column packer. Keeps every value inside one output byte (no bit
//! spanning) so general-purpose compressors still see byte-aligned symbols.
//!
//! Layout: `[mode][body]`, columns shorter than [`SMALL`] are raw without header.
//! - `RAW`: bytes verbatim
//! - `CONST`: one byte
//! - `BIT1 / BIT2 / BIT4`: `[base][packed]`, `base + delta <= 255`
//! - `PFOR`: `[base][nibbles][varint escape_count][escapes]`, cyclic base, nibble 15 escapes
//!   to a verbatim byte whose cyclic delta is at least 15

mod dec;

use std::mem::MaybeUninit;

pub(super) use self::dec::{delta_read, pfor_read};
pub(crate) use self::dec::{unpack, unpack_bool_count, unpack_col, unpack_plane};
use crate::{coder::varint_put, num::UInt, simd, varint::varint_len};

/// Columns shorter than this are stored raw without a mode byte.
pub(crate) const SMALL: usize = 8;

pub(crate) const RAW: u8 = 0;
const CONST: u8 = 1;
const BIT1: u8 = 2;
const BIT2: u8 = 3;
pub(crate) const BIT4: u8 = 4;
pub(crate) const PFOR: u8 = 5;
const SPARSE: u8 = 6;

const ESC: u8 = 15;
const LO: u64 = 0x0101_0101_0101_0101;
// Each 0/1 byte lane multiplied by 2^(7 - k) collects 8 bits into the top byte without carry.
const PACK1_MUL: u64 = 0x0102_0408_1020_4080;
/// Values checked by the pre-sample and PFOR quick reject.
pub(crate) const PROBE: usize = 32;
/// Values sampled to pick a PFOR window.
const SAMPLE: usize = 1024;

fn write_sparse(src: &[u8], dom: u8, outlier_cnt: usize, out: &mut Vec<u8>) {
  out.push(SPARSE);
  out.push(dom);
  varint_put(out, outlier_cnt as u64);
  let mut prev = 0usize;
  for (i, &b) in src.iter().enumerate() {
    if b != dom {
      varint_put(out, (i - prev) as u64);
      prev = i + 1;
    }
  }
  for &b in src {
    if b != dom {
      out.push(b);
    }
  }
}

fn try_sparse(src: &[u8], target_len: usize, out: &mut Vec<u8>) -> bool {
  let n = src.len();
  if n < SMALL || target_len <= 5 {
    return false;
  }
  let head = &src[..n.min(PROBE)];
  let mut dom = head[0];
  let mut votes = 0i32;
  for &b in head {
    if votes == 0 {
      dom = b;
      votes = 1;
    } else if b == dom {
      votes += 1;
    } else {
      votes -= 1;
    }
  }
  if head.iter().filter(|&&b| b != dom).count() * 2 > head.len() {
    return false;
  }
  let outlier_cnt = src.iter().filter(|&&b| b != dom).count();
  if outlier_cnt == 0 || outlier_cnt * 4 > n || 3 + outlier_cnt * 2 >= target_len {
    return false;
  }
  let mut len = 2 + varint_len(outlier_cnt as u64) + outlier_cnt;
  let mut prev = 0usize;
  for (i, &b) in src.iter().enumerate() {
    if b != dom {
      len += varint_len((i - prev) as u64);
      prev = i + 1;
      if len >= target_len {
        return false;
      }
    }
  }
  write_sparse(src, dom, outlier_cnt, out);
  true
}

fn pack_pfor_or_raw(src: &[u8], out: &mut Vec<u8>, esc_buf: &mut Vec<u8>) {
  let mark = out.len();
  if pfor(src, out, esc_buf) {
    let pfor_len = out.len() - mark;
    let sparse_mark = out.len();
    if try_sparse(src, pfor_len, out) {
      let sparse_len = out.len() - sparse_mark;
      out.copy_within(sparse_mark.., mark);
      out.truncate(mark + sparse_len);
    }
    return;
  }
  if try_sparse(src, 1 + src.len(), out) {
    return;
  }
  out.push(RAW);
  out.extend_from_slice(src);
}

pub(crate) fn pack(src: &[u8], out: &mut Vec<u8>, esc_buf: &mut Vec<u8>) {
  let n = src.len();
  if n < SMALL {
    out.extend_from_slice(src);
    return;
  }
  // Skip full-slice min/max scan when the first 32 bytes already exceed 4-bit range.
  if n >= 64 {
    let (h_lo, h_hi) = simd::minmax(&src[..PROBE]);
    if h_hi - h_lo > 15 {
      pack_pfor_or_raw(src, out, esc_buf);
      return;
    }
  }
  let (lo, hi) = simd::minmax(src);
  pack_with_range(src, lo, hi, out, esc_buf);
}

/// Reusable scratch and output buffers for [`split_pack_plane`].
pub(super) struct PlaneOut<'a> {
  pub plane: &'a mut Vec<u8>,
  pub out: &'a mut Vec<u8>,
  pub esc: &'a mut Vec<u8>,
}

/// Splits `src` by `f` into `w` byte planes, emitting the first `raw_n` verbatim as `RAW` and
/// compressing the remaining `w - raw_n` planes through [`pack`].
#[inline(always)]
pub(super) fn split_pack_plane<U: UInt>(
  src: &[U],
  w: usize,
  raw_n: usize,
  f: impl Fn(U) -> U,
  dst_buf: PlaneOut<'_>,
) {
  let PlaneOut {
    plane: plane_buf,
    out,
    esc: esc_buf,
  } = dst_buf;
  let n = src.len();
  let pack_n = w - raw_n;
  let raw_len = raw_n * (1 + n);
  let out_start = out.len();
  if raw_n != 0 {
    out.reserve(raw_len);
  }
  plane_buf.clear();
  plane_buf.reserve(pack_n * n);
  {
    let mut out_spare = &mut out.spare_capacity_mut()[..raw_len];
    let mut buf_spare = &mut plane_buf.spare_capacity_mut()[..pack_n * n];
    let mut dst: [&mut [MaybeUninit<u8>]; 16] = Default::default();
    for d in &mut dst[..raw_n] {
      let (slot, rest) = out_spare.split_at_mut(1 + n);
      out_spare = rest;
      slot[0].write(RAW);
      *d = &mut slot[1..];
    }
    for d in &mut dst[raw_n..w] {
      let (slot, rest) = buf_spare.split_at_mut(n);
      buf_spare = rest;
      *d = slot;
    }
    simd::split_plane_li(src, f, &mut dst[..w]);
  }
  // SAFETY: `split_plane_li` initialized `raw_n` raw planes in `out` and `pack_n` planes in `plane_buf`.
  unsafe {
    if raw_n != 0 {
      out.set_len(out_start + raw_len);
    }
    plane_buf.set_len(pack_n * n);
  }
  for p in plane_buf.chunks_exact(n) {
    pack(p, out, esc_buf);
  }
}

/// Packs a byte column whose exact `[min, max]` range is already known.
pub(crate) fn pack_with_range(
  src: &[u8],
  lo: u8,
  hi: u8,
  out: &mut Vec<u8>,
  esc_buf: &mut Vec<u8>,
) {
  let n = src.len();
  if n < SMALL {
    out.extend_from_slice(src);
    return;
  }
  match hi - lo {
    0 => out.extend_from_slice(&[CONST, lo]),
    1 => {
      if !try_sparse(src, 2 + n.div_ceil(8), out) {
        bit1(src, lo, out);
      }
    }
    2..=3 => {
      if !try_sparse(src, 2 + n.div_ceil(4), out) {
        bit2(src, lo, out);
      }
    }
    4..=15 => {
      if !try_sparse(src, 2 + n.div_ceil(2), out) {
        bit4(src, lo, out);
      }
    }
    _ => pack_pfor_or_raw(src, out, esc_buf),
  }
}

#[inline(always)]
fn pack1_word(x: u64) -> u8 {
  (x.wrapping_mul(PACK1_MUL) >> 56) as u8
}

/// Packs a `0 / 1` boolean column in one pass without a prior `minmax` scan.
pub(crate) fn pack_bool(src: &[u8], out: &mut Vec<u8>) {
  let n = src.len();
  if n < SMALL {
    out.extend_from_slice(src);
    return;
  }
  let mark = out.len();
  out.push(BIT1);
  out.push(0);
  let len = n.div_ceil(8);
  out.reserve(len);
  let spare = &mut out.spare_capacity_mut()[..len];
  let (chunk_li, tail) = src.as_chunks::<8>();
  let mut or_acc = 0u64;
  let mut and_acc = LO;
  for (c, d) in chunk_li.iter().zip(&mut spare[..chunk_li.len()]) {
    let x = u64::from_le_bytes(*c);
    or_acc |= x;
    and_acc &= x;
    d.write(pack1_word(x));
  }
  let mut or_tail = 0u8;
  let mut and_tail = 1u8;
  if !tail.is_empty() {
    let mut t = [0u8; 8];
    for (dst_b, &b) in t.iter_mut().zip(tail) {
      *dst_b = b;
      or_tail |= b;
      and_tail &= b;
    }
    let x = u64::from_le_bytes(t);
    spare[chunk_li.len()].write(pack1_word(x));
  }
  if or_acc == 0 && or_tail == 0 {
    out.truncate(mark);
    out.extend_from_slice(&[CONST, 0]);
  } else if and_acc == LO && and_tail == 1 {
    out.truncate(mark);
    out.extend_from_slice(&[CONST, 1]);
  } else {
    // SAFETY: all `len` bytes of `spare` were initialized above.
    unsafe { out.set_len(out.len() + len) };
    if n >= 24 {
      let ones_cnt = count_packed_bit(&out[mark + 2..]);
      let (dom, out_cnt) = if ones_cnt * 2 <= n {
        (0u8, ones_cnt)
      } else {
        (1u8, n - ones_cnt)
      };
      let bit1_len = 2 + len;
      if out_cnt > 0 && 3 + out_cnt * 2 < bit1_len {
        let mut sparse_len = 2 + varint_len(out_cnt as u64) + out_cnt;
        let mut prev = 0usize;
        for (i, &b) in src.iter().enumerate() {
          if b != dom {
            sparse_len += varint_len((i - prev) as u64);
            prev = i + 1;
            if sparse_len >= bit1_len {
              break;
            }
          }
        }
        if sparse_len < bit1_len {
          out.truncate(mark);
          write_sparse(src, dom, out_cnt, out);
        }
      }
    }
  }
}

#[inline(always)]
fn count_packed_bit(packed: &[u8]) -> usize {
  // The padding bits were validated as zero by packed_read.
  let (chunk_li, tail) = packed.as_chunks::<8>();
  let mut one_n = 0usize;
  for c in chunk_li {
    one_n += u64::from_le_bytes(*c).count_ones() as usize;
  }
  for &b in tail {
    one_n += b.count_ones() as usize;
  }
  one_n
}

#[inline(always)]
fn gather2(mut x: u64) -> u64 {
  x = (x | x >> 6) & 0x000F_000F_000F_000F;
  x = (x | x >> 12) & 0x0000_00FF_0000_00FF;
  (x | x >> 24) & 0xFFFF
}

fn bit1(src: &[u8], base: u8, out: &mut Vec<u8>) {
  out.push(BIT1);
  out.push(base);
  let len = src.len().div_ceil(8);
  out.reserve(len);
  let spare = &mut out.spare_capacity_mut()[..len];
  let sub = u64::from(base) * LO;
  let (chunk_li, tail) = src.as_chunks::<8>();
  for (c, d) in chunk_li.iter().zip(&mut spare[..chunk_li.len()]) {
    d.write(pack1_word(u64::from_le_bytes(*c) - sub));
  }
  if !tail.is_empty() {
    let mut t = [base; 8];
    t[..tail.len()].copy_from_slice(tail);
    spare[chunk_li.len()].write(pack1_word(u64::from_le_bytes(t) - sub));
  }
  // SAFETY: all `len` bytes were initialized above.
  unsafe { out.set_len(out.len() + len) };
}

fn bit2(src: &[u8], base: u8, out: &mut Vec<u8>) {
  out.push(BIT2);
  out.push(base);
  let len = src.len().div_ceil(4);
  out.reserve(len);
  let spare = &mut out.spare_capacity_mut()[..len];
  let sub = u64::from(base) * LO;
  let (chunk_li, tail) = src.as_chunks::<8>();
  for (c, d) in chunk_li.iter().zip(spare.as_chunks_mut::<2>().0) {
    let x = gather2(u64::from_le_bytes(*c) - sub).to_le_bytes();
    d[0].write(x[0]);
    d[1].write(x[1]);
  }
  if !tail.is_empty() {
    let mut t = [base; 8];
    t[..tail.len()].copy_from_slice(tail);
    let x = gather2(u64::from_le_bytes(t) - sub).to_le_bytes();
    let rem = tail.len().div_ceil(4);
    for (d, &v) in spare[chunk_li.len() * 2..].iter_mut().zip(&x[..rem]) {
      d.write(v);
    }
  }
  // SAFETY: all `len` bytes were initialized above.
  unsafe { out.set_len(out.len() + len) };
}

fn bit4(src: &[u8], base: u8, out: &mut Vec<u8>) {
  out.push(BIT4);
  out.push(base);
  let len = src.len().div_ceil(2);
  out.reserve(len);
  let spare = &mut out.spare_capacity_mut()[..len];
  let pair_n = src.len() / 2;
  simd::pack_nibble(&src[..2 * pair_n], base, &mut spare[..pair_n]);
  if src.len() & 1 == 1 {
    spare[pair_n].write(src[src.len() - 1].wrapping_sub(base));
  }
  // SAFETY: all `len` bytes were initialized above.
  unsafe { out.set_len(out.len() + len) };
}

fn pfor_quick_reject(head: &[u8]) -> bool {
  let c = head[0];
  let near = head
    .iter()
    .filter(|&&b| b.wrapping_sub(c).wrapping_add(ESC) < 2 * ESC)
    .count();
  near * 2 < head.len()
}

/// Whether a byte plane of length `>= 64` starting with `head` will be emitted as `RAW`.
pub(crate) fn is_raw_head(head: &[u8; PROBE]) -> bool {
  let (h_lo, h_hi) = simd::minmax(head);
  h_hi - h_lo > 15 && pfor_quick_reject(head)
}

/// Best 15-value cyclic window `(base, coverage)` over a histogram.
fn window(hist: &[u32; 256]) -> (u8, u32) {
  let mut sum: u32 = hist[..15].iter().sum();
  let (mut best, mut base) = (sum, 0u8);
  for b in 1..256usize {
    sum = sum + hist[(b + 14) & 255] - hist[b - 1];
    if sum > best {
      best = sum;
      base = b as u8;
    }
  }
  (base, best)
}

/// Writes a PFOR column if it beats raw; returns `false` (writing nothing) otherwise.
fn pfor(src: &[u8], out: &mut Vec<u8>, esc_buf: &mut Vec<u8>) -> bool {
  let n = src.len();
  // Quick reject: few of the first values cluster near the first one.
  let head = &src[..n.min(PROBE)];
  if pfor_quick_reject(head) {
    return false;
  }
  let sample = &src[..n.min(SAMPLE)];
  let mut hist = [0u32; 256];
  sample.iter().for_each(|&b| hist[b as usize] += 1);
  let (base, cov) = window(&hist);
  let m = sample.len();
  // PFOR targets rare outliers: give up above 1/16 escapes.
  if (m - cov as usize) * 16 > m {
    return false;
  }
  let mark = out.len();
  let code_len = n.div_ceil(2);
  out.push(PFOR);
  out.push(base);
  out.reserve(code_len);
  esc_buf.clear();
  let pair_n = n / 2;
  {
    let spare = &mut out.spare_capacity_mut()[..code_len];
    simd::pack_pfor(&src[..2 * pair_n], base, &mut spare[..pair_n], esc_buf);
    if n & 1 == 1 {
      let orig = src[n - 1];
      let mut d = orig.wrapping_sub(base);
      if d >= ESC {
        esc_buf.push(orig);
        d = ESC;
      }
      spare[pair_n].write(d);
    }
  }
  // SAFETY: `code_len` bytes initialized above.
  unsafe { out.set_len(out.len() + code_len) };
  varint_put(out, esc_buf.len() as u64);
  out.extend_from_slice(esc_buf);
  // RAW occupies one mode byte plus n payload bytes.
  if out.len() - mark > n {
    out.truncate(mark);
    return false;
  }
  true
}
