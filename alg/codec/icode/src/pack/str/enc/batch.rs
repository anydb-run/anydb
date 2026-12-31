//! Batch iterator, slice-map, and raw-plane push paths for [`StrEnc`].

use super::{
  EncState, MIX, SHIFT_LONG, SLOT_INIT, StrEnc, any_hash, hash48_raw, idx16, idx16_64, len_tag,
  read_u64_le, tag48,
};
use crate::{
  coder::{BATCH, Encoder},
  fast::{copy_small_unaligned, load_u64_le, load_u128_le},
};

impl StrEnc {
  #[inline(never)]
  pub(super) fn push_const_iter<'v>(&mut self, iter: &mut impl Iterator<Item = &'v str>) -> bool {
    let clen = self.const_buf.len();
    let mut cnt = self.const_count;
    if clen == 0 {
      for s in iter.by_ref() {
        if s.is_empty() {
          cnt += 1;
        } else {
          self.const_count = cnt;
          self.const_to_dict(s.as_bytes());
          return false;
        }
      }
    } else if clen == 1 {
      let c0 = self.const_buf[0];
      for s in iter.by_ref() {
        let b = s.as_bytes();
        if b.len() == 1 && b[0] == c0 {
          cnt += 1;
        } else {
          self.const_count = cnt;
          self.const_to_dict(b);
          return false;
        }
      }
    } else if clen <= 8 {
      let ckey = self.const_key.0;
      for s in iter.by_ref() {
        let b = s.as_bytes();
        // SAFETY: `b` has `clen` readable bytes when `b.len() == clen`.
        if b.len() == clen && unsafe { load_u64_le(b.as_ptr(), clen) } == ckey {
          cnt += 1;
        } else {
          self.const_count = cnt;
          self.const_to_dict(b);
          return false;
        }
      }
    } else if clen <= 16 {
      let ckey = self.const_key;
      for s in iter.by_ref() {
        let b = s.as_bytes();
        // SAFETY: `b` has `clen` readable bytes when `b.len() == clen`.
        if b.len() == clen && unsafe { load_u128_le(b.as_ptr(), clen) } == ckey {
          cnt += 1;
        } else {
          self.const_count = cnt;
          self.const_to_dict(b);
          return false;
        }
      }
    } else {
      for s in iter.by_ref() {
        let b = s.as_bytes();
        if b == self.const_buf.as_slice() {
          cnt += 1;
        } else {
          self.const_count = cnt;
          self.const_to_dict(b);
          return false;
        }
      }
    }
    self.const_count = cnt;
    true
  }

  #[cold]
  #[inline(never)]
  fn dict8_miss(&mut self, first: &str, second: Option<&str>, fixed_64: bool) -> bool {
    self.dict8_push(first.as_bytes());
    if let Some(s1) = second {
      self.push(s1);
    }
    self.state == EncState::Dict8 && (self.dict.mask == SLOT_INIT - 1) == fixed_64
  }

  #[inline(always)]
  fn push_dict8_loop<'v, const FIXED_64: bool>(
    &mut self,
    iter: &mut impl Iterator<Item = &'v str>,
  ) -> bool {
    loop {
      let mul = self.dict.hash_mul;
      let mask = self.dict.mask;
      let slot_li = self.dict.slot16.as_ptr();
      let mut idx_dst = self.idx.end_ptr();
      let miss = loop {
        let Some(s0) = iter.next() else {
          break None;
        };
        let Some(s1) = iter.next() else {
          let b0 = s0.as_bytes();
          let n0 = b0.len();
          if n0 > 8 {
            break Some((s0, None));
          }
          // SAFETY: the slice contains at most 8 bytes and `slot_li` matches `mask`.
          let (m0, id0) = unsafe { Self::probe1_dict8::<FIXED_64>(b0, mul, mask, slot_li) };
          if m0 == 0 {
            // SAFETY: caller reserved `idx` capacity.
            unsafe {
              idx_dst.write(id0);
              idx_dst = idx_dst.add(1);
            }
            break None;
          }
          break Some((s0, None));
        };
        let b0 = s0.as_bytes();
        let b1 = s1.as_bytes();
        if b0.len() > 8 || b1.len() > 8 {
          break Some((s0, Some(s1)));
        }
        // SAFETY: both slices have at most 8 bytes and `slot_li` matches `mask`.
        let ((m0, id0), (m1, id1)) = unsafe {
          (
            Self::probe1_dict8::<FIXED_64>(b0, mul, mask, slot_li),
            Self::probe1_dict8::<FIXED_64>(b1, mul, mask, slot_li),
          )
        };
        if (m0 | m1) == 0 {
          // SAFETY: caller reserved `idx` capacity for both items.
          unsafe {
            idx_dst.write(id0);
            idx_dst.add(1).write(id1);
            idx_dst = idx_dst.add(2);
          }
        } else {
          break Some((s0, Some(s1)));
        }
      };
      // SAFETY: wrote valid indices up to `idx_dst`.
      unsafe { self.idx.set_end_ptr(idx_dst) };
      let Some((s0, s1)) = miss else {
        return true;
      };
      if !self.dict8_miss(s0, s1, FIXED_64) {
        return false;
      }
    }
  }

  #[inline(never)]
  pub(super) fn push_dict8_iter<'v>(&mut self, iter: &mut impl Iterator<Item = &'v str>) -> bool {
    if self.dict.mask == SLOT_INIT - 1 {
      self.push_dict8_loop::<true>(iter)
    } else {
      self.push_dict8_loop::<false>(iter)
    }
  }

  #[cold]
  #[inline(never)]
  fn dict16_miss(&mut self, first: &str, fixed_64: bool) -> bool {
    self.dict16_push(first.as_bytes());
    self.state == EncState::Dict16 && (self.dict.mask == SLOT_INIT - 1) == fixed_64
  }

  #[inline(always)]
  fn push_dict16_loop<'v, const FIXED_64: bool>(
    &mut self,
    iter: &mut impl Iterator<Item = &'v str>,
  ) -> bool {
    loop {
      let mul = self.dict.hash_mul;
      let mask = self.dict.mask;
      let slot_li = self.dict.slot32.as_ptr();
      let mut idx_dst = self.idx.end_ptr();
      let miss = loop {
        let Some(s) = iter.next() else {
          break None;
        };
        let b = s.as_bytes();
        let n = b.len();
        if n > 16 {
          break Some(s);
        }
        // SAFETY: the slice contains at most 16 bytes.
        let (lo, hi) = unsafe { load_u128_le(b.as_ptr(), n) };
        let p = if FIXED_64 {
          idx16_64(lo, hi, mul)
        } else {
          idx16(lo, hi, mul, mask)
        };
        // SAFETY: `p <= mask < slot32.len()`.
        let e = unsafe { &*slot_li.add(p) };
        if ((e.lo ^ lo) | (e.hi ^ hi) | u64::from((e.meta as u32) ^ ((n as u32) + 1))) == 0 {
          // SAFETY: caller reserved `idx` capacity.
          unsafe {
            idx_dst.write((e.meta >> 32) as u8);
            idx_dst = idx_dst.add(1);
          }
        } else {
          break Some(s);
        }
      };
      // SAFETY: wrote valid indices up to `idx_dst`.
      unsafe { self.idx.set_end_ptr(idx_dst) };
      let Some(s) = miss else {
        return true;
      };
      if !self.dict16_miss(s, FIXED_64) {
        return false;
      }
    }
  }

  #[inline(never)]
  pub(super) fn push_dict16_iter<'v>(&mut self, iter: &mut impl Iterator<Item = &'v str>) -> bool {
    if self.dict.mask == SLOT_INIT - 1 {
      self.push_dict16_loop::<true>(iter)
    } else {
      self.push_dict16_loop::<false>(iter)
    }
  }

  #[inline(always)]
  fn encode_slice_chunked<'v, U: 'v>(&mut self, v: &'v [U], f: impl Fn(&'v U) -> &'v str + Copy) {
    if !v.is_empty() {
      if v.len() <= BATCH {
        self.encode_iter(v.iter().map(f));
      } else {
        v.chunks(BATCH)
          .for_each(|c| self.encode_iter(c.iter().map(f)));
      }
    }
  }

  #[inline(never)]
  fn push_dict_short_slice_map<'v, const MAX_B: usize, U: 'v>(
    &mut self,
    mut it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v str + Copy,
  ) {
    let target = if MAX_B == 8 {
      EncState::Dict8
    } else {
      EncState::Dict16
    };
    let mut mul = self.dict.hash_mul;
    let mut mask = self.dict.mask;
    let mut slot8 = self.dict.slot16.as_ptr();
    let mut slot16 = self.dict.slot32.as_ptr();
    let mut idx_dst = self.idx.end_ptr();
    while let Some(slice) = it.next() {
      let mut s_it = slice.iter();
      while let Some(item) = s_it.next() {
        let b = f(item).as_bytes();
        let n = b.len();
        if n <= MAX_B {
          if MAX_B == 8 {
            // SAFETY: `n <= 8` and `slot8` matches `mask`.
            let (m, id) = unsafe { Self::probe1_dict8::<false>(b, mul, mask, slot8) };
            if m == 0 {
              // SAFETY: caller reserved `idx` capacity.
              unsafe {
                idx_dst.write(id);
                idx_dst = idx_dst.add(1);
              }
              continue;
            }
          } else {
            // SAFETY: the slice contains at most 16 bytes.
            let (lo, hi) = unsafe { load_u128_le(b.as_ptr(), n) };
            let p = idx16(lo, hi, mul, mask);
            // SAFETY: `p <= mask < slot32.len()`.
            let e = unsafe { &*slot16.add(p) };
            if ((e.lo ^ lo) | (e.hi ^ hi) | u64::from((e.meta as u32) ^ ((n as u32) + 1))) == 0 {
              // SAFETY: caller reserved `idx` capacity.
              unsafe {
                idx_dst.write((e.meta >> 32) as u8);
                idx_dst = idx_dst.add(1);
              }
              continue;
            }
          }
        }
        // SAFETY: wrote valid indices up to `idx_dst`.
        unsafe { self.idx.set_end_ptr(idx_dst) };
        if MAX_B == 8 {
          self.dict8_push(b);
        } else {
          self.dict16_push(b);
        }
        if self.state != target {
          self.encode_iter(s_it.map(f));
          self.encode_slice_map_str(it, f);
          return;
        }
        mul = self.dict.hash_mul;
        mask = self.dict.mask;
        slot8 = self.dict.slot16.as_ptr();
        slot16 = self.dict.slot32.as_ptr();
        idx_dst = self.idx.end_ptr();
      }
    }
    // SAFETY: wrote valid indices up to `idx_dst`.
    unsafe { self.idx.set_end_ptr(idx_dst) };
  }

  #[inline(always)]
  pub(super) fn encode_slice_map_str<'v, U: 'v>(
    &mut self,
    mut it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v str + Copy,
  ) {
    loop {
      match self.state {
        EncState::Dict8 => {
          self.push_dict_short_slice_map::<8, U>(it, f);
          return;
        }
        EncState::Dict16 => {
          self.push_dict_short_slice_map::<16, U>(it, f);
          return;
        }
        EncState::Empty | EncState::Const => {
          let Some(v) = it.next() else {
            return;
          };
          let prev = self.state;
          self.encode_slice_chunked(v, f);
          if self.state != prev && !matches!(self.state, EncState::Const | EncState::Raw) {
            let rem: usize = it.clone().map(<[U]>::len).sum();
            self.idx.reserve(rem);
          }
        }
        _ => {
          for v in it {
            self.encode_slice_chunked(v, f);
          }
          return;
        }
      }
    }
  }

  #[cold]
  #[inline(never)]
  fn probe_dict48(&self, b: &[u8], h: [u64; 3], expect: u32, p0: usize) -> Option<u8> {
    let mask = self.dict.mask;
    let slot_li = self.dict.slot8.as_ptr();
    let arena = self.dict.arena.as_ptr();
    let mut p = p0;
    loop {
      p = (p + 1) & mask;
      // SAFETY: `p <= mask < slot8.len()`.
      let s = unsafe { *slot_li.add(p) };
      // SAFETY: `p <= mask < slot8.len()` and `arena` covers recorded spans.
      if let Some(id) = unsafe { Self::slot48_hit(s, arena, b, expect, h) } {
        return Some(id);
      }
      if s == 0 {
        return None;
      }
    }
  }

  #[cold]
  #[inline(never)]
  fn dict48_miss(&mut self, first: &str, expected_mask: usize) -> bool {
    self.dict48_push(first.as_bytes())
      && self.state == EncState::Dict48
      && self.dict.mask == expected_mask
  }

  #[inline(always)]
  fn push_dict48_loop<'v, const SHIFT: u32>(
    &mut self,
    iter: &mut impl Iterator<Item = &'v str>,
  ) -> bool {
    let expected_mask = (1usize << (64 - SHIFT)) - 1;
    loop {
      let slot_li = self.dict.slot8.as_ptr();
      let arena = self.dict.arena.as_ptr();
      let mut idx_dst = self.idx.end_ptr();
      let miss = loop {
        let Some(s) = iter.next() else {
          break None;
        };
        let b = s.as_bytes();
        let n = b.len();
        if n.wrapping_sub(16) > 32 {
          break Some(s);
        }
        let p = b.as_ptr();
        // SAFETY: `16 <= n <= 48`.
        let (h0, h1, h2) = unsafe {
          (
            read_u64_le(p),
            read_u64_le(p.add(8)),
            read_u64_le(p.add(n - 8)),
          )
        };
        let h = hash48_raw(h0, h1, h2, MIX);
        let p0 = (h >> SHIFT) as usize;
        let expect = tag48(h, n);
        // SAFETY: `p0 < (1 << (64 - SHIFT)) == slot8.len()` and `arena` covers recorded spans.
        let s0 = unsafe { *slot_li.add(p0) };
        let h_li = [h0, h1, h2];
        // SAFETY: `arena` holds valid spans for all recorded slots and `16 <= b.len() <= 48`.
        if let Some(id) = unsafe { Self::slot48_hit(s0, arena, b, expect, h_li) } {
          // SAFETY: caller reserved `idx` capacity.
          unsafe {
            idx_dst.write(id);
            idx_dst = idx_dst.add(1);
          }
          continue;
        }
        if s0 != 0 {
          let p1 = (p0 + 1) & expected_mask;
          // SAFETY: `p1 <= expected_mask < slot8.len()` and `arena` covers recorded spans.
          let s1 = unsafe { *slot_li.add(p1) };
          // SAFETY: `arena` holds valid spans for all recorded slots and `16 <= b.len() <= 48`.
          if let Some(id) = unsafe { Self::slot48_hit(s1, arena, b, expect, h_li) } {
            // SAFETY: caller reserved `idx` capacity.
            unsafe {
              idx_dst.write(id);
              idx_dst = idx_dst.add(1);
            }
            continue;
          }
          if s1 != 0
            && let Some(id) = self.probe_dict48(b, h_li, expect, p1)
          {
            // SAFETY: caller reserved `idx` capacity.
            unsafe {
              idx_dst.write(id);
              idx_dst = idx_dst.add(1);
            }
            continue;
          }
        }
        break Some(s);
      };
      // SAFETY: wrote valid indices up to `idx_dst`.
      unsafe { self.idx.set_end_ptr(idx_dst) };
      let Some(s) = miss else {
        return true;
      };
      if !self.dict48_miss(s, expected_mask) {
        return false;
      }
    }
  }

  #[inline(never)]
  pub(super) fn push_dict48_iter<'v>(&mut self, iter: &mut impl Iterator<Item = &'v str>) -> bool {
    match self.dict.mask {
      255 => self.push_dict48_loop::<56>(iter),
      511 => self.push_dict48_loop::<55>(iter),
      1023 => self.push_dict48_loop::<54>(iter),
      _ => self.push_dict48_loop::<53>(iter),
    }
  }

  #[inline(never)]
  pub(super) fn push_dict_long_iter<'v>(
    &mut self,
    iter: &mut impl Iterator<Item = &'v str>,
  ) -> bool {
    let mut mask = self.dict.mask;
    let mut slot_li = self.dict.slot_long.as_ptr();
    let mut arena = self.dict.arena.as_ptr();
    let mut idx_dst = self.idx.end_ptr();
    for s in iter.by_ref() {
      let b = s.as_bytes();
      let n = b.len();
      if n <= u32::MAX as usize {
        let h = any_hash(b);
        let expect_meta = (u32::from(len_tag(n)) + 1) << 8;
        let p0 = ((h >> SHIFT_LONG) as usize) & mask;
        // SAFETY: `p0 <= mask < slot_long.len()`.
        let e0 = unsafe { &*slot_li.add(p0) };
        if self.slot_long_eq(e0, arena, b, h, expect_meta) {
          // SAFETY: caller called `reserve(batch_len)`.
          unsafe {
            idx_dst.write(e0.meta as u8);
            idx_dst = idx_dst.add(1);
          }
          continue;
        }
        if e0.meta != 0 {
          let p1 = (p0 + 1) & mask;
          // SAFETY: `p1 <= mask < slot_long.len()`.
          let e1 = unsafe { &*slot_li.add(p1) };
          if self.slot_long_eq(e1, arena, b, h, expect_meta) {
            // SAFETY: caller called `reserve(batch_len)`.
            unsafe {
              idx_dst.write(e1.meta as u8);
              idx_dst = idx_dst.add(1);
            }
            continue;
          }
        }
      }
      // SAFETY: wrote indices up to `idx_dst`.
      unsafe { self.idx.set_end_ptr(idx_dst) };
      if !self.dict_long_push(b) {
        return false;
      }
      mask = self.dict.mask;
      slot_li = self.dict.slot_long.as_ptr();
      arena = self.dict.arena.as_ptr();
      idx_dst = self.idx.end_ptr();
    }
    // SAFETY: wrote indices up to `idx_dst`.
    unsafe { self.idx.set_end_ptr(idx_dst) };
    true
  }

  /// Single-pass raw string batching when strings fit in `W` bytes (`W <= 64`).
  #[inline(never)]
  fn push_raw_w<'v, const W: usize>(
    &mut self,
    mut iter: impl Iterator<Item = &'v str> + Clone,
    hi: usize,
  ) {
    const { assert!(matches!(W, 8 | 16 | 32 | 64)) };
    self.len_enc.reserve(hi);
    self.raw_buf.reserve(hi * W);
    let mut lp = self.len_enc.small_end_ptr();
    let mut dst = self.raw_buf.end_ptr();
    while let Some(s) = iter.next() {
      let n = s.len();
      if n <= W {
        // SAFETY: `lp` has `hi` bytes reserved (`W <= 64 < 255`); `dst` has `>= W` bytes left.
        unsafe {
          lp.write(n as u8);
          lp = lp.add(1);
          if n != 0 {
            copy_small_unaligned(s.as_ptr(), dst, n);
            dst = dst.add(n);
          }
        }
      } else {
        // SAFETY: flushed counts match initialized bytes and lengths.
        unsafe {
          self.len_enc.set_small_end_ptr(lp);
          self.raw_buf.set_end_ptr(dst);
        }
        if n <= 64 {
          let code = if n <= 16 {
            1
          } else if n <= 32 {
            2
          } else {
            3
          };
          self.raw_w = self.raw_w.max(code);
        }
        self.push_raw(s.as_bytes());
        self.push_raw_pass(iter);
        return;
      }
    }
    // SAFETY: `lp` and `dst` stay inside reserved capacity.
    unsafe {
      self.len_enc.set_small_end_ptr(lp);
      self.raw_buf.set_end_ptr(dst);
    }
  }

  #[inline(never)]
  fn push_raw_pass<'v>(&mut self, it: impl Iterator<Item = &'v str> + Clone) {
    let mut cnt = 0usize;
    let mut total = 0usize;
    for s in it.clone() {
      cnt += 1;
      total = total.saturating_add(s.len());
    }
    if cnt == 0 {
      return;
    }
    self.len_enc.reserve(cnt);
    self.raw_buf.reserve(total);
    let mut dst = self.raw_buf.end_ptr();
    for s in it {
      let n = s.len();
      self.len_enc.push(n);
      // SAFETY: `total` bytes reserved.
      unsafe {
        copy_small_unaligned(s.as_ptr(), dst, n);
        dst = dst.add(n);
      }
    }
    // SAFETY: `total` bytes initialized above.
    unsafe { self.raw_buf.set_end_ptr(dst) };
  }

  pub(super) fn push_raw_iter<'v>(&mut self, it: impl Iterator<Item = &'v str> + Clone) {
    if let (lo, Some(hi)) = it.size_hint()
      && lo == hi
    {
      if hi == 0 {
        return;
      }
      if hi <= 256 {
        match self.raw_w {
          0 => self.push_raw_w::<8>(it, hi),
          1 => self.push_raw_w::<16>(it, hi),
          2 => self.push_raw_w::<32>(it, hi),
          _ => self.push_raw_w::<64>(it, hi),
        }
        return;
      }
    }
    self.push_raw_pass(it);
  }
}
