//! Dictionary insertion, lookup, and single-value push helpers for [`StrEnc`].

use std::result;

use super::{
  DICT_MAX, EncState, SHIFT_LONG, SLOT_LONG_MAX, SLOT_MAX, SLOT48_MAX, Slot16B, Slot32B, SlotLong,
  StrEnc, any_hash, eq_16_48_hashed, eq_any, hash48_any, idx8, idx8_64, idx16, idx48_mask, len_tag,
  pack_slot48, tag48,
};
use crate::fast::{load_u64_le, load_u128_le};

impl StrEnc {
  #[inline(always)]
  pub(super) fn push_dict_entry(&mut self, b: &[u8]) -> Option<(u32, usize)> {
    let id = self.dict.span_li.len();
    if id == DICT_MAX
      || (self.idx.len() == 63 && id >= 62)
      || self
        .dict
        .arena
        .len()
        .checked_add(b.len())
        .is_none_or(|t| t > u32::MAX as usize)
    {
      self.dict_to_raw(b);
      return None;
    }
    let off = self.dict.arena.len() as u32;
    self.dict.arena.extend_from_slice(b);
    self.dict.span_li.push((off, b.len() as u32));
    self.push_idx(id as u8);
    Some((off, id))
  }

  #[cold]
  pub(super) fn insert_dict8(
    &mut self,
    b: &[u8],
    word: u64,
    p: usize,
    p0: usize,
    expect_lo: u32,
  ) -> bool {
    let Some((_, id)) = self.push_dict_entry(b) else {
      return false;
    };
    self.dict.slot16[p] = Slot16B {
      key: word,
      meta: (u64::from(id as u8) << 32) | u64::from(expect_lo),
    };
    self.dict.used_li.push(p as u16);
    if (id + 1) * 3 >= self.dict.cap() && self.dict.cap() < SLOT_MAX {
      let next_cap = (self.dict.cap() * 2).min(SLOT_MAX);
      if self.dict.rehash8_cap(next_cap) == Some(true) && self.dict.span_li.len() <= 16 {
        self.dict.tune_mul8();
      }
    } else if p != p0 && self.dict.span_li.len() <= 16 {
      self.dict.tune_mul8();
    }
    true
  }

  #[cold]
  pub(super) fn insert_dict16(
    &mut self,
    b: &[u8],
    (lo, hi): (u64, u64),
    p: usize,
    p0: usize,
  ) -> bool {
    let Some((_, id)) = self.push_dict_entry(b) else {
      return false;
    };
    self.dict.slot32[p] = Slot32B::new(lo, hi, b.len(), id as u8);
    self.dict.used_li.push(p as u16);
    if (id + 1) * 3 >= self.dict.cap() && self.dict.cap() < SLOT_MAX {
      let next_cap = (self.dict.cap() * 2).min(SLOT_MAX);
      if self.dict.rehash16_cap(next_cap) == Some(true) && self.dict.span_li.len() <= 16 {
        self.dict.tune_mul16();
      }
    } else if p != p0 && self.dict.span_li.len() <= 16 {
      self.dict.tune_mul16();
    }
    true
  }

  #[cold]
  pub(super) fn insert_dict48(&mut self, b: &[u8], h: u64, p: usize) -> bool {
    let Some((off, id)) = self.push_dict_entry(b) else {
      return false;
    };
    self.dict.slot8[p] = pack_slot48(h, off, b.len(), id as u8);
    self.dict.used_li.push(p as u16);
    if (id + 1) * 8 >= self.dict.cap() && self.dict.cap() < SLOT48_MAX {
      let next_cap = (self.dict.cap() * 2).min(SLOT48_MAX);
      // reason: best-effort table pre-expansion after entry is already stored in slot8
      let _ = self.dict.rehash48_cap(next_cap);
    }
    true
  }

  #[cold]
  pub(super) fn insert_dict_long(&mut self, b: &[u8], h: u64, p: usize, expect_meta: u32) -> bool {
    let Some((off, id)) = self.push_dict_entry(b) else {
      return false;
    };
    self.dict.slot_long[p] = SlotLong {
      key: h,
      off,
      meta: expect_meta | (id as u32),
    };
    self.dict.used_li.push(p as u16);
    if (id + 1) * 3 >= self.dict.cap() && self.dict.cap() < SLOT_LONG_MAX {
      let next_cap = (self.dict.cap() * 2).min(SLOT_LONG_MAX);
      // reason: best-effort table pre-expansion after entry is already stored in slot_long
      let _ = self.dict.rehash_long(next_cap);
    }
    true
  }

  #[inline(always)]
  pub(super) fn find_dict8(
    &self,
    word: u64,
    p0: usize,
    expect_lo: u32,
  ) -> result::Result<u8, usize> {
    let mask = self.dict.mask;
    let mut p = p0;
    loop {
      // SAFETY: `p <= mask < slot16.len()`.
      let e = unsafe { self.dict.slot16.get_unchecked(p) };
      if e.key == word && (e.meta as u32) == expect_lo {
        return Ok((e.meta >> 32) as u8);
      }
      if e.meta == 0 {
        return Err(p);
      }
      p = (p + 1) & mask;
    }
  }

  #[inline(always)]
  pub(super) fn find_dict16(
    &self,
    lo: u64,
    hi: u64,
    p0: usize,
    expect_lo: u32,
  ) -> result::Result<u8, usize> {
    let mask = self.dict.mask;
    let mut p = p0;
    loop {
      // SAFETY: `p <= mask < slot32.len()`.
      let e = unsafe { self.dict.slot32.get_unchecked(p) };
      if e.lo == lo && e.hi == hi && (e.meta as u32) == expect_lo {
        return Ok((e.meta >> 32) as u8);
      }
      if e.meta == 0 {
        return Err(p);
      }
      p = (p + 1) & mask;
    }
  }

  #[inline(always)]
  pub(super) fn find_dict48(&self, b: &[u8], h: u64, p0: usize) -> result::Result<u8, usize> {
    let n = b.len();
    let expect = tag48(h, n);
    let mask = self.dict.mask;
    let arena = self.dict.arena.as_ptr();
    let mut p = p0;
    loop {
      // SAFETY: `p <= mask < slot8.len()`.
      let s = unsafe { *self.dict.slot8.get_unchecked(p) };
      if (s as u32) == expect {
        let off = ((s >> 32) as u16) as usize;
        // SAFETY: `off..off + n` lies inside `arena` and `b` has length `n`.
        if unsafe { eq_any(arena.add(off), b.as_ptr(), n) } {
          return Ok((s >> 48) as u8);
        }
      }
      if s == 0 {
        return Err(p);
      }
      p = (p + 1) & mask;
    }
  }

  #[inline(always)]
  pub(super) fn slot_long_eq(
    &self,
    e: &SlotLong,
    arena: *const u8,
    b: &[u8],
    h: u64,
    expect_meta: u32,
  ) -> bool {
    let n = b.len();
    e.key == h && (e.meta & !0xFF) == expect_meta && {
      let id = e.meta as u8;
      // SAFETY: `id < span_li.len()` and `e.off..e.off + n` lies inside `arena`.
      let len_ok =
        n < 255 || unsafe { self.dict.span_li.get_unchecked(usize::from(id)).1 as usize == n };
      if len_ok {
        // SAFETY: `e.off..e.off + n` lies inside `arena` and `b` has length `n`.
        unsafe { eq_any(arena.add(e.off as usize), b.as_ptr(), n) }
      } else {
        false
      }
    }
  }

  /// # Safety
  /// `arena` must hold valid spans for all recorded slots and `b` must have `16 <= b.len() <= 48`.
  #[inline(always)]
  pub(super) unsafe fn slot48_hit(
    slot: u64,
    arena: *const u8,
    b: &[u8],
    expect: u32,
    h: [u64; 3],
  ) -> Option<u8> {
    if (slot as u32) == expect {
      let off = ((slot >> 32) as u16) as usize;
      // SAFETY: `off..off + b.len()` lies inside `arena` and `16 <= b.len() <= 48`.
      if unsafe { eq_16_48_hashed(arena.add(off), b.as_ptr(), b.len(), h[0], h[1], h[2]) } {
        return Some((slot >> 48) as u8);
      }
    }
    None
  }

  /// # Safety
  /// Caller must ensure `slot_li` has length `mask + 1` (or `64` when `FIXED_64`).
  #[inline(always)]
  pub(super) unsafe fn probe1_dict8<const FIXED_64: bool>(
    b: &[u8],
    mul: u64,
    mask: usize,
    slot_li: *const Slot16B,
  ) -> (u64, u8) {
    let n = b.len();
    // SAFETY: caller ensures `n <= 8`.
    let w = unsafe { load_u64_le(b.as_ptr(), n) };
    let p = if FIXED_64 {
      idx8_64(w, n, mul)
    } else {
      idx8(w, n, mul, mask)
    };
    // SAFETY: `p <= mask < slot16.len()`.
    let e = unsafe { &*slot_li.add(p) };
    let mismatch = (e.key ^ w) | u64::from((e.meta as u32) ^ ((n as u32) + 1));
    (mismatch, (e.meta >> 32) as u8)
  }

  #[inline(always)]
  pub(super) fn find_dict_long(
    &self,
    b: &[u8],
    h: u64,
    expect_meta: u32,
  ) -> result::Result<u8, usize> {
    let mask = self.dict.mask;
    let arena = self.dict.arena.as_ptr();
    let mut p = ((h >> SHIFT_LONG) as usize) & mask;
    loop {
      // SAFETY: `p <= mask < slot_long.len()`.
      let e = unsafe { self.dict.slot_long.get_unchecked(p) };
      if self.slot_long_eq(e, arena, b, h, expect_meta) {
        return Ok((e.meta & 0xFF) as u8);
      }
      if e.meta == 0 {
        return Err(p);
      }
      p = (p + 1) & mask;
    }
  }

  #[inline(never)]
  pub(super) fn dict8_push(&mut self, b: &[u8]) -> bool {
    let n = b.len();
    if n > 8 {
      self.promote_dict(b);
      return self.state != EncState::Raw;
    }
    // SAFETY: `b` has `n <= 8` readable bytes.
    let word = unsafe { load_u64_le(b.as_ptr(), n) };
    let p0 = idx8(word, n, self.dict.hash_mul, self.dict.mask);
    let expect_lo = (n as u32) + 1;
    match self.find_dict8(word, p0, expect_lo) {
      Ok(id) => {
        self.push_idx(id);
        true
      }
      Err(p) => self.insert_dict8(b, word, p, p0, expect_lo),
    }
  }

  #[inline(never)]
  pub(super) fn dict16_push(&mut self, b: &[u8]) -> bool {
    let n = b.len();
    if n > 16 {
      self.promote_dict(b);
      return self.state != EncState::Raw;
    }
    // SAFETY: `b` has `n <= 16` readable bytes.
    let (lo, hi) = unsafe { load_u128_le(b.as_ptr(), n) };
    let p0 = idx16(lo, hi, self.dict.hash_mul, self.dict.mask);
    let expect_lo = (n as u32) + 1;
    match self.find_dict16(lo, hi, p0, expect_lo) {
      Ok(id) => {
        self.push_idx(id);
        true
      }
      Err(p) => self.insert_dict16(b, (lo, hi), p, p0),
    }
  }

  #[inline(never)]
  pub(super) fn dict48_push(&mut self, b: &[u8]) -> bool {
    let n = b.len();
    if n > 48 {
      self.promote_dict(b);
      return self.state != EncState::Raw;
    }
    // SAFETY: `b` has `n <= 48` readable bytes.
    let h = unsafe { hash48_any(b.as_ptr(), n) };
    let p0 = idx48_mask(h, self.dict.mask);
    match self.find_dict48(b, h, p0) {
      Ok(id) => {
        self.push_idx(id);
        true
      }
      Err(p) => self.insert_dict48(b, h, p),
    }
  }

  #[inline(never)]
  pub(super) fn dict_long_push(&mut self, b: &[u8]) -> bool {
    let n = b.len();
    if n > u32::MAX as usize {
      self.dict_to_raw(b);
      return false;
    }
    let h = any_hash(b);
    let expect_meta = (u32::from(len_tag(n)) + 1) << 8;
    match self.find_dict_long(b, h, expect_meta) {
      Ok(id) => {
        self.push_idx(id);
        true
      }
      Err(p) => self.insert_dict_long(b, h, p, expect_meta),
    }
  }

  #[inline(always)]
  pub(super) fn push_raw(&mut self, b: &[u8]) {
    self.len_enc.reserve(1);
    self.len_enc.push(b.len());
    self.raw_buf.reserve(b.len());
    // SAFETY: capacity reserved.
    unsafe { self.raw_buf.extend_copy(b) };
  }

  #[inline]
  pub(crate) fn push(&mut self, s: &str) {
    let b = s.as_bytes();
    match self.state {
      EncState::Empty => self.init_const(b),
      EncState::Const => {
        if self.eq_const(b) {
          self.const_count += 1;
        } else {
          self.const_to_dict(b);
        }
      }
      EncState::Dict8 => {
        self.dict8_push(b);
      }
      EncState::Dict16 => {
        self.dict16_push(b);
      }
      EncState::Dict48 => {
        self.dict48_push(b);
      }
      EncState::DictLong => {
        self.dict_long_push(b);
      }
      EncState::Raw => self.push_raw(b),
    }
  }
}
