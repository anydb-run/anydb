//! String column encoder.

mod batch;
mod dict;

use std::{borrow::Cow, str::from_utf8_unchecked};

use super::{
  DICT, DICT_MAX, EncState, MIX, RAW, SHIFT_LONG, SLOT_INIT, SLOT_LONG_MAX, SLOT_MAX, SLOT48_INIT,
  SLOT48_MAX, Slot16B, Slot32B, SlotLong, any_hash, dict::SmallDict, eq_16_48_hashed, eq_any,
  hash48_any, hash48_raw, idx8, idx8_64, idx16, idx16_64, idx48_mask, len_tag, pack_slot48,
  read_u64_le, tag48,
};
use crate::{
  coder::{Encoder, Out},
  fast::{FastVec, copy_small_unaligned, load_u64_le, load_u128_le},
  pack::{byte, len::LenEnc},
};

#[derive(Default)]
pub struct StrEnc {
  state: EncState,
  raw_w: u8,
  const_count: usize,
  const_key: (u64, u64),
  const_buf: Vec<u8>,
  dict: SmallDict,
  idx: FastVec<u8>,
  len_enc: LenEnc,
  raw_buf: FastVec<u8>,
}

fn dict_raw_byte_n(idx: &[u8], span_li: &[(u32, u32)]) -> Option<usize> {
  let mut total = 0usize;
  for &id in idx {
    // SAFETY: every `id < span_li.len()`.
    let len = unsafe { span_li.get_unchecked(usize::from(id)).1 as usize };
    total = total.checked_add(len)?;
  }
  Some(total)
}

/// Writes dictionary entry lengths to `len_enc` and concatenates entry bytes into `dst`.
///
/// # Safety
/// `dst` must be writable for all bytes referenced by `idx`.
unsafe fn write_dict_raw(
  idx: &[u8],
  dict: &SmallDict,
  len_enc: &mut LenEnc,
  mut dst: *mut u8,
) -> *mut u8 {
  let arena = dict.arena.as_ptr();
  for &id in idx {
    // SAFETY: every `id < span_li.len()` and `off..off + l` lies inside `arena`.
    unsafe {
      let &(off, len) = dict.span_li.get_unchecked(usize::from(id));
      let l = len as usize;
      len_enc.push(l);
      copy_small_unaligned(arena.add(off as usize), dst, l);
      dst = dst.add(l);
    }
  }
  dst
}

impl StrEnc {
  #[inline(always)]
  pub(super) fn eq_const(&self, b: &[u8]) -> bool {
    let clen = self.const_buf.len();
    if clen <= 8 {
      // SAFETY: `b` has `clen` readable bytes when `b.len() == clen`.
      b.len() == clen && unsafe { load_u64_le(b.as_ptr(), clen) } == self.const_key.0
    } else if clen <= 16 {
      // SAFETY: `b` has `clen` readable bytes when `b.len() == clen`.
      b.len() == clen && unsafe { load_u128_le(b.as_ptr(), clen) } == self.const_key
    } else {
      b == self.const_buf.as_slice()
    }
  }

  #[cold]
  pub(super) fn init_const(&mut self, b: &[u8]) {
    self.const_buf.clear();
    self.const_buf.extend_from_slice(b);
    if b.len() <= 16 {
      // SAFETY: `b` has `b.len() <= 16` readable bytes.
      self.const_key = unsafe { load_u128_le(b.as_ptr(), b.len()) };
    }
    self.const_count = 1;
    self.state = EncState::Const;
  }

  #[cold]
  pub(super) fn const_to_dict(&mut self, b: &[u8]) {
    let clen = self.const_buf.len();
    if clen > u32::MAX as usize || b.len() > u32::MAX as usize {
      self.const_to_raw(b);
      return;
    }
    let max_len = clen.max(b.len());
    self.idx.clear();
    self.idx.reserve(self.const_count + 1);
    let spare = self.idx.end_ptr();
    // SAFETY: `self.const_count + 1` bytes reserved.
    unsafe {
      spare.write_bytes(0, self.const_count);
      self.idx.set_end_ptr(spare.add(self.const_count));
    }
    let target = if max_len <= 8 {
      EncState::Dict8
    } else if max_len <= 16 {
      EncState::Dict16
    } else if max_len <= 48 {
      EncState::Dict48
    } else {
      EncState::DictLong
    };
    self.dict.reset(target);
    self.dict.arena.extend_from_slice(&self.const_buf);
    self.dict.span_li.push((0, clen as u32));
    let p = match target {
      EncState::Dict8 => {
        let word = self.const_key.0;
        let p = idx8(word, clen, self.dict.hash_mul, self.dict.mask);
        self.dict.slot16[p] = Slot16B::new(word, clen, 0);
        p
      }
      EncState::Dict16 => {
        let (lo, hi) = self.const_key;
        let p = idx16(lo, hi, self.dict.hash_mul, self.dict.mask);
        self.dict.slot32[p] = Slot32B::new(lo, hi, clen, 0);
        p
      }
      EncState::Dict48 => {
        // SAFETY: `clen <= 48` fits inside `arena`.
        let h = unsafe { hash48_any(self.dict.arena.as_ptr(), clen) };
        let p = idx48_mask(h, self.dict.mask);
        self.dict.slot8[p] = pack_slot48(h, 0, clen, 0);
        p
      }
      _ => {
        let h = any_hash(&self.const_buf);
        let p = ((h >> SHIFT_LONG) as usize) & self.dict.mask;
        self.dict.slot_long[p] = SlotLong::new(h, 0, clen, 0);
        p
      }
    };
    self.dict.used_li.push(p as u16);
    self.state = target;
    self.push(
      // SAFETY: caller came from `&str`.
      unsafe { from_utf8_unchecked(b) },
    );
  }

  #[cold]
  pub(super) fn const_to_raw(&mut self, b: &[u8]) {
    let n = self.const_count;
    let clen = self.const_buf.len();
    self.len_enc.reserve(n.saturating_add(1));
    for _ in 0..n {
      self.len_enc.push(clen);
    }
    self.len_enc.push(b.len());
    self.raw_buf.clear();
    if let Some(total) = n.checked_mul(clen).and_then(|v| v.checked_add(b.len())) {
      self.raw_buf.reserve(total);
      for _ in 0..n {
        // SAFETY: `total` covers all `n` copies plus `b`.
        unsafe { self.raw_buf.extend_copy(&self.const_buf) };
      }
      // SAFETY: `b.len()` bytes remain in reserved `total`.
      unsafe { self.raw_buf.extend_copy(b) };
    } else {
      for _ in 0..n {
        self.raw_buf.reserve(clen);
        // SAFETY: `clen` reserved above.
        unsafe { self.raw_buf.extend_copy(&self.const_buf) };
      }
      self.raw_buf.reserve(b.len());
      // SAFETY: `b.len()` reserved above.
      unsafe { self.raw_buf.extend_copy(b) };
    }
    self.raw_w = 0;
    self.state = EncState::Raw;
  }

  #[cold]
  pub(super) fn dict_to_raw(&mut self, b: &[u8]) {
    let n = self.idx.len();
    self.len_enc.reserve(n + 1);
    self.raw_buf.clear();
    if let Some(raw_byte_n) =
      dict_raw_byte_n(self.idx.as_slice(), &self.dict.span_li).and_then(|v| v.checked_add(b.len()))
    {
      self.raw_buf.reserve(raw_byte_n);
      // SAFETY: `raw_byte_n` reserved in `self.raw_buf`.
      let dst = unsafe {
        write_dict_raw(
          self.idx.as_slice(),
          &self.dict,
          &mut self.len_enc,
          self.raw_buf.end_ptr(),
        )
      };
      self.len_enc.push(b.len());
      // SAFETY: `b.len()` reserved past the dictionary payload.
      unsafe {
        copy_small_unaligned(b.as_ptr(), dst, b.len());
        self.raw_buf.set_end_ptr(dst.add(b.len()));
      }
    } else {
      for &id in self.idx.as_slice() {
        // SAFETY: every `id < span_li.len()` and `off..off + l` lies inside `arena`.
        let (off, len) = unsafe { *self.dict.span_li.get_unchecked(usize::from(id)) };
        let l = len as usize;
        self.len_enc.push(l);
        self.raw_buf.reserve(l);
        // SAFETY: `l` bytes reserved above.
        unsafe {
          self
            .raw_buf
            .extend_copy(&self.dict.arena[off as usize..off as usize + l]);
        }
      }
      self.len_enc.push(b.len());
      self.raw_buf.reserve(b.len());
      // SAFETY: `b.len()` bytes reserved above.
      unsafe { self.raw_buf.extend_copy(b) };
    }
    self.clear_dict();
    self.raw_w = match self.state {
      EncState::Dict8 => 0,
      EncState::Dict16 => 1,
      EncState::Dict48 => 2,
      _ => 3,
    };
    self.state = EncState::Raw;
  }

  #[inline(always)]
  pub(super) fn push_idx(&mut self, id: u8) {
    self.idx.reserve(1);
    // SAFETY: 1 byte reserved above.
    unsafe { self.idx.push(id) };
  }

  pub(super) fn clear_dict(&mut self) {
    self.idx.clear();
    self.dict.clear_used();
    self.dict.arena.clear();
    self.dict.span_li.clear();
  }

  #[cold]
  pub(super) fn promote_dict(&mut self, b: &[u8]) {
    let n = b.len();
    if n > u32::MAX as usize {
      self.dict_to_raw(b);
      return;
    }
    let cur_len = self.dict.span_li.len();
    if n <= 16 {
      let cap = (cur_len * 3).next_power_of_two().clamp(SLOT_INIT, SLOT_MAX);
      self.dict.hash_mul = MIX;
      let Some(collided) = self.dict.rehash16_cap(cap) else {
        self.dict_to_raw(b);
        return;
      };
      if collided && cur_len <= 16 {
        self.dict.tune_mul16();
      }
      self.state = EncState::Dict16;
      self.dict16_push(b);
    } else if n <= 48 {
      let cap = (cur_len * 3)
        .next_power_of_two()
        .clamp(SLOT48_INIT, SLOT48_MAX);
      if self.dict.rehash48_cap(cap).is_none() {
        self.dict_to_raw(b);
        return;
      }
      self.state = EncState::Dict48;
      self.dict48_push(b);
    } else {
      let cap = (cur_len * 3)
        .next_power_of_two()
        .clamp(SLOT_INIT, SLOT_LONG_MAX);
      if self.dict.rehash_long(cap).is_none() {
        self.dict_to_raw(b);
        return;
      }
      self.state = EncState::DictLong;
      self.dict_long_push(b);
    }
  }
}

impl Encoder<str> for StrEnc {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    match self.state {
      EncState::Const => self.idx.reserve(self.const_count.saturating_add(n)),
      EncState::Raw => {}
      _ => self.idx.reserve(n),
    }
  }

  #[inline(always)]
  fn encode(&mut self, v: &str) {
    self.push(v);
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, mut iter: impl Iterator<Item = &'v str> + Clone)
  where
    str: 'v,
  {
    loop {
      let done = match self.state {
        EncState::Raw => {
          self.push_raw_iter(iter);
          return;
        }
        EncState::Dict8 => self.push_dict8_iter(&mut iter),
        EncState::Dict16 => self.push_dict16_iter(&mut iter),
        EncState::Dict48 => self.push_dict48_iter(&mut iter),
        EncState::DictLong => self.push_dict_long_iter(&mut iter),
        EncState::Const => {
          if self.push_const_iter(&mut iter) {
            return;
          }
          if self.state != EncState::Raw {
            let rem = match iter.size_hint() {
              (lo, Some(hi)) if lo == hi => lo,
              _ => iter.clone().count(),
            };
            self.idx.reserve(rem);
          }
          false
        }
        EncState::Empty => {
          if let Some(first) = iter.next() {
            self.init_const(first.as_bytes());
            false
          } else {
            return;
          }
        }
      };
      if done {
        return;
      }
    }
  }

  #[inline(always)]
  fn encode_slice_map<'v, U: 'v>(
    &mut self,
    it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v str + Copy,
  ) where
    str: 'v,
  {
    self.encode_slice_map_str(it, f);
  }

  fn collect(&mut self, out: &mut Out) {
    match self.state {
      EncState::Empty => return,
      EncState::Const => {
        let n = self.const_count;
        let len = self.const_buf.len();
        if let Some(raw_byte_n) = n.checked_mul(len)
          && !(n >= byte::SMALL && len.saturating_add(3) < n.saturating_mul(len.saturating_add(1)))
        {
          out.buf.push(RAW);
          self.len_enc.reserve(n);
          for _ in 0..n {
            self.len_enc.push(len);
          }
          self.len_enc.collect(out);
          out.buf.reserve(raw_byte_n);
          for _ in 0..n {
            out.buf.extend_from_slice(&self.const_buf);
          }
        } else {
          out.buf.push(DICT);
          out.buf.push(0);
          self.len_enc.reserve(1);
          self.len_enc.push(len);
          self.len_enc.collect(out);
          out.buf.extend_from_slice(&self.const_buf);
        }
      }
      EncState::Dict8 | EncState::Dict16 | EncState::Dict48 | EncState::DictLong => {
        let n = self.idx.len();
        let k = self.dict.span_li.len();
        let ent = self.dict.arena.len() + k;
        let bit_w = (usize::BITS - (k - 1).leading_zeros()) as usize;
        let idx_est = (n / 8) * bit_w + ((n & 7) * bit_w).div_ceil(8);
        let mut min_len = usize::MAX;
        for &(_, l) in &self.dict.span_li {
          min_len = min_len.min(l as usize);
        }
        let lhs = ent.saturating_add(idx_est).saturating_add(2);
        // Only emit `RAW` when `dict_raw_byte_n` succeeds without overflow and `DICT` does not beat it.
        let raw_byte_opt = if n >= byte::SMALL && lhs < n.saturating_mul(min_len.saturating_add(1))
        {
          None
        } else {
          match dict_raw_byte_n(self.idx.as_slice(), &self.dict.span_li) {
            Some(raw_byte_n) if !(n >= byte::SMALL && lhs < raw_byte_n.saturating_add(n)) => {
              Some(raw_byte_n)
            }
            _ => None,
          }
        };
        if let Some(raw_byte_n) = raw_byte_opt {
          out.buf.push(RAW);
          self.len_enc.reserve(n);
          self.raw_buf.clear();
          self.raw_buf.reserve(raw_byte_n);
          // SAFETY: `raw_byte_n` reserved in `self.raw_buf`.
          let tmp = unsafe {
            write_dict_raw(
              self.idx.as_slice(),
              &self.dict,
              &mut self.len_enc,
              self.raw_buf.end_ptr(),
            )
          };
          // SAFETY: `raw_byte_n` bytes initialized.
          unsafe { self.raw_buf.set_end_ptr(tmp) };
          self.len_enc.collect(out);
          out.buf.extend_from_slice(self.raw_buf.as_slice());
          self.raw_buf.clear();
        } else {
          out.buf.push(DICT);
          out.buf.push((k - 1) as u8);
          self.len_enc.reserve(k);
          for &(_, len) in &self.dict.span_li {
            self.len_enc.push(len as usize);
          }
          self.len_enc.collect(out);
          out.buf.extend_from_slice(&self.dict.arena);
          if k > 1 {
            byte::pack_with_range(
              self.idx.as_slice(),
              0,
              (k - 1) as u8,
              &mut out.buf,
              &mut out.esc,
            );
          }
        }
        self.clear_dict();
      }
      EncState::Raw => {
        out.buf.push(RAW);
        self.len_enc.collect(out);
        out.buf.extend_from_slice(self.raw_buf.as_slice());
        self.raw_buf.clear();
      }
    }
    self.state = EncState::Empty;
    self.const_count = 0;
  }
}

macro_rules! forward_str_enc {
  ($([$($g:tt)*], $t:ty, $to_str:expr),+ $(,)?) => {$(
    impl<$($g)*> Encoder<$t> for StrEnc {
      #[inline(always)]
      fn reserve(&mut self, n: usize) {
        <Self as Encoder<str>>::reserve(self, n);
      }

      #[inline(always)]
      fn encode(&mut self, v: &$t) {
        self.push(v);
      }

      #[inline(always)]
      fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v $t> + Clone)
      where
        $t: 'v,
      {
        <Self as Encoder<str>>::encode_iter(self, it.map($to_str));
      }

      #[inline(always)]
      fn encode_slice_map<'v, U: 'v>(
        &mut self,
        it: impl Iterator<Item = &'v [U]> + Clone,
        f: impl Fn(&'v U) -> &'v $t + Copy,
      ) where
        $t: 'v,
      {
        self.encode_slice_map_str(it, |u| f(u));
      }

      fn collect(&mut self, out: &mut Out) {
        <Self as Encoder<str>>::collect(self, out);
      }
    }
  )+};
}

forward_str_enc!(
  [], String, String::as_str,
  ['b], Cow<'b, str>, AsRef::as_ref,
);
