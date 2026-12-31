//! String column decoder.

use std::{
  borrow::Cow,
  slice::from_raw_parts,
  str::{from_utf8, from_utf8_unchecked},
};

use super::{DICT, DICT_MAX, RAW, any_hash};
use crate::{
  Error, Result,
  coder::{Decoder, In, MIN_HEAP_BLOCK, heap_block_bytes},
  fast::{Col, copy_small_unaligned},
  pack::{byte, len::LenDec},
  simd,
};

/// Dictionary entry as a raw span (decoders outlive the input between calls).
#[derive(Clone, Copy)]
struct Span(*const u8, usize);

// SAFETY: plain pointer into immutable input bytes.
unsafe impl Send for Span {}
// SAFETY: see above.
unsafe impl Sync for Span {}

#[derive(Default, Clone, Copy)]
enum Mode {
  #[default]
  Raw,
  Dict,
  Single,
}

#[derive(Default)]
pub struct StrDec<'a> {
  mode: Mode,
  len_dec: LenDec<'a>,
  raw: Col<'a, u8>,
  idx: Col<'a, u8>,
  entry: Vec<Span>,
}

/// Validates `raw` as UTF-8 split at every length boundary.
fn check_utf8(raw: &[u8], len_dec: &LenDec<'_>, n: usize) -> Result<()> {
  if simd::is_ascii(raw) {
    return Ok(());
  }
  let s = from_utf8(raw).map_err(|_| Error::Utf8)?;
  let mut c = len_dec.cursor();
  let mut end = 0;
  for _ in 0..n {
    // SAFETY: `n` lengths were populated.
    end += unsafe { c.next() };
    if !s.is_char_boundary(end) {
      return Err(Error::Utf8);
    }
  }
  Ok(())
}

#[inline(always)]
fn fast_to_owned(s: &str) -> String {
  let n = s.len();
  if n == 0 {
    return String::new();
  }
  let mut v = Vec::<u8>::with_capacity(n);
  // SAFETY: `v` has capacity `>= n` and `s` has `n > 0` valid UTF-8 bytes.
  unsafe {
    copy_small_unaligned(s.as_ptr(), v.as_mut_ptr(), n);
    v.set_len(n);
    String::from_utf8_unchecked(v)
  }
}

impl<'a> StrDec<'a> {
  /// Build spans in wire order. Equal hashes only select candidates for byte equality.
  fn read_dict(&mut self, raw: &'a [u8], k: usize) -> Result<usize> {
    const SLOT_N: usize = DICT_MAX * 2;
    let mut slot = [u16::MAX; SLOT_N];
    check_utf8(raw, &self.len_dec, k)?;
    let mut rest = raw;
    let mut longest = 0;
    self.entry.clear();
    self.entry.reserve(k);
    for id in 0..k {
      let len = self.len_dec.next();
      let (s, tail) = rest.split_at(len);
      rest = tail;
      longest = longest.max(len);
      let mut pos = (any_hash(s) >> (u64::BITS - SLOT_N.ilog2())) as usize;
      // At most DICT_MAX slots are occupied, so probing always reaches an empty slot.
      while slot[pos] != u16::MAX {
        let Span(p, n) = self.entry[usize::from(slot[pos])];
        // SAFETY: occupied slots only reference earlier slices of this live input.
        if n == len && unsafe { from_raw_parts(p, n) } == s {
          return Err(Error::Packing);
        }
        pos = (pos + 1) & (SLOT_N - 1);
      }
      slot[pos] = id as u16;
      self.entry.push(Span(s.as_ptr(), len));
    }
    Ok(longest)
  }

  #[inline(always)]
  pub(crate) fn next(&mut self) -> &'a str {
    // SAFETY: populate validated indices, lengths, UTF-8 and char boundaries;
    // spans point into the input borrowed for `'a`.
    unsafe {
      let b = match self.mode {
        Mode::Single => from_raw_parts(self.raw.ptr(), self.len_dec.sum),
        Mode::Dict => {
          let Span(p, n) = *self.entry.get_unchecked(usize::from(self.idx.next()));
          from_raw_parts(p, n)
        }
        Mode::Raw => self.raw.take(self.len_dec.next()),
      };
      from_utf8_unchecked(b)
    }
  }

  #[inline(always)]
  unsafe fn decode_each<R>(
    &mut self,
    out: *mut R,
    stride: usize,
    n: usize,
    mut map: impl FnMut(&'a str) -> R,
  ) {
    match self.mode {
      Mode::Single => {
        let s = self.next();
        for i in 0..n {
          // SAFETY: caller guarantees `n` writable slots at `stride`.
          unsafe { out.byte_add(i * stride).write(map(s)) };
        }
      }
      Mode::Dict => {
        let ep = self.entry.as_ptr();
        let mut ip = self.idx.ptr();
        for i in 0..n {
          // SAFETY: `populate` validated indices < `entry.len()` and UTF-8.
          unsafe {
            let Span(p, len) = *ep.add(usize::from(*ip));
            ip = ip.add(1);
            let s = from_utf8_unchecked(from_raw_parts(p, len));
            out.byte_add(i * stride).write(map(s));
          }
        }
        // SAFETY: advanced by `n`.
        unsafe { self.idx.set_ptr(ip) };
      }
      Mode::Raw if !self.len_dec.has_large => {
        let mut lp = self.len_dec.small_ptr();
        let mut bp = self.raw.ptr();
        for i in 0..n {
          // SAFETY: `has_large == false` so every length is one byte; `bp` has validated UTF-8 slices.
          unsafe {
            let len = usize::from(*lp);
            lp = lp.add(1);
            let s = from_utf8_unchecked(from_raw_parts(bp, len));
            bp = bp.add(len);
            out.byte_add(i * stride).write(map(s));
          }
        }
        // SAFETY: advanced by `n` lengths and `sum` bytes.
        unsafe {
          self.len_dec.set_small_ptr(lp);
          self.raw.set_ptr(bp);
        }
      }
      Mode::Raw => {
        for i in 0..n {
          let len = self.len_dec.next();
          // SAFETY: `populate` validated length sums and UTF-8.
          unsafe {
            let s = from_utf8_unchecked(self.raw.take(len));
            out.byte_add(i * stride).write(map(s));
          }
        }
      }
    }
  }
  fn populate_inner(&mut self, inp: &mut In<'a>, n: usize, charge_owned: bool) -> Result<()> {
    if n == 0 {
      self.mode = Mode::Raw;
      return Ok(());
    }
    match inp.byte()? {
      RAW => {
        self.mode = Mode::Raw;
        self.len_dec.populate(inp, n)?;
        if charge_owned {
          let extra = self
            .len_dec
            .small_block_overhead(n, 1, MIN_HEAP_BLOCK)
            .ok_or(Error::Len)?;
          let owned = self.len_dec.sum.checked_add(extra).ok_or(Error::Len)?;
          inp.charge_bytes(owned)?;
        }
        let b = inp.take(self.len_dec.sum)?;
        check_utf8(b, &self.len_dec, n)?;
        // SAFETY: bytes are plain `u8`.
        unsafe { self.raw.borrow(b) };
        Ok(())
      }
      DICT => {
        let k = usize::from(inp.byte()?) + 1;
        if k > n {
          return Err(Error::Packing);
        }
        self.len_dec.populate(inp, k)?;
        let raw = inp.take(self.len_dec.sum)?;
        if k == 1 {
          from_utf8(raw).map_err(|_| Error::Utf8)?;
          let expanded = raw.len().checked_mul(n).ok_or(Error::Len)?;
          if expanded > inp.cap {
            return Err(Error::Len);
          }
          if charge_owned {
            let owned = heap_block_bytes(raw.len())
              .checked_mul(n)
              .ok_or(Error::Len)?;
            inp.charge_bytes(owned)?;
          }
          // SAFETY: the only entry spans all validated UTF-8 bytes.
          unsafe { self.raw.borrow(raw) };
          self.mode = Mode::Single;
          return Ok(());
        }
        inp.charge_alloc::<Span>(k)?;
        let longest = self.read_dict(raw, k)?;
        self.mode = Mode::Dict;
        let (s, bound) = byte::unpack_col(inp, n, &mut self.idx)?;
        // Until all IDs appear, even an invalid stream may repeat the longest entry.
        let fits = longest.saturating_mul(n) <= inp.cap;
        let bounded = k == DICT_MAX || bound.is_some_and(|m| usize::from(m) < k);
        let mut left = inp.cap;
        let mut total_owned = 0usize;
        let mut next = 0;
        for (pos, &id) in s.iter().enumerate() {
          let i = usize::from(id);
          if i > next || i >= k {
            return Err(Error::Packing);
          }
          let entry_len = self.entry[i].1;
          if !fits {
            left = left.checked_sub(entry_len).ok_or(Error::Len)?;
          }
          if charge_owned {
            total_owned = total_owned
              .checked_add(heap_block_bytes(entry_len))
              .ok_or(Error::Len)?;
          }
          if i == next {
            next += 1;
            if next == k && bounded && (fits || longest.saturating_mul(n - pos - 1) <= left) {
              if charge_owned {
                for &rem_id in &s[pos + 1..] {
                  total_owned = total_owned
                    .checked_add(heap_block_bytes(self.entry[usize::from(rem_id)].1))
                    .ok_or(Error::Len)?;
                }
                inp.charge_bytes(total_owned)?;
              }
              return Ok(());
            }
          }
        }
        if next != k {
          return Err(Error::Packing);
        }
        if charge_owned {
          inp.charge_bytes(total_owned)?;
        }
        Ok(())
      }
      _ => Err(Error::Packing),
    }
  }
}

impl<'a> Decoder<'a, &'a str> for StrDec<'a> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.populate_inner(inp, n, false)
  }

  #[inline(always)]
  fn decode(&mut self) -> &'a str {
    self.next()
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut &'a str, stride: usize, n: usize) {
    // SAFETY: caller upholds bounds.
    unsafe { self.decode_each(out, stride, n, |s| s) };
  }
}

macro_rules! forward_str_dec {
  ($($t:ty => ($conv:expr, $charge:expr)),+ $(,)?) => {$(
    impl<'a> Decoder<'a, $t> for StrDec<'a> {
      const BATCH_DECODE: bool = true;

      fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
        self.populate_inner(inp, n, $charge)
      }

      #[inline(always)]
      fn decode(&mut self) -> $t {
        $conv(self.next())
      }

      #[inline(always)]
      unsafe fn decode_to(&mut self, out: *mut $t, stride: usize, n: usize) {
        // SAFETY: caller upholds bounds.
        unsafe { self.decode_each(out, stride, n, $conv) };
      }
    }
  )+};
}

forward_str_dec!(
  String => (fast_to_owned, true),
  Box<str> => (Into::into, true),
  Cow<'a, str> => (Cow::Borrowed, false),
);
