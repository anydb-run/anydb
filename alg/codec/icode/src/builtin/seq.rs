//! Sequences, sets, maps and fixed arrays.

use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  mem::MaybeUninit,
};

use crate::{
  Error, Result,
  coder::{BATCH, Decode, Decoder, Encode, Encoder, In, MIN_HEAP_BLOCK, Out},
  fast::copy_small_unaligned,
  pack::len::{LenDec, LenEnc},
};

/// Minimum vector length where strided `decode_to` beats per-item `decode_in`.
const DEC_MIN: usize = 2;

/// Picks an encode chunk size keeping the struct batch inside L1 data cache.
#[inline(always)]
const fn enc_batch<T>() -> usize {
  if size_of::<T>() >= 64 && size_of::<T>() <= 128 {
    128
  } else {
    BATCH
  }
}

/// Picks a decode chunk size balancing call overhead against L1d/L2 footprint.
#[inline(always)]
const fn dec_batch<'a, T: Decode<'a>>() -> usize {
  if <T::Dec as Decoder<'a, T>>::F32_N >= 4 {
    2048
  } else if size_of::<T>() <= 16 {
    512
  } else if size_of::<T>() <= 64 {
    256
  } else {
    BATCH
  }
}

/// Length column + one flat element column for all sequences.
pub struct VecEnc<T: Encode> {
  len_enc: LenEnc,
  el: T::Enc,
  max_w: u8,
}

impl<T: Encode> Default for VecEnc<T> {
  fn default() -> Self {
    Self {
      len_enc: LenEnc::default(),
      el: T::Enc::default(),
      max_w: 0,
    }
  }
}

impl<T: Encode> VecEnc<T> {
  #[inline(always)]
  fn push_iter<'v>(&mut self, n: usize, it: impl Iterator<Item = &'v T>)
  where
    T: 'v,
  {
    self.len_enc.push(n);
    if n != 0 {
      self.el.reserve(n);
      it.for_each(|x| self.el.encode(x));
    }
  }

  /// Single-pass primitive slice batching when slices fit in `W` bytes (`W <= 64`).
  #[inline(never)]
  fn encode_prim_w<'v, const W: usize>(
    &mut self,
    mut iter: impl Iterator<Item = &'v [T]> + Clone,
    hi: usize,
  ) where
    T: 'v,
  {
    const { assert!(matches!(W, 8 | 16 | 32 | 64)) };
    let elem_sz = size_of::<T>();
    let max_n = W / elem_sz.max(1);
    if max_n == 0 || max_n >= usize::from(u8::MAX) {
      self.encode_prim_pass(iter);
      return;
    }
    let Some(p) = self.el.prim() else {
      return;
    };
    self.len_enc.reserve(hi);
    p.reserve(hi * max_n);
    let mut dst = p.end_ptr();
    let mut lp = self.len_enc.small_end_ptr();
    let mut overflow = None;
    for v in iter.by_ref() {
      let n = v.len();
      if n <= max_n {
        // SAFETY: `lp` has `hi` bytes reserved (`n <= max_n < 255`);
        // `dst` has `>= max_n` elements left for this slice.
        unsafe {
          lp.write(n as u8);
          lp = lp.add(1);
          if n != 0 {
            copy_small_unaligned(v.as_ptr().cast(), dst.cast(), size_of_val(v));
            dst = dst.add(n);
          }
        }
      } else {
        overflow = Some(v);
        break;
      }
    }
    // SAFETY: wrote one byte per slice and valid elements within reserved capacity;
    // `dst` stays inside `p`'s reserved capacity.
    unsafe {
      self.len_enc.set_small_end_ptr(lp);
      p.set_end_ptr(dst);
    }
    if let Some(v) = overflow {
      let byte_n = size_of_val(v);
      if byte_n <= 64 {
        self.max_w = if byte_n <= 16 {
          1
        } else if byte_n <= 32 {
          2
        } else {
          3
        };
      }
      <Self as Encoder<[T]>>::encode(self, v);
      self.encode_prim_pass(iter);
    }
  }

  #[inline(never)]
  fn encode_prim_pass<'v>(&mut self, it: impl Iterator<Item = &'v [T]> + Clone)
  where
    T: 'v,
  {
    let total = self.len_enc.push_len_iter(it.clone().map(<[T]>::len));
    if total == 0 {
      return;
    }
    let Some(p) = self.el.prim() else {
      return;
    };
    p.reserve(total);
    let mut dst = p.end_ptr();
    for v in it {
      let n = v.len();
      if n != 0 {
        // SAFETY: `total` elements reserved; `copy_small_unaligned` stays inside `0..size_of_val(v)`.
        unsafe {
          copy_small_unaligned(v.as_ptr().cast(), dst.cast(), size_of_val(v));
          dst = dst.add(n);
        }
      }
    }
    // SAFETY: `total` elements initialized within reserved capacity.
    unsafe { p.set_end_ptr(dst) };
  }
}

impl<T: Encode> Encoder<[T]> for VecEnc<T> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.len_enc.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &[T]) {
    let n = v.len();
    self.len_enc.push(n);
    if let Some(p) = self.el.prim() {
      p.reserve(n);
      // SAFETY: `prim` is only offered by plain-data columns; capacity reserved.
      unsafe { p.extend_copy(v) };
    } else if n != 0 {
      self.el.reserve(n);
      v.chunks(enc_batch::<T>())
        .for_each(|c| self.el.encode_iter(c.iter()));
    }
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v [T]> + Clone)
  where
    [T]: 'v,
  {
    if <T::Enc as Encoder<T>>::HAS_PRIM || self.el.prim().is_some() {
      if let (lo, Some(hi)) = it.size_hint()
        && lo == hi
        && hi <= 256
      {
        if hi != 0 {
          let w = self.max_w.max(u8::from(size_of::<T>() > 8));
          match w {
            0 => self.encode_prim_w::<8>(it, hi),
            1 => self.encode_prim_w::<16>(it, hi),
            2 => self.encode_prim_w::<32>(it, hi),
            _ => self.encode_prim_w::<64>(it, hi),
          }
        }
      } else {
        self.encode_prim_pass(it);
      }
      return;
    }
    let total = self.len_enc.push_len_iter(it.clone().map(<[T]>::len));
    if total != 0 {
      self.el.reserve(total);
      self.el.encode_slice_li(it);
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.len_enc.collect(out);
    self.el.collect(out);
    self.max_w = 0;
  }
}

macro_rules! seq_enc {
  ($($t:ident => $slice:expr),+ $(,)?) => {$(
    impl<T: Encode> Encoder<$t<T>> for VecEnc<T> {

      #[inline(always)]
      fn reserve(&mut self, n: usize) {
        self.len_enc.reserve(n);
      }

      #[inline(always)]
      fn encode(&mut self, v: &$t<T>) {
        $slice(self, v);
      }

      fn collect(&mut self, out: &mut Out) {
        <Self as Encoder<[T]>>::collect(self, out);
      }
    }

    impl<T: Encode> Encode for $t<T> {
      type Enc = VecEnc<T>;
    }
  )+};
}

impl<T: Encode> Encoder<Vec<T>> for VecEnc<T> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.len_enc.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &Vec<T>) {
    <Self as Encoder<[T]>>::encode(self, v);
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v Vec<T>> + Clone)
  where
    Vec<T>: 'v,
  {
    <Self as Encoder<[T]>>::encode_iter(self, it.map(Vec::as_slice));
  }

  #[inline(always)]
  fn encode_slice_map<'v, U: 'v>(
    &mut self,
    it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v Vec<T> + Copy,
  ) where
    Vec<T>: 'v,
  {
    <Self as Encoder<[T]>>::encode_slice_map(self, it, move |u| f(u).as_slice());
  }

  fn collect(&mut self, out: &mut Out) {
    <Self as Encoder<[T]>>::collect(self, out);
  }
}

impl<T: Encode> Encode for Vec<T> {
  type Enc = VecEnc<T>;
}

seq_enc!(
  VecDeque => |e: &mut VecEnc<T>, v: &VecDeque<T>| e.push_iter(v.len(), v.iter()),
  BTreeSet => |e: &mut VecEnc<T>, v: &BTreeSet<T>| e.push_iter(v.len(), v.iter()),
);

impl<T: Encode> Encode for [T] {
  type Enc = VecEnc<T>;
}

pub struct VecDec<'a, T: Decode<'a>> {
  len_dec: LenDec<'a>,
  el: T::Dec,
}

impl<'a, T: Decode<'a>> Default for VecDec<'a, T> {
  fn default() -> Self {
    Self {
      len_dec: LenDec::default(),
      el: T::Dec::default(),
    }
  }
}

impl<'a, T: Decode<'a>> VecDec<'a, T> {
  #[inline(always)]
  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.len_dec.populate(inp, n)?;
    inp.charge_alloc::<T>(self.len_dec.sum)?;
    let extra = self
      .len_dec
      .small_block_overhead(n, size_of::<T>(), MIN_HEAP_BLOCK)
      .ok_or(Error::Len)?;
    if extra != 0 {
      inp.charge_bytes(extra)?;
    }
    self.el.populate(inp, self.len_dec.sum)
  }

  #[inline(always)]
  fn vec(&mut self) -> Vec<T> {
    let n = if !self.len_dec.has_large {
      // SAFETY: `has_large == false` guarantees every length fits in one byte `< 255`.
      unsafe { self.len_dec.next_small() }
    } else {
      self.len_dec.next()
    };
    if n == 0 {
      return Vec::new();
    }
    let mut v = Vec::with_capacity(n);
    let p = v.as_mut_ptr();
    if let Some(c) = self.el.prim() {
      // SAFETY: `n` items remain (sum validated), capacity is `n`.
      unsafe { c.copy_to(p, n) };
    } else if <T::Dec as Decoder<'a, T>>::BATCH_DECODE && n >= DEC_MIN {
      let batch = dec_batch::<'a, T>();
      let mut i = 0;
      while i < n {
        let take = (n - i).min(batch);
        // SAFETY: slots `i..i + take` lie within capacity `n`.
        unsafe { self.el.decode_to(p.add(i), size_of::<T>(), take) };
        i += take;
      }
    } else {
      for slot in &mut v.spare_capacity_mut()[..n] {
        self.el.decode_in(slot);
      }
    }
    // SAFETY: `n` items initialized above.
    unsafe { v.set_len(n) };
    v
  }
}

macro_rules! seq_dec {
  ($($t:ty),+ $(,)?) => {$(
    impl<'a, T: Decode<'a>> Decoder<'a, $t> for VecDec<'a, T> {
      const BATCH_DECODE: bool = true;

      fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
        VecDec::populate(self, inp, n)
      }

      #[inline]
      fn validate(&self) -> Result<()> {
        self.el.validate()
      }

      #[inline(always)]
      fn decode_in(&mut self, out: &mut MaybeUninit<$t>) {
        out.write(self.vec().into());
      }
    }

    impl<'a, T: Decode<'a>> Decode<'a> for $t {
      type Dec = VecDec<'a, T>;
    }
  )+};
}

impl<'a, T: Decode<'a>> Decoder<'a, Vec<T>> for VecDec<'a, T> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    VecDec::populate(self, inp, n)
  }

  #[inline]
  fn validate(&self) -> Result<()> {
    self.el.validate()
  }

  #[inline(always)]
  fn decode_in(&mut self, out: &mut MaybeUninit<Vec<T>>) {
    out.write(self.vec());
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut Vec<T>, stride: usize, n: usize) {
    #[inline(always)]
    unsafe fn take_prim_vec<T>(cp: &mut *const T, _c_end: *const T, len: usize) -> Vec<T> {
      if len == 0 {
        return Vec::new();
      }
      let sz = size_of::<T>();
      let mut vec = Vec::<T>::with_capacity(len);
      // SAFETY: caller guarantees `len` elements at `*cp` within `*cp..c_end` and fresh `vec`.
      unsafe {
        let src = (*cp).cast::<u8>();
        let dst = vec.as_mut_ptr().cast::<u8>();
        copy_small_unaligned(src, dst, len * sz);
        *cp = (*cp).add(len);
        vec.set_len(len);
      }
      vec
    }

    if let Some(c) = self.el.prim() {
      let mut lp = self.len_dec.small_ptr();
      let mut cp = c.ptr();
      let c_end = c.end_ptr();
      if !self.len_dec.has_large {
        for i in 0..n {
          // SAFETY: `has_large == false` so every length is one byte; `sum` validated in `populate`.
          unsafe {
            let len = usize::from(*lp);
            lp = lp.add(1);
            out
              .byte_add(i * stride)
              .write(take_prim_vec(&mut cp, c_end, len));
          }
        }
      } else {
        for i in 0..n {
          // SAFETY: `sum` and `large` values validated in `populate`.
          unsafe {
            let b = *lp;
            lp = lp.add(1);
            let len = if b == u8::MAX {
              self.len_dec.next_large()
            } else {
              usize::from(b)
            };
            out
              .byte_add(i * stride)
              .write(take_prim_vec(&mut cp, c_end, len));
          }
        }
      }
      // SAFETY: advanced by `n` lengths and their elements.
      unsafe {
        self.len_dec.set_small_ptr(lp);
        c.set_ptr(cp);
      }
    } else {
      for i in 0..n {
        // SAFETY: caller guarantees `n` writable slots at `stride`.
        unsafe { out.byte_add(i * stride).write(self.vec()) };
      }
    }
  }
}

impl<'a, T: Decode<'a>> Decode<'a> for Vec<T> {
  type Dec = VecDec<'a, T>;
}

seq_dec!(VecDeque<T>, Box<[T]>);

pub struct MapEnc<K: Encode, V: Encode> {
  len_enc: LenEnc,
  k: K::Enc,
  v: V::Enc,
}

impl<K: Encode, V: Encode> Default for MapEnc<K, V> {
  fn default() -> Self {
    Self {
      len_enc: LenEnc::default(),
      k: K::Enc::default(),
      v: V::Enc::default(),
    }
  }
}

impl<K: Encode, V: Encode> Encoder<BTreeMap<K, V>> for MapEnc<K, V> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.len_enc.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, m: &BTreeMap<K, V>) {
    let n = m.len();
    self.len_enc.push(n);
    if n != 0 {
      self.k.reserve(n);
      self.v.reserve(n);
      self.k.encode_iter(m.keys());
      self.v.encode_iter(m.values());
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.len_enc.collect(out);
    self.k.collect(out);
    self.v.collect(out);
  }
}

impl<K: Encode, V: Encode> Encode for BTreeMap<K, V> {
  type Enc = MapEnc<K, V>;
}

/// Maps use the same columns as a sequence of (key, value) tuples.
pub struct TreeDec<'a, T: Decode<'a>> {
  seq: VecDec<'a, T>,
  duplicate: bool,
}

impl<'a, T: Decode<'a>> Default for TreeDec<'a, T> {
  fn default() -> Self {
    Self {
      seq: VecDec::default(),
      duplicate: false,
    }
  }
}

trait Tree<T>: FromIterator<T> {
  fn len(&self) -> usize;
}

impl<K: Ord, V> Tree<(K, V)> for BTreeMap<K, V> {
  fn len(&self) -> usize {
    self.len()
  }
}

impl<T: Ord> Tree<T> for BTreeSet<T> {
  fn len(&self) -> usize {
    self.len()
  }
}

/// Conservative `std::collections::BTree*` node overhead beyond `total * size_of::<T>()`.
///
/// After a split, L leaves hold at least 5L keys and their separators add L - 1.
/// The root has at least two children, every other internal node at least six.
/// Thus I internal nodes require at least 2 + 5(I - 1) leaves.
#[inline]
fn tree_node_overhead<T>(total: usize) -> Option<usize> {
  const MIN_FANOUT: usize = 6;
  const NODE_CAP: usize = 2 * MIN_FANOUT - 1;
  let word = size_of::<usize>();
  let align = word.max(align_of::<T>());
  let raw_leaf = NODE_CAP
    .checked_mul(size_of::<T>())?
    .checked_add(2 * word)?;
  let leaf_sz = raw_leaf.checked_next_multiple_of(align)?;
  let internal_sz = leaf_sz
    .checked_add((NODE_CAP + 1) * word)?
    .checked_next_multiple_of(align)?;
  let (leaves, internal) = if total <= NODE_CAP {
    (usize::from(total != 0), 0)
  } else {
    let leaves = total.checked_add(1)? / MIN_FANOUT;
    (leaves, (leaves - 1).div_ceil(MIN_FANOUT - 1))
  };
  let tree_bytes = leaves
    .checked_mul(leaf_sz)?
    .checked_add(internal.checked_mul(internal_sz)?)?;
  let elem_bytes = total.checked_mul(size_of::<T>())?;
  Some(tree_bytes.saturating_sub(elem_bytes))
}

impl<'a, T: Decode<'a>, C: Tree<T>> Decoder<'a, C> for TreeDec<'a, T> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.duplicate = false;
    self.seq.populate(inp, n)?;
    if self.seq.len_dec.sum != 0 {
      // Separate trees cannot share partially filled nodes. VecDec already charged the elements.
      let mut cursor = self.seq.len_dec.cursor();
      let mut extra = 0usize;
      for _ in 0..n {
        // SAFETY: populate validated exactly n lengths, including all escaped values.
        let len = unsafe { cursor.next() };
        if len != 0 {
          let overhead = tree_node_overhead::<T>(len).ok_or(Error::Len)?;
          extra = extra.checked_add(overhead).ok_or(Error::Len)?;
        }
      }
      inp.charge_bytes(extra)?;
    }
    Ok(())
  }

  #[inline]
  fn validate(&self) -> Result<()> {
    if self.duplicate {
      return Err(Error::DuplicateKey);
    }
    self.seq.el.validate()
  }

  #[inline]
  fn decode(&mut self) -> C {
    let n = self.seq.len_dec.next();
    let tree: C = (0..n).map(|_| self.seq.el.decode()).collect();
    // Dropping unknown fields can collapse otherwise distinct keys.
    self.duplicate |= tree.len() != n;
    tree
  }
}

impl<'a, K: Decode<'a> + Ord, V: Decode<'a>> Decode<'a> for BTreeMap<K, V> {
  type Dec = TreeDec<'a, (K, V)>;
}

impl<'a, T: Decode<'a> + Ord> Decode<'a> for BTreeSet<T> {
  type Dec = TreeDec<'a, T>;
}

/// `[T; N]`: one element column of `n * N` values.
pub struct ArrEnc<T: Encode, const N: usize>(T::Enc);

impl<T: Encode, const N: usize> Default for ArrEnc<T, N> {
  fn default() -> Self {
    Self(T::Enc::default())
  }
}

impl<T: Encode, const N: usize> Encoder<[T; N]> for ArrEnc<T, N> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.0.reserve(n.saturating_mul(N));
  }

  #[inline(always)]
  fn encode(&mut self, v: &[T; N]) {
    if let Some(p) = self.0.prim() {
      // SAFETY: plain-data column, capacity reserved by `reserve`.
      unsafe { p.extend_copy(v) };
    } else {
      self.0.encode_iter(v.iter());
    }
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v [T; N]> + Clone)
  where
    [T; N]: 'v,
  {
    if let Some(p) = self.0.prim() {
      for v in it {
        // SAFETY: plain-data column, capacity reserved by `reserve`.
        unsafe { p.extend_copy(v) };
      }
    } else if N != 0 {
      self.0.encode_slice_li(it.map(<[T; N]>::as_slice));
    }
  }

  #[inline(always)]
  fn encode_slice_map<'v, U: 'v>(
    &mut self,
    it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v [T; N] + Copy,
  ) where
    [T; N]: 'v,
  {
    if let Some(p) = self.0.prim() {
      for s in it {
        for u in s {
          // SAFETY: plain-data column, capacity reserved by `reserve`.
          unsafe { p.extend_copy(f(u)) };
        }
      }
    } else if N != 0 {
      for s in it {
        self.0.encode_slice_li(s.iter().map(|u| f(u).as_slice()));
      }
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.0.collect(out);
  }
}

pub struct ArrDec<'a, T: Decode<'a>, const N: usize>(T::Dec);

impl<'a, T: Decode<'a>, const N: usize> Default for ArrDec<'a, T, N> {
  fn default() -> Self {
    Self(T::Dec::default())
  }
}

impl<'a, T: Decode<'a>, const N: usize> Decoder<'a, [T; N]> for ArrDec<'a, T, N> {
  const BATCH_DECODE: bool = N >= 2 || <T::Dec as Decoder<'a, T>>::BATCH_DECODE;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let total = n.checked_mul(N).ok_or(Error::Len)?;
    inp.check_len(total)?;
    self.0.populate(inp, total)
  }

  #[inline]
  fn validate(&self) -> Result<()> {
    self.0.validate()
  }

  #[inline(always)]
  fn decode_in(&mut self, out: &mut MaybeUninit<[T; N]>) {
    let p = out.as_mut_ptr().cast::<T>();
    if let Some(c) = self.0.prim() {
      // SAFETY: `N` items remain per array; `out` has room for `N`.
      unsafe { c.copy_to(p, N) };
    } else {
      for i in 0..N {
        // SAFETY: `i < N` stays inside `out`.
        self
          .0
          .decode_in(unsafe { &mut *p.add(i).cast::<MaybeUninit<T>>() });
      }
    }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut [T; N], stride: usize, n: usize) {
    if let Some(c) = self.0.prim() {
      for i in 0..n {
        // SAFETY: `N` items remain per array; caller guarantees `n` writable `[T; N]` slots at `stride`.
        unsafe { c.copy_to(out.byte_add(i * stride).cast::<T>(), N) };
      }
    } else {
      for i in 0..n {
        // SAFETY: caller guarantees `n` writable `[T; N]` slots at `stride`.
        self.decode_in(unsafe { &mut *out.byte_add(i * stride).cast::<MaybeUninit<[T; N]>>() });
      }
    }
  }
}

impl<T: Encode, const N: usize> Encode for [T; N] {
  type Enc = ArrEnc<T, N>;
}

impl<'a, T: Decode<'a>, const N: usize> Decode<'a> for [T; N] {
  type Dec = ArrDec<'a, T, N>;
}
