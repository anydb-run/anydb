//! Core coder traits and the byte frame shared by every encoder / decoder.
//!
//! Frame layout: `[payload][meta varints][meta byte length as reverse varint]`.
//! The trailer is zero when metadata is empty. Each populated struct
//! column group owns one node in preorder: `header = (field_count << 2) | (has_payload << 1) | has_child_meta`,
//! followed by optional `payload_len` and `child_meta_len` varints (both > 0 when
//! flagged), so an older decoder can skip unknown trailing fields (and every
//! nested struct inside them) in O(1).

use std::{cell::Cell, mem::MaybeUninit, ptr::NonNull};

use crate::{
  Error, Result,
  fast::{ColView, FastVec},
  pack::float::FloatDec,
  varint::{decode_var_u64_dir, push_var_u64, varint_len},
};

/// A type which can be encoded. Use `#[derive(Encode)]` to implement.
pub trait Encode {
  #[doc(hidden)]
  type Enc: Encoder<Self>;
}

/// A type which can be decoded, possibly borrowing from the input.
/// Use `#[derive(Decode)]` to implement.
pub trait Decode<'a>: Sized {
  #[doc(hidden)]
  type Dec: Decoder<'a, Self>;
}

/// A type which can be decoded without borrowing from the input.
pub trait DecodeOwned: for<'a> Decode<'a> {}
impl<T> DecodeOwned for T where T: for<'a> Decode<'a> {}

/// Columnar encoder. `encode` is unchecked: callers must `reserve` first.
#[doc(hidden)]
pub trait Encoder<T: ?Sized>: Default + Send + Sync {
  /// Whether `prim()` always returns `Some` (enables compile-time loop fusion).
  const HAS_PRIM: bool = false;

  fn reserve(&mut self, n: usize);

  fn encode(&mut self, v: &T);

  /// Encodes a batch field-by-field (struct encoders override this so each
  /// column runs a tight loop). Capacity for every item must be reserved.
  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v T> + Clone)
  where
    T: 'v,
  {
    it.for_each(|v| self.encode(v));
  }

  /// Encodes a batch of element slices via projection `f` (capacity must be reserved).
  #[inline(always)]
  fn encode_slice_map<'v, U: 'v>(
    &mut self,
    it: impl Iterator<Item = &'v [U]> + Clone,
    f: impl Fn(&'v U) -> &'v T + Copy,
  ) where
    T: 'v,
  {
    for v in it {
      if !v.is_empty() {
        if v.len() <= BATCH {
          self.encode_iter(v.iter().map(f));
        } else {
          v.chunks(BATCH)
            .for_each(|c| self.encode_iter(c.iter().map(f)));
        }
      }
    }
  }

  /// Encodes a batch of element slices (default delegates to `encode_slice_map`).
  #[inline(always)]
  fn encode_slice_li<'v>(&mut self, it: impl Iterator<Item = &'v [T]> + Clone)
  where
    T: Sized + 'v,
  {
    self.encode_slice_map(it, |v| v);
  }

  /// Appends the packed columns to `out` and clears the encoder.
  fn collect(&mut self, out: &mut Out);

  /// Raw column for memcpy of `[T]` when `T` is stored verbatim.
  #[inline(always)]
  fn prim(&mut self) -> Option<&mut FastVec<T>>
  where
    T: Sized,
  {
    None
  }
}

/// Columnar decoder. `populate` validates column reads before unchecked
/// decoding. `validate` then checks constraints on the resulting values.
#[doc(hidden)]
pub trait Decoder<'a, T>: Default + Send + Sync {
  /// Whether `prim()` always returns `Some` (enables compile-time loop fusion).
  const HAS_PRIM: bool = false;
  /// Whether `as_f32()` always returns `Some` (enables compile-time `f32` group fusion).
  const HAS_F32: bool = false;
  /// Flat contiguous `FloatDec<f32>` leaf count (`0` when ineligible or non-uniform).
  const F32_N: usize = 0;
  /// Whether field-by-field batched `decode_to` pays off for this column.
  const BATCH_DECODE: bool = false;

  /// Reads `n` items worth of columns from `inp`.
  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()>;

  /// Check constraints that depend on decoded values, such as key uniqueness.
  #[inline]
  fn validate(&self) -> Result<()> {
    Ok(())
  }

  #[inline(always)]
  fn decode(&mut self) -> T {
    let mut out = MaybeUninit::uninit();
    self.decode_in(&mut out);
    // SAFETY: implementors override `decode` or initialize `out` in `decode_in`.
    unsafe { out.assume_init() }
  }

  #[inline(always)]
  fn decode_in(&mut self, out: &mut MaybeUninit<T>) {
    out.write(self.decode());
  }

  /// Decodes `n` items to `out`, `out + stride`, ... field-by-field.
  ///
  /// # Safety
  /// Each target must be valid for a write of `T`; `n` items must remain.
  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut T, stride: usize, n: usize) {
    for i in 0..n {
      // SAFETY: caller guarantees `n` writable slots at `stride` bytes apart.
      unsafe { self.decode_in(&mut *out.byte_add(i * stride).cast::<MaybeUninit<T>>()) };
    }
  }

  /// Materialized cursor view for memcpy into `Vec<T>`.
  #[inline(always)]
  fn prim(&mut self) -> Option<&mut ColView<'a, T>> {
    None
  }

  /// Fused 4-plane `f32` decoder handle when `T = f32`.
  #[inline(always)]
  fn as_f32(&mut self) -> Option<&mut FloatDec<'a, f32>> {
    None
  }

  /// Appends raw pointers to `FloatDec<f32>` leaves and their byte offsets from the enclosing struct.
  ///
  /// # Safety
  /// Every pushed pointer must point to a distinct `FloatDec<'a, f32>` owned by `self`.
  #[inline(always)]
  unsafe fn collect_f32(
    &mut self,
    _base_off: usize,
    _dec_li: &mut [*mut FloatDec<'a, f32>],
    _off_li: &mut [usize],
    _idx: &mut usize,
  ) {
  }
}

/// Items per batch in field-by-field coding (keeps a batch in L1).
pub(crate) const BATCH: usize = 64;
/// Shared column bound, further constrained by the widest scalar on 32-bit hosts.
pub(crate) const MAX_LEN: usize = if usize::BITS == 32 {
  isize::MAX as usize / size_of::<u128>()
} else {
  (1 << 30) - 1
};
/// Minimum allocator chunk size (32B on 64-bit, 16B on 32-bit) for non-empty heap objects.
pub(crate) const MIN_HEAP_BLOCK: usize = 4 * size_of::<usize>();

/// Returns budgeted heap bytes for one owned buffer of `len` payload bytes.
#[inline(always)]
pub(crate) const fn heap_block_bytes(len: usize) -> usize {
  if len == 0 {
    0
  } else if len < MIN_HEAP_BLOCK {
    MIN_HEAP_BLOCK
  } else {
    len
  }
}

/// One preorder entry. Lengths hold starting offsets until the node closes.
struct Node {
  payload: usize,
  field_n: usize,
  child: usize,
}

impl Node {
  #[inline]
  fn write(&self, force_len: Option<bool>, mut put: impl FnMut(u64)) {
    let write_payload = match force_len {
      Some(v) => v,
      None => self.payload > 0,
    };
    let flag = (u64::from(write_payload) << 1) | u64::from(self.child > 0);
    put(((self.field_n as u64) << 2) | flag);
    if write_payload {
      put(self.payload as u64);
    }
    if self.child > 0 {
      put(self.child as u64);
    }
  }
}

/// Encoder output: payload bytes, shared escape scratch, plus struct meta nodes.
#[derive(Default)]
pub struct Out {
  pub buf: Vec<u8>,
  pub(crate) esc: Vec<u8>,
  meta: Vec<Node>,
  /// Encoded size of all closed nodes, including those in open subtrees.
  meta_len: usize,
  /// Whether the first metadata node opened at payload offset 0.
  root_at_start: bool,
}

impl Out {
  #[inline]
  pub fn node(&mut self, field_n: usize) -> usize {
    let i = self.meta.len();
    if i == 0 {
      self.root_at_start = self.buf.is_empty();
    }
    self.meta.push(Node {
      payload: self.buf.len(),
      field_n,
      child: self.meta_len,
    });
    i
  }

  #[inline]
  pub fn node_end(&mut self, i: usize) {
    // Exactly the descendants closed between opening and closing this node.
    let node = &mut self.meta[i];
    node.payload = self.buf.len() - node.payload;
    node.child = self.meta_len - node.child;
    node.write(None, |v| self.meta_len += varint_len(v));
  }

  pub(crate) fn clear(&mut self) {
    self.buf.clear();
    self.meta.clear();
    self.meta_len = 0;
    self.root_at_start = false;
  }

  pub(crate) fn finish(&mut self) {
    if self.meta_len == 0 {
      self.buf.push(0);
      return;
    }
    let root = &self.meta[0];
    let mut root_own_len = 0usize;
    root.write(None, |v| root_own_len += varint_len(v));
    let sole_root = root.payload == self.buf.len() && root_own_len + root.child == self.meta_len;
    let (force_len, meta_len) = if sole_root {
      let saved = if root.payload > 0 {
        varint_len(root.payload as u64)
      } else {
        0
      };
      (Some(false), self.meta_len - saved)
    } else if self.root_at_start && root.payload == 0 {
      (Some(true), self.meta_len + 1)
    } else {
      (None, self.meta_len)
    };
    self.buf.reserve(meta_len + varint_len(meta_len as u64));
    root.write(force_len, |v| varint_put(&mut self.buf, v));
    for node in &self.meta[1..] {
      node.write(None, |v| varint_put(&mut self.buf, v));
    }
    let mark = self.buf.len();
    varint_put(&mut self.buf, meta_len as u64);
    self.buf[mark..].reverse();
  }
}

/// Payload and descendant metadata are bounded independently at every node.
#[derive(Clone, Copy)]
pub struct In<'a> {
  pub buf: &'a [u8],
  meta: &'a [u8],
  pub(crate) cap: usize,
  budget: NonNull<Cell<usize>>,
  skipped: NonNull<Cell<bool>>,
  strict_exact: bool,
  root_meta: bool,
  buf_untouched: bool,
}

impl<'a> In<'a> {
  pub(crate) fn frame(
    mut raw: &'a [u8],
    max_len: usize,
    budget: &Cell<usize>,
    skipped: &Cell<bool>,
    strict_exact: bool,
  ) -> Result<Self> {
    if max_len > MAX_LEN {
      return Err(Error::Len);
    }
    let len = varint_read_u64::<true>(&mut raw, Error::Eof, Error::Meta)?;
    let len = usize::try_from(len).map_err(|_| Error::Meta)?;
    let start = raw.len().checked_sub(len).ok_or(Error::Meta)?;
    let (buf, meta) = raw.split_at(start);
    Ok(Self {
      buf,
      meta,
      cap: max_len,
      budget: NonNull::from(budget),
      skipped: NonNull::from(skipped),
      strict_exact,
      root_meta: true,
      buf_untouched: true,
    })
  }

  /// Reports whether strict exact decoding (`decode_exact`) is active.
  #[inline]
  pub(crate) const fn is_exact(&self) -> bool {
    self.strict_exact
  }

  /// Records that an unknown trailing field or extensible enum variant was skipped.
  #[inline]
  pub(crate) fn mark_skipped(&self) {
    // SAFETY: `skipped` points to the stack-pinned `Cell<bool>` in `run_decode_inner`, which outlives every `In`.
    unsafe { self.skipped.as_ref() }.set(true);
  }

  /// Deducts `bytes` from the remaining decode allocation budget, failing with [`Error::Len`].
  #[inline]
  pub(crate) fn charge_bytes(&self, bytes: usize) -> Result<()> {
    // SAFETY: `budget` points to the stack-pinned `Cell<usize>` in `run_decode`, which outlives every `In`.
    let cell = unsafe { self.budget.as_ref() };
    let rem = cell.get().checked_sub(bytes).ok_or(Error::Len)?;
    cell.set(rem);
    Ok(())
  }

  /// Deducts `count * size_of::<T>()` bytes from the decode allocation budget.
  #[inline]
  pub(crate) fn charge_alloc<T>(&self, count: usize) -> Result<()> {
    if size_of::<T>() == 0 || count == 0 {
      return Ok(());
    }
    let bytes = count.checked_mul(size_of::<T>()).ok_or(Error::Len)?;
    if bytes > isize::MAX as usize {
      return Err(Error::Len);
    }
    self.charge_bytes(bytes)
  }

  #[inline]
  pub fn check_len(&self, n: usize) -> Result<()> {
    if n <= self.cap {
      Ok(())
    } else {
      Err(Error::Len)
    }
  }

  #[inline]
  pub fn finish(self) -> Result<()> {
    if self.buf.is_empty() && self.meta.is_empty() {
      Ok(())
    } else {
      Err(Error::Trailing)
    }
  }

  #[inline]
  pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
    let bytes = self.buf.split_off(..n).ok_or(Error::Eof)?;
    self.buf_untouched &= n == 0;
    Ok(bytes)
  }

  #[inline]
  pub fn byte(&mut self) -> Result<u8> {
    let byte = self.buf.split_off_first().copied().ok_or(Error::Eof)?;
    self.buf_untouched = false;
    Ok(byte)
  }

  /// Unknown trailing columns are opaque in compat mode, rejected in exact mode.
  #[inline]
  pub fn finish_node(self, written: usize, known: usize) -> Result<()> {
    if written > known {
      self.mark_skipped();
      if self.strict_exact {
        return Err(Error::Trailing);
      }
      Ok(())
    } else if self.strict_exact && written < known {
      Err(Error::Eof)
    } else {
      self.finish()
    }
  }

  /// Reads one compact struct node header and checks required prefix + bounds.
  pub fn node(&mut self, required: usize) -> Result<(Self, usize)> {
    let is_first_meta = self.root_meta;
    let at_buf_start = self.buf_untouched;
    self.root_meta = false;
    let hdr = varint_read_u64::<false>(&mut self.meta, Error::Meta, Error::Meta)?;
    let field_n_u64 = hdr >> 2;
    if field_n_u64 > u64::from(u32::MAX) {
      return Err(Error::Meta);
    }
    let field_n = field_n_u64 as usize;
    let has_len = (hdr & 2) != 0;
    let len_val = if has_len {
      Some(varint_get(&mut self.meta)?)
    } else {
      None
    };
    let child = if (hdr & 1) != 0 {
      let v = varint_get(&mut self.meta)?;
      if v == 0 {
        return Err(Error::Meta);
      }
      v
    } else {
      0
    };
    let len = match len_val {
      Some(0) => {
        if !is_first_meta || !at_buf_start || (self.buf.is_empty() && child == self.meta.len()) {
          return Err(Error::Meta);
        }
        0
      }
      Some(v) => v,
      None => {
        // Empty columns consume no payload, but only the first node can own the frame.
        if is_first_meta && at_buf_start {
          if child != self.meta.len() {
            return Err(Error::Meta);
          }
          self.buf.len()
        } else {
          0
        }
      }
    };
    let meta = self.meta.split_off(..child).ok_or(Error::Meta)?;
    if field_n < required {
      return Err(Error::Eof);
    }
    Ok((
      Self {
        buf: self.take(len)?,
        meta,
        cap: self.cap,
        budget: self.budget,
        skipped: self.skipped,
        strict_exact: self.strict_exact,
        root_meta: false,
        buf_untouched: false,
      },
      field_n,
    ))
  }
}

#[inline]
pub(crate) fn varint_put(out: &mut Vec<u8>, v: u64) {
  push_var_u64(out, v);
}

#[inline]
fn varint_read_u64<const REV: bool>(
  inp: &mut &[u8],
  eof_err: Error,
  bad_err: Error,
) -> Result<u64> {
  decode_var_u64_dir::<REV>(inp, eof_err, bad_err).map(|(v, _)| v)
}

#[inline]
pub(crate) fn varint_get_with(inp: &mut &[u8], eof_err: Error, bad_err: Error) -> Result<usize> {
  let v = varint_read_u64::<false>(inp, eof_err, bad_err)?;
  usize::try_from(v).map_err(|_| bad_err)
}

pub(crate) fn varint_get(inp: &mut &[u8]) -> Result<usize> {
  varint_get_with(inp, Error::Meta, Error::Meta)
}
