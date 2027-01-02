//! Reusable encoder / decoder state keyed by type.

use std::{any::TypeId, cell::Cell, mem::forget};

use crate::{
  DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES, Error, Result,
  coder::{Decode, Decoder, Encode, Encoder, In, Out},
  varint::{decode_var_u64, push_var_u64},
};

/// Reuses column allocations across calls.
///
/// ```
/// let mut buf = icode::Buffer::new();
/// let raw = buf.encode(&vec![1u32, 2, 3]).to_vec();
/// let back: Vec<u32> = buf.decode(&raw).unwrap();
/// assert_eq!(back, [1, 2, 3]);
/// ```
#[derive(Default)]
pub struct Buffer {
  reg: Registry,
  out: Out,
}

impl Buffer {
  pub fn new() -> Self {
    Self::default()
  }

  /// Encodes `v`; the returned bytes are valid until the next call.
  pub fn encode<T: Encode + ?Sized>(&mut self, v: &T) -> &[u8] {
    // Drop guard drops dirty encoder slot if `encode` unwinds before `collect` clears it.
    struct Guard<'a>(&'a mut Registry, TypeId);
    impl Drop for Guard<'_> {
      fn drop(&mut self) {
        self.0.remove(self.1);
      }
    }
    let guard = Guard(&mut self.reg, typeid::of::<T::Enc>());
    // SAFETY: encoders hold no data across calls (columns are cleared in `collect`, or removed on unwind).
    let enc = unsafe { guard.0.get::<T::Enc>() };
    run_encode(enc, v, &mut self.out);
    forget(guard);
    &self.out.buf
  }

  pub fn decode<'a, T: Decode<'a>>(&mut self, raw: &'a [u8]) -> Result<T> {
    self.decode_with_budget(raw, DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Reuses column buffers and applies the supplied per-column limit with [`DEFAULT_MAX_ALLOC_BYTES`].
  pub fn decode_with_limit<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
  ) -> Result<T> {
    self.decode_with_budget(raw, max_len, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Reuses column buffers and applies both `max_len` and total allocation budget `max_bytes`.
  pub fn decode_with_budget<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
    max_bytes: usize,
  ) -> Result<T> {
    // SAFETY: decoders only keep raw pointers into older inputs, which are
    // overwritten by `populate` before any read.
    let dec = unsafe { self.reg.get::<T::Dec>() };
    run_decode(dec, raw, max_len, max_bytes)
  }

  /// Strictly decodes `raw`, rejecting trailing bytes and unknown trailing fields.
  pub fn decode_exact<'a, T: Decode<'a>>(&mut self, raw: &'a [u8]) -> Result<T> {
    self.decode_exact_with_budget(raw, DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Strictly decodes `raw` with per-column element limit `max_len`.
  pub fn decode_exact_with_limit<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
  ) -> Result<T> {
    self.decode_exact_with_budget(raw, max_len, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Strictly decodes `raw` with explicit `max_len` and byte budget `max_bytes`.
  pub fn decode_exact_with_budget<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
    max_bytes: usize,
  ) -> Result<T> {
    // SAFETY: decoders only keep raw pointers into older inputs, which are
    // overwritten by `populate` before any read.
    let dec = unsafe { self.reg.get::<T::Dec>() };
    run_decode_exact(dec, raw, max_len, max_bytes)
  }

  /// Decodes `raw` allowing forward-compatible field skipping and returning `(val, skipped_fields)`.
  pub fn decode_compat<'a, T: Decode<'a>>(&mut self, raw: &'a [u8]) -> Result<(T, bool)> {
    self.decode_compat_with_budget(raw, DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Decodes `raw` in compat mode with per-column element limit `max_len`.
  pub fn decode_compat_with_limit<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
  ) -> Result<(T, bool)> {
    self.decode_compat_with_budget(raw, max_len, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Decodes `raw` in compat mode with explicit `max_len` and byte budget `max_bytes`.
  pub fn decode_compat_with_budget<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
    max_bytes: usize,
  ) -> Result<(T, bool)> {
    // SAFETY: decoders only keep raw pointers into older inputs, which are
    // overwritten by `populate` before any read.
    let dec = unsafe { self.reg.get::<T::Dec>() };
    run_decode_compat(dec, raw, max_len, max_bytes)
  }

  /// Encodes `v` with a leading varint frame length into `out` for [`Self::decode_prefix`].
  pub fn encode_prefix_into<T: Encode + ?Sized>(&mut self, v: &T, out: &mut Vec<u8>) {
    let frame = self.encode(v);
    push_var_u64(out, frame.len() as u64);
    out.extend_from_slice(frame);
  }

  /// Decodes a length-prefixed frame at the front of `raw`, returning `(val, consumed_len)`.
  pub fn decode_prefix<'a, T: Decode<'a>>(&mut self, raw: &'a [u8]) -> Result<(T, usize)> {
    self.decode_prefix_with_budget(raw, DEFAULT_LIMIT, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Decodes a length-prefixed frame with per-column limit `max_len`.
  pub fn decode_prefix_with_limit<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
  ) -> Result<(T, usize)> {
    self.decode_prefix_with_budget(raw, max_len, DEFAULT_MAX_ALLOC_BYTES)
  }

  /// Decodes a length-prefixed frame with explicit `max_len` and `max_bytes`.
  pub fn decode_prefix_with_budget<'a, T: Decode<'a>>(
    &mut self,
    raw: &'a [u8],
    max_len: usize,
    max_bytes: usize,
  ) -> Result<(T, usize)> {
    // SAFETY: decoders only keep raw pointers into older inputs, which are
    // overwritten by `populate` before any read.
    let dec = unsafe { self.reg.get::<T::Dec>() };
    run_decode_prefix(dec, raw, max_len, max_bytes)
  }

  /// Drops cached per-type column states and clears the output scratch buffer.
  pub fn clear(&mut self) {
    self.reg.0.clear();
    self.out.clear();
  }
}

pub(crate) fn run_encode<T: Encode + ?Sized>(enc: &mut T::Enc, v: &T, out: &mut Out) {
  out.clear();
  enc.reserve(1);
  encode_one(enc, v);
  enc.collect(out);
  out.finish();
}

pub(crate) fn run_decode<'a, T: Decode<'a>>(
  dec: &mut T::Dec,
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
) -> Result<T> {
  run_decode_inner(dec, raw, max_len, max_bytes, false).map(|(val, _)| val)
}

pub(crate) fn run_decode_exact<'a, T: Decode<'a>>(
  dec: &mut T::Dec,
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
) -> Result<T> {
  run_decode_inner(dec, raw, max_len, max_bytes, true).map(|(val, _)| val)
}

pub(crate) fn run_decode_compat<'a, T: Decode<'a>>(
  dec: &mut T::Dec,
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
) -> Result<(T, bool)> {
  run_decode_inner(dec, raw, max_len, max_bytes, false)
}

pub(crate) fn run_decode_prefix<'a, T: Decode<'a>>(
  dec: &mut T::Dec,
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
) -> Result<(T, usize)> {
  let (len_u64, hdr_len) = decode_var_u64(raw)?;
  let frame_len = usize::try_from(len_u64).map_err(|_| Error::Len)?;
  let end = hdr_len.checked_add(frame_len).ok_or(Error::Len)?;
  let frame = raw.get(hdr_len..end).ok_or(Error::Eof)?;
  let val = run_decode_exact(dec, frame, max_len, max_bytes)?;
  Ok((val, end))
}

fn run_decode_inner<'a, T: Decode<'a>>(
  dec: &mut T::Dec,
  raw: &'a [u8],
  max_len: usize,
  max_bytes: usize,
  strict_exact: bool,
) -> Result<(T, bool)> {
  let budget = Cell::new(max_bytes);
  let skipped = Cell::new(false);
  let mut inp = In::frame(raw, max_len, &budget, &skipped, strict_exact)?;
  inp.charge_alloc::<T>(1)?;
  dec.populate(&mut inp, 1)?;
  inp.finish()?;
  let value = decode_one(dec);
  dec.validate()?;
  Ok((value, skipped.get()))
}

// Out-of-line so the fully inlined coder trees are optimized in isolation.
#[inline(never)]
fn encode_one<T: Encode + ?Sized>(enc: &mut T::Enc, v: &T) {
  enc.encode(v);
}

#[inline(never)]
fn decode_one<'a, T: Decode<'a>>(dec: &mut T::Dec) -> T {
  dec.decode()
}

/// Sorted `(TypeId, erased box)` set; lookups vastly outnumber insertions.
#[derive(Default)]
struct Registry(Vec<(TypeId, Erased)>);

impl Registry {
  /// SAFETY: lifetimes inside `T` are erased; callers guarantee no stale data is read.
  unsafe fn get<T: Default + Send + Sync>(&mut self) -> &mut T {
    #[inline(never)]
    fn find(reg: &mut Registry, id: TypeId, make: fn() -> Erased) -> *mut () {
      match reg.0.binary_search_by_key(&id, |(k, _)| *k) {
        Ok(i) => reg.0[i].1.ptr,
        Err(i) => {
          reg.0.insert(i, (id, make()));
          reg.0[i].1.ptr
        }
      }
    }
    let p = find(self, typeid::of::<T>(), || Erased::new(T::default()));
    // SAFETY: the entry for `TypeId(T)` always stores a `T`.
    unsafe { &mut *p.cast::<T>() }
  }

  fn remove(&mut self, id: TypeId) {
    if let Ok(i) = self.0.binary_search_by_key(&id, |(k, _)| *k) {
      self.0.remove(i);
    }
  }
}

/// `Box<T>` with its type erased.
struct Erased {
  ptr: *mut (),
  drop: unsafe fn(*mut ()),
}

// SAFETY: only constructed from `T: Send + Sync`.
unsafe impl Send for Erased {}
// SAFETY: see above.
unsafe impl Sync for Erased {}

impl Erased {
  fn new<T: Send + Sync>(t: T) -> Self {
    unsafe fn drop_box<T>(p: *mut ()) {
      // SAFETY: `p` came from `Box::<T>::into_raw`.
      drop(unsafe { Box::from_raw(p.cast::<T>()) });
    }
    Self {
      ptr: Box::into_raw(Box::new(t)).cast(),
      drop: drop_box::<T>,
    }
  }
}

impl Drop for Erased {
  fn drop(&mut self) {
    // SAFETY: `ptr` / `drop` were paired in `new`.
    unsafe { (self.drop)(self.ptr) };
  }
}
