//! Non-atomic local buffers for a thread-per-core runtime.
//!
//! [`LocalBuf`] and [`LocalBufMut`] count their owners with a plain
//! [`Cell<u32>`], so clone, slice, split and drop execute one integer increment
//! or decrement instead of a locked atomic instruction. Both types are pinned
//! to one core through `PhantomData<*mut ()>`, which keeps the non-atomic count
//! sound.
//!
//! A short payload of at most [`LocalBuf::INLINE_CAP`] bytes lives inside the value and
//! allocates nothing. A larger payload usually lives in a shared block whose
//! header carries the owner count. [`LocalBufMut`] starts alone, though: its
//! first allocation is a bare block of exactly the requested size, with no
//! header, so a 4 KiB request lands in the 4 KiB allocator size class. Freezing
//! such a block wraps it in a header, and splitting it shares that header with
//! the frozen view.

use alloc::{
  alloc::{Layout, alloc, dealloc, handle_alloc_error},
  boxed::Box,
  vec::Vec,
};
use core::{
  cell::Cell,
  fmt::{self, Debug, Formatter},
  hash::{Hash, Hasher},
  marker::PhantomData,
  mem::{MaybeUninit, align_of, forget, offset_of, replace, size_of, take},
  ops::{Deref, Range, RangeBounds},
  ptr::{self, NonNull, copy_nonoverlapping},
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::{IoBuf, IoBufMut, SetLen, assert_align, assert_size};

use crate::{BufError, slice::range_resolve};

mod codec;
mod shared;
mod write;

pub(crate) use shared::{RcShared, from_custom_shared};
use shared::{
  alloc_shared, cap_overflow, dec_ref, detached_shared, inc_ref, span_resolve, unique_block,
};
use write::Backing;
pub use write::LocalBufMut;

/// Storage strategy of a [`LocalBuf`].
enum LocalRepr {
  /// Payload stored in the value itself.
  Inline {
    /// Visible byte count, at most [`LocalBuf::INLINE_CAP`].
    len: u8,
    /// Inline payload storage.
    data: [u8; LocalBuf::INLINE_CAP],
  },
  /// Borrowed static payload; cloning and slicing allocate nothing.
  Static(&'static [u8]),
  /// View into a shared `[RcShared | data]` block.
  Shared {
    /// First visible byte.
    ptr: NonNull<u8>,
    /// Visible byte count.
    len: usize,
    /// Header of the block `ptr` lies in.
    shared: NonNull<RcShared>,
  },
}

/// Immutable, cheaply cloneable buffer with a non-atomic owner count.
///
/// The value never crosses a core boundary; `PhantomData<*mut ()>` states that
/// intent explicitly, which makes the [`Cell`] count sound.
pub struct LocalBuf {
  /// Storage strategy.
  repr: LocalRepr,
  /// Marks the value as neither `Send` nor `Sync`.
  _not_send: PhantomData<*mut ()>,
}

assert_size!(LocalBuf <= 32);

impl LocalBuf {
  /// Largest payload stored inside the value without an allocation.
  pub const INLINE_CAP: usize = 23;

  /// Creates an empty buffer that allocates nothing.
  #[inline]
  pub const fn new() -> Self {
    Self {
      repr: LocalRepr::Inline {
        len: 0,
        data: [0; Self::INLINE_CAP],
      },
      _not_send: PhantomData,
    }
  }

  /// Wraps a static payload without copying it.
  #[inline]
  pub const fn from_static(src: &'static [u8]) -> Self {
    Self {
      repr: LocalRepr::Static(src),
      _not_send: PhantomData,
    }
  }

  /// Builds a buffer from a short payload, or copies it into a shared block.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when the payload exceeds the addressable
  /// shared capacity (`u32::MAX`).
  pub fn try_copy_from_slice(src: &[u8]) -> Result<Self, BufError> {
    if src.len() <= Self::INLINE_CAP {
      let mut data = [0u8; Self::INLINE_CAP];
      data[..src.len()].copy_from_slice(src);
      Ok(Self {
        repr: LocalRepr::Inline {
          len: src.len() as u8,
          data,
        },
        _not_send: PhantomData,
      })
    } else {
      Self::try_copy_into_shared(src)
    }
  }

  /// Builds a buffer from a short payload, or copies it into a shared block.
  ///
  /// # Aborts
  /// Aborts the process when the payload exceeds the addressable shared capacity.
  pub fn copy_from_slice(src: &[u8]) -> Self {
    match Self::try_copy_from_slice(src) {
      Ok(buf) => buf,
      Err(_err) => cap_overflow(),
    }
  }

  /// Takes ownership of a vector, storing short payloads inline.
  ///
  /// A payload larger than [`Self::INLINE_CAP`] adopts the vector's heap
  /// allocation without copying when its capacity fits `u32`, so
  /// [`LocalBuf::try_into_mut`] recovers a writable buffer that still owns the
  /// same address. An inline-sized, empty, or over-capacity vector is copied
  /// instead (failing with [`BufError::CapOverflow`] if `src.len() > u32::MAX`).
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when `src.len()` exceeds `u32::MAX`.
  pub fn try_from_vec(mut src: Vec<u8>) -> Result<Self, BufError> {
    let len = src.len();
    let cap = src.capacity();
    if len <= Self::INLINE_CAP || cap == 0 || cap > u32::MAX as usize {
      return Self::try_copy_from_slice(&src);
    }
    let base = src.as_mut_ptr();
    // The adopted block now belongs to the returned value; dropping the vector
    // here would release it.
    forget(src);
    // SAFETY: a vector with a positive capacity never holds a null pointer.
    let base = unsafe { NonNull::new_unchecked(base) };
    // The adopted block keeps the vector's align-one layout, so its release
    // reproduces the exact layout the allocator handed out.
    let shared = detached_shared(base, cap);
    Ok(Self::shared(base, len, shared))
  }

  /// Takes ownership of a vector, storing short payloads inline.
  ///
  /// A payload larger than [`Self::INLINE_CAP`] adopts the vector's heap allocation
  /// without copying, so [`LocalBuf::try_into_mut`] recovers a writable buffer
  /// that still owns the same address. An inline-sized, empty or oversized
  /// vector is copied instead, and the vector releases its own allocation.
  ///
  /// # Aborts
  /// Aborts the process when `src.len()` exceeds `u32::MAX`.
  pub fn from_vec(src: Vec<u8>) -> Self {
    match Self::try_from_vec(src) {
      Ok(buf) => buf,
      Err(_err) => cap_overflow(),
    }
  }

  /// Builds a shared block from `src`, which must be non-empty.
  fn try_copy_into_shared(src: &[u8]) -> Result<Self, BufError> {
    debug_assert!(!src.is_empty(), "a shared block requires a payload");
    let (shared, data) = alloc_shared(src.len())?;
    // SAFETY: the fresh block holds `src.len()` writable bytes at `data`, and a
    // zero length touches no byte.
    unsafe { copy_nonoverlapping(src.as_ptr(), data.as_ptr(), src.len()) };
    Ok(Self::shared(data, src.len(), shared))
  }

  /// Builds a shared block from `src`, aborting on capacity overflow.
  fn copy_into_shared(src: &[u8]) -> Self {
    match Self::try_copy_into_shared(src) {
      Ok(buf) => buf,
      Err(_err) => cap_overflow(),
    }
  }

  /// Builds a value viewing `len` bytes at `ptr` inside `shared`.
  #[inline]
  fn shared(ptr: NonNull<u8>, len: usize, shared: NonNull<RcShared>) -> Self {
    Self {
      repr: LocalRepr::Shared { ptr, len, shared },
      _not_send: PhantomData,
    }
  }

  /// Builds a value viewing `len` bytes at `ptr` inside the bare block at `base`.
  ///
  /// The block is not copied: the fresh header takes ownership of it.
  #[inline]
  fn detached(ptr: NonNull<u8>, len: usize, base: NonNull<u8>, raw_cap: usize) -> Self {
    Self::shared(ptr, len, detached_shared(base, raw_cap))
  }

  /// Visible byte count.
  #[inline]
  pub fn len(&self) -> usize {
    match &self.repr {
      LocalRepr::Inline { len, .. } => *len as usize,
      LocalRepr::Static(src) => src.len(),
      LocalRepr::Shared { len, .. } => *len,
    }
  }

  /// Whether no byte is visible.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Visible bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    match &self.repr {
      LocalRepr::Inline { len, data } => &data[..*len as usize],
      LocalRepr::Static(src) => src,
      LocalRepr::Shared { ptr, len, .. } => {
        // SAFETY: the shared block holds `len` initialized bytes at `ptr`, and
        // this value keeps the block alive.
        unsafe { from_raw_parts(ptr.as_ptr(), *len) }
      }
    }
  }

  /// Returns a view of `range`, sharing a static or heap block without a copy.
  ///
  /// # Panics
  /// Panics when `range` is out of bounds.
  #[inline]
  pub fn slice(&self, range: impl RangeBounds<usize>) -> Self {
    let span = span_resolve(range, self.len());
    if span.is_empty() {
      return Self::new();
    }
    match &self.repr {
      LocalRepr::Inline { data, .. } => Self::copy_from_slice(&data[span]),
      LocalRepr::Static(src) => {
        let whole: &'static [u8] = src;
        Self::from_static(&whole[span])
      }
      LocalRepr::Shared { ptr, shared, .. } => {
        inc_ref(*shared);
        // SAFETY: `span` lies inside the visible bytes, so the advanced pointer
        // stays inside the shared allocation.
        let head = unsafe { (*ptr).add(span.start) };
        Self::shared(head, span.len(), *shared)
      }
    }
  }

  /// Removes the first `at` bytes and returns them as a new buffer.
  ///
  /// # Panics
  /// Panics when `at` exceeds the visible length.
  #[inline]
  pub fn split_to(&mut self, at: usize) -> Self {
    let total = self.len();
    assert!(at <= total, "split offset out of bounds");
    if at == 0 {
      return Self::new();
    }
    if at == total {
      return take(self);
    }
    match &mut self.repr {
      LocalRepr::Inline { len, data } => {
        let head = Self::copy_from_slice(&data[..at]);
        data.copy_within(at..total, 0);
        *len = (total - at) as u8;
        head
      }
      LocalRepr::Static(src) => {
        let whole: &'static [u8] = src;
        *src = &whole[at..];
        Self::from_static(&whole[..at])
      }
      LocalRepr::Shared { ptr, len, shared } => {
        let shared = *shared;
        inc_ref(shared);
        let head = Self::shared(*ptr, at, shared);
        // SAFETY: `at < total`, so the advanced pointer stays inside the block.
        *ptr = unsafe { (*ptr).add(at) };
        *len = total - at;
        head
      }
    }
  }

  /// Keeps the first `at` bytes and returns the rest as a new buffer.
  ///
  /// # Panics
  /// Panics when `at` exceeds the visible length.
  #[inline]
  pub fn split_off(&mut self, at: usize) -> Self {
    let total = self.len();
    assert!(at <= total, "split offset out of bounds");
    if at == total {
      return Self::new();
    }
    if at == 0 {
      return take(self);
    }
    match &mut self.repr {
      LocalRepr::Inline { len, data } => {
        let tail = Self::copy_from_slice(&data[at..total]);
        *len = at as u8;
        tail
      }
      LocalRepr::Static(src) => {
        let whole: &'static [u8] = src;
        *src = &whole[..at];
        Self::from_static(&whole[at..])
      }
      LocalRepr::Shared { ptr, len, shared } => {
        let shared = *shared;
        inc_ref(shared);
        // SAFETY: `at < total`, so the advanced pointer stays inside the block.
        let tail_ptr = unsafe { (*ptr).add(at) };
        let tail = Self::shared(tail_ptr, total - at, shared);
        *len = at;
        tail
      }
    }
  }

  /// Recovers a writable buffer when this is the only owner of a shared block.
  ///
  /// Returns the original value when the payload is inline, static, owned by a
  /// pool, or still shared. On success the whole remaining capacity becomes
  /// writable again, and an empty view reclaims the front bytes it no longer
  /// needs. The recovered buffer keeps the shared header of a detached block,
  /// so the block keeps its exact-size allocation and the header is released
  /// with the last owner.
  pub fn try_into_mut(mut self) -> Result<LocalBufMut, Self> {
    let repr = replace(
      &mut self.repr,
      LocalRepr::Inline {
        len: 0,
        data: [0; Self::INLINE_CAP],
      },
    );
    let (ptr, len, shared) = match repr {
      LocalRepr::Shared { ptr, len, shared } => (ptr, len, shared),
      other => {
        self.repr = other;
        return Err(self);
      }
    };
    let Some((base, total_cap)) = unique_block(shared) else {
      self.repr = LocalRepr::Shared { ptr, len, shared };
      return Err(self);
    };
    let (data_ptr, cap) = if len == 0 {
      (base, total_cap)
    } else {
      // SAFETY: `ptr` and `base` lie in the same allocation, so their byte
      // distance is defined and never negative.
      let off = unsafe { ptr.as_ptr().offset_from(base.as_ptr()) } as usize;
      (ptr, total_cap - off)
    };
    let out = LocalBufMut {
      ptr: data_ptr,
      len,
      cap,
      backing: Backing::Shared(shared),
      _not_send: PhantomData,
    };
    // The handle moved to `out`; a regular drop would release it a second time.
    forget(self);
    Ok(out)
  }
}

impl Clone for LocalBuf {
  #[inline]
  fn clone(&self) -> Self {
    match &self.repr {
      LocalRepr::Inline { len, data } => Self {
        repr: LocalRepr::Inline {
          len: *len,
          data: *data,
        },
        _not_send: PhantomData,
      },
      LocalRepr::Static(src) => Self::from_static(src),
      LocalRepr::Shared { ptr, len, shared } => {
        inc_ref(*shared);
        Self::shared(*ptr, *len, *shared)
      }
    }
  }
}

impl Default for LocalBuf {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for LocalBuf {
  #[inline]
  fn drop(&mut self) {
    if let LocalRepr::Shared { shared, .. } = &self.repr {
      // SAFETY: this value owns one live handle to the shared block.
      unsafe { dec_ref(*shared) };
    }
  }
}

impl_slice_deref!(imm LocalBuf);

impl PartialEq for LocalBuf {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_slice() == other.as_slice()
  }
}

impl Eq for LocalBuf {}

impl Hash for LocalBuf {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_slice().hash(state);
  }
}

impl Debug for LocalBuf {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.debug_struct("LocalBuf")
      .field("len", &self.len())
      .field("data", &self.as_slice())
      .finish()
  }
}

impl From<&'static [u8]> for LocalBuf {
  #[inline]
  fn from(src: &'static [u8]) -> Self {
    Self::from_static(src)
  }
}

impl From<&'static str> for LocalBuf {
  #[inline]
  fn from(src: &'static str) -> Self {
    Self::from_static(src.as_bytes())
  }
}

impl From<Vec<u8>> for LocalBuf {
  #[inline]
  fn from(src: Vec<u8>) -> Self {
    Self::from_vec(src)
  }
}

/// Owner token of a [`LocalBuf`] handed to the kernel.
#[derive(Debug)]
pub struct LocalRaw(LocalBuf);

// SAFETY: `into_raw` keeps the whole owner in the token and returns an address
// that never moves: an inline payload is promoted into a shared block first, so
// moving the token cannot invalidate the pointer.
unsafe impl IoBuf for LocalBuf {
  type Raw = LocalRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  fn into_raw(mut self) -> (Self::Raw, *const u8, usize) {
    if let LocalRepr::Inline { len, .. } = &self.repr
      && *len > 0
    {
      let promoted = Self::copy_into_shared(self.as_slice());
      self = promoted;
    }
    let (head, len): (*const u8, usize) = match &self.repr {
      LocalRepr::Inline { .. } => (NonNull::<u8>::dangling().as_ptr(), 0),
      LocalRepr::Static(src) => (src.as_ptr(), src.len()),
      LocalRepr::Shared { ptr, len, .. } => (ptr.as_ptr(), *len),
    };
    (LocalRaw(self), head, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw.0
  }
}
