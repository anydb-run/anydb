//! Fixed-size pool of managed receive buffers.

use std::{
  cell::RefCell,
  fmt::{Debug, Formatter, Result as FmtResult},
  io,
  mem::{ManuallyDrop, MaybeUninit, take},
  ops::Deref,
  ptr::read,
  rc::Rc,
  slice::from_raw_parts_mut,
};

use hio_trait::{IoBuf, IoBufMut, IoResult, SetLen, TXT_POOL_CFG};

use super::TXT_TOO_LARGE;
use crate::{chaos::enobufs, error::err};

/// Owner token of a managed buffer's storage.
pub struct ManagedRaw {
  /// Owner token of the rented chunk.
  data: <Vec<u8> as IoBuf>::Raw,
  /// Initialized prefix visible to the caller.
  len: usize,
  /// Pool owning the chunk.
  pool: Rc<RefCell<MockPoolInner>>,
}

/// Storage and free list of one managed buffer pool.
struct MockPoolInner {
  /// Fixed number of chunks the pool was created with.
  buf_cap: usize,
  /// Bytes in every chunk.
  buf_len: usize,
  /// Chunks currently available for rent.
  free_li: Vec<Vec<u8>>,
}

/// Fixed-size pool of managed receive buffers.
pub struct MockBufPool {
  inner: Rc<RefCell<MockPoolInner>>,
}

impl MockBufPool {
  /// Creates a pool of `buf_cap` chunks of `buf_len` initialized bytes.
  pub(crate) fn new(buf_cap: u16, buf_len: u32) -> IoResult<Self> {
    if buf_cap == 0 || buf_len == 0 {
      return Err(err(io::ErrorKind::InvalidInput, TXT_POOL_CFG));
    }
    let len =
      usize::try_from(buf_len).map_err(|_| err(io::ErrorKind::InvalidInput, TXT_TOO_LARGE))?;
    let cap = usize::from(buf_cap);
    let mut free_li = Vec::with_capacity(cap);
    for _ in 0..cap {
      free_li.push(vec![0u8; len]);
    }
    Ok(Self {
      inner: Rc::new(RefCell::new(MockPoolInner {
        buf_cap: cap,
        buf_len: len,
        free_li,
      })),
    })
  }

  /// Number of chunks the pool was created with.
  #[inline]
  pub fn total_cap(&self) -> usize {
    self.inner.borrow().buf_cap
  }

  /// Bytes in every chunk.
  #[inline]
  pub fn buf_len(&self) -> usize {
    self.inner.borrow().buf_len
  }

  /// Chunks currently available for rent.
  #[inline]
  pub fn free_cnt(&self) -> usize {
    self.inner.borrow().free_li.len()
  }

  /// Rents one chunk, or reports `ENOBUFS` when the pool is exhausted.
  pub(crate) fn alloc(&self) -> IoResult<MockManagedBuf> {
    let mut inner = self.inner.borrow_mut();
    let Some(data) = inner.free_li.pop() else {
      return Err(enobufs());
    };
    let pool = Rc::clone(&self.inner);
    Ok(MockManagedBuf { data, len: 0, pool })
  }
}

/// Buffer rented from a [`MockBufPool`] and returned on drop.
pub struct MockManagedBuf {
  data: Vec<u8>,
  len: usize,
  /// Pool owning the chunk, shared with the raw token.
  pool: Rc<RefCell<MockPoolInner>>,
}

impl MockManagedBuf {
  /// Initialized prefix visible to the caller.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.data[..self.len]
  }

  /// Total capacity of the rented chunk.
  #[inline]
  pub fn cap(&self) -> usize {
    self.data.len()
  }
}

impl Deref for MockManagedBuf {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.as_slice()
  }
}

impl AsRef<[u8]> for MockManagedBuf {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.as_slice()
  }
}

impl Debug for MockManagedBuf {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("MockManagedBuf")
      .field("len", &self.len)
      .field("cap", &self.data.len())
      .finish()
  }
}

// SAFETY: `into_raw` moves the whole owner into the token and the chunk address
// stays stable for the life of the value, while `from_raw` rebuilds the buffer
// from exactly those parts.
unsafe impl IoBuf for MockManagedBuf {
  type Raw = ManagedRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    &self.data[..self.len]
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let len = self.len;
    let me = ManuallyDrop::new(self);
    // SAFETY: `me` is never dropped, so the data vector is moved out once.
    let data = unsafe { read(&raw const me.data) };
    // SAFETY: `me` is never dropped, so the pool owner is moved out once.
    let pool = unsafe { read(&raw const me.pool) };
    // The token keeps the whole chunk alive, while `len` is the visible prefix.
    let (data_raw, ptr, _full) = data.into_raw();
    (
      ManagedRaw {
        data: data_raw,
        len,
        pool,
      },
      ptr,
      len,
    )
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let ManagedRaw {
      data: data_raw,
      len,
      pool,
    } = raw;
    // SAFETY: `data_raw` came from one un-restored decomposition of this buffer.
    let data = unsafe { <Vec<u8> as IoBuf>::from_raw(data_raw) };
    Self { data, len, pool }
  }
}

// SAFETY: the visible length never exceeds the rented chunk, and the whole
// chunk was zero-initialized when the pool was created.
unsafe impl SetLen for MockManagedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    debug_assert!(len <= self.data.len(), "length exceeds the rented chunk");
    self.len = len;
  }
}

// SAFETY: `into_raw_mut` moves the whole owner into the token and reports the
// whole rented chunk as writable starting at its stable address.
unsafe impl IoBufMut for MockManagedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let cap = self.data.len();
    let head = self.data.as_mut_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the rented chunk owns `cap` contiguous writable bytes.
    unsafe { from_raw_parts_mut(head, cap) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.data.len()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let len = self.len;
    let me = ManuallyDrop::new(self);
    // SAFETY: `me` is never dropped, so the chunk is moved out once.
    let chunk = unsafe { read(&raw const me.data) };
    // SAFETY: `me` is never dropped, so the pool owner is moved out once.
    let pool = unsafe { read(&raw const me.pool) };
    let (data_raw, ptr, cap) = chunk.into_raw_mut();
    (
      ManagedRaw {
        data: data_raw,
        len,
        pool,
      },
      ptr,
      cap,
    )
  }
}

impl Drop for MockManagedBuf {
  #[inline]
  fn drop(&mut self) {
    let chunk = take(&mut self.data);
    self.pool.borrow_mut().free_li.push(chunk);
  }
}
