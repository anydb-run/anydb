//! Loop-owned managed buffer pool shared by every network backend.

use alloc::rc::{Rc, Weak};
use core::{cell::Cell, mem::MaybeUninit, ops::Deref};

use hio_trait::{
  ErrorKind, IoBuf, IoBufMut, IoError, IoResult, ReclaimHook, SetLen, TXT_POOL_CFG, assert_size,
};

use crate::pool::{BufPool, PooledBuf, SizeClass};

/// RAII lease tracking one acquired [`ManagedBuf`] against its pool's `buf_cap`.
#[derive(Debug)]
struct QuotaLease(Option<Rc<Cell<usize>>>);

impl Drop for QuotaLease {
  #[inline]
  fn drop(&mut self) {
    if let Some(live_cnt) = self.0.take() {
      let cur = live_cnt.get();
      debug_assert!(cur > 0, "managed buffer quota underflows");
      live_cnt.set(cur.saturating_sub(1));
    }
  }
}

/// Opaque raw-decomposition token for [`ManagedBuf`].
#[derive(Debug)]
pub struct ManagedRaw {
  raw: <PooledBuf as IoBuf>::Raw,
  cap: u32,
  quota: QuotaLease,
}

/// Handle to one managed buffer pool owned by a loop.
pub struct ManagedBufPool {
  /// Arenas serving the blocks. `BufPool` already shares its state through one
  /// `Rc`, so holding it by value avoids a second pointer hop per allocation.
  pool: BufPool,
  /// Buffers currently rented through [`Self::acquire`] on this handle.
  live_cnt: Rc<Cell<usize>>,
  /// Buffers the pool may hand out at once.
  buf_cap: u16,
  /// Visible capacity ceiling of every buffer handed out by [`Self::acquire`].
  buf_len: u32,
  /// Size class covering `buf_len`, resolved once at construction.
  class: SizeClass,
}

/// Validates managed buffer pool dimensions `(buf_cap, buf_len)`.
///
/// # Errors
///
/// Returns [`ErrorKind::InvalidInput`] when either dimension is zero.
#[inline]
pub fn check_pool_cfg(buf_cap: u16, buf_len: u32) -> IoResult<()> {
  if buf_cap == 0 || buf_len == 0 {
    return Err(IoError::invalid_input(TXT_POOL_CFG));
  }
  Ok(())
}

impl ManagedBufPool {
  /// Builds one [`ManagedBufPool`] and registers its reclaim hook via `register`.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::InvalidInput`] when `buf_cap` or `buf_len` is zero,
  /// or when no size class can hold `buf_len`.
  pub fn build_and_register(
    buf_cap: u16,
    buf_len: u32,
    register: impl FnOnce(Weak<dyn ReclaimHook>),
  ) -> IoResult<Self> {
    let pool = BufPool::new();
    let hook = pool.reclaim_weak();
    let managed =
      Self::try_new(pool, buf_cap, buf_len).map_err(|_| IoError::invalid_input(TXT_POOL_CFG))?;
    register(hook);
    Ok(managed)
  }

  /// Validated constructor for one managed pool.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::InvalidInput`] when `buf_cap` or `buf_len` is zero,
  /// or when no size class can hold `buf_len`.
  #[inline]
  pub fn try_new(pool: BufPool, buf_cap: u16, buf_len: u32) -> IoResult<Self> {
    let class = SizeClass::for_size(buf_len as usize)
      .filter(|_| buf_cap != 0 && buf_len != 0)
      .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?;
    Ok(Self {
      pool,
      live_cnt: Rc::new(Cell::new(0)),
      buf_cap,
      buf_len,
      class,
    })
  }

  /// Buffers the pool may hand out at once.
  #[inline]
  pub fn buf_cap(&self) -> u16 {
    self.buf_cap
  }

  /// Requested visible length of every buffer.
  #[inline]
  pub fn buf_len(&self) -> u32 {
    self.buf_len
  }

  /// Buffers currently rented from this managed pool handle.
  #[inline]
  pub fn live_buf_cnt(&self) -> usize {
    self.live_cnt.get()
  }

  /// Blocks of `class` currently rented from the backing pool.
  #[inline]
  pub fn live_block_cnt(&self, class: SizeClass) -> usize {
    self.pool.live_block_cnt(class)
  }

  /// Arenas currently mapped by the backing pool.
  #[inline]
  pub fn total_arena_cnt(&self) -> usize {
    self.pool.total_arena_cnt()
  }

  /// Bytes currently mapped by the backing pool.
  #[inline]
  pub fn mapped_byte_cnt(&self) -> usize {
    self.pool.mapped_byte_cnt()
  }

  /// Borrows one block of `class` with the whole block as its capacity ceiling.
  ///
  /// This explicit path bypasses the `buf_cap` budget and the `buf_len` ceiling:
  /// the caller names the class it wants and receives the full block.
  #[inline]
  pub fn alloc_class(&self, class: SizeClass) -> ManagedBuf {
    self.borrow(class, class.block_size(), QuotaLease(None))
  }

  /// Borrows one block covering the requested buffer length.
  ///
  /// The handle exposes at most `buf_len` bytes to the kernel, so every backend
  /// offers the same receive window even when the covering size class is larger.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::WouldBlock`] once `buf_cap` blocks are already
  /// borrowed from this pool handle, counting blocks the kernel still owns.
  #[inline]
  pub fn acquire(&self) -> IoResult<ManagedBuf> {
    let live = self.live_cnt.get();
    if live >= usize::from(self.buf_cap) {
      return Err(IoError::would_block());
    }
    self.live_cnt.set(live + 1);
    Ok(self.borrow(
      self.class,
      self.buf_len as usize,
      QuotaLease(Some(Rc::clone(&self.live_cnt))),
    ))
  }

  /// Borrows a block of `class` with `cap` as its visible ceiling.
  #[inline]
  fn borrow(&self, class: SizeClass, cap: usize, quota: QuotaLease) -> ManagedBuf {
    ManagedBuf {
      buf: self.pool.alloc(class),
      cap: cap as u32,
      quota,
    }
  }
}

/// Buffer borrowed from a [`ManagedBufPool`] and returned on drop.
///
/// The wrapper owns no storage of its own: every decomposition hands the
/// pooled block's own token to the kernel, so a managed receive reaches the
/// kernel without an intermediate allocation.
pub struct ManagedBuf {
  /// Block borrowed from the shared pool.
  buf: PooledBuf,
  /// Visible capacity ceiling, at most the block size.
  cap: u32,
  /// Quota lease released when the buffer or its raw token drops.
  quota: QuotaLease,
}

#[cfg(target_pointer_width = "64")]
assert_size!(ManagedBuf, 40);
#[cfg(not(target_pointer_width = "64"))]
assert_size!(ManagedBuf, 24);

impl ManagedBuf {
  /// Visible initialized byte count.
  #[inline]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Visible capacity ceiling, initialized and not.
  #[inline]
  pub fn cap(&self) -> usize {
    self.cap as usize
  }

  /// Whether no byte is visible.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Size class of the block.
  #[inline]
  pub fn class(&self) -> SizeClass {
    self.buf.class()
  }

  /// Visible initialized bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }
}

impl Deref for ManagedBuf {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.buf.as_slice()
  }
}

impl AsRef<[u8]> for ManagedBuf {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.buf.as_slice()
  }
}

// SAFETY: the pooled block never moves while the pool keeps its arena mapped,
// and the wrapper forwards both decomposition directions unchanged, so the
// token owns exactly the allocation the kernel was offered.
unsafe impl IoBuf for ManagedBuf {
  type Raw = ManagedRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.buf.as_slice()
  }

  #[inline]
  fn buf_ptr(&self) -> *const u8 {
    self.buf.as_ptr()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let (raw, ptr, len) = IoBuf::into_raw(self.buf);
    (
      ManagedRaw {
        raw,
        cap: self.cap,
        quota: self.quota,
      },
      ptr,
      len,
    )
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: the token comes from one decomposition of this wrapper, which
    // always delegates to the pooled block.
    let ManagedRaw { raw, cap, quota } = raw;
    // SAFETY: `raw` is the pooled token from the same decomposition.
    let buf = unsafe { <PooledBuf as IoBuf>::from_raw(raw) };
    Self { buf, cap, quota }
  }
}

// SAFETY: the pooled block represents any prefix up to its capacity, and the
// caller guarantees that every byte below the new length is initialized. The
// handle never publishes more than the managed capacity ceiling.
unsafe impl SetLen for ManagedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    debug_assert!(len <= self.cap(), "length exceeds managed capacity");
    // SAFETY: forwarded from this method's contract.
    unsafe { SetLen::set_len(&mut self.buf, len) };
  }
}

// SAFETY: `as_uninit` exposes the whole block from the owner's own base
// address up to the visible ceiling, and `into_raw_mut` moves the whole owner
// into the pooled token.
unsafe impl IoBufMut for ManagedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let cap = self.cap();
    // SAFETY: forwarded from this method's contract to the pooled block, whose
    // own capacity covers the visible ceiling.
    unsafe { &mut IoBufMut::as_uninit(&mut self.buf)[..cap] }
  }

  #[inline]
  fn buf_mut_ptr(&mut self) -> *mut u8 {
    self.buf.as_mut_ptr()
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.cap()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let (raw, ptr, _) = IoBufMut::into_raw_mut(self.buf);
    (
      ManagedRaw {
        raw,
        cap: self.cap,
        quota: self.quota,
      },
      ptr,
      self.cap as usize,
    )
  }
}
