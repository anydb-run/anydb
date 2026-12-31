//! Single-core pool of registered fixed buffers backed by aligned allocations.
//!
//! Each slot owns one [`AlignedBuf`] whose address stays pinned for the entire
//! life of the pool. After [`FixedBufPool::new`] registers the slot list with
//! [`FsExtDriver::register_buf_li`], ordinary positional transfers on any
//! borrowed [`FixedBuf`] (or a [`hio_buf::Slice`] carved from it) lie wholly
//! inside one registered slot, so a completion backend such as `io_uring`
//! submits `READ_FIXED` / `WRITE_FIXED` without pinning pages per call.
//!
//! The pool uses `Rc<RefCell<...>>` with zero atomics or cross-core locks. Each
//! borrowed [`FixedBuf`] holds a reference to the shared state and owns its
//! slot buffer exclusively until drop, so even a cancelled in-flight transfer
//! keeps its slot alive and unaliased until the backend finishes reaping it.

use alloc::{
  rc::{Rc, Weak},
  vec::Vec,
};
use core::{
  cell::RefCell,
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::{ManuallyDrop, MaybeUninit},
  ops::{Deref, DerefMut},
  ptr,
};

use hio_buf::{AlignedBuf, block_io_align, io_align};
use hio_trait::{ErrorKind, FsExtDriver, IoBuf, IoBufMut, IoError, IoResult, IoSliceRaw, SetLen};

/// Largest number of fixed-buffer slots the kernel table accepts (`1 << 15`).
pub const MAX_FIXED_BUF_SLOT: usize = 1 << 15;

/// Error text when the requested slot count is zero or exceeds the kernel limit.
const TXT_INVALID_SLOT_CNT: &str = "fixed buffer slot count must be in 1..=32768";

/// Error text when the block size is zero or not aligned to `align`.
const TXT_INVALID_BLOCK_SIZE: &str =
  "fixed buffer block size must be a positive multiple of alignment";

/// Error text when the requested alignment is invalid.
const TXT_INVALID_ALIGN: &str = "fixed buffer alignment must be a power of two >= io_align";

/// Error text when a source slice exceeds the slot capacity.
const TXT_COPY_OVERFLOW: &str = "source slice exceeds fixed buffer capacity";

/// Error text when a zero-pad target lies outside `len..=cap`.
const TXT_PAD_RANGE: &str = "zero-pad target must lie within len..=cap";

/// Error text when explicit unregistration finds live clones or borrowed slots.
const TXT_POOL_BUSY: &str = "fixed buffer pool still has live handles or borrowed buffers";

/// Shared single-core state owning every registered backing buffer.
struct PoolState<D: FsExtDriver> {
  /// Weak driver reference avoids a cycle when a cancelled transfer stays live.
  driver: Weak<D>,
  /// One entry per slot; `Some` while idle, `None` while borrowed by a handle.
  backing_li: Vec<Option<AlignedBuf>>,
  /// Indices of currently idle slots.
  free_li: Vec<u16>,
  /// Aligned byte size of each slot.
  block_size: usize,
  /// Guaranteed base alignment of each slot.
  align: usize,
  /// Whether `driver.register_buf_li` succeeded and has not been undone yet.
  registered: bool,
}

impl<D: FsExtDriver> PoolState<D> {
  /// Takes one idle slot and moves its backing buffer out.
  fn take(&mut self) -> Option<(u16, AlignedBuf)> {
    let slot = self.free_li.pop()?;
    let buf = self.backing_li[usize::from(slot)].take()?;
    Some((slot, buf))
  }

  /// Returns a borrowed backing buffer to its idle slot.
  fn release(&mut self, slot: u16, buf: AlignedBuf) {
    let idx = usize::from(slot);
    debug_assert!(
      self.backing_li[idx].is_none(),
      "fixed buffer slot released twice"
    );
    self.backing_li[idx] = Some(buf);
    self.free_li.push(slot);
  }

  /// Unregisters the fixed-buffer table if this state still owns a registration.
  fn unregister_if_active(&mut self) -> IoResult<()> {
    if !self.registered {
      return Ok(());
    }
    self.registered = false;
    let Some(driver) = self.driver.upgrade() else {
      return Ok(());
    };
    // SAFETY: called either from `PoolState::drop` or `FixedBufPool::unregister`
    // when no `FixedBuf` remains live or held by an in-flight transfer.
    unsafe { driver.unregister_buf_li() }
  }
}

impl<D: FsExtDriver> Drop for PoolState<D> {
  fn drop(&mut self) {
    // Unregister before `backing_li` drops so no kernel pin outlives the
    // backing allocations. Errors during drop cannot be propagated, and the
    // driver may already have torn down its ring.
    let _ = self.unregister_if_active();
  }
}

/// Per-core pool of registered fixed buffers with an explicit slot capacity.
///
/// Cloning the pool is a cheap single-core `Rc` increment sharing the same
/// registered slots and capacity limit.
pub struct FixedBufPool<D: FsExtDriver> {
  state: Rc<RefCell<PoolState<D>>>,
}

impl<D: FsExtDriver> Clone for FixedBufPool<D> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
    }
  }
}

impl<D: FsExtDriver> Debug for FixedBufPool<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let state = self.state.borrow();
    f.debug_struct("FixedBufPool")
      .field("slot_cnt", &state.backing_li.len())
      .field("free_cnt", &state.free_li.len())
      .field("block_size", &state.block_size)
      .field("registered", &state.registered)
      .finish()
  }
}

impl<D: FsExtDriver> FixedBufPool<D> {
  /// Allocates `slot_cnt` aligned blocks of `block_size` bytes with [`io_align`]
  /// alignment and registers them with `driver`.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` when `slot_cnt` is zero or exceeds
  /// [`MAX_FIXED_BUF_SLOT`], when `block_size` is zero or not a multiple of
  /// [`io_align`], or when the total byte size overflows `usize`. Returns
  /// `ErrorKind::OutOfMemory` if allocation fails, and forwards any failure
  /// returned by [`FsExtDriver::register_buf_li`] without falling back.
  pub fn new(driver: Rc<D>, slot_cnt: usize, block_size: usize) -> IoResult<Self> {
    Self::new_with_align(driver, slot_cnt, block_size, io_align())
  }

  /// Allocates `slot_cnt` blocks of `block_size` bytes aligned to at least 16 KiB
  /// (`max(io_align(), ALIGN_16K)`) and registers them with `driver`.
  pub fn new_16k(driver: Rc<D>, slot_cnt: usize, block_size: usize) -> IoResult<Self> {
    Self::new_with_align(driver, slot_cnt, block_size, block_io_align())
  }

  /// Allocates `slot_cnt` blocks of `block_size` bytes aligned to `align` and
  /// registers them with `driver`.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` when `align` is not a power of two `>= io_align()`,
  /// when `slot_cnt` is zero or exceeds [`MAX_FIXED_BUF_SLOT`], when `block_size` is
  /// zero or not a multiple of `align`, or when the total byte size overflows `usize`.
  pub fn new_with_align(
    driver: Rc<D>,
    slot_cnt: usize,
    block_size: usize,
    align: usize,
  ) -> IoResult<Self> {
    if !align.is_power_of_two() || align < io_align() {
      return Err(IoError::invalid_input(TXT_INVALID_ALIGN));
    }
    if slot_cnt == 0 || slot_cnt > MAX_FIXED_BUF_SLOT {
      return Err(IoError::invalid_input(TXT_INVALID_SLOT_CNT));
    }
    if block_size == 0 || !block_size.is_multiple_of(align) {
      return Err(IoError::invalid_input(TXT_INVALID_BLOCK_SIZE));
    }
    if slot_cnt.checked_mul(block_size).is_none() {
      return Err(IoError::invalid_input(TXT_INVALID_BLOCK_SIZE));
    }

    let mut backing_li = Vec::new();
    backing_li
      .try_reserve_exact(slot_cnt)
      .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
    let mut iov_li = Vec::new();
    iov_li
      .try_reserve_exact(slot_cnt)
      .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
    let mut free_li = Vec::new();
    free_li
      .try_reserve_exact(slot_cnt)
      .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;

    for idx in 0..slot_cnt {
      let buf = AlignedBuf::try_with_cap_align(block_size, align)
        .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
      iov_li.push(IoSliceRaw {
        ptr: buf.as_ptr(),
        len: block_size,
      });
      backing_li.push(Some(buf));
      free_li.push((slot_cnt - 1 - idx) as u16);
    }

    // SAFETY: every entry in `iov_li` points to a distinct `AlignedBuf` stored
    // in `backing_li`. On failure, `backing_li` drops immediately with no
    // active registration; on success, `PoolState::drop` unregisters before
    // `backing_li` is released.
    unsafe { driver.register_buf_li(&iov_li)? };

    Ok(Self {
      state: Rc::new(RefCell::new(PoolState {
        driver: Rc::downgrade(&driver),
        backing_li,
        free_li,
        block_size,
        align,
        registered: true,
      })),
    })
  }

  /// Byte alignment guaranteed for every slot in this pool.
  #[inline]
  pub fn align(&self) -> usize {
    self.state.borrow().align
  }

  /// Total number of registered slots (the explicit capacity limit).
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.state.borrow().backing_li.len()
  }

  /// Aligned byte capacity of each slot.
  #[inline]
  pub fn block_size(&self) -> usize {
    self.state.borrow().block_size
  }

  /// Number of slots currently idle and ready to borrow.
  #[inline]
  pub fn free_cnt(&self) -> usize {
    self.state.borrow().free_li.len()
  }

  /// Number of slots currently borrowed by live [`FixedBuf`] handles.
  #[inline]
  pub fn live_cnt(&self) -> usize {
    let state = self.state.borrow();
    state.backing_li.len() - state.free_li.len()
  }

  /// Whether this pool currently holds an active registration on its driver.
  #[inline]
  pub fn is_registered(&self) -> bool {
    self.state.borrow().registered
  }

  /// Borrows one idle registered slot, or returns `None` when the pool is at
  /// its capacity limit.
  #[inline]
  pub fn try_acquire(&self) -> Option<FixedBuf<D>> {
    let (slot, buf) = self.state.borrow_mut().take()?;
    Some(FixedBuf {
      pool: Rc::clone(&self.state),
      buf: ManuallyDrop::new(buf),
      slot,
    })
  }

  /// Unregisters the fixed-buffer table and releases every backing allocation.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` when any pool clone or [`FixedBuf`] is
  /// still alive, leaving the pool untouched. Otherwise forwards any failure
  /// from [`FsExtDriver::unregister_buf_li`].
  pub fn unregister(self) -> IoResult<()> {
    if Rc::strong_count(&self.state) > 1 {
      return Err(IoError::invalid_input(TXT_POOL_BUSY));
    }
    self.state.borrow_mut().unregister_if_active()
  }
}

/// Exclusively owned slot borrowed from a [`FixedBufPool`].
///
/// The backing allocation stays pinned in its registered slot for the entire
/// life of the pool. Dropping this handle clears its visible length and returns
/// the slot to the pool's free list.
pub struct FixedBuf<D: FsExtDriver> {
  pool: Rc<RefCell<PoolState<D>>>,
  buf: ManuallyDrop<AlignedBuf>,
  slot: u16,
}

impl<D: FsExtDriver> FixedBuf<D> {
  /// Index of this buffer in the driver's registered fixed-buffer table.
  #[inline]
  pub fn slot(&self) -> u16 {
    self.slot
  }

  /// Byte alignment guaranteed for this buffer's base address.
  #[inline]
  pub fn align(&self) -> usize {
    self.buf.align()
  }

  /// Total aligned capacity in bytes.
  #[inline]
  pub fn cap(&self) -> usize {
    self.buf.cap()
  }

  /// Visible initialized prefix length in bytes.
  #[inline]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether the visible initialized prefix is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Read-only pointer to the first byte of the slot.
  #[inline]
  pub fn as_ptr(&self) -> *const u8 {
    self.buf.as_ptr()
  }

  /// Writable pointer to the first byte of the slot.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut u8 {
    self.buf.as_mut_ptr()
  }

  /// Visible initialized prefix.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }

  /// Mutable view of the visible initialized prefix.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    self.buf.as_mut_slice()
  }

  /// Resets the visible length to zero without releasing the slot.
  #[inline]
  pub fn clear(&mut self) {
    self.buf.clear();
  }

  /// Shortens the visible length to at most `len`.
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.buf.truncate(len);
  }

  /// Sets the visible initialized prefix length.
  ///
  /// # Safety
  ///
  /// Every byte in `self.len()..len` must already be initialized and
  /// `len <= self.cap()`.
  #[inline]
  pub unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from caller contract.
    unsafe { self.buf.set_len(len) };
  }

  /// Copies `src` to the front of the slot and sets the visible length to
  /// `src.len()`.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` if `src.len() > self.cap()`.
  pub fn copy_from(&mut self, src: &[u8]) -> IoResult<()> {
    let cap = self.buf.cap();
    if src.len() > cap {
      return Err(IoError::invalid_input(TXT_COPY_OVERFLOW));
    }
    if src.is_empty() {
      self.buf.clear();
      return Ok(());
    }
    // SAFETY: `self.buf` owns `cap >= src.len()` writable bytes exclusively, so
    // `src` cannot overlap it, and `set_len` publishes exactly the copied bytes.
    unsafe {
      ptr::copy_nonoverlapping(src.as_ptr(), self.buf.as_mut_ptr(), src.len());
      self.buf.set_len(src.len());
    }
    Ok(())
  }

  /// Zero-fills `self.len()..target` and advances the visible length to `target`.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` if `target < self.len()` or
  /// `target > self.cap()`.
  pub fn zero_pad_to(&mut self, target: usize) -> IoResult<()> {
    let cur = self.buf.len();
    let cap = self.buf.cap();
    if target < cur || target > cap {
      return Err(IoError::invalid_input(TXT_PAD_RANGE));
    }
    if target > cur {
      // SAFETY: `cur..target` stays within `0..cap` and is zero-initialized
      // before `set_len(target)` exposes it.
      unsafe {
        ptr::write_bytes(self.buf.as_mut_ptr().add(cur), 0, target - cur);
        self.buf.set_len(target);
      }
    }
    Ok(())
  }
}

impl<D: FsExtDriver> Debug for FixedBuf<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("FixedBuf")
      .field("slot", &self.slot)
      .field("len", &self.buf.len())
      .field("cap", &self.buf.cap())
      .finish()
  }
}

impl<D: FsExtDriver> Deref for FixedBuf<D> {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.buf.as_slice()
  }
}

impl<D: FsExtDriver> DerefMut for FixedBuf<D> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    self.buf.as_mut_slice()
  }
}

impl<D: FsExtDriver> AsRef<[u8]> for FixedBuf<D> {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.buf.as_slice()
  }
}

impl<D: FsExtDriver> AsMut<[u8]> for FixedBuf<D> {
  #[inline]
  fn as_mut(&mut self) -> &mut [u8] {
    self.buf.as_mut_slice()
  }
}

impl<D: FsExtDriver> Drop for FixedBuf<D> {
  fn drop(&mut self) {
    // SAFETY: constructors store a live `AlignedBuf`, and `into_raw` /
    // `into_raw_mut` wrap `self` in `ManuallyDrop`, so this runs once.
    let mut buf = unsafe { ManuallyDrop::take(&mut self.buf) };
    buf.clear();
    self.pool.borrow_mut().release(self.slot, buf);
  }
}

/// Opaque ownership token produced by [`IoBuf::into_raw`] and
/// [`IoBufMut::into_raw_mut`] for [`FixedBuf`].
pub struct FixedBufRaw<D: FsExtDriver> {
  pool: Rc<RefCell<PoolState<D>>>,
  buf_raw: <AlignedBuf as IoBuf>::Raw,
  slot: u16,
}

// SAFETY: `into_raw` moves every field out without dropping and the heap
// allocation backing `AlignedBuf` keeps a fixed address until returned.
unsafe impl<D: FsExtDriver> IoBuf for FixedBuf<D> {
  type Raw = FixedBufRaw<D>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.buf.as_init()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let mut this = ManuallyDrop::new(self);
    // SAFETY: `this` is suppressed from drop, so each field moves out once.
    let pool = unsafe { ptr::read(&raw const this.pool) };
    // SAFETY: same as above.
    let buf = unsafe { ManuallyDrop::take(&mut this.buf) };
    let slot = this.slot;
    let (buf_raw, ptr, len) = buf.into_raw();
    (
      FixedBufRaw {
        pool,
        buf_raw,
        slot,
      },
      ptr,
      len,
    )
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let FixedBufRaw {
      pool,
      buf_raw,
      slot,
    } = raw;
    // SAFETY: `buf_raw` came from `AlignedBuf::into_raw` or `into_raw_mut`.
    let buf = unsafe { AlignedBuf::from_raw(buf_raw) };
    Self {
      pool,
      buf: ManuallyDrop::new(buf),
      slot,
    }
  }
}

// SAFETY: forwarded to `AlignedBuf`'s `SetLen` invariant.
unsafe impl<D: FsExtDriver> SetLen for FixedBuf<D> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from caller contract.
    unsafe { SetLen::set_len(&mut *self.buf, len) };
  }
}

// SAFETY: `as_uninit` exposes the slot's full writable capacity and
// `into_raw_mut` moves the whole owner into the token without aliasing.
unsafe impl<D: FsExtDriver> IoBufMut for FixedBuf<D> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: forwarded from caller contract.
    unsafe { self.buf.as_uninit() }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.buf.buf_cap()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let mut this = ManuallyDrop::new(self);
    // SAFETY: `this` is suppressed from drop, so each field moves out once.
    let pool = unsafe { ptr::read(&raw const this.pool) };
    // SAFETY: same as above.
    let buf = unsafe { ManuallyDrop::take(&mut this.buf) };
    let slot = this.slot;
    let (buf_raw, ptr, cap) = buf.into_raw_mut();
    (
      FixedBufRaw {
        pool,
        buf_raw,
        slot,
      },
      ptr,
      cap,
    )
  }
}
