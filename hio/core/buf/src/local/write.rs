//! Mutable local buffer and its raw token.

use core::ops::{Deref, DerefMut};

use super::{shared::*, *};

/// Storage kind of a [`LocalBufMut`] block.
///
/// A headless block is a bare allocation whose size is its `cap`, so the pair
/// needs no separate fields; the base address travels with the variant because
/// [`LocalBufMut::advance`] moves `ptr` inside the block. Any other block keeps
/// the shared header whose owner count this value holds, which lets a frozen
/// sibling, a pool or a later view share the same allocation. Each variant
/// carries one pointer and the tag makes the enum two words wide, so the whole
/// buffer stays 40 bytes on a 64-bit target.
#[derive(Clone, Copy)]
pub(super) enum Backing {
  /// Bare allocation, carrying its base so a slid `ptr` still releases it.
  Headless(NonNull<u8>),
  /// Block behind a shared header this value owns one handle of.
  Shared(NonNull<RcShared>),
}

/// Mutable buffer with a non-atomic owner count.
///
/// The value is the only writer of its visible range and never crosses a core
/// boundary; `PhantomData<*mut ()>` states that intent explicitly.
///
/// A headless value owns a bare allocation of at least its writable capacity
/// and needs no header or owner count. Freezing it, or sharing it with a frozen
/// sibling, moves it behind a `DetachedShared` header. A unique shared block
/// keeps its header when its front bytes are reclaimed, so the buffer never
/// needs a second allocation to grow.
///
/// `ptr` starts at the payload base of its block exactly while `cap` spans the
/// whole payload: every constructor, growth and front reclaim writes the pair
/// together, so only a view that begins inside the payload, after a frozen
/// split or a slice turned mutable, keeps `ptr` past the base.
pub struct LocalBufMut {
  /// First writable byte.
  pub(super) ptr: NonNull<u8>,
  /// Visible initialized byte count.
  pub(super) len: usize,
  /// Writable bytes at `ptr`.
  pub(super) cap: usize,
  /// Bare allocation or shared header this value owns one handle of.
  pub(super) backing: Backing,
  /// Marks the value as neither `Send` nor `Sync`.
  pub(super) _not_send: PhantomData<*mut ()>,
}

#[cfg(target_pointer_width = "64")]
assert_size!(LocalBufMut, 40);
assert_size!(LocalBufMut <= 40);

impl LocalBufMut {
  /// Creates an empty buffer that allocates nothing.
  #[inline]
  pub const fn new() -> Self {
    Self {
      ptr: NonNull::dangling(),
      len: 0,
      cap: 0,
      backing: Backing::Headless(NonNull::dangling()),
      _not_send: PhantomData,
    }
  }

  /// Allocates `cap` writable bytes and leaves the visible length at zero.
  ///
  /// The block is bare: it holds no header, so the allocator receives exactly
  /// `cap` bytes and a 4 KiB request fills a 4 KiB size class.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when the capacity cannot be represented.
  #[inline]
  pub fn try_with_cap(cap: usize) -> Result<Self, BufError> {
    if cap == 0 {
      return Ok(Self::new());
    }
    let (ptr, raw_cap) = alloc_headless(cap)?;
    Ok(Self::headless(ptr, raw_cap))
  }

  /// Allocates `cap` writable bytes and leaves the visible length at zero.
  ///
  /// # Aborts
  /// Aborts the process when the capacity cannot be represented in the address space.
  #[inline]
  pub fn with_cap(cap: usize) -> Self {
    if cap == 0 {
      return Self::new();
    }
    let (ptr, raw_cap) = alloc_headless_or_abort(cap);
    Self::headless(ptr, raw_cap)
  }

  /// Wraps one bare block that this value alone owns.
  #[inline]
  const fn headless(ptr: NonNull<u8>, cap: usize) -> Self {
    Self {
      ptr,
      len: 0,
      cap,
      backing: Backing::Headless(ptr),
      _not_send: PhantomData,
    }
  }

  /// Allocates a header and payload in one block and leaves the length at zero.
  ///
  /// Like [`Self::with_shared_cap`], a zero capacity needs no allocation.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when the capacity cannot be represented.
  #[inline]
  pub fn try_with_shared_cap(cap: usize) -> Result<Self, BufError> {
    if cap == 0 {
      return Ok(Self::new());
    }
    let (shared, data) = alloc_shared(cap)?;
    Ok(Self {
      ptr: data,
      len: 0,
      cap,
      backing: Backing::Shared(shared),
      _not_send: PhantomData,
    })
  }

  /// Allocates a header and payload in one block and leaves the length at zero.
  ///
  /// # Aborts
  /// Aborts the process when the capacity cannot be represented in the address space.
  #[inline]
  pub fn with_shared_cap(cap: usize) -> Self {
    match Self::try_with_shared_cap(cap) {
      Ok(buf) => buf,
      Err(_) => cap_overflow(),
    }
  }

  /// Visible initialized byte count.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Writable byte count from the first byte.
  #[inline]
  pub fn cap(&self) -> usize {
    self.cap
  }

  /// Whether no byte is visible.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Writable bytes past the visible prefix.
  #[inline]
  pub fn remaining_mut(&self) -> usize {
    self.cap - self.len
  }

  /// Visible initialized bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    // SAFETY: `ptr` starts a block of `cap >= len` writable bytes and the first
    // `len` are initialized.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  /// Mutable view of the visible initialized bytes.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    // SAFETY: this value is the only writer of its visible range, which is
    // disjoint from any read-only sibling produced by `split_to_frozen`.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
  }

  /// Hides every visible byte and reclaims the front capacity when it is the
  /// only owner of the block.
  #[inline]
  pub fn clear(&mut self) {
    self.len = 0;
    if let Some((base, total_cap)) = self.reclaim_block() {
      self.ptr = base;
      self.cap = total_cap;
    }
  }

  /// Bytes hidden at the front of a headless block, between `base` and `ptr`.
  #[inline]
  pub(super) fn headless_off(&self, base: NonNull<u8>) -> usize {
    if self.ptr == base {
      return 0;
    }
    // SAFETY: `ptr` was advanced inside this value's own block from `base`, so
    // the distance is defined and non-negative.
    unsafe { self.ptr.as_ptr().offset_from(base.as_ptr()) as usize }
  }

  /// Base and capacity of the whole block once this value alone owns it.
  ///
  /// A bare block always reports its base and whole size, and a shared header
  /// this value alone owns keeps the block and its header: the payload base and
  /// the whole capacity are enough to reclaim the front bytes, and the header
  /// is released with the last handle. Returns `None` while a sibling or a pool
  /// still owns the block.
  #[inline]
  pub(super) fn reclaim_block(&mut self) -> Option<(NonNull<u8>, usize)> {
    match self.backing {
      // An empty headless value never allocated a block to reclaim.
      Backing::Headless(base) => {
        let total_cap = self.headless_off(base) + self.cap;
        (total_cap != 0).then_some((base, total_cap))
      }
      Backing::Shared(shared) => {
        let (base, total_cap) = unique_block(shared)?;
        Some((base, total_cap))
      }
    }
  }

  /// Releases the block this value owns, leaving it empty.
  #[inline]
  fn release_block(&mut self) {
    match self.backing {
      Backing::Headless(base) => {
        let total_cap = self.headless_off(base) + self.cap;
        if total_cap != 0 {
          // SAFETY: one bare block of `total_cap` bytes was allocated from
          // `base` and this value is its only owner.
          unsafe { free_headless(base, total_cap) };
        }
      }
      // SAFETY: this value owns one live handle to the shared block.
      Backing::Shared(shared) => unsafe { dec_ref(shared) },
    }
  }

  /// Hides bytes past `len`.
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.len = self.len.min(len);
  }

  /// Ensures room for `additional` more bytes.
  ///
  /// When this is the only owner of the shared block, the prefix moves to the
  /// payload base and the reclaimed front bytes count as free space; otherwise
  /// a fresh block is allocated and the old handle released.
  ///
  /// # Aborts
  /// Aborts the process when the resulting capacity cannot be represented.
  #[inline]
  pub fn reserve(&mut self, additional: usize) {
    if self.cap - self.len >= additional {
      return;
    }
    self.reserve_slow(additional);
  }

  /// Moves the visible prefix back or grows the block for [`Self::reserve`].
  #[cold]
  #[inline(never)]
  fn reserve_slow(&mut self, additional: usize) {
    if let Some((base, total_cap)) = self.reclaim_block()
      && total_cap - self.len >= additional
    {
      if self.len > 0 && self.ptr != base {
        // SAFETY: both ranges lie in the same block, and `copy` accepts the
        // overlap between the prefix and its reclaimed front.
        unsafe { ptr::copy(self.ptr.as_ptr(), base.as_ptr(), self.len) };
      }
      self.ptr = base;
      self.cap = total_cap;
      return;
    }
    let want = match self.len.checked_add(additional) {
      Some(want) => want,
      None => cap_overflow(),
    };
    let new_cap = want
      .max(GROW_MIN)
      .max(self.cap.saturating_mul(2).min(u32::MAX as usize));
    let (new_backing, new_base, new_cap) = match self.backing {
      Backing::Shared(_) => {
        let (shared, data) = match alloc_shared(new_cap) {
          Ok(block) => block,
          Err(_) => cap_overflow(),
        };
        (Backing::Shared(shared), data, new_cap)
      }
      Backing::Headless(_) => {
        let (data, cap) = alloc_headless_or_abort(new_cap);
        (Backing::Headless(data), data, cap)
      }
    };
    if self.len > 0 {
      // SAFETY: the fresh block holds `self.len` writable bytes at `new_base`,
      // and the old prefix is initialized.
      unsafe { copy_nonoverlapping(self.ptr.as_ptr(), new_base.as_ptr(), self.len) };
    }
    self.release_block();
    self.ptr = new_base;
    self.cap = new_cap;
    self.backing = new_backing;
  }

  /// Appends `src`, growing the block when needed.
  #[inline]
  pub fn put_slice(&mut self, src: &[u8]) {
    self.reserve(src.len());
    // SAFETY: `reserve` left at least `src.len()` writable bytes after the
    // visible prefix, and a zero length reads and writes no byte, so an empty
    // source needs no separate branch.
    unsafe { copy_nonoverlapping(src.as_ptr(), self.ptr.as_ptr().add(self.len), src.len()) };
    self.len += src.len();
  }

  /// Appends one byte, growing the block when needed.
  #[inline]
  pub fn put_u8(&mut self, byte: u8) {
    self.reserve(1);
    // SAFETY: `reserve` left at least one writable byte after the visible
    // prefix.
    unsafe { self.ptr.as_ptr().add(self.len).write(byte) };
    self.len += 1;
  }

  /// Freezes the first `at` visible bytes into a read-only sibling.
  ///
  /// The sibling shares the block without copying, and the mutable value keeps
  /// the remaining bytes, so the two ranges stay disjoint. A headless block
  /// gains a detached header on the first split.
  ///
  /// # Panics
  /// Panics when `at` exceeds the visible length.
  pub fn split_to_frozen(&mut self, at: usize) -> LocalBuf {
    assert!(at <= self.len, "split offset out of bounds");
    if at == 0 {
      return LocalBuf::new();
    }
    let shared = match self.backing {
      Backing::Shared(shared) => shared,
      Backing::Headless(base) => {
        debug_assert!(self.cap != 0, "a non-empty buffer owns its block");
        let total_cap = self.headless_off(base) + self.cap;
        let shared = detached_shared(base, total_cap);
        self.backing = Backing::Shared(shared);
        shared
      }
    };
    inc_ref(shared);
    let head = LocalBuf::shared(self.ptr, at, shared);
    // SAFETY: `at <= len <= cap`, so the advanced pointer stays inside the
    // block.
    self.ptr = unsafe { self.ptr.add(at) };
    self.len -= at;
    self.cap -= at;
    head
  }

  /// Freezes the whole buffer into a read-only owner.
  ///
  /// A headless block that already holds more than [`LocalBuf::INLINE_CAP`] bytes keeps
  /// its allocation and gains a detached header; a shorter one is copied inline
  /// and its bare block is released.
  pub fn freeze(self) -> LocalBuf {
    if self.len == 0 {
      return LocalBuf::new();
    }
    let (ptr, len) = (self.ptr, self.len);
    match self.backing {
      Backing::Shared(shared) => {
        let out = LocalBuf::shared(ptr, len, shared);
        // The handle moved to `out`; a regular drop would release it twice.
        forget(self);
        out
      }
      Backing::Headless(base) => {
        debug_assert!(self.cap != 0, "a non-empty buffer owns its block");
        if len <= LocalBuf::INLINE_CAP {
          // The copy is complete before `self` drops the bare block.
          return LocalBuf::copy_from_slice(self.as_slice());
        }
        let total_cap = self.headless_off(base) + self.cap;
        let out = LocalBuf::detached(ptr, len, base, total_cap);
        forget(self);
        out
      }
    }
  }

  /// Sets the visible initialized length.
  ///
  /// # Safety
  /// Every byte in `len()`..`len` must already be initialized, and
  /// `len <= self.cap()`.
  #[inline]
  pub unsafe fn set_len(&mut self, len: usize) {
    self.len = len;
  }
}

impl Default for LocalBufMut {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for LocalBufMut {
  #[inline]
  fn drop(&mut self) {
    self.release_block();
  }
}

impl_slice_deref!(mut LocalBufMut);

impl Debug for LocalBufMut {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.debug_struct("LocalBufMut")
      .field("len", &self.len)
      .field("cap", &self.cap)
      .field("data", &self.as_slice())
      .finish()
  }
}

/// Owner token of a [`LocalBufMut`] handed to the kernel.
#[derive(Debug)]
pub struct LocalMutRaw(LocalBufMut);

// SAFETY: `into_raw` moves the whole owner into the token and the data address
// stays stable for the life of the allocation.
unsafe impl IoBuf for LocalBufMut {
  type Raw = LocalMutRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let head = self.ptr.as_ptr();
    let len = self.len;
    (LocalMutRaw(self), head, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw.0
  }
}

// SAFETY: any length up to the capacity is representable, and the caller
// guarantees that the bytes below it are initialized.
unsafe impl SetLen for LocalBufMut {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from this method's contract.
    unsafe { LocalBufMut::set_len(self, len) };
  }
}

// SAFETY: `as_uninit` exposes the whole capacity from the owner's own pointer,
// and `into_raw_mut` moves the whole owner into the token.
unsafe impl IoBufMut for LocalBufMut {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: `ptr` starts `cap` writable bytes owned by this value, and the
    // empty case keeps a non-null aligned dangling address with a zero length.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr().cast::<MaybeUninit<u8>>(), self.cap) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.cap
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let head = self.ptr.as_ptr();
    let cap = self.cap;
    (LocalMutRaw(self), head, cap)
  }
}
