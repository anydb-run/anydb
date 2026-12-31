//! Pooled buffer handle and its buffer traits.

use core::ops::{Deref, DerefMut};

use hio_trait::assert_size;

use super::*;
use crate::local::from_custom_shared;

/// Bits of [`PooledBuf::meta`] holding the visible length.
///
/// The largest block is 64 KiB, so 17 bits cover every length through the whole
/// block.
const LEN_BIT_CNT: u32 = 17;

/// Mask of the visible-length field.
const LEN_MASK: u32 = (1 << LEN_BIT_CNT) - 1;

/// Shift of the three-bit size-class field.
const CLASS_SHIFT: u32 = LEN_BIT_CNT;

/// Mask of the size-class field.
const CLASS_MASK: u32 = 0b111;

/// Shift of the six-bit arena-slot field.
const SLOT_SHIFT: u32 = CLASS_SHIFT + 3;

/// Mask of the arena-slot field.
const SLOT_MASK: u32 = 0b11_1111;

/// Shift of the maybe-uninitialized flag.
const UNINIT_SHIFT: u32 = SLOT_SHIFT + 6;

/// Mask of the maybe-uninitialized flag.
const UNINIT_MASK: u32 = 1 << UNINIT_SHIFT;

/// Packs the tags of a freshly claimed block into [`PooledBuf::meta`].
#[inline]
const fn pack_meta(class: SizeClass, slot_idx: u8, maybe_uninit: bool) -> u32 {
  ((class as u32) << CLASS_SHIFT)
    | ((slot_idx as u32) << SLOT_SHIFT)
    | ((maybe_uninit as u32) << UNINIT_SHIFT)
}

const _: () = assert!(SizeClass::K64 as u32 + 1 == CLASS_CNT as u32);
const _: () = assert!(SizeClass::K64.block_size() < (1 << LEN_BIT_CNT));
const _: () = assert!(SizeClass::K1.block_per_arena() <= (1 << 6));

/// Header and pool identity stored in the box a frozen buffer hands out.
#[repr(C)]
pub(super) struct PooledShared {
  /// Header seen by every [`LocalBuf`] view of the block.
  header: RcShared,
  /// Pool that owns the arena, cloned so it outlives every handle.
  pool: Rc<PoolInner>,
  /// Class the block belongs to.
  class: SizeClass,
  /// Arena the block came from.
  arena_idx: u32,
  /// Slot the block occupies inside its arena.
  slot_idx: u8,
  /// Whether any byte in the block may be uninitialized.
  maybe_uninit: bool,
}

const _: () = assert!(offset_of!(PooledShared, header) == 0);

/// Returns a frozen block to its pool and caches its header for the next freeze.
///
/// # Safety
///
/// `shared` must come from one [`PooledBuf::freeze`] call that installed this
/// callback, and this must be the last owner of its header.
unsafe fn drop_pooled_shared(shared: NonNull<RcShared>) {
  let hdr = shared.cast::<PooledShared>();
  // SAFETY: the header sits at offset zero of the allocation `freeze` produced,
  // and the last owner is calling now, so reading it moves every field out
  // exactly once.
  let PooledShared {
    pool,
    class,
    arena_idx,
    slot_idx,
    maybe_uninit,
    ..
  } = unsafe { ptr::read(hdr.as_ptr()) };
  pool.release_block(class, arena_idx, slot_idx, maybe_uninit);
  pool.recycle_shared(hdr);
  // Dropping the pool handle here releases the cache when this header was the
  // last owner of the shared state.
}

/// Writable buffer borrowed from a [`BufPool`].
///
/// The block returns to its pool when the value, a frozen view, or a token is
/// dropped, so a cancelled operation cannot leak it. The value is
/// `!Send + !Sync` because the pool state is single-core.
pub struct PooledBuf {
  /// First byte of the block.
  pub(super) ptr: NonNull<u8>,
  /// Pool the block returns to.
  pub(super) pool: Rc<PoolInner>,
  /// Arena the block came from.
  pub(super) arena_idx: u32,
  /// Packed `[len: 17][class: 3][slot: 6][maybe_uninit: 1]`.
  ///
  /// The block size follows from the class, so only the visible length and the
  /// three small tags need storage beside the pointer, the pool handle and the
  /// arena index.
  pub(super) meta: u32,
}

#[cfg(target_pointer_width = "64")]
assert_size!(PooledBuf, 24);
#[cfg(not(target_pointer_width = "64"))]
assert_size!(PooledBuf, 16);

impl PooledBuf {
  /// Builds a buffer over a freshly claimed block.
  #[inline]
  pub(super) fn new(
    ptr: NonNull<u8>,
    pool: Rc<PoolInner>,
    class: SizeClass,
    arena_idx: u32,
    slot_idx: u8,
    maybe_uninit: bool,
  ) -> Self {
    Self {
      ptr,
      pool,
      arena_idx,
      meta: pack_meta(class, slot_idx, maybe_uninit),
    }
  }

  /// Visible initialized byte count.
  #[inline]
  pub fn len(&self) -> usize {
    (self.meta & LEN_MASK) as usize
  }

  /// Bytes in the whole block.
  #[inline]
  pub fn cap(&self) -> usize {
    self.class().block_size()
  }

  /// Size class of the block.
  #[inline]
  pub fn class(&self) -> SizeClass {
    let idx = ((self.meta >> CLASS_SHIFT) & CLASS_MASK) as usize;
    // SAFETY: `pack_meta` stores a class index below `CLASS_CNT`, and the
    // compile-time assertions above pin the enum to that bound.
    unsafe { *CLASS_LI.get_unchecked(idx) }
  }

  /// Slot the block occupies in its arena.
  #[inline]
  fn slot_idx(&self) -> u8 {
    ((self.meta >> SLOT_SHIFT) & SLOT_MASK) as u8
  }

  /// Whether `as_uninit_mut` exposed the whole block since the last claim.
  #[inline]
  fn maybe_uninit(&self) -> bool {
    self.meta & UNINIT_MASK != 0
  }

  /// Stores a visible length that already fits the block.
  #[inline]
  fn set_meta_len(&mut self, len: usize) {
    self.meta = (self.meta & !LEN_MASK) | len as u32;
  }

  /// Whether no byte is visible.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Hides every visible byte without returning the block.
  #[inline]
  pub fn clear(&mut self) {
    self.meta &= !LEN_MASK;
  }

  /// Hides bytes past `len`.
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    if len < self.len() {
      self.set_meta_len(len);
    }
  }

  /// Visible initialized bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    // SAFETY: `ptr` starts a block of `cap >= len` bytes owned by this value,
    // and the first `len` are initialized.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len()) }
  }

  /// Mutable view of the visible initialized bytes.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    // SAFETY: this value is the only writer of its block, and the first `len`
    // bytes are initialized.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr(), self.len()) }
  }

  /// Mutable whole block as possibly uninitialized bytes, independent of [`Self::len`].
  ///
  /// The returned slice starts at the block base and spans [`Self::cap`] bytes,
  /// so writes below or above the visible range keep the current length.
  ///
  /// # Safety
  ///
  /// Every byte in `0..self.len()` must stay initialized until the next
  /// [`Self::open_mut`] or [`SetLen::set_len`] call. The block is tainted so a
  /// later [`Self::open_mut`] zero-fills the tail, but the visible prefix is
  /// never repaired.
  #[inline]
  pub unsafe fn as_uninit_mut(&mut self) -> &mut [MaybeUninit<u8>] {
    self.meta |= UNINIT_MASK;
    // SAFETY: this value is the only writer of its block, which spans `cap`
    // writable bytes, and a `MaybeUninit<u8>` has the same layout as a byte.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr().cast::<MaybeUninit<u8>>(), self.cap()) }
  }

  /// Zero-fills `self.len..self.cap` once when a caller may have written `MaybeUninit::uninit`.
  #[cold]
  #[inline(never)]
  fn init_all_cold(&mut self) {
    let len = self.len();
    let tail = self.cap() - len;
    if tail > 0 {
      // SAFETY: `0..len` is already initialized; writing zeroes across
      // `len..cap` initializes every remaining byte of the block.
      unsafe { ptr::write_bytes(self.ptr.as_ptr().add(len), 0, tail) };
    }
    self.meta &= !UNINIT_MASK;
  }

  /// Exposes `offset..offset + need` as an initialized mutable byte slice,
  /// extending the visible length to at least `offset + need`.
  ///
  /// Blocks freshly mapped from the kernel or recycled without `as_uninit_mut`
  /// already contain initialized bytes, avoiding a per-record zero-fill; only
  /// blocks tainted by an exclusive `MaybeUninit` view are cleared on demand.
  ///
  /// # Panics
  /// Panics when `offset > self.cap()` or `offset + need > self.cap()`.
  #[inline]
  pub fn open_mut(&mut self, offset: usize, need: usize) -> &mut [u8] {
    let cap = self.cap();
    assert!(
      offset <= cap,
      "offset {offset} exceeds buffer capacity {cap}"
    );
    assert!(
      need <= cap - offset,
      "range {offset}..+{need} exceeds buffer capacity {cap}"
    );
    let end = offset + need;
    if self.maybe_uninit() {
      self.init_all_cold();
    }
    if end > self.len() {
      self.set_meta_len(end);
    }
    // SAFETY: either all `cap` bytes remained initialized from allocation and
    // subsequent byte writes, or `init_all_cold` just initialized the block.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr().add(offset), need) }
  }

  /// First byte of the whole block.
  ///
  /// The pointer stays valid for [`Self::cap`] bytes for as long as this value
  /// owns the block, even while [`Self::len`] is zero.
  #[inline]
  pub fn as_ptr(&self) -> *const u8 {
    self.ptr.as_ptr()
  }

  /// Mutable first byte of the whole block.
  ///
  /// The pointer stays valid for [`Self::cap`] bytes and is the only writable
  /// view while this value owns the block.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut u8 {
    self.ptr.as_ptr()
  }

  /// Sets the visible initialized length.
  ///
  /// # Safety
  /// Every byte in `len()`..`len` must already be initialized, and
  /// `len <= self.cap()`.
  #[inline]
  pub unsafe fn set_len(&mut self, len: usize) {
    debug_assert!(len <= self.cap(), "length exceeds capacity");
    self.set_meta_len(len);
  }

  /// Freezes the visible bytes into a read-only buffer that shares the block.
  ///
  /// The header keeps the pool alive, so the block returns to the right arena
  /// even when every [`BufPool`] handle is already dropped. An empty value
  /// returns the block immediately. A non-empty value reuses a cached header,
  /// so a steady freeze/drop cycle allocates nothing.
  pub fn freeze(self) -> LocalBuf {
    if self.is_empty() {
      return LocalBuf::new();
    }
    let me = ManuallyDrop::new(self);
    let head = me.ptr;
    let len = me.len();
    // SAFETY: the value is never dropped, so its pool handle is moved into the
    // header exactly once; every other field is `Copy` and read in place.
    let pool = unsafe { ptr::read(&raw const me.pool) };
    let shared = pool.take_shared();
    // SAFETY: `take_shared` handed over one live `PooledShared` allocation;
    // writing every field initializes it before any reader can see it.
    unsafe {
      shared.as_ptr().write(PooledShared {
        header: RcShared::new_custom(me.cap() as u32, drop_pooled_shared),
        pool,
        class: me.class(),
        arena_idx: me.arena_idx,
        slot_idx: me.slot_idx(),
        maybe_uninit: me.maybe_uninit(),
      });
    }
    // SAFETY: the header owns one handle to the live block, `head..head + len`
    // is initialized inside it, and the header keeps the pool alive.
    unsafe { from_custom_shared(head, len, shared.cast::<RcShared>()) }
  }
}

impl Debug for PooledBuf {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.debug_struct("PooledBuf")
      .field("class", &self.class())
      .field("len", &self.len())
      .field("cap", &self.cap())
      .field("data", &self.as_slice())
      .finish()
  }
}

impl Drop for PooledBuf {
  #[inline]
  fn drop(&mut self) {
    self.pool.release_block(
      self.class(),
      self.arena_idx,
      self.slot_idx(),
      self.maybe_uninit(),
    );
  }
}

impl_slice_deref!(mut PooledBuf);

/// Owner token of a [`PooledBuf`] handed to the kernel.
#[derive(Debug)]
pub struct PooledRaw(PooledBuf);

// SAFETY: `into_raw` moves the whole owner into the token and the block address
// never moves while the pool keeps the mapping alive.
unsafe impl IoBuf for PooledBuf {
  type Raw = PooledRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let head = self.ptr.as_ptr();
    let len = self.len();
    (PooledRaw(self), head, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw.0
  }
}

// SAFETY: any length up to the block size is representable, and the caller
// guarantees that the bytes below it are initialized.
unsafe impl SetLen for PooledBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from this method's contract.
    unsafe { PooledBuf::set_len(self, len) };
  }
}

// SAFETY: `as_uninit` exposes the whole block from the owner's own pointer, and
// `into_raw_mut` moves the whole owner into the token.
unsafe impl IoBufMut for PooledBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: forwarded from this method's contract to the whole-block view.
    unsafe { self.as_uninit_mut() }
  }

  #[inline]
  fn buf_mut_ptr(&mut self) -> *mut u8 {
    self.ptr.as_ptr()
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.cap()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let head = self.ptr.as_ptr();
    let cap = self.cap();
    (PooledRaw(self), head, cap)
  }
}
