//! Shared header and reference counting of local buffers.

use super::*;

/// Smallest block a grow allocates, so a short append does not allocate twice.
pub(super) const GROW_MIN: usize = 64;

/// Compile-time alignment of every bare block.
///
/// Matches `Vec<u8>` (`align = 1`) so allocation and deallocation pass a
/// compile-time constant without runtime `ilog2` or dynamic layout overhead.
const HEADLESS_ALIGN: usize = 1;

/// Capacity that marks a detached header in its [`RcShared`] field.
///
/// A plain block reports its real payload capacity and a pooled block reports
/// its size class, so this value identifies a header whose block lives in a
/// separate exact-size allocation.
const DETACHED_CAP: u32 = u32::MAX;

/// Custom release callback installed by a pooled owner.
type DropFn = unsafe fn(NonNull<RcShared>);

/// Header and payload of one shared allocation.
pub(super) type SharedBlock = (NonNull<RcShared>, NonNull<u8>);

/// Header prefixed to every shared allocation.
///
/// The header and the payload form one allocation, so a last-owner drop frees
/// both with a single deallocation. `drop_fn` is `None` for the contiguous
/// block this module allocates; a pooled owner may install a callback that
/// returns the block to its own cache instead.
#[repr(C)]
pub(crate) struct RcShared {
  /// Number of live owners.
  ref_cnt: Cell<u32>,
  /// Payload capacity in bytes, excluding the header.
  ///
  /// Only meaningful with a `None` release callback: a custom owner may read
  /// its payload from somewhere other than the bytes after the header.
  cap: u32,
  /// Custom release callback, or `None` for a plain deallocation.
  drop_fn: Option<DropFn>,
}

// Two 32-bit counts plus the release callback, which is one pointer wide.
#[cfg(target_pointer_width = "64")]
assert_size!(RcShared, 16);
#[cfg(target_pointer_width = "64")]
assert_align!(RcShared, 8);
#[cfg(not(target_pointer_width = "64"))]
assert_size!(RcShared, 12);
#[cfg(not(target_pointer_width = "64"))]
assert_align!(RcShared, 4);

/// Header boxed around a block whose payload the header does not own directly.
///
/// The views point into `base`, a bare allocation of `raw_cap` bytes, so the
/// block keeps its exact-size layout instead of growing by one header. `head`
/// stays the first field, which lets the reference count helpers and
/// [`crate::pool`] treat any header as an [`RcShared`] at offset zero.
#[repr(C)]
struct DetachedShared {
  /// Reference count and release callback seen by every view.
  head: RcShared,
  /// Start of the allocation every view points into.
  base: NonNull<u8>,
  /// Bytes of that allocation.
  raw_cap: usize,
}

const _: () = assert!(offset_of!(DetachedShared, head) == 0);

impl RcShared {
  /// Builds a header for a block whose release a custom owner drives.
  ///
  /// The returned value starts with one owner, so the creator hands that handle
  /// straight to the value that views the block. `cap` is reported to callers
  /// but never drives the payload base, because the custom owner keeps the
  /// data elsewhere.
  #[inline]
  pub(crate) const fn new_custom(cap: u32, drop_fn: DropFn) -> Self {
    Self {
      ref_cnt: Cell::new(1),
      cap,
      drop_fn: Some(drop_fn),
    }
  }
}

/// Allocates one `[RcShared | cap]` block and returns its header and payload.
///
/// `cap` must be positive; the payload base lies immediately after the header.
#[inline]
pub(super) fn alloc_shared(cap: usize) -> Result<SharedBlock, BufError> {
  debug_assert!(cap > 0, "a shared block requires a positive capacity");
  if cap > u32::MAX as usize {
    return Err(BufError::CapOverflow { cap });
  }
  let head = size_of::<RcShared>();
  let Some(size) = head.checked_add(cap) else {
    return Err(BufError::CapOverflow { cap });
  };
  let Ok(layout) = Layout::from_size_align(size, align_of::<RcShared>()) else {
    return Err(BufError::CapOverflow { cap });
  };
  // SAFETY: `layout` has a non-zero size because `cap > 0`.
  let raw = unsafe { alloc(layout) };
  let Some(shared_nn) = NonNull::new(raw) else {
    handle_alloc_error(layout);
  };
  // `NonNull::cast` retypes the 8-byte-aligned allocation without the
  // alignment-raising `*mut u8` cast the allocator would otherwise need.
  let shared = shared_nn.cast::<RcShared>();
  // SAFETY: the block is at least `size_of::<RcShared>()` bytes and this is the
  // only owner, so the header can be initialized in place.
  unsafe {
    shared.write(RcShared {
      ref_cnt: Cell::new(1),
      cap: cap as u32,
      drop_fn: None,
    });
  }
  // SAFETY: the header occupies the first `head` bytes of the same allocation,
  // so the payload base stays inside it.
  let data = unsafe { shared.cast::<u8>().add(head) };
  Ok((shared, data))
}

/// Allocates one bare block of exactly `cap` bytes and no header.
///
/// # Errors
/// Returns [`BufError::CapOverflow`] when the capacity cannot be represented.
#[inline]
pub(super) fn alloc_headless(cap: usize) -> Result<(NonNull<u8>, usize), BufError> {
  debug_assert!(cap > 0, "a headless block requires a positive capacity");
  if cap > u32::MAX as usize {
    return Err(BufError::CapOverflow { cap });
  }
  Ok(alloc_headless_or_abort(cap))
}

/// Allocates one bare block of `cap` bytes, aborting the process on overflow.
///
/// The hot constructors and the grow path already know the capacity fits
/// `u32`, so they take this panic-free form and keep no `Result` in the
/// allocation path.
#[inline]
pub(super) fn alloc_headless_or_abort(cap: usize) -> (NonNull<u8>, usize) {
  debug_assert!(cap > 0, "a headless block requires a positive capacity");
  if cap > u32::MAX as usize {
    cap_overflow();
  }
  let Ok(layout) = Layout::from_size_align(cap, HEADLESS_ALIGN) else {
    cap_overflow();
  };
  // SAFETY: `layout` has a non-zero size because `cap > 0`.
  let raw = unsafe { alloc(layout) };
  let Some(ptr) = NonNull::new(raw) else {
    handle_alloc_error(layout);
  };
  (ptr, cap)
}

/// Reports a capacity that no bare block can represent by aborting the process.
///
/// Kept out of line so the allocation path carries only the range check.
#[cold]
#[inline(never)]
pub(super) fn cap_overflow() -> ! {
  handle_alloc_error(Layout::new::<u8>())
}

/// Releases one bare block from [`alloc_headless`].
///
/// # Safety
///
/// `base` must come from one [`alloc_headless`] call with the same `raw_cap`,
/// and no owner may reach it afterwards.
#[inline]
pub(super) unsafe fn free_headless(base: NonNull<u8>, raw_cap: usize) {
  // SAFETY: the block came from `alloc_headless` or `Vec` with `HEADLESS_ALIGN`.
  let layout = unsafe { Layout::from_size_align_unchecked(raw_cap, HEADLESS_ALIGN) };
  // SAFETY: the layout matches the allocation and the last owner is gone.
  unsafe { dealloc(base.as_ptr(), layout) };
}

/// Boxes a detached header for an existing bare block.
///
/// The returned header starts with one owner, which the caller hands to the
/// value that first views the block.
#[inline]
pub(super) fn detached_shared(base: NonNull<u8>, raw_cap: usize) -> NonNull<RcShared> {
  debug_assert!(raw_cap > 0, "a detached block holds a payload");
  let boxed = Box::new(DetachedShared {
    // The capacity field tags the header type, because no size class reports
    // this value; the real size lives in `raw_cap`.
    head: RcShared::new_custom(DETACHED_CAP, drop_detached),
    base,
    raw_cap,
  });
  let raw = Box::into_raw(boxed);
  // SAFETY: `Box::into_raw` never returns null and `head` sits at offset zero.
  unsafe { NonNull::new_unchecked(raw) }.cast::<RcShared>()
}

/// Releases the last owner of a detached block: the header box and the block.
///
/// # Safety
///
/// `shared` must come from one [`detached_shared`] call and be its last owner.
unsafe fn drop_detached(shared: NonNull<RcShared>) {
  // SAFETY: the header is the first field of the box `detached_shared` leaked,
  // and this is its last owner.
  let boxed = unsafe { Box::from_raw(shared.cast::<DetachedShared>().as_ptr()) };
  let (base, raw_cap) = (boxed.base, boxed.raw_cap);
  drop(boxed);
  // SAFETY: the box owned one exact-size block at `base`, and its owner is gone.
  unsafe { free_headless(base, raw_cap) };
}

/// Base and whole capacity of a block this value alone owns.
///
/// Returns `None` while another owner holds a handle, or when a pooled owner
/// reclaims the block instead of the allocator, so neither case may hand the
/// bytes past the visible range back to the caller.
#[inline]
pub(super) fn unique_block(shared: NonNull<RcShared>) -> Option<(NonNull<u8>, usize)> {
  // SAFETY: the caller owns one live handle, so the header is initialized.
  let head = unsafe { shared.as_ref() };
  if head.ref_cnt.get() != 1 {
    return None;
  }
  match head.drop_fn {
    // SAFETY: a plain block keeps its payload right after the header.
    None => Some((
      unsafe { shared.cast::<u8>().add(size_of::<RcShared>()) },
      head.cap as usize,
    )),
    Some(_) if head.cap == DETACHED_CAP => {
      // SAFETY: a detached header is the first field of a live `DetachedShared`.
      let detached = unsafe { &*shared.cast::<DetachedShared>().as_ptr() };
      Some((detached.base, detached.raw_cap))
    }
    Some(_) => None,
  }
}

/// Builds a value over a block that a custom owner keeps alive.
///
/// # Safety
///
/// `shared` must point at a live header whose reference count already accounts
/// for the returned value, and `ptr..ptr + len` must lie inside its payload and
/// stay initialized while the value lives.
pub(crate) unsafe fn from_custom_shared(
  ptr: NonNull<u8>,
  len: usize,
  shared: NonNull<RcShared>,
) -> LocalBuf {
  LocalBuf::shared(ptr, len, shared)
}

/// Adds one owner to the shared block.
#[inline]
pub(super) fn inc_ref(shared: NonNull<RcShared>) {
  // SAFETY: the caller owns one live handle, so the header is initialized.
  let head = unsafe { shared.as_ref() };
  let next = head
    .ref_cnt
    .get()
    .checked_add(1)
    .expect("reference count overflows u32");
  head.ref_cnt.set(next);
}

/// Releases a plain block to the allocator.
///
/// # Safety
///
/// `shared` must address a live header of a plain block from [`alloc_shared`]
/// whose payload capacity is `cap`, and no other owner may remain.
unsafe fn free_plain(shared: NonNull<RcShared>, cap: usize) {
  let size = size_of::<RcShared>() + cap;
  // SAFETY: `alloc_shared` allocated exactly this layout, and `cap` never
  // changed since.
  let layout = unsafe { Layout::from_size_align_unchecked(size, align_of::<RcShared>()) };
  // SAFETY: the last handle is gone, so nobody else refers to the block, and
  // the layout matches the allocation.
  unsafe { dealloc(shared.as_ptr().cast::<u8>(), layout) };
}

/// Removes one owner and releases the block when the count reaches zero.
///
/// # Safety
///
/// The caller must own exactly one live handle to `shared`.
#[inline]
pub(super) unsafe fn dec_ref(shared: NonNull<RcShared>) {
  // SAFETY: the caller owns one live handle, so the header is initialized. Only
  // the count is touched here; the release path reads the remaining fields.
  let cnt = unsafe { shared.as_ref().ref_cnt.get() };
  debug_assert!(cnt > 0, "reference count underflows");
  if cnt > 1 {
    // SAFETY: the handle stays alive, so the header is still initialized.
    unsafe { shared.as_ref().ref_cnt.set(cnt - 1) };
    return;
  }
  // SAFETY: the caller owns the last handle, so the release takes it over.
  unsafe { drop_last_shared(shared) };
}

/// Releases the last owner of a shared block.
///
/// Kept out of line so the hot decrement path never loads `drop_fn` or `cap`.
///
/// # Safety
///
/// The caller must own the only live handle to `shared`, whose count is one.
#[cold]
#[inline(never)]
unsafe fn drop_last_shared(shared: NonNull<RcShared>) {
  // SAFETY: the caller owns the last handle, so the header is initialized and
  // the caller is its sole owner.
  let (drop_fn, cap) = unsafe {
    let head = shared.as_ref();
    (head.drop_fn, head.cap as usize)
  };
  if let Some(func) = drop_fn {
    // SAFETY: the callback was installed by the constructor that produced this
    // header and now owns the whole block.
    unsafe { func(shared) };
    return;
  }
  // SAFETY: the header is plain and this is its last handle.
  unsafe { free_plain(shared, cap) };
}

/// Resolves `range` against a buffer of `len` visible bytes.
pub(super) fn span_resolve(range: impl RangeBounds<usize>, len: usize) -> Range<usize> {
  // The shared core rejects a bound past the end or without a representable
  // successor instead of saturating to a silently shorter span.
  range_resolve(range.start_bound(), range.end_bound(), len, len)
    .expect("slice range out of bounds")
}
