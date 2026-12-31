// Only the file and TCP vector paths draw from this pool; `net_ext` stages its
// datagram tables in its own slot, so a net-only build must not compile this.
#![cfg(all(target_os = "linux", any(feature = "tcp", feature = "fs")))]

//! Driver-owned scratch buffers reused by short-path opens and the small
//! scatter/gather tables of file and vectored TCP transfers.
//!
//! A pooled buffer keeps one fixed heap address for the whole request, so a
//! kernel entry may keep pointing at it after the owning future moves. The pool
//! lives behind its own reference-counted cell instead of the driver cell, so a
//! token may be released from inside `reap` (while the driver is borrowed) or
//! while the driver is being torn down without re-entering a borrowed state.
//!
//! Idle buffers are bounded by [`SCRATCH_KEEP`] between reclamations, and the
//! periodic idle reclaim trims each pool back to its own retention limit.

use std::{
  cell::RefCell,
  mem::{ManuallyDrop, MaybeUninit, align_of, size_of},
  ptr,
  rc::Rc,
};

use hio_trait::{IoSliceMutRaw, IoSliceRaw};
use libc::iovec;

use crate::{cancel::CTX_BYTE_CNT, uring::SCRATCH_KEEP};

/// Pooled short-path buffer size: a path shorter than this fits with its NUL.
#[cfg(feature = "fs")]
pub(crate) const PATH_BUF_LEN: usize = 256;

/// Entries in one pooled scatter/gather table.
pub(crate) const IOV_BUF_LEN: usize = 8;

/// `iovec` entries kept inside the slot context instead of a staged table.
const INLINE_IOV_CNT: usize = 2;

/// Alignment the slot context guarantees for its overlay.
const SLOT_CTX_ALIGN: usize = 8;

const _: () = assert!(size_of::<IoSliceRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceRaw>() == align_of::<iovec>());
const _: () = assert!(size_of::<IoSliceMutRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceMutRaw>() == align_of::<iovec>());
const _: () = assert!(size_of::<[IoSliceRaw; INLINE_IOV_CNT]>() <= CTX_BYTE_CNT);
const _: () = assert!(size_of::<[IoSliceMutRaw; INLINE_IOV_CNT]>() <= CTX_BYTE_CNT);
const _: () = assert!(align_of::<[IoSliceRaw; INLINE_IOV_CNT]>() <= SLOT_CTX_ALIGN);
const _: () = assert!(align_of::<[IoSliceMutRaw; INLINE_IOV_CNT]>() <= SLOT_CTX_ALIGN);

/// Idle short-path buffers retained after one idle reclamation.
#[cfg(feature = "fs")]
const PATH_KEEP: usize = 8;

/// Idle scatter/gather tables retained per direction after one reclamation.
const IOV_KEEP: usize = 16;

/// Shared handle to the scratch pools of one driver.
pub(crate) type PoolRef = Rc<RefCell<ScratchPool>>;

/// Element type of one pinned scratch allocation.
///
/// The kernel may hold a pointer into the allocation after the owning future
/// moves, so the buffer itself lives in a `Box` whose address never changes.
pub(crate) trait Pinned: Sized + 'static {
  /// Contents of a freshly allocated buffer.
  const INIT: Self;

  /// Takes one buffer from the pool that stores this type.
  fn take(pool: &mut ScratchPool) -> Box<Self>;

  /// Returns one buffer to the pool that stores this type.
  fn give(pool: &mut ScratchPool, buf: Box<Self>);
}

/// Idle buffers of one element type.
struct PinnedPool<T> {
  /// Reusable allocations, each at a fixed heap address.
  idle_li: Vec<Box<T>>,
  /// Idle entries retained after one reclamation.
  keep: usize,
}

impl<T: Pinned> PinnedPool<T> {
  /// Builds an empty pool that keeps `keep` idle entries.
  const fn new(keep: usize) -> Self {
    Self {
      idle_li: Vec::new(),
      keep,
    }
  }

  /// Takes one buffer, allocating when the pool is empty.
  #[inline]
  fn take(&mut self) -> Box<T> {
    self.idle_li.pop().unwrap_or_else(|| Box::new(T::INIT))
  }

  /// Returns one buffer to the pool.
  #[inline]
  fn give(&mut self, buf: Box<T>) {
    if self.idle_li.len() < SCRATCH_KEEP {
      self.idle_li.push(buf);
    }
  }

  /// Whether this pool holds an idle buffer above `keep` or an oversized slab.
  #[inline]
  fn is_dirty(&self) -> bool {
    pool_dirty(self.idle_li.len(), self.idle_li.capacity(), self.keep)
  }

  /// Drops idle buffers above `keep` and releases excess slab capacity.
  fn trim(&mut self) {
    trim_li(&mut self.idle_li, self.keep);
  }
}

/// Idle buffers owned by one driver.
pub(crate) struct ScratchPool {
  /// Short path buffers available for an open.
  #[cfg(feature = "fs")]
  path_pool: PinnedPool<[u8; PATH_BUF_LEN]>,
  /// Read-side scatter/gather tables available for one transfer.
  iov_mut_pool: PinnedPool<[IoSliceMutRaw; IOV_BUF_LEN]>,
  /// Write-side scatter/gather tables available for one transfer.
  iov_pool: PinnedPool<[IoSliceRaw; IOV_BUF_LEN]>,
}

impl Default for ScratchPool {
  fn default() -> Self {
    Self {
      #[cfg(feature = "fs")]
      path_pool: PinnedPool::new(PATH_KEEP),
      iov_mut_pool: PinnedPool::new(IOV_KEEP),
      iov_pool: PinnedPool::new(IOV_KEEP),
    }
  }
}

impl ScratchPool {
  /// Builds an empty pool behind its shared handle.
  pub(crate) fn new() -> PoolRef {
    Rc::new(RefCell::new(Self::default()))
  }

  /// Takes one buffer of type `T`, allocating when the pool is empty.
  #[inline]
  fn take<T: Pinned>(&mut self) -> Box<T> {
    T::take(self)
  }

  /// Returns one buffer of type `T` to the pool.
  #[inline]
  fn give<T: Pinned>(&mut self, buf: Box<T>) {
    T::give(self, buf);
  }

  /// Idle short-path buffers, for observability and tests.
  #[inline]
  #[cfg(feature = "fs")]
  pub(crate) fn path_idle_cnt(&self) -> usize {
    self.path_pool.idle_li.len()
  }

  /// Idle read-side tables, for observability and tests.
  #[inline]
  pub(crate) fn iov_mut_idle_cnt(&self) -> usize {
    self.iov_mut_pool.idle_li.len()
  }

  /// Idle write-side tables, for observability and tests.
  #[inline]
  pub(crate) fn iov_idle_cnt(&self) -> usize {
    self.iov_pool.idle_li.len()
  }

  /// Whether idle reclamation can release any pooled buffer.
  ///
  /// A pool is only dirty when [`Self::trim`] would actually give something
  /// back: more idle entries than its retention limit, or a slab larger than
  /// [`SCRATCH_KEEP`]. One path buffer, or one table per direction, waiting for
  /// the next request is therefore clean at rest, so a loop that merely opened
  /// one file never keeps the periodic reclaim tick armed.
  pub(crate) fn is_dirty(&self) -> bool {
    #[cfg(feature = "fs")]
    let path_dirty = self.path_pool.is_dirty();
    #[cfg(not(feature = "fs"))]
    let path_dirty = false;
    path_dirty || self.iov_pool.is_dirty() || self.iov_mut_pool.is_dirty()
  }

  /// Trims every pool back to its retention limit.
  pub(crate) fn trim(&mut self) {
    #[cfg(feature = "fs")]
    self.path_pool.trim();
    self.iov_pool.trim();
    self.iov_mut_pool.trim();
  }
}

#[cfg(feature = "fs")]
impl Pinned for [u8; PATH_BUF_LEN] {
  const INIT: Self = [0; PATH_BUF_LEN];

  #[inline]
  fn take(pool: &mut ScratchPool) -> Box<Self> {
    pool.path_pool.take()
  }

  #[inline]
  fn give(pool: &mut ScratchPool, buf: Box<Self>) {
    pool.path_pool.give(buf);
  }
}

impl Pinned for [IoSliceRaw; IOV_BUF_LEN] {
  const INIT: Self = [IoSliceRaw::EMPTY; IOV_BUF_LEN];

  #[inline]
  fn take(pool: &mut ScratchPool) -> Box<Self> {
    pool.iov_pool.take()
  }

  #[inline]
  fn give(pool: &mut ScratchPool, buf: Box<Self>) {
    pool.iov_pool.give(buf);
  }
}

impl Pinned for [IoSliceMutRaw; IOV_BUF_LEN] {
  const INIT: Self = [IoSliceMutRaw::EMPTY; IOV_BUF_LEN];

  #[inline]
  fn take(pool: &mut ScratchPool) -> Box<Self> {
    pool.iov_mut_pool.take()
  }

  #[inline]
  fn give(pool: &mut ScratchPool, buf: Box<Self>) {
    pool.iov_mut_pool.give(buf);
  }
}

/// Whether a pool holds an idle buffer above `keep` or an oversized slab.
#[inline]
fn pool_dirty(len: usize, cap: usize, keep: usize) -> bool {
  len > keep || cap > SCRATCH_KEEP
}

/// Drops the idle buffers above `keep` and releases excess slab capacity.
fn trim_li<T>(li: &mut Vec<T>, keep: usize) {
  if li.len() > keep {
    li.truncate(keep);
  }
  if li.capacity() > SCRATCH_KEEP {
    li.shrink_to(keep);
  }
}

/// Buffer borrowed from a scratch pool that returns itself on drop.
pub(crate) struct Pooled<T: Pinned> {
  /// Backing buffer, released through [`Drop`] exactly once.
  buf: ManuallyDrop<Box<T>>,
  /// Pool that lent this buffer.
  pool: PoolRef,
}

impl<T: Pinned> Pooled<T> {
  /// Takes one buffer from `pool`, allocating when the pool is empty.
  #[inline]
  pub(crate) fn new(pool: PoolRef) -> Self {
    let buf = pool.borrow_mut().take::<T>();
    Self {
      buf: ManuallyDrop::new(buf),
      pool,
    }
  }

  /// Address of the buffer the kernel reads.
  #[inline]
  pub(crate) fn as_ptr(&self) -> *const u8 {
    (&raw const **self.buf).cast::<u8>()
  }
}

impl<T: Pinned> Drop for Pooled<T> {
  fn drop(&mut self) {
    // SAFETY: `buf` is initialized once in `new` and taken exactly once here,
    // because this owner is dropping.
    let buf = unsafe { ManuallyDrop::take(&mut self.buf) };
    self.pool.borrow_mut().give::<T>(buf);
  }
}

/// Short-path buffer staged for an open.
#[cfg(feature = "fs")]
pub(crate) type PooledPath = Pooled<[u8; PATH_BUF_LEN]>;

/// Read-side scatter/gather table that returns to the pool when released.
pub(crate) type PooledIovMut = Pooled<[IoSliceMutRaw; IOV_BUF_LEN]>;

/// Write-side scatter/gather table that returns to the pool when released.
pub(crate) type PooledIov = Pooled<[IoSliceRaw; IOV_BUF_LEN]>;

#[cfg(feature = "fs")]
impl Pooled<[u8; PATH_BUF_LEN]> {
  /// Stages `raw` and a terminating NUL in a pooled buffer.
  ///
  /// `raw` must be shorter than [`PATH_BUF_LEN`] and carry no interior NUL.
  pub(crate) fn from_path(pool: PoolRef, raw: &[u8]) -> Self {
    debug_assert!(raw.len() < PATH_BUF_LEN, "path does not fit the pool");
    let mut buf = pool.borrow_mut().take::<[u8; PATH_BUF_LEN]>();
    buf[..raw.len()].copy_from_slice(raw);
    buf[raw.len()] = 0;
    Self {
      buf: ManuallyDrop::new(buf),
      pool,
    }
  }
}

impl<T: IovSlot, const N: usize> Pooled<[T; N]>
where
  [T; N]: Pinned,
{
  /// Full table the buffer decomposes into.
  #[inline]
  pub(crate) fn table_mut(&mut self) -> &mut [T; N] {
    &mut self.buf
  }
}

/// One entry of a staged scatter/gather table.
///
/// Read and write tables differ only in the entry type, so one staging helper
/// serves both and names the entry through this shared trait.
pub(crate) trait IovSlot: Copy + 'static {
  /// Entry with a null address and zero length.
  const EMPTY: Self;
}

impl IovSlot for IoSliceRaw {
  const EMPTY: Self = Self::EMPTY;
}

impl IovSlot for IoSliceMutRaw {
  const EMPTY: Self = Self::EMPTY;
}

/// Scratch storage that lends one fixed-address scatter/gather table.
pub(crate) trait IovPool {
  /// Entry type the lent table holds.
  type Entry: IovSlot;

  /// Takes one table from `pool`, allocating when the pool is empty.
  fn take(pool: PoolRef) -> Self;

  /// Full table the buffer decomposes into.
  fn entry_mut(&mut self) -> &mut [Self::Entry; IOV_BUF_LEN];

  /// Address of the table the kernel reads.
  fn entry_ptr(&self) -> *const Self::Entry;
}

impl IovPool for PooledIovMut {
  type Entry = IoSliceMutRaw;

  #[inline]
  fn take(pool: PoolRef) -> Self {
    Self::new(pool)
  }

  #[inline]
  fn entry_mut(&mut self) -> &mut [Self::Entry; IOV_BUF_LEN] {
    self.table_mut()
  }

  #[inline]
  fn entry_ptr(&self) -> *const Self::Entry {
    self.as_ptr().cast()
  }
}

impl IovPool for PooledIov {
  type Entry = IoSliceRaw;

  #[inline]
  fn take(pool: PoolRef) -> Self {
    Self::new(pool)
  }

  #[inline]
  fn entry_mut(&mut self) -> &mut [Self::Entry; IOV_BUF_LEN] {
    self.table_mut()
  }

  #[inline]
  fn entry_ptr(&self) -> *const Self::Entry {
    self.as_ptr().cast()
  }
}

/// Where one scatter/gather table lives while its request runs.
pub(crate) enum IovTable<P: IovPool> {
  /// Entries copied into the slot context overlay.
  Inline,
  /// Table borrowed from the driver scratch pool.
  Pooled(P),
  /// Table allocated for this request.
  Heap(Box<[P::Entry]>),
}

impl<P: IovPool> IovTable<P> {
  /// Address of the table the kernel reads.
  #[inline]
  pub(crate) fn table_ptr(
    &self,
    slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> *const iovec {
    match self {
      Self::Inline => slot_ctx_ptr.cast::<iovec>().cast_const(),
      Self::Pooled(table) => table.entry_ptr().cast::<iovec>(),
      Self::Heap(table) => table.as_ptr().cast::<iovec>(),
    }
  }
}

/// Stages the scatter/gather table of one request and decomposes its buffer.
///
/// A table of at most [`INLINE_IOV_CNT`] entries travels in the slot context
/// overlay, a small table borrows a pooled buffer so a repeated transfer pays
/// no allocation, and a large one allocates for the request. `split` decomposes
/// the buffer into the staged entries and returns its owner token together
/// with the number of entries written.
pub(crate) fn stage_iov<P, T>(
  pool: PoolRef,
  seg_cnt: usize,
  use_inline: bool,
  slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  split: impl FnOnce(&mut [P::Entry]) -> (T, usize),
) -> (T, IovTable<P>, usize)
where
  P: IovPool,
{
  if use_inline && seg_cnt <= INLINE_IOV_CNT {
    let mut iov = [P::Entry::EMPTY; INLINE_IOV_CNT];
    let (raw, written) = split(&mut iov[..seg_cnt]);
    // SAFETY: the slot context holds at least
    // `size_of::<[P::Entry; INLINE_IOV_CNT]>()` bytes with a matching
    // alignment, as asserted for both entry types above, and `iov` is a live
    // local the copy reads from.
    unsafe {
      ptr::copy_nonoverlapping(
        (&raw const iov).cast::<u8>(),
        slot_ctx_ptr.cast::<u8>(),
        size_of::<[P::Entry; INLINE_IOV_CNT]>(),
      );
    }
    (raw, IovTable::Inline, written)
  } else if seg_cnt <= IOV_BUF_LEN {
    let mut table = P::take(pool);
    let (raw, written) = split(table.entry_mut());
    (raw, IovTable::Pooled(table), written)
  } else {
    // The entry points reject a vector beyond the kernel table, so the full
    // count stages here.
    let mut heap_li = vec![P::Entry::EMPTY; seg_cnt];
    let (raw, written) = split(&mut heap_li);
    heap_li.truncate(written);
    (raw, IovTable::Heap(heap_li.into_boxed_slice()), written)
  }
}
