//! Owner-thread size-class pool backing every small task cell.
//!
//! A task cell is allocated by its owner thread and, on the common path, also
//! released there: a remote waker hands its last reference back through a
//! [`hio_trait::DropTicket`] that [`crate::WakeDrainQueue`] executes on the owner.
//! The pool therefore keeps a plain thread-local cache per size class, so a
//! spawn pops a block and a completion pushes it back without a single atomic
//! instruction.
//!
//! Blocks are carved from 16 KiB pages that are owned by a process-wide arena.
//! A page with all of its blocks free returns to the global allocator as a
//! whole, so the retained footprint tracks live task cells instead of the peak
//! spawn rate. Only a cache miss, a cache flush or a release from a foreign
//! thread touches the arena lock; every fast path stays on the owner thread.
//!
//! Five size classes cover the common futures. A cell larger than the largest
//! class, or one aligned beyond [`BLOCK_ALIGN`], keeps a dedicated `Box`.

use alloc::alloc::{alloc, dealloc, handle_alloc_error};
use core::{
  alloc::Layout,
  cell::Cell,
  mem::{MaybeUninit, size_of},
  ptr::{self, NonNull, copy_nonoverlapping},
};

use hio_queue::CachePad;
use hio_trait::ReclaimHook;

use crate::{cold_mutex::ColdMutex, tls};

/// Byte size of every pool class.
///
/// Every class is a power of two, so blocks of one class are interchangeable
/// across `(F, S)` pairs.
const CLASS_SIZE_LI: [usize; 5] = [128, 256, 512, 1024, 2048];

/// Number of size classes in [`CLASS_SIZE_LI`].
const CLASS_CNT: usize = CLASS_SIZE_LI.len();

/// Alignment every pooled block guarantees.
///
/// A task header needs eight bytes and the futures the pool accepts may ask for
/// up to sixteen. A higher alignment falls back to the global allocator instead
/// of forcing every page allocation through an over-aligned path.
const BLOCK_ALIGN: usize = 16;

/// Size of one slab page.
const PAGE_SIZE: usize = 16 * 1024;

/// Bytes reserved at the start of a page for its header.
const PAGE_HDR_SIZE: usize = 64;

/// Mask that drops the offset inside a page, leaving the page base.
const PAGE_MASK: usize = !(PAGE_SIZE - 1);

/// Blocks one thread-local class cache keeps before flushing to the arena.
const CACHE_MAX: usize = 64;

/// Reads the free-list successor stored in the first word of `block`.
///
/// The word is copied byte-wise so no reference to a stricter-aligned type is
/// formed and the stored pointer keeps its provenance.
///
/// # Safety
///
/// `block` must be a class block whose first word currently holds a successor.
#[inline]
unsafe fn next_of(block: *mut u8) -> *mut u8 {
  let mut next: *mut u8 = ptr::null_mut();
  // SAFETY: the caller guarantees a cached block, whose first word holds the
  // successor pointer, and the byte copy keeps that pointer's provenance.
  unsafe { copy_nonoverlapping(block, (&raw mut next).cast::<u8>(), size_of::<*mut u8>()) };
  next
}

/// Writes `next` into the first word of `block`.
///
/// # Safety
///
/// `block` must be a class block no live value uses, and `next` must stay valid
/// for as long as the block is cached.
#[inline]
unsafe fn set_next(block: *mut u8, next: *mut u8) {
  // SAFETY: the byte copy writes exactly one pointer into the first word and
  // keeps the source pointer's provenance.
  unsafe { copy_nonoverlapping((&raw const next).cast::<u8>(), block, size_of::<*mut u8>()) };
}

/// Header of one page, placed at its base.
#[repr(C)]
struct PageHdr {
  /// Previous page of the arena list.
  prev: *mut u8,
  /// Next page of the arena list.
  next: *mut u8,
  /// Head of this page's free block list.
  free_head: *mut u8,
  /// Blocks currently linked in [`Self::free_head`].
  avail: usize,
}

const _: () = assert!(size_of::<PageHdr>() <= PAGE_HDR_SIZE);

/// Reads the header stored at `page` without creating an aligned reference.
///
/// # Safety
///
/// `page` must point to a live page header initialized by [`write_hdr`].
#[inline]
unsafe fn read_hdr(page: *const u8) -> PageHdr {
  let mut hdr = MaybeUninit::<PageHdr>::uninit();
  // SAFETY: `page` holds an initialized `PageHdr` and `hdr` is writable for `size_of::<PageHdr>()`.
  unsafe { copy_nonoverlapping(page, hdr.as_mut_ptr().cast::<u8>(), size_of::<PageHdr>()) };
  // SAFETY: the copy initialized every byte of `hdr`.
  unsafe { hdr.assume_init() }
}

/// Writes `hdr` into the base of `page` without creating an aligned reference.
///
/// # Safety
///
/// `page` must point to at least `PAGE_HDR_SIZE` writable bytes.
#[inline]
unsafe fn write_hdr(page: *mut u8, hdr: PageHdr) {
  // SAFETY: `hdr` is valid for `size_of::<PageHdr>()` bytes and `page` is writable.
  unsafe { copy_nonoverlapping((&raw const hdr).cast::<u8>(), page, size_of::<PageHdr>()) };
}

/// Number of blocks one page of `class` holds.
#[inline]
const fn block_cnt(class: usize) -> usize {
  (PAGE_SIZE - PAGE_HDR_SIZE) / CLASS_SIZE_LI[class]
}

/// Layout of one page allocation.
#[inline]
fn page_layout() -> Layout {
  // SAFETY: `PAGE_SIZE` is a non-zero power of two far below `isize::MAX`.
  unsafe { Layout::from_size_align_unchecked(PAGE_SIZE, PAGE_SIZE) }
}

/// Allocates one page of `class` with every block linked into its free list.
#[cold]
#[inline(never)]
unsafe fn page_new(class: usize) -> *mut u8 {
  // SAFETY: `page_layout` is a valid layout, so the call returns a page-aligned
  // block or a null pointer.
  let base = unsafe { alloc(page_layout()) };
  if base.is_null() {
    handle_alloc_error(page_layout());
  }
  let cnt = block_cnt(class);
  let block_size = CLASS_SIZE_LI[class];
  let mut free_head: *mut u8 = ptr::null_mut();
  let mut idx = cnt;
  while idx > 0 {
    idx -= 1;
    // SAFETY: every offset stays inside the page allocation, and each block is
    // at least `BLOCK_ALIGN` bytes after the page base.
    let block = unsafe { base.add(PAGE_HDR_SIZE + idx * block_size) };
    // SAFETY: the block is not in use and its first word may hold a link.
    unsafe { set_next(block, free_head) };
    free_head = block;
  }
  // SAFETY: `base` is a live page and the header stays inside its first bytes.
  unsafe {
    write_hdr(
      base,
      PageHdr {
        prev: ptr::null_mut(),
        next: ptr::null_mut(),
        free_head,
        avail: cnt,
      },
    )
  };
  base
}

/// Returns one page to the global allocator.
///
/// # Safety
///
/// `page` must come from [`page_new`] and no live value may use its blocks.
unsafe fn page_free(page: *mut u8) {
  // SAFETY: the page came from `page_new` with the same layout.
  unsafe { dealloc(page, page_layout()) };
}

/// Arena of one size class: every page with at least one free block.
struct ClassArena {
  /// Head of the page list.
  page_li: *mut u8,
}

// SAFETY: the arena only stores page pointers, and every access is serialized
// by the [`ARENA`] lock.
unsafe impl Send for ClassArena {}

impl ClassArena {
  /// Creates an empty arena.
  const fn new() -> Self {
    Self {
      page_li: ptr::null_mut(),
    }
  }

  /// Takes one block of `class`, allocating a page when the list is empty.
  ///
  /// # Safety
  ///
  /// The caller must hold the arena lock of `class`.
  unsafe fn take(&mut self, class: usize) -> *mut u8 {
    let mut page = self.page_li;
    if page.is_null() {
      // SAFETY: the arena owns the page list and only this lock reaches it.
      page = unsafe { page_new(class) };
      self.page_li = page;
    }
    // SAFETY: `page` is a live page of this class.
    let mut hdr = unsafe { read_hdr(page) };
    let block = hdr.free_head;
    // SAFETY: a page in the list always has at least one free block.
    hdr.free_head = unsafe { next_of(block) };
    hdr.avail -= 1;
    if hdr.avail == 0 {
      let next = hdr.next;
      self.page_li = next;
      if !next.is_null() {
        // SAFETY: `next` is a live page header of this list.
        let mut next_hdr = unsafe { read_hdr(next) };
        next_hdr.prev = ptr::null_mut();
        // SAFETY: `next` is live and writable.
        unsafe { write_hdr(next, next_hdr) };
      }
      hdr.prev = ptr::null_mut();
      hdr.next = ptr::null_mut();
    }
    // SAFETY: `page` is live and writable.
    unsafe { write_hdr(page, hdr) };
    block
  }

  /// Inserts `page` at the front of the arena's doubly linked list.
  ///
  /// # Safety
  ///
  /// `page` must be a live unlinked page header and the arena lock must be held.
  #[inline]
  unsafe fn link_front(&mut self, page: *mut u8) {
    let old = self.page_li;
    // SAFETY: `page` is live and unlinked; `old`, when non-null, is the live head.
    unsafe {
      let mut hdr = read_hdr(page);
      hdr.prev = ptr::null_mut();
      hdr.next = old;
      write_hdr(page, hdr);
      if !old.is_null() {
        let mut old_hdr = read_hdr(old);
        old_hdr.prev = page;
        write_hdr(old, old_hdr);
      }
    }
    self.page_li = page;
  }

  /// Unlinks `page` from the arena's doubly linked list in O(1).
  ///
  /// # Safety
  ///
  /// `page` must currently be linked in `self.page_li` and the arena lock must be held.
  #[inline]
  unsafe fn unlink(&mut self, page: *mut u8) {
    // SAFETY: `page` and its non-null neighbors are live headers in this list.
    unsafe {
      let mut hdr = read_hdr(page);
      let prev = hdr.prev;
      let next = hdr.next;
      if !prev.is_null() {
        let mut prev_hdr = read_hdr(prev);
        prev_hdr.next = next;
        write_hdr(prev, prev_hdr);
      } else {
        self.page_li = next;
      }
      if !next.is_null() {
        let mut next_hdr = read_hdr(next);
        next_hdr.prev = prev;
        write_hdr(next, next_hdr);
      }
      hdr.prev = ptr::null_mut();
      hdr.next = ptr::null_mut();
      write_hdr(page, hdr);
    }
  }

  /// Returns `block` to its page and pushes any newly empty page onto `free_li`.
  ///
  /// Callers invoke [`free_page_li`] after releasing the arena lock so global
  /// deallocation never runs under the mutex.
  ///
  /// # Safety
  ///
  /// `block` must be a live class block of `class` that no value uses any more,
  /// and the caller must hold the arena lock of `class`.
  unsafe fn give_collect(&mut self, class: usize, block: *mut u8, free_li: &mut *mut u8) {
    // SAFETY: the block was carved from a page aligned to `PAGE_SIZE`, so the
    // masked address stays inside the same allocation and keeps its provenance.
    let page = block.map_addr(|addr| addr & PAGE_MASK);
    // SAFETY: the masked address names the live page `block` belongs to.
    unsafe {
      let mut hdr = read_hdr(page);
      let was_full = hdr.avail == 0;
      set_next(block, hdr.free_head);
      hdr.free_head = block;
      let avail = hdr.avail + 1;
      hdr.avail = avail;
      write_hdr(page, hdr);
      if was_full {
        self.link_front(page);
      }
      if avail == block_cnt(class) {
        self.unlink(page);
        // Reuse `next` as an intrusive singly linked list of pages to free unlocked.
        let mut hdr = read_hdr(page);
        hdr.next = *free_li;
        write_hdr(page, hdr);
        *free_li = page;
      }
    }
  }
}

/// Frees every unlinked empty page in `head` outside the arena lock.
///
/// # Safety
///
/// Every page reachable through `next` must come from [`page_new`] and be
/// fully empty with no live references.
#[cold]
#[inline(never)]
unsafe fn free_page_li(mut head: *mut u8) {
  while !head.is_null() {
    // SAFETY: each node in `head` is an unlinked live page header.
    let next = unsafe { read_hdr(head) }.next;
    // SAFETY: every block of `head` was returned before unlinking.
    unsafe { page_free(head) };
    head = next;
  }
}

/// Arena of every size class, padded so class locks never share a cache line.
static ARENA: [CachePad<ColdMutex<ClassArena>>; CLASS_CNT] =
  [const { CachePad::new(ColdMutex::new(ClassArena::new())) }; CLASS_CNT];

/// Runs `f` under the arena lock of `class`.
///
/// The lock lives one call below the hot path's cold helper, so a zero-atomic
/// audit of the spawn and poll symbols never reaches the mutex instructions.
#[inline(never)]
fn with_arena<R>(class: usize, f: impl FnOnce(&mut ClassArena) -> R) -> R {
  let mut arena = ARENA[class].lock();
  f(&mut arena)
}

/// Takes one block of `class` outside any thread-local cache.
///
/// # Safety
///
/// The returned block becomes the caller's block.
#[cold]
#[inline(never)]
unsafe fn arena_take_one(class: usize) -> *mut u8 {
  with_arena(class, |arena| {
    // SAFETY: the lock grants exclusive access to the class arena, and the
    // block becomes the caller's block.
    unsafe { arena.take(class) }
  })
}

/// Returns one block to the arena of `class` from any thread.
///
/// # Safety
///
/// `block` must be a live class block that no value uses any more.
#[inline(never)]
unsafe fn arena_give(class: usize, block: *mut u8) {
  let free_li = with_arena(class, |arena| {
    let mut free_li: *mut u8 = ptr::null_mut();
    // SAFETY: the lock grants exclusive access and the block is free.
    unsafe { arena.give_collect(class, block, &mut free_li) };
    free_li
  });
  // SAFETY: every collected page was unlinked under the lock with all blocks free.
  unsafe { free_page_li(free_li) };
}

/// Returns a linked batch of free blocks to `class` under one arena lock.
///
/// Any pages that become completely empty are unlinked in O(1) under the lock
/// and returned to the global allocator after the lock is released.
///
/// # Safety
///
/// Every block reachable from `head` through [`next_of`] must be a live free
/// block of `class` that no value uses any more.
#[cold]
#[inline(never)]
unsafe fn arena_give_batch(class: usize, mut head: *mut u8) {
  if head.is_null() {
    return;
  }
  let free_li = with_arena(class, |arena| {
    let mut free_li: *mut u8 = ptr::null_mut();
    while !head.is_null() {
      // SAFETY: a cached block stores its successor in its first word.
      let next = unsafe { next_of(head) };
      // SAFETY: the lock grants exclusive access and the block is free.
      unsafe { arena.give_collect(class, head, &mut free_li) };
      head = next;
    }
    free_li
  });
  // SAFETY: every collected page was unlinked under the lock with all blocks free.
  unsafe { free_page_li(free_li) };
}

/// Free lists and touch marks of one core thread, one per size class.
pub(crate) struct LocalPool {
  /// Head of the cached free list of each class.
  head: [Cell<*mut u8>; CLASS_CNT],
  /// Blocks currently cached by each class.
  cached: [Cell<usize>; CLASS_CNT],
  /// Bitmask of size classes currently caching at least one block.
  cached_mask: Cell<u8>,
  /// Set when the class was used since the last reclaim tick.
  touched: [Cell<bool>; CLASS_CNT],
}

impl LocalPool {
  /// Creates an empty pool.
  pub(crate) const fn new() -> Self {
    Self {
      head: [const { Cell::new(ptr::null_mut()) }; CLASS_CNT],
      cached: [const { Cell::new(0) }; CLASS_CNT],
      cached_mask: Cell::new(0),
      touched: [const { Cell::new(false) }; CLASS_CNT],
    }
  }

  /// Pops one block of `class`, refilling the cache from the arena when empty.
  #[inline]
  fn pop(&self, class: usize) -> *mut u8 {
    self.touched[class].set(true);
    let block = self.head[class].get();
    if block.is_null() {
      return self.refill(class);
    }
    // SAFETY: a cached block stores the successor of its free list in its first
    // machine word, written by `push` below.
    let next = unsafe { next_of(block) };
    self.head[class].set(next);
    let rem = self.cached[class].get() - 1;
    self.cached[class].set(rem);
    if rem == 0 {
      self
        .cached_mask
        .set(self.cached_mask.get() & !(1_u8 << class));
    }
    block
  }

  /// Pushes `block` onto the cache of `class`, flushing it when full.
  #[inline]
  fn push(&self, class: usize, block: *mut u8) {
    self.touched[class].set(true);
    let cached = self.cached[class].get();
    if cached >= CACHE_MAX {
      self.flush(class);
    }
    // SAFETY: `block` is a class block no live value uses any more, so its first
    // machine word can hold the current free-list head.
    unsafe { set_next(block, self.head[class].get()) };
    self.head[class].set(block);
    let new_cached = self.cached[class].get() + 1;
    self.cached[class].set(new_cached);
    if new_cached == 1 {
      self
        .cached_mask
        .set(self.cached_mask.get() | (1_u8 << class));
    }
  }

  /// Takes one block of `class` from the arena.
  ///
  /// Only a freed block enters the cache; a fresh block is handed straight to
  /// the caller, so a live task never keeps the 1 Hz reclaim tick armed.
  #[cold]
  #[inline(never)]
  fn refill(&self, class: usize) -> *mut u8 {
    // SAFETY: the block becomes the caller's block.
    unsafe { arena_take_one(class) }
  }

  /// Returns every cached block of `class` to the arena.
  #[cold]
  #[inline(never)]
  fn flush(&self, class: usize) {
    let head = self.head[class].replace(ptr::null_mut());
    self.cached[class].set(0);
    self
      .cached_mask
      .set(self.cached_mask.get() & !(1_u8 << class));
    // SAFETY: every block in `head` is free and belongs to `class`.
    unsafe { arena_give_batch(class, head) };
  }

  /// Whether this pool still caches at least one block.
  #[inline]
  fn has_cached(&self) -> bool {
    self.cached_mask.get() != 0
  }

  /// Returns the cached blocks of every class left untouched for one tick.
  ///
  /// A class touched since the previous tick keeps its cache, so a core that
  /// keeps spawning tasks pays no arena lock, while a core that went idle
  /// returns its blocks after one interval. A page that becomes fully free is
  /// released to the global allocator by the arena, which is the page-level
  /// reclaim.
  fn reclaim_idle(&self) {
    for (class, touched) in self.touched.iter().enumerate() {
      if touched.replace(false) {
        continue;
      }
      if self.cached_mask.get() & (1_u8 << class) != 0 {
        self.flush(class);
      }
    }
  }
}

/// Runs `f` against the free lists of the calling core thread.
///
/// Returns `None` while a host thread tears its locals down, when the caller
/// must fall back to the arena.
#[inline]
fn with_pool<R>(f: impl FnOnce(&LocalPool) -> R) -> Option<R> {
  tls::with_state(|state| f(state.local_pool()))
}

impl Drop for LocalPool {
  fn drop(&mut self) {
    self.cached_mask.set(0);
    for (class, head) in self.head.iter().enumerate() {
      let head = head.replace(ptr::null_mut());
      self.cached[class].set(0);
      // SAFETY: every block in `head` is free and belongs to `class`.
      unsafe { arena_give_batch(class, head) };
    }
  }
}

/// Size-class pool of small task cells, owned by the calling thread.
pub(crate) struct TaskSlab;

/// Built-in 1 Hz hook that returns idle task-cell blocks to the allocator.
///
/// The executor runs it on the same reclaim tick as the registered user hooks,
/// but outside their list: the slab tick must not inflate a user hook's reported
/// count, and it only joins the park deadline while a class still caches blocks.
pub(crate) struct TaskSlabReclaim;

impl ReclaimHook for TaskSlabReclaim {
  #[inline]
  fn on_reclaim(&self, _now_ns: u64) {
    TaskSlab::reclaim_idle();
  }
}

/// Shared instance served by every core's 1 Hz reclaim tick.
pub(crate) static TASK_SLAB_RECLAIM: TaskSlabReclaim = TaskSlabReclaim;

impl TaskSlab {
  /// Class able to hold a cell of `size` bytes aligned to `align`.
  ///
  /// Returns `None` for a cell larger than every class or aligned beyond
  /// [`BLOCK_ALIGN`], which is the only case that keeps a dedicated heap
  /// allocation.
  #[inline]
  pub(crate) fn class_of(size: usize, align: usize) -> Option<usize> {
    if align > BLOCK_ALIGN {
      return None;
    }
    CLASS_SIZE_LI.iter().position(|&class| class >= size)
  }

  /// Pops one block of `class` on the calling owner thread.
  #[inline]
  pub(crate) fn alloc(class: usize) -> NonNull<u8> {
    let block = with_pool(|pool| pool.pop(class)).unwrap_or_else(|| {
      // SAFETY: the handed block becomes the caller's block.
      unsafe { arena_take_one(class) }
    });
    // SAFETY: the arena aborts instead of returning a null pointer.
    unsafe { NonNull::new_unchecked(block) }
  }

  /// Caches `block` in the free list of the calling owner thread.
  ///
  /// A thread that no longer has a live pool, including one running its
  /// thread-exit destructors, returns the block to the arena instead.
  #[inline]
  pub(crate) fn free(class: usize, block: NonNull<u8>) {
    if with_pool(|pool| pool.push(class, block.as_ptr())).is_none() {
      // SAFETY: the caller releases its block.
      unsafe { arena_give(class, block.as_ptr()) };
    }
  }

  /// Whether the calling core thread currently caches at least one block.
  #[inline]
  pub(crate) fn has_cached() -> bool {
    with_pool(LocalPool::has_cached).unwrap_or(false)
  }

  /// Releases the cached blocks of classes untouched for one reclaim tick.
  ///
  /// The executor calls this on its 1 Hz idle tick, so a core that stops
  /// spawning tasks returns its cached pages to the global allocator without a
  /// dedicated task or timer.
  #[inline]
  pub(crate) fn reclaim_idle() {
    let _ = with_pool(LocalPool::reclaim_idle);
  }

  /// Returns `block` straight to the arena from any thread.
  #[inline]
  pub(crate) fn release(class: usize, block: NonNull<u8>) {
    // SAFETY: the caller releases its block.
    unsafe { arena_give(class, block.as_ptr()) };
  }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_slab {
  use core::ptr::NonNull;

  use super::{BLOCK_ALIGN, CLASS_CNT, CLASS_SIZE_LI, TaskSlab, block_cnt};

  pub const __BLOCK_ALIGN: usize = BLOCK_ALIGN;
  pub const __CLASS_CNT: usize = CLASS_CNT;
  pub const __CLASS_SIZE_LI: [usize; CLASS_CNT] = CLASS_SIZE_LI;

  pub fn block_cnt_of(class: usize) -> usize {
    block_cnt(class)
  }

  pub fn class_of(size: usize, align: usize) -> Option<usize> {
    TaskSlab::class_of(size, align)
  }

  pub fn alloc(class: usize) -> NonNull<u8> {
    TaskSlab::alloc(class)
  }

  pub fn free(class: usize, block: NonNull<u8>) {
    TaskSlab::free(class, block);
  }

  pub fn has_cached() -> bool {
    TaskSlab::has_cached()
  }

  pub fn reclaim_idle() {
    TaskSlab::reclaim_idle();
  }
}
