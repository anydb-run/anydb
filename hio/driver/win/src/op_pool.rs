#![cfg(all(target_os = "windows", feature = "net"))]

//! Reusable, address-stable storage for the descriptors of an overlapped call.
//!
//! Winsock keeps reading the `WSABUF` table, the source or destination address
//! and the ancillary buffer of an overlapped operation until the completion
//! arrives, and it keeps writing them even after the future that submitted the
//! call was dropped and its slot became an orphan. Those descriptors therefore
//! need one fixed address from submission to completion, which a value moved
//! into the future cannot offer.
//!
//! A pool hands out one cell of a pre-allocated chunk per operation and takes it
//! back once the kernel is done, so a steady loop allocates nothing per
//! datagram: only the first operation of a new concurrency level grows the
//! pool. Each cell travels with the operation payload, so a cancelled call
//! returns its cell to the pool exactly when its completion is harvested.

use core::{array::from_fn, cell::RefCell, mem::MaybeUninit, ptr::NonNull};
use std::{rc::Rc, thread::LocalKey};

/// Cells one chunk holds.
///
/// A chunk is allocated once and never moves, which is what makes the address a
/// cell hands to the kernel stable for the life of the pool.
const CELL_PER_CHUNK: usize = 32;

/// Stable cells of `T` with a free list.
pub(crate) struct OpPool<T> {
  /// Chunks stay at their address for the life of the pool.
  ///
  /// A raw pointer is kept instead of an owning box so a borrow of one cell
  /// never retags the sibling cells of the same chunk: `&mut chunk[local_idx]`
  /// would invalidate the reference an operation already holds to another cell
  /// of that chunk under Stacked Borrows. Every pointer comes from
  /// `Box::into_raw` in [`OpPool::take`] and is reclaimed by the pool's `Drop`.
  chunk_li: Vec<*mut [MaybeUninit<T>; CELL_PER_CHUNK]>,
  /// Indices whose cell holds no value.
  free_li: Vec<u32>,
}

impl<T> OpPool<T> {
  /// An empty pool that opens its first chunk on demand.
  #[inline]
  pub(crate) fn new() -> Self {
    Self {
      chunk_li: Vec::new(),
      free_li: Vec::new(),
    }
  }

  /// Lends one cell of the thread-local `pool`, initialized with `value`.
  pub(crate) fn lend(pool: &'static LocalKey<Rc<RefCell<Self>>>, value: T) -> OpCell<T> {
    pool.with(|pool| {
      let (idx, slot) = {
        let mut pool = pool.borrow_mut();
        pool.take()
      };
      // SAFETY: `slot` names a borrowed cell that holds no value, and this write
      // is the one initialization its matching release drops.
      unsafe { slot.as_ptr().write(value) };
      OpCell {
        pool: Rc::clone(pool),
        idx,
        slot,
      }
    })
  }

  /// Claims one free cell, growing the pool when every cell is lent out.
  fn take(&mut self) -> (u32, NonNull<T>) {
    let idx = match self.free_li.pop() {
      Some(idx) => idx,
      None => {
        let base = self.chunk_li.len() * CELL_PER_CHUNK;
        assert!(
          base + CELL_PER_CHUNK <= u32::MAX as usize,
          "the operation pool exhausted its index space"
        );
        // The boxed chunk is handed to the pool as a raw pointer, so it stays
        // at this address until `Drop` reclaims it.
        let chunk = Box::into_raw(Box::new(from_fn(|_| MaybeUninit::uninit())));
        self.chunk_li.push(chunk);
        let base = base as u32;
        // The whole chunk is free; return its first cell and keep the rest for
        // later concurrent operations without another allocation.
        self
          .free_li
          .extend((base + 1)..(base + CELL_PER_CHUNK as u32));
        base
      }
    };
    let local_idx = idx as usize % CELL_PER_CHUNK;
    let chunk = self.chunk_li[idx as usize / CELL_PER_CHUNK];
    // SAFETY: `chunk` stays live for the life of the pool, `local_idx` is inside
    // its `CELL_PER_CHUNK` slots, and the arithmetic derives a pointer to that
    // one slot without touching its siblings.
    let slot = unsafe { chunk.cast::<MaybeUninit<T>>().add(local_idx) };
    // SAFETY: every chunk slot comes from a non-null heap allocation, so the
    // address of one slot is never null.
    (idx, unsafe { NonNull::new_unchecked(slot.cast::<T>()) })
  }

  /// Releases the value at `idx` and keeps the cell for the next operation.
  fn give(&mut self, idx: u32) -> T {
    let local_idx = idx as usize % CELL_PER_CHUNK;
    let chunk = self.chunk_li[idx as usize / CELL_PER_CHUNK];
    // SAFETY: `chunk` stays live for the life of the pool and `local_idx` names
    // one of its slots; reading through a slot pointer never borrows a sibling.
    let slot = unsafe { chunk.cast::<MaybeUninit<T>>().add(local_idx) };
    // SAFETY: `lend` initialized this slot with the only value this release
    // drops, and no other borrow of it is live.
    let value = unsafe { slot.read().assume_init() };
    self.free_li.push(idx);
    value
  }
}

impl<T> Drop for OpPool<T> {
  fn drop(&mut self) {
    for &chunk in &self.chunk_li {
      // SAFETY: every pointer was produced by `Box::into_raw` in `take`, is
      // reclaimed exactly here, and no cell pointer survives the pool.
      drop(unsafe { Box::from_raw(chunk) });
    }
  }
}

/// One lent cell of an [`OpPool`]; releases its storage when dropped.
pub(crate) struct OpCell<T> {
  /// Pool that owns the storage.
  pool: Rc<RefCell<OpPool<T>>>,
  /// Index of the cell inside its pool.
  idx: u32,
  /// Stable address of the value the cell holds.
  slot: NonNull<T>,
}

impl<T> OpCell<T> {
  /// Stable address of the state the kernel reads.
  ///
  /// The address stays valid until this cell is dropped, which an operation
  /// arranges only after its completion was harvested.
  #[inline]
  pub(crate) fn ptr(&self) -> *mut T {
    self.slot.as_ptr()
  }

  /// Borrows the state mutably.
  ///
  /// Only the TCP transport rewrites a lent cell in place; the UDP and UDS
  /// transports read it through [`Self::get`] or the raw address.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn get_mut(&mut self) -> &mut T {
    // SAFETY: the exclusive borrow of the guard excludes every other access,
    // and the cell holds an initialized value for as long as it is alive.
    unsafe { self.slot.as_mut() }
  }

  /// Borrows the state.
  ///
  /// The UDS transport only hands out the raw address, so the shared borrow
  /// exists for the TCP and UDP transports and for the pool unit test.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn get(&self) -> &T {
    // SAFETY: the cell holds an initialized value for as long as this guard is
    // alive, and the borrow of the guard keeps it that way.
    unsafe { self.slot.as_ref() }
  }
}

impl<T> Drop for OpCell<T> {
  fn drop(&mut self) {
    // The value leaves the pool before it drops, so a destructor that lends
    // another cell finds the pool free.
    let value = self.pool.borrow_mut().give(self.idx);
    drop(value);
  }
}
