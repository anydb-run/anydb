#[cfg(feature = "tcp")]
use std::ptr::copy_nonoverlapping;
#[cfg(feature = "tcp")]
use std::rc::Weak;
use std::{
  cell::{Cell, RefCell},
  io,
  mem::MaybeUninit,
  ops::Deref,
  ptr::NonNull,
  rc::Rc,
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_buf::{BufPool, PooledBuf};
use hio_trait::{IoBuf, IoBufMut, IoError, IoResult, ReclaimHook, SetLen, TXT_POOL_EMPTY};

use super::*;
#[cfg(feature = "tcp")]
use crate::bufring::PbufRing;
#[cfg(feature = "tcp")]
use crate::uring::DriverInner;

/// Shared state behind every [`UringBufPool`] handle and managed buffer.
pub(crate) struct UringBufPoolInner {
  /// Arenas serving the blocks.
  pub(super) pool: BufPool,
  /// Buffers the pool may hand out at once.
  pub(super) buf_cap: u16,
  /// Requested visible length of every buffer.
  pub(super) buf_len: u32,
  /// Buffers currently rented.
  pub(super) live_cnt: Cell<usize>,
  /// Blocks owned by the rentals handed out so far.
  ///
  /// A block stays in its slot for the whole rental, including while the kernel
  /// owns it, so a managed buffer is only a slot index and a rental never moves
  /// the block itself.
  pub(super) rent_li: RefCell<Vec<RentSlot>>,
  /// Slot indices ready for the next rental.
  pub(super) free_li: RefCell<Vec<u32>>,
  /// Loop that owns the provided buffer ring, when one is used.
  #[cfg(feature = "tcp")]
  pub(super) driver: Weak<RefCell<DriverInner>>,
  /// Provided buffer ring created on the first managed receive.
  #[cfg(feature = "tcp")]
  pub(super) pbuf: RefCell<Option<Rc<PbufRing>>>,
  /// Whether a provided buffer ring was already attempted.
  #[cfg(feature = "tcp")]
  pub(super) pbuf_tried: Cell<bool>,
}

impl UringBufPoolInner {
  /// Rents one plain block without counting it as handed to a caller.
  ///
  /// The zero-copy and provided-buffer paths own blocks before a caller sees
  /// them, so the rental count moves only when such a block is wrapped.
  pub(crate) fn alloc_plain_store(&self) -> Option<PlainBufStore> {
    let want = self.buf_len as usize;
    match self.pool.alloc_for(want) {
      Some(buf) => Some(PlainBufStore::Pooled(buf)),
      // A length beyond the largest class is served directly from the heap.
      None if want > POOL_BUF_MAX => Some(PlainBufStore::Heap(Vec::with_capacity(want))),
      None => None,
    }
  }

  /// Rents a block copied from `byte_li`, borrowing from the pool when sized.
  ///
  /// Incremental provided-buffer fallbacks use a pooled size class whenever the
  /// slice fits within [`POOL_BUF_MAX`] so copies recycle back into the arena
  /// instead of allocating bare `Vec`s; slices outside pool classes fall back
  /// to the heap.
  #[cfg(feature = "tcp")]
  pub(crate) fn rent_copy(self: &Rc<Self>, byte_li: &[u8]) -> UringManagedBuf {
    let want = byte_li.len();
    if want > 0
      && let Some(mut pooled) = self.pool.alloc_for(want)
    {
      // SAFETY: `alloc_for(want)` yields a block with at least `want` writable
      // bytes, and `byte_li` provides `want` initialized bytes.
      unsafe {
        copy_nonoverlapping(byte_li.as_ptr(), pooled.as_mut_ptr(), want);
        SetLen::set_len(&mut pooled, want);
      }
      return self.rent(BufStore::Plain(PlainBufStore::Pooled(pooled)), want as u32);
    }
    let mut vec = Vec::with_capacity(want);
    vec.extend_from_slice(byte_li);
    let len = vec.len() as u32;
    self.rent(BufStore::Plain(PlainBufStore::Heap(vec)), len)
  }

  /// Rents one block that does not belong to a provided buffer ring.
  pub(crate) fn alloc_direct(self: &Rc<Self>) -> Option<UringManagedBuf> {
    // Only a direct rental is capped: blocks the kernel selects from the
    // provided ring come from that ring's own depth.
    if self.live_cnt.get() >= usize::from(self.buf_cap) {
      return None;
    }
    let store = BufStore::Plain(self.alloc_plain_store()?);
    Some(self.rent(store, self.buf_len))
  }

  /// Rents one plain block without the direct-rental cap.
  ///
  /// The provided-ring `recvmsg` path copies each datagram into its own block.
  /// The ring depth already bounds how many blocks one socket holds at once, so
  /// the pool capacity limit would only drop a datagram under a burst.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  pub(crate) fn rent_uncapped(self: &Rc<Self>) -> UringManagedBuf {
    let store = self
      .alloc_plain_store()
      .unwrap_or_else(|| PlainBufStore::Heap(Vec::with_capacity(self.buf_len as usize)));
    self.rent(BufStore::Plain(store), self.buf_len)
  }

  /// Wraps a provided-ring block as a managed buffer rented by the caller.
  #[cfg(feature = "tcp")]
  pub(crate) fn wrap_pbuf_buf(
    pool_inner: &Weak<Self>,
    mut store: PlainBufStore,
    bid: u16,
    pbuf: Rc<PbufRing>,
    len: usize,
  ) -> Option<UringManagedBuf> {
    // SAFETY: the completion initialized `len` bytes of the offered block, and
    // `len` cannot exceed the block it was offered from.
    unsafe { store.set_len(len) };
    let inner = pool_inner.upgrade()?;
    let store = BufStore::Pbuf(PbufSlot {
      inner: Some(store),
      bid,
      ring: pbuf,
    });
    let max_len = inner.buf_len;
    Some(inner.rent(store, max_len))
  }

  /// Builds a zero-allocation buffer that only signals a graceful end of
  /// stream while keeping the pool alive and counted as rented.
  #[cfg(feature = "tcp")]
  pub(crate) fn empty_buf(pool_inner: &Weak<Self>) -> Option<UringManagedBuf> {
    let inner = pool_inner.upgrade()?;
    Some(inner.rent(BufStore::Plain(PlainBufStore::Heap(Vec::new())), 0))
  }

  /// Rents one zero-copy window into a provided-ring block.
  ///
  /// The view owns no block: its drop only releases the rental and reports the
  /// reader gone, so the ring recycles the block once its last window closed.
  #[cfg(feature = "tcp")]
  pub(crate) fn rent_view(
    self: &Rc<Self>,
    ring: Rc<PbufRing>,
    bid: u16,
    ptr: *const u8,
    len: usize,
  ) -> UringManagedBuf {
    self.rent(
      BufStore::PbufView(PbufViewSlot {
        ring,
        bid,
        ptr,
        len,
      }),
      0,
    )
  }

  /// Rents `store` through one free slot with `max_len` writable bytes.
  ///
  /// The slot table grows with the rentals handed out and is reused from the
  /// free list afterwards, so a steady-state pool allocates nothing here.
  fn rent(self: &Rc<Self>, store: BufStore, max_len: u32) -> UringManagedBuf {
    let idx = match self.free_li.borrow_mut().pop() {
      Some(idx) => idx,
      None => {
        let mut rent_li = self.rent_li.borrow_mut();
        let idx = rent_li.len() as u32;
        rent_li.push(RentSlot::FREE);
        idx
      }
    };
    {
      let mut rent_li = self.rent_li.borrow_mut();
      // Every index in the table is either fresh or came back through the free
      // list, so it always names one slot.
      let slot = &mut rent_li[idx as usize];
      slot.store = Some(store);
      slot.max_len = max_len;
    }
    self.live_cnt.set(self.live_cnt.get() + 1);
    UringManagedBuf {
      guard: RentGuard {
        inner: Rc::clone(self),
        idx,
      },
    }
  }

  /// Releases the block of rental `idx` and returns its slot to the free list.
  fn release(&self, idx: u32) {
    let Some(store) = ({
      let mut rent_li = self.rent_li.borrow_mut();
      let Some(slot) = rent_li.get_mut(idx as usize) else {
        return;
      };
      slot.max_len = 0;
      slot.store.take()
    }) else {
      return;
    };
    self.free_li.borrow_mut().push(idx);
    self.live_cnt.set(self.live_cnt.get() - 1);
    // A block returns to its ring or arena only after the slot borrow ended,
    // because that release re-enters the ring this pool owns.
    drop(store);
  }

  /// Address and visible length of the block rental `idx` holds.
  #[inline]
  fn rent_addr_len(&self, idx: u32) -> (*const u8, usize) {
    let rent_li = self.rent_li.borrow();
    let Some(store) = rent_li.get(idx as usize).and_then(|s| s.store.as_ref()) else {
      return (NonNull::<u8>::dangling().as_ptr(), 0);
    };
    let init = store.as_slice();
    (init.as_ptr(), init.len())
  }

  /// Writable capacity rental `idx` advertises.
  #[inline]
  fn rent_cap(&self, idx: u32) -> usize {
    self
      .rent_li
      .borrow()
      .get(idx as usize)
      .map_or(0, |slot| slot.max_len as usize)
  }

  /// Sets the visible length of rental `idx`.
  #[inline]
  fn rent_set_len(&self, idx: u32, len: usize) {
    let mut rent_li = self.rent_li.borrow_mut();
    let Some(store) = rent_li.get_mut(idx as usize).and_then(|s| s.store.as_mut()) else {
      return;
    };
    // SAFETY: forwarded from the caller, who stays within the capacity that
    // `IoBufMut::buf_cap` advertises for this rental.
    unsafe { store.set_len(len) };
  }

  /// Writable address and capacity of the block rental `idx` holds.
  #[inline]
  fn rent_uninit_addr_len(&self, idx: u32) -> (*mut MaybeUninit<u8>, usize) {
    let mut rent_li = self.rent_li.borrow_mut();
    let Some(slot) = rent_li.get_mut(idx as usize) else {
      return (NonNull::<MaybeUninit<u8>>::dangling().as_ptr(), 0);
    };
    let len = slot.max_len as usize;
    let Some(store) = slot.store.as_mut() else {
      return (NonNull::<MaybeUninit<u8>>::dangling().as_ptr(), 0);
    };
    // SAFETY: only the base address of the writable view is read and the view
    // is dropped without a write, so the visible prefix stays initialized until
    // the next `set_len`.
    let ptr = unsafe { store.as_uninit(len) }.as_mut_ptr();
    // The slot borrow ends before the address is handed out: the block lives in
    // the arena or the ring mapping, never inside the slot table.
    drop(rent_li);
    (ptr, len)
  }

  /// Visible bytes of rental `idx`.
  #[inline]
  fn rent_slice(&self, idx: u32) -> &[u8] {
    let (ptr, len) = self.rent_addr_len(idx);
    // SAFETY: the block owner keeps `ptr..ptr + len` alive until this rental
    // drops, and no other owner can replace the block while it is rented.
    unsafe { from_raw_parts(ptr, len) }
  }
}

impl ReclaimHook for UringBufPoolInner {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    self.pool.on_reclaim(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.pool.has_reclaim()
  }
}

/// One rental slot of a managed pool.
pub(super) struct RentSlot {
  /// Block owned by the rental, absent while the slot is free.
  pub(super) store: Option<BufStore>,
  /// Writable capacity the rental advertises.
  pub(super) max_len: u32,
}

impl RentSlot {
  /// Slot that owns no block.
  const FREE: Self = Self {
    store: None,
    max_len: 0,
  };
}

/// Counts down one rented buffer and frees its slot, whether the buffer or its
/// raw token drops.
struct RentGuard {
  /// Pool owning the slot.
  inner: Rc<UringBufPoolInner>,
  /// Slot of this rental.
  idx: u32,
}

impl Drop for RentGuard {
  #[inline]
  fn drop(&mut self) {
    self.inner.release(self.idx);
  }
}

/// Handle to one managed buffer pool owned by a loop.
#[derive(Clone)]
pub struct UringBufPool {
  /// Shared state also referenced by every rented buffer.
  pub(super) inner: Rc<UringBufPoolInner>,
}

impl UringBufPool {
  /// Buffers the pool may hand out at once.
  #[inline]
  pub fn buf_cap(&self) -> u16 {
    self.inner.buf_cap
  }

  /// Requested visible length of every buffer.
  #[inline]
  pub fn buf_len(&self) -> u32 {
    self.inner.buf_len
  }

  /// Buffers currently rented.
  #[inline]
  pub fn live_buf_cnt(&self) -> usize {
    self.inner.live_cnt.get()
  }

  /// Arenas currently mapped by the backing pool.
  #[inline]
  pub fn live_arena_cnt(&self) -> usize {
    self.inner.pool.total_arena_cnt()
  }

  /// Bytes currently mapped by the backing pool.
  #[inline]
  pub fn mapped_byte_cnt(&self) -> usize {
    self.inner.pool.mapped_byte_cnt()
  }

  /// Rents one buffer, or reports `None` when the pool is exhausted.
  pub fn alloc(&self) -> Option<UringManagedBuf> {
    self.inner.alloc_direct()
  }

  /// Rents one buffer covering the requested buffer length.
  ///
  /// This is the pool side of [`hio_trait::NetDriver::buf_acquire`], so a
  /// selector that forwards to this backend needs no error construction of its
  /// own.
  pub fn acquire(&self) -> IoResult<UringManagedBuf> {
    self
      .alloc()
      .ok_or_else(|| IoError::from(io::Error::new(io::ErrorKind::OutOfMemory, TXT_POOL_EMPTY)))
  }

  /// Returns the provided buffer ring, creating it on first use.
  ///
  /// A kernel that rejects the registration leaves the pool on the plain path,
  /// and the attempt is not repeated.
  #[cfg(feature = "tcp")]
  pub(crate) fn ensure_pbuf_ring(&self) -> Option<Rc<PbufRing>> {
    let inner = &self.inner;
    if let Some(pbuf) = inner.pbuf.borrow().as_ref() {
      return Some(Rc::clone(pbuf));
    }
    if inner.pbuf_tried.replace(true) {
      return None;
    }
    let driver = inner.driver.upgrade()?;
    let tail_dirty = driver.borrow().pbuf_tail_dirty.clone();
    let pbuf = PbufRing::try_register(
      &driver,
      Rc::downgrade(inner),
      inner.buf_cap,
      inner.buf_len,
      tail_dirty,
    )?;
    *inner.pbuf.borrow_mut() = Some(Rc::clone(&pbuf));
    Some(pbuf)
  }

  /// Whether a provided buffer ring is active for this pool.
  #[cfg(feature = "tcp")]
  pub fn pbuf_active(&self) -> bool {
    self
      .inner
      .pbuf
      .borrow()
      .as_ref()
      .is_some_and(|pbuf| pbuf.is_active())
  }

  /// Whether the ring lets the kernel consume blocks incrementally.
  ///
  /// An incremental ring keeps a partially filled block across several
  /// completions, so the driver copies the fresh range out and the block only
  /// returns to the ring when the kernel reports its last completion.
  #[cfg(feature = "tcp")]
  pub fn pbuf_inc(&self) -> bool {
    self
      .inner
      .pbuf
      .borrow()
      .as_ref()
      .is_some_and(|pbuf| pbuf.is_incremental())
  }

  /// Bursts the kernel rejected with `-ENOBUFS` that the ring tried to absorb.
  #[cfg(feature = "tcp")]
  pub fn enobuf_cnt(&self) -> u64 {
    self
      .inner
      .pbuf
      .borrow()
      .as_ref()
      .map_or(0, |pbuf| pbuf.enobuf_cnt())
  }
}

mod managed;
mod store;

pub use managed::UringManagedBuf;
pub(crate) use store::{BufStore, PlainBufStore};
#[cfg(feature = "tcp")]
use store::{PbufSlot, PbufViewSlot};
