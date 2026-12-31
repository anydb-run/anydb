#![cfg(all(target_os = "linux", feature = "tcp"))]

//! Kernel-shared provided buffer ring for managed receives.
//!
//! [`PbufRing`] maps one `io_uring_buf_ring` and registers it with
//! `IORING_REGISTER_PBUF_RING`. A receive carrying `IOSQE_BUFFER_SELECT` then
//! lets the kernel pick a block instead of blocking one buffer per socket, so
//! an idle connection holds no receive memory at all.
//!
//! The ring publishes only `target_cap` entries at steady state. A burst that
//! exhausts them makes the kernel report `-ENOBUFS`; [`PbufRing::refill_on_enobuf`]
//! then publishes a spare identifier so the caller can retry the receive
//! without seeing the error. Dropping a managed buffer returns its block to the
//! ring while the published depth is below the target and to the backing pool
//! otherwise, so a burst drains back to its steady state.
//!
//! The ring memory is shared with the kernel, so entries are written through
//! raw pointers instead of a `&mut [IoUringBuf]` slice: the kernel updates the
//! same cache line concurrently, and a mutable slice would claim exclusive
//! access to memory this side does not exclusively own.

use std::{
  cell::{Cell, RefCell},
  ffi::c_void,
  mem::{forget, offset_of, size_of, take},
  os::fd::AsRawFd,
  ptr::null_mut,
  rc::{Rc, Weak},
  sync::{
    Arc,
    atomic::{AtomicU16, Ordering},
  },
};

use libc::{MAP_ANONYMOUS, MAP_FAILED, MAP_PRIVATE, PROT_READ, PROT_WRITE, mmap, munmap};

mod inc;

use crate::{
  net::{PlainBufStore, UringBufPoolInner, UringManagedBuf},
  uring::{
    DriverInner,
    abi::{
      IORING_REGISTER_PBUF_RING, IORING_UNREGISTER_PBUF_RING, IOU_PBUF_RING_INC, IoUringBuf,
      IoUringBufReg, sys_io_uring_register,
    },
    note_teardown_leak,
    ring::{RawRing, page_size, round_up_page},
  },
  wake::WakeInner,
};

/// Offset of the shared tail cursor inside the first ring entry.
const TAIL_OFF: usize = offset_of!(IoUringBuf, resv);

const _: () = assert!(TAIL_OFF == 14);

/// Smallest ring the kernel accepts, in entries.
const RING_CAP_MIN: usize = 64;

/// Largest ring the kernel accepts, in entries.
const RING_CAP_MAX: usize = 32_768;

/// Entries the ring publishes per requested buffer, absorbing short bursts.
const RING_DEPTH_SCALE: usize = 8;

/// Returned blocks one ring may hold unpublished before a tail store.
const TAIL_BATCH_MAX: u16 = 16;

/// Largest payload a partial completion still hands out as a ring view.
///
/// Any intra-block completion stays a zero-copy view into the block; only
/// completions exceeding this guard or exhausting `view_cnt` fall back to
/// copying from the backing pool.
pub(crate) const VIEW_BYTE_MAX: usize = i32::MAX as usize;

/// Ring entries that cover the first `RING_CAP_MAX` identifiers of a pool.
///
/// A pool larger than the kernel maximum keeps a ring over its prefix, so the
/// depth saturates at `RING_CAP_MAX` instead of dropping the ring entirely.
#[inline]
fn ring_cap_for(buf_cap: u16) -> u16 {
  (usize::from(buf_cap) * RING_DEPTH_SCALE)
    .clamp(RING_CAP_MIN, RING_CAP_MAX)
    .next_power_of_two() as u16
}

/// Incremental-consumption metadata of one identifier.
///
/// Packed into one eight-byte record so the receive hot path touches a single
/// cache line for the cursor, the live view count and the retire flag.
#[derive(Clone, Copy, Default)]
struct IncSlot {
  /// Bytes the kernel already consumed from the identifier.
  consumed: u32,
  /// Zero-copy views currently held.
  view_cnt: u16,
  /// Whether kernel ownership ended while views were out.
  retire: bool,
}

/// Per-identifier state of one ring, guarded by a single borrow.
///
/// Every table is indexed by `bid`, so merging them keeps the hot receive path
/// to one `RefCell` borrow and one contiguous lookup. `inc_li` stays empty on a
/// non-incremental ring, which then allocates no incremental metadata at all.
struct PbufState {
  /// Block owned by each identifier while it is published or rented.
  slot_li: Vec<Option<PlainBufStore>>,
  /// Identifiers the ring may publish beyond the steady-state depth.
  spare_bid_li: Vec<u16>,
  /// Incremental-consumption metadata, empty when the kernel is not incremental.
  inc_li: Vec<IncSlot>,
}

/// Maps one anonymous read-write region, reporting `None` when the kernel
/// refuses the request.
fn map_anon(map_len: usize) -> Option<*mut c_void> {
  // SAFETY: an anonymous private mapping has no address precondition and
  // returns either a fresh page-aligned region or `MAP_FAILED`.
  let base = unsafe {
    mmap(
      null_mut(),
      map_len,
      PROT_READ | PROT_WRITE,
      MAP_PRIVATE | MAP_ANONYMOUS,
      -1,
      0,
    )
  };
  (base != MAP_FAILED).then_some(base)
}

/// One registered provided buffer ring shared by a managed pool and the kernel.
pub(crate) struct PbufRing {
  /// Base of the anonymous mapping holding the entries.
  base: *mut c_void,
  /// Bytes in the whole mapping.
  map_len: usize,
  /// Entries the ring holds, a power of two.
  ring_cap: u16,
  /// Buffer group identifier the kernel reports back.
  bgid: u16,
  /// Entries published at steady state.
  target_cap: u16,
  /// Bytes the kernel may use per entry.
  buf_len: u32,
  /// Per-identifier block ownership, spare identifiers and incremental metadata.
  state: RefCell<PbufState>,
  /// Entries currently visible to the kernel.
  published_cnt: Cell<u16>,
  /// Next producer cursor of the shared ring.
  tail_local: Cell<u16>,
  /// Whether entries were written after the last tail publication.
  tail_pending: Cell<bool>,
  /// Returned blocks written since the last tail publication.
  tail_push_cnt: Cell<u16>,
  /// Whether the kernel consumes blocks incrementally.
  inc_mode: bool,
  /// Identifiers of this loop that were unregistered and are free again.
  ///
  /// Shared with the loop so a ring can return its group identifier from
  /// [`Drop`] without borrowing the driver again.
  bgid_free: Rc<RefCell<Vec<u16>>>,
  /// Rings of this loop with an unpublished producer tail.
  tail_dirty: Rc<Cell<u32>>,
  /// Whether the kernel still owns the registration.
  ring_active: Cell<bool>,
  /// Whether this kernel requires the final reserved word of the registration
  /// argument to be `1` instead of `0`.
  ///
  /// Some vendor Linux 6.8 builds invert the reserved-word check: measured on
  /// n1 (6.8.0-147 aarch64) every plain form is rejected and only the non
  /// incremental ring with the last reserved word set to one registers, for both
  /// registration and unregistration.
  invert_resv_quirk: bool,
  /// Bursts rejected with `-ENOBUFS` that this ring tried to absorb.
  enobuf_cnt: Cell<u64>,
  /// Pool that owns the blocks and outlives every buffer.
  pool_inner: Weak<UringBufPoolInner>,
  /// Shared wake state owning `ring_fd`, held only while the kernel still
  /// owns the registration so unregistration releases it on driver teardown.
  wake_inner: Cell<Option<Arc<WakeInner>>>,
}

impl PbufRing {
  /// Maps and registers a ring for `buf_cap` blocks of `buf_len` bytes.
  ///
  /// `tail_dirty` is the owning loop's counter of rings with an unpublished
  /// producer tail; this ring raises it once its tail becomes pending and
  /// lowers it on every flush, so the loop can skip the per-turn walk when no
  /// ring owes a store. Returns `None` when the kernel rejects the
  /// registration, so the caller falls back to a plain managed receive instead
  /// of failing the connection.
  pub(crate) fn try_register(
    driver: &Rc<RefCell<DriverInner>>,
    pool_inner: Weak<UringBufPoolInner>,
    buf_cap: u16,
    buf_len: u32,
    tail_dirty: Rc<Cell<u32>>,
  ) -> Option<Rc<Self>> {
    let ring_cap = ring_cap_for(buf_cap);
    let map_len = round_up_page(usize::from(ring_cap) * size_of::<IoUringBuf>(), page_size());
    let base = map_anon(map_len)?;
    let wake_inner = Cell::new(Some(Arc::clone(driver.borrow().ring.wake_inner())));
    let reg = IoUringBufReg {
      ring_addr: base.addr() as u64,
      ring_entry_cnt: u32::from(ring_cap),
      ..IoUringBufReg::default()
    };
    let (bgid, invert_resv_quirk, inc_mode, bgid_free) = {
      let mut inner = driver.borrow_mut();
      let bgid_free = Rc::clone(&inner.free_bgid);
      let bgid = match bgid_free.borrow_mut().pop() {
        // A ring that unregistered returned its group identifier, so a process
        // that creates and drops many pools never exhausts the 16-bit space.
        Some(bgid) => bgid,
        None => {
          let bgid = inner.next_bgid;
          let Some(next) = bgid.checked_add(1) else {
            // SAFETY: `base` addresses the live mapping of `map_len` bytes.
            unsafe { munmap(base, map_len) };
            return None;
          };
          inner.next_bgid = next;
          bgid
        }
      };
      // Incremental consumption is preferred, because it lets one big block
      // serve several completions. A kernel that does not know the flag rejects
      // it with `EINVAL`, and some vendor 6.8 builds only accept the last
      // reserved word set to one, so the four forms are tried in order and the
      // first accepted one fixes the shape for unregistration too.
      let mut chosen = None;
      for (flag, quirk) in [
        (IOU_PBUF_RING_INC, false),
        (IOU_PBUF_RING_INC, true),
        (0, false),
        (0, true),
      ] {
        let candidate = IoUringBufReg {
          bgid,
          flag,
          resv: [0, 0, u64::from(quirk)],
          ..reg
        };
        if inner
          .ring
          .register(
            IORING_REGISTER_PBUF_RING,
            (&raw const candidate).cast::<c_void>(),
            1,
          )
          .is_ok()
        {
          chosen = Some((flag != 0, quirk));
          break;
        }
      }
      let Some((inc_mode, quirk)) = chosen else {
        // SAFETY: `base` addresses the live mapping of `map_len` bytes, and the
        // kernel never took ownership of it because every registration failed.
        unsafe { munmap(base, map_len) };
        // The group identifier never reached the kernel, so a later pool may
        // reuse it instead of exhausting the 16-bit space on repeated failures.
        bgid_free.borrow_mut().push(bgid);
        return None;
      };
      (bgid, quirk, inc_mode, bgid_free)
    };
    // A pool above the kernel ring maximum keeps a ring over its first
    // `ring_cap` identifiers; the remaining blocks use the plain receive.
    let target_cap = buf_cap.min(ring_cap);
    let state = PbufState {
      slot_li: (0..ring_cap).map(|_| None).collect(),
      // Refill may publish up to the ring depth, never past it.
      spare_bid_li: (target_cap..ring_cap).rev().collect(),
      // A non-incremental ring never reads this table, so it allocates nothing.
      inc_li: if inc_mode {
        vec![IncSlot::default(); usize::from(ring_cap)]
      } else {
        Vec::new()
      },
    };
    let pbuf = Rc::new(Self {
      base,
      map_len,
      ring_cap,
      bgid,
      target_cap,
      buf_len,
      state: RefCell::new(state),
      published_cnt: Cell::new(0),
      tail_local: Cell::new(0),
      tail_pending: Cell::new(false),
      tail_push_cnt: Cell::new(0),
      inc_mode,
      bgid_free,
      tail_dirty,
      ring_active: Cell::new(true),
      invert_resv_quirk,
      enobuf_cnt: Cell::new(0),
      pool_inner,
      wake_inner,
    });
    pbuf.seed();
    let mut inner = driver.borrow_mut();
    // Index by `bgid` so orphaned completions look up their ring in O(1).
    let idx = usize::from(bgid);
    if idx >= inner.pbuf_ring_li.len() {
      inner.pbuf_ring_li.resize_with(idx + 1, Weak::new);
    }
    inner.pbuf_ring_li[idx] = Rc::downgrade(&pbuf);
    Some(pbuf)
  }

  /// Buffer group identifier of this ring.
  #[inline]
  pub(crate) fn bgid(&self) -> u16 {
    self.bgid
  }

  /// Bytes the kernel may write into one selected entry.
  #[inline]
  pub(crate) fn buf_len(&self) -> u32 {
    self.buf_len
  }

  /// Builds an empty managed buffer that signals end of stream.
  #[inline]
  pub(crate) fn empty_buf(&self) -> Option<UringManagedBuf> {
    UringBufPoolInner::empty_buf(&self.pool_inner)
  }

  /// Whether the kernel still owns the registration.
  #[inline]
  pub(crate) fn is_active(&self) -> bool {
    self.ring_active.get()
  }

  /// Bursts rejected with `-ENOBUFS` that this ring tried to absorb.
  #[inline]
  pub(crate) fn enobuf_cnt(&self) -> u64 {
    self.enobuf_cnt.get()
  }

  /// Publishes one block under `bid` at the producer cursor.
  fn push_entry(&self, bid: u16, store: PlainBufStore) {
    let mut state = self.state.borrow_mut();
    self.push_entry_locked(&mut state, bid, store);
  }

  /// Publishes one block while the caller already holds the state borrow.
  fn push_entry_locked(&self, state: &mut PbufState, bid: u16, mut store: PlainBufStore) {
    let tail = self.tail_local.get();
    let idx = usize::from(tail & (self.ring_cap - 1));
    // SAFETY: only the base address of the writable view is read and the view
    // is dropped without a write, so the visible prefix stays initialized until
    // the next `set_len`.
    let addr = unsafe { store.as_uninit(self.buf_len as usize) }
      .as_mut_ptr()
      .addr() as u64;
    state.slot_li[usize::from(bid)] = Some(store);
    let entry = self.base.cast::<IoUringBuf>().wrapping_add(idx);
    // SAFETY: `idx` selects one entry inside the live mapping. The three fields
    // are written individually because the last two bytes of entry zero hold
    // the shared tail cursor, which only `store_tail` may change.
    unsafe {
      (&raw mut (*entry).addr).write(addr);
      (&raw mut (*entry).len).write(self.buf_len);
      (&raw mut (*entry).bid).write(bid);
    }
    let next = tail.wrapping_add(1);
    self.tail_local.set(next);
    self
      .published_cnt
      .set(self.published_cnt.get().wrapping_add(1));
    // A dropped block returns one entry at a time, so the tail is published
    // once for a whole burst instead of one Release store per block. The loop
    // counter names this ring only while the tail stays pending.
    if !self.tail_pending.replace(true) {
      self.tail_dirty.set(self.tail_dirty.get() + 1);
    }
    let pushed = self.tail_push_cnt.get().wrapping_add(1);
    self.tail_push_cnt.set(pushed);
    if pushed >= TAIL_BATCH_MAX {
      self.flush_tail();
    }
  }

  /// Publishes every entry written since the last tail store.
  #[inline]
  pub(crate) fn flush_tail(&self) {
    if self.clear_tail_pending() {
      self.tail_push_cnt.set(0);
      self.store_tail(self.tail_local.get());
    }
  }

  /// Clears the pending-tail flag and its shared dirty count.
  ///
  /// Returns whether a tail was pending, so [`Self::flush_tail`] publishes the
  /// cursor only after real work. A ring that drops before publishing its tail
  /// clears the count here, so the loop never walks a dead ring's weak handle.
  #[inline]
  fn clear_tail_pending(&self) -> bool {
    if self.tail_pending.replace(false) {
      self.tail_dirty.set(self.tail_dirty.get() - 1);
      true
    } else {
      false
    }
  }

  /// Publishes the producer cursor so the kernel sees every written entry.
  #[inline]
  fn store_tail(&self, tail: u16) {
    // SAFETY: the tail word is at `TAIL_OFF` inside the live mapping, which is
    // at least one entry long and therefore addresses two bytes there.
    let tail_ptr = unsafe { &*self.base.byte_add(TAIL_OFF).cast::<AtomicU16>() };
    tail_ptr.store(tail, Ordering::Release);
  }

  /// Publishes the steady-state depth when the ring is created.
  fn seed(&self) {
    let Some(pool) = self.pool_inner.upgrade() else {
      return;
    };
    let mut state = self.state.borrow_mut();
    for bid in 0..self.target_cap {
      let Some(store) = pool.alloc_plain_store() else {
        // An identifier without a block stays available so a later refill can
        // publish it instead of losing the slot permanently.
        state.spare_bid_li.push(bid);
        continue;
      };
      self.push_entry_locked(&mut state, bid, store);
    }
    self.flush_tail();
  }

  /// Hands the block selected as `bid` to the caller as a managed buffer.
  pub(crate) fn take_buf(self: &Rc<Self>, bid: u16, len: usize) -> Option<UringManagedBuf> {
    let store = self
      .state
      .borrow_mut()
      .slot_li
      .get_mut(usize::from(bid))?
      .take()?;
    self
      .published_cnt
      .set(self.published_cnt.get().saturating_sub(1));
    UringBufPoolInner::wrap_pbuf_buf(&self.pool_inner, store, bid, Rc::clone(self), len)
  }

  /// Whether the kernel consumes blocks incrementally.
  #[inline]
  pub(crate) fn is_incremental(&self) -> bool {
    self.inc_mode
  }

  /// Registration argument naming this ring for unregistration.
  ///
  /// Only the group identifier is read, and the reserved words must match the
  /// form the kernel accepted at registration, so a quirk kernel keeps its final
  /// reserved word set here too.
  #[inline]
  fn unreg_arg(&self) -> IoUringBufReg {
    IoUringBufReg {
      bgid: self.bgid,
      resv: [0, 0, u64::from(self.invert_resv_quirk)],
      ..IoUringBufReg::default()
    }
  }

  /// Drops the kernel registration, keeping the mapping until [`Drop`].
  pub(crate) fn unregister(&self, ring: &RawRing) {
    if !self.ring_active.get() {
      return;
    }
    let reg = self.unreg_arg();
    // `ring_active` only clears on success: a kernel that keeps the ring also
    // keeps [`Drop`] on the unmap path, which is where the leak decision lives.
    if ring
      .register(
        IORING_UNREGISTER_PBUF_RING,
        (&raw const reg).cast::<c_void>(),
        1,
      )
      .is_ok()
    {
      self.ring_active.set(false);
      self.recycle_bgid();
      drop(self.wake_inner.take());
    }
  }

  /// Returns the group identifier to the owning loop for reuse.
  fn recycle_bgid(&self) {
    self.bgid_free.borrow_mut().push(self.bgid);
  }

  /// Attempts the last unregister and reports whether the kernel may still
  /// read the ring.
  ///
  /// When [`Self::unregister`] already cleared the registration (and dropped
  /// `wake_inner`), this returns immediately. Otherwise `wake_inner` still
  /// holds `Arc<WakeInner>` so `ring_fd` stays open and un-reused throughout
  /// the fallback `IORING_UNREGISTER_PBUF_RING` syscall, then drops on return.
  fn kernel_holds_ring(&self) -> bool {
    if !self.ring_active.replace(false) {
      return false;
    }
    let Some(wake) = self.wake_inner.take() else {
      return false;
    };
    let reg = self.unreg_arg();
    let holds = sys_io_uring_register(
      wake.ring_fd.as_raw_fd(),
      IORING_UNREGISTER_PBUF_RING,
      (&raw const reg).cast::<c_void>(),
      1,
    )
    .is_err();
    if !holds {
      self.recycle_bgid();
    }
    holds
  }
}

impl Drop for PbufRing {
  fn drop(&mut self) {
    self.clear_tail_pending();
    if self.kernel_holds_ring() {
      // The kernel answered the unregister with an error and still reads the
      // ring. Unmapping the shared entries or freeing the blocks they name
      // would be a use-after-free, so the whole state stays mapped for the
      // life of the process, like the driver teardown leaks a slot table the
      // kernel never released; the process-wide counter makes the sacrifice
      // observable.
      let state = self.state.get_mut();
      forget(take(&mut state.slot_li));
      forget(take(&mut state.spare_bid_li));
      forget(take(&mut state.inc_li));
      note_teardown_leak();
      return;
    }
    // The blocks are released before the descriptor they belong to. A view
    // still held past this point keeps the ring alive through its own handle,
    // so its later release observes the cleared tables and does nothing.
    let state = self.state.get_mut();
    state.slot_li.clear();
    state.spare_bid_li.clear();
    state.inc_li.clear();
    // SAFETY: `base` is the mapping created once in `try_register`. The kernel
    // no longer owns the ring either because [`Self::unregister`] cleared
    // `ring_active` earlier, or because the fallback unregister through the
    // still-live `Arc<WakeInner>` succeeded in [`Self::kernel_holds_ring`], so
    // no kernel access to these pages can remain.
    let _ = unsafe { munmap(self.base, self.map_len) };
  }
}
