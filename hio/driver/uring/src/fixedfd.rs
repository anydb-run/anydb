#![cfg(all(target_os = "linux", any(feature = "net", feature = "fs")))]

//! Sparse fixed-file table shared by sockets and files.
//!
//! Every descriptor adopted by a loop may own an index in one sparse
//! `IORING_REGISTER_FILES2` table, which removes the per-operation descriptor
//! reference counting from the kernel hot path. A table that the kernel cannot
//! register, or that is already full, degrades to plain descriptors without
//! rejecting the operation.
//!
//! The table is shared by the network and file layers, so one loop has one
//! registration covering both kinds of descriptor. An entry is cleared before
//! its descriptor is closed, because the kernel resolves a fixed index when it
//! consumes the submission and must never be left naming a closed descriptor
//! number.

use std::{
  cell::{Cell, RefCell},
  ffi::c_void,
  mem::{replace, size_of},
  os::fd::RawFd,
  ptr::null,
  rc::Rc,
};

use hio_slab::DeferQueue;

use crate::uring::{
  DriverInner,
  abi::{
    IORING_REGISTER_FILES, IORING_REGISTER_FILES_UPDATE, IORING_REGISTER_FILES2,
    IORING_RSRC_REGISTER_SPARSE, IORING_UNREGISTER_FILES, IoUringRsrcRegister, IoUringRsrcUpdate,
  },
  ring::RawRing,
};

/// Fixed-descriptor index that no handle holds.
///
/// The sentinel keeps the field at 4 bytes; `Option<u32>` would take 8.
pub(crate) const NO_FIXED_IDX: u32 = u32::MAX;

/// Resolves the stored sentinel into the index a handle owns, if any.
///
/// Sockets and files keep the same `u32` field, so both handles expose the
/// index through this one decoder instead of repeating the sentinel test.
#[inline]
pub(crate) fn decode_fixed_idx(idx: u32) -> Option<u32> {
  (idx != NO_FIXED_IDX).then_some(idx)
}

/// Whether a fixed-descriptor table was registered with the kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableState {
  /// No registration was attempted yet.
  Uninit,
  /// The table is registered and usable.
  Active,
  /// Registration failed or was disabled; operations use raw descriptors.
  Disabled,
}

/// State of one table slot.
///
/// A file handle reserves its index when it is adopted and the kernel learns it
/// on the first operation that names it, so opening and dropping a handle that
/// never transfers anything costs no registration call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
  /// The index is available.
  Free,
  /// The index is bound to a descriptor the kernel does not know yet.
  Pending(RawFd),
  /// The index is bound in the kernel table.
  Registered,
}

/// Sparse table of registered file descriptors owned by one loop.
pub(crate) struct FixedFdTable {
  /// Slots the table may hold.
  cap: u32,
  /// Next never-used slot index.
  next_idx: u32,
  /// Released slot indices available for reuse.
  free_li: Vec<u32>,
  /// State of every slot, indexed by slot number.
  slot_li: Vec<Slot>,
  /// Slots currently bound to a live descriptor.
  live_cnt: u32,
  /// Tolerated kernel slot clear failures on the cold path.
  clear_fail_cnt: u64,
  /// Registration state.
  state: TableState,
}

impl FixedFdTable {
  /// Builds an unregistered table with `cap` slots.
  #[inline]
  pub(crate) fn new(cap: u32) -> Self {
    Self {
      cap,
      next_idx: 0,
      free_li: Vec::new(),
      // The table is only needed once the kernel accepts a registration, and a
      // disabled table never names a slot, so an unused loop pays no memory.
      slot_li: Vec::new(),
      live_cnt: 0,
      clear_fail_cnt: 0,
      state: TableState::Uninit,
    }
  }

  /// Slots the table was built with.
  #[inline]
  pub(crate) fn cap(&self) -> u32 {
    self.cap
  }

  /// Slots currently bound to a live descriptor.
  #[inline]
  pub(crate) fn live_cnt(&self) -> u32 {
    self.live_cnt
  }

  /// Tolerated kernel slot clear failures observed on the cold path.
  #[inline]
  pub(crate) fn clear_fail_cnt(&self) -> u64 {
    self.clear_fail_cnt
  }

  /// Registers the table on first use.
  ///
  /// A sparse table is preferred; a kernel without it falls back to the plain
  /// descriptor array, and a rejected table disables the fast path.
  fn ensure_registered(&mut self, ring: &RawRing, on: &Cell<bool>) -> bool {
    match self.state {
      TableState::Active => return true,
      TableState::Disabled => return false,
      TableState::Uninit => {}
    }
    if self.cap == 0 {
      self.state = TableState::Disabled;
      return false;
    }
    let reg = IoUringRsrcRegister {
      nr: self.cap,
      flag: IORING_RSRC_REGISTER_SPARSE,
      ..IoUringRsrcRegister::default()
    };
    // `nr_arg` for `IORING_REGISTER_FILES2` is the size of the description,
    // while the slot count travels in `nr`.
    let res = ring.register(
      IORING_REGISTER_FILES2,
      (&raw const reg).cast::<c_void>(),
      size_of::<IoUringRsrcRegister>() as u32,
    );
    let ok = match res {
      Ok(_) => true,
      Err(err) => match err.raw_os_error() {
        Some(code) if code == libc::EINVAL || code == libc::EOPNOTSUPP => {
          // Older kernels know only the plain array, where `-1` marks a hole.
          // A failed reservation disables the table instead of aborting.
          let mut empty_li = Vec::new();
          if empty_li.try_reserve_exact(self.cap as usize).is_err() {
            self.state = TableState::Disabled;
            return false;
          }
          empty_li.resize(self.cap as usize, -1 as RawFd);
          ring
            .register(
              IORING_REGISTER_FILES,
              empty_li.as_ptr().cast::<c_void>(),
              self.cap,
            )
            .is_ok()
        }
        _ => false,
      },
    };
    if ok && self.slot_li.len() < self.cap as usize {
      // Registration settled the table size, so the per-slot states are
      // allocated exactly once, and never for a table the kernel refused.
      self.slot_li.resize(self.cap as usize, Slot::Free);
    }
    self.state = if ok {
      TableState::Active
    } else {
      TableState::Disabled
    };
    // The table state migrates exactly once, so the cached capability bit is
    // settled here and never needs the driver borrow again.
    on.set(ok);
    ok
  }

  /// Binds `fd` to `idx`, or to a hole when `fd` is negative.
  fn update_slot(ring: &RawRing, idx: u32, fd: RawFd) -> bool {
    let fd_val = fd;
    let up = IoUringRsrcUpdate {
      offset: idx,
      resv: 0,
      data: (&raw const fd_val).addr() as u64,
    };
    ring
      .register(
        IORING_REGISTER_FILES_UPDATE,
        (&raw const up).cast::<c_void>(),
        1,
      )
      .is_ok()
  }

  /// Clears `len` consecutive registered slots starting at `start`.
  ///
  /// One `IORING_REGISTER_FILES_UPDATE` carries a run of holes, so a batch of
  /// closed connections costs one syscall per contiguous run instead of one per
  /// descriptor. The filler is a stack array, chunked to keep the frame small.
  fn clear_run(ring: &RawRing, start: u32, len: u32) -> bool {
    const CHUNK: u32 = 64;
    let filler = [-1 as RawFd; CHUNK as usize];
    let mut done = 0;
    while done < len {
      let n = (len - done).min(CHUNK);
      let up = IoUringRsrcUpdate {
        offset: start + done,
        resv: 0,
        data: filler.as_ptr().addr() as u64,
      };
      if ring
        .register(
          IORING_REGISTER_FILES_UPDATE,
          (&raw const up).cast::<c_void>(),
          n,
        )
        .is_err()
      {
        return false;
      }
      done += n;
    }
    true
  }

  /// Reserves an index for `fd` without registering it with the kernel.
  ///
  /// [`Self::commit`] performs the registration when the handle first needs
  /// the index, so an adopted descriptor that never transfers anything, or a
  /// socket that lives for only a few submissions, costs no table update at
  /// all.
  pub(crate) fn reserve(&mut self, ring: &RawRing, fd: RawFd, on: &Cell<bool>) -> Option<u32> {
    if !self.ensure_registered(ring, on) {
      return None;
    }
    let idx = self.take_idx()?;
    self.slot_li[idx as usize] = Slot::Pending(fd);
    self.live_cnt += 1;
    Some(idx)
  }

  /// Registers reserved slot `idx`, reporting whether an operation may name it.
  pub(crate) fn commit(&mut self, ring: &RawRing, idx: u32) -> bool {
    if self.state != TableState::Active {
      return false;
    }
    match self.slot_li[idx as usize] {
      Slot::Registered => true,
      Slot::Pending(fd) => {
        if !Self::update_slot(ring, idx, fd) {
          // One refused update is not a verdict on the table: `ENOMEM` is
          // retryable, so the slot stays bound and the next operation of the
          // handle tries again while this one addresses the raw descriptor.
          // Freeing the index here would let another handle claim it and then
          // make this one submit under a descriptor it does not own.
          return false;
        }
        self.slot_li[idx as usize] = Slot::Registered;
        true
      }
      Slot::Free => false,
    }
  }

  /// Claims a free slot index.
  fn take_idx(&mut self) -> Option<u32> {
    // Every index stays below `cap <= NO_FIXED_IDX`, so the sentinel that
    // marks a handle without a slot never names a live index.
    match self.free_li.pop() {
      Some(idx) => Some(idx),
      None if self.next_idx < self.cap => {
        let idx = self.next_idx;
        self.next_idx += 1;
        Some(idx)
      }
      None => None,
    }
  }

  /// Clears the slot `idx` and returns it to the free list.
  pub(crate) fn release(&mut self, ring: &RawRing, idx: u32) {
    let previous = replace(&mut self.slot_li[idx as usize], Slot::Free);
    self.live_cnt -= 1;
    // A reserved index never reached the kernel, so there is nothing to clear.
    if matches!(previous, Slot::Pending(_)) || self.state != TableState::Active {
      self.free_li.push(idx);
      return;
    }
    // The clear still runs so the kernel table stops naming the closing
    // descriptor. Its failure is tolerated: the index rejoins the free list
    // anyway and the next `alloc` retries the update before any submission
    // names the slot again, while a dropped index would leak the capacity for
    // the loop's whole life. The cold-path failure is counted for diagnostics
    // instead of tripping a debug assertion.
    if !Self::update_slot(ring, idx, -1) {
      self.clear_fail_cnt = self.clear_fail_cnt.saturating_add(1);
    }
    self.free_li.push(idx);
  }

  /// Clears every slot named by `idx_li` and returns them to the free list.
  ///
  /// Registered slots are sorted into contiguous runs and cleared with one
  /// `IORING_REGISTER_FILES_UPDATE` per run; a reserved slot never reached the
  /// kernel and only returns to the free list. The input vector keeps its
  /// capacity so the next drain reuses it.
  pub(crate) fn release_batch(&mut self, ring: &RawRing, idx_li: &mut Vec<u32>) {
    if idx_li.is_empty() {
      return;
    }
    idx_li.sort_unstable();
    let active = self.state == TableState::Active;
    let mut run_start = 0;
    let mut run_len = 0;
    let mut cleared = true;
    for &idx in idx_li.iter() {
      // Every index names a reserved slot, so the sort above groups them into
      // the same contiguous runs the kernel update takes.
      let previous = replace(&mut self.slot_li[idx as usize], Slot::Free);
      self.live_cnt -= 1;
      self.free_li.push(idx);
      if previous == Slot::Registered && active {
        if run_len > 0 && idx == run_start + run_len {
          run_len += 1;
        } else {
          if run_len > 0 {
            cleared &= Self::clear_run(ring, run_start, run_len);
          }
          run_start = idx;
          run_len = 1;
        }
      } else if run_len > 0 {
        cleared &= Self::clear_run(ring, run_start, run_len);
        run_len = 0;
      }
    }
    if run_len > 0 {
      cleared &= Self::clear_run(ring, run_start, run_len);
    }
    if !cleared {
      // A failed batch clear is tolerated the same way as a single release:
      // the cold-path failure is counted instead of aborting a debug build.
      self.clear_fail_cnt = self.clear_fail_cnt.saturating_add(1);
    }
    idx_li.clear();
  }

  /// Drops the table before the ring descriptor closes.
  pub(crate) fn unregister(&mut self, ring: &RawRing) {
    if self.state != TableState::Active {
      return;
    }
    let _ = ring.register(IORING_UNREGISTER_FILES, null(), 0);
    self.state = TableState::Disabled;
  }
}

thread_local! {
  /// Fixed-table indices whose release landed while the driver was borrowed.
  ///
  /// A handle dropped inside the completion pass cannot take the driver cell,
  /// so its index waits here and returns to the table on the next drain
  /// outside that borrow instead of being lost for the driver's life.
  static PENDING_FIXED_RELEASE: DeferQueue<Rc<RefCell<DriverInner>>, u32> =
    const { DeferQueue::new() };
}

/// Queues the release of one fixed-table index for the next drain.
#[cfg(feature = "fs")]
pub(crate) fn defer_fixed_release(driver: Rc<RefCell<DriverInner>>, idx: u32) {
  // Dropping a handle during thread teardown may find the TLS slot already
  // destroyed, so the release is discarded instead of panicking.
  let _ = PENDING_FIXED_RELEASE.try_with(|queue| queue.push(driver, idx));
}

/// Releases every queued index whose driver is no longer borrowed.
///
/// The owner calls this after it drops its driver borrow, alongside the
/// descriptor-reference drain, so a re-entrant handle teardown still returns
/// its index before the loop stages the next adoption. An entry whose loop is
/// still borrowed stays queued for a later drain.
pub(crate) fn drain_pending_fixed_release() {
  if !matches!(
    PENDING_FIXED_RELEASE.try_with(DeferQueue::is_empty),
    Ok(false)
  ) {
    return;
  }
  let _ = PENDING_FIXED_RELEASE.try_with(|queue| {
    queue.drain_with(|driver, idx| {
      let Ok(mut inner) = driver.try_borrow_mut() else {
        queue.push(Rc::clone(driver), idx);
        return;
      };
      inner.release_or_defer_fixed_slot(idx);
    });
  });
}
