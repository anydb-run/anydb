#![cfg(all(target_os = "macos", feature = "watch"))]

//! macOS `kqueue` `EVFILT_FS` and `getfsstat` mount table watch ([`MountWatchDriver`]).
//!
//! XNU keys `kqueue` events by `(ident, filter)` so at most one `(0, EVFILT_FS)`
//! filter lives on each `MacDriver`. [`MountState`] reference-counts active
//! [`MacMountWatch`] handles, registering `EVFILT_FS` on `0 -> 1` and removing it
//! on `1 -> 0`, while every watch diffs `getfsstat(..., MNT_NOWAIT)` snapshots.
//! The registration is armed before the first snapshot and every snapshot runs
//! on the loop's disk pool, so no mount change is lost while `pathconf` stalls
//! on a slow volume and the event loop never blocks on the mount table.

use std::{
  cell::{Cell, RefCell},
  ffi::{CStr, OsStr},
  future::poll_fn,
  io,
  mem::MaybeUninit,
  os::{fd::RawFd, unix::ffi::OsStrExt},
  ptr::null_mut,
  rc::{Rc, Weak},
  slice,
  task::{Poll, Waker},
};

use hio_posix::err::retry_eintr;
use hio_slab::{
  GenSlab, ReadyKey,
  wait::{WaitId, WaitSet},
};
use hio_trait::{
  ErrorKind, IoError, IoResult, MountEvent, MountEventKind, MountWatchDriver, PathOwned,
  TXT_FOREIGN_MOUNT, diff_mount_snapshot, foreign_handle, sort_mount_li,
};
use libc::{
  EV_ADD, EV_CLEAR, EV_DELETE, EV_ERROR, EVFILT_FS, MNT_NOWAIT, c_char, c_int, getfsstat,
  kevent64_s, statfs,
};

use crate::kqueue::{DriverInner, MacDriver, defer_mount_close, submit_change_sync_fd};

/// XNU `<sys/mount.h>` `VQ_MOUNT` notification bit.
const VQ_MOUNT: u32 = 0x0008;
/// XNU `<sys/mount.h>` `VQ_UNMOUNT` notification bit.
const VQ_UNMOUNT: u32 = 0x0010;
/// XNU `<sys/mount.h>` `VQ_UPDATE` notification bit.
const VQ_UPDATE: u32 = 0x0100;
/// Combined filesystem change fflags registered on `EVFILT_FS`.
const FS_EVENT_MASK: u32 = VQ_MOUNT | VQ_UNMOUNT | VQ_UPDATE;
/// Extra slots added over the initial `getfsstat` mount count estimate.
const MOUNT_SLACK: usize = 16;

/// Borrows one NUL-terminated kernel string field as a `CStr`.
///
/// XNU documents these fixed-size `statfs` fields as NUL-terminated, but the
/// bytes come from the kernel, so a field that lost its terminator is reported
/// instead of being silently truncated to an empty name.
fn cstr_field(raw: &[c_char]) -> IoResult<&CStr> {
  // SAFETY: `c_char` and `u8` have identical size and alignment 1.
  let bytes = unsafe { slice::from_raw_parts(raw.as_ptr().cast::<u8>(), raw.len()) };
  CStr::from_bytes_until_nul(bytes).map_err(|_| IoError::new(ErrorKind::InvalidData))
}

fn snapshot_mount_li() -> IoResult<Vec<MountEvent>> {
  let est = retry_eintr(|| {
    // SAFETY: `bufsize == 0` queries current mount count without writing memory.
    unsafe { getfsstat(null_mut(), 0, MNT_NOWAIT) }
  })? as usize;
  let mut cap = est.saturating_add(MOUNT_SLACK).max(MOUNT_SLACK);
  let (buf, init_cnt) = loop {
    let mut buf: Vec<MaybeUninit<statfs>> = Vec::with_capacity(cap);
    let buf_byte = c_int::try_from(cap.saturating_mul(size_of::<statfs>())).unwrap_or(c_int::MAX);
    let max_fit = (buf_byte as usize) / size_of::<statfs>();
    let cnt = retry_eintr(|| {
      // SAFETY: `buf` provides `max_fit` writable `statfs` slots for `buf_byte` bytes.
      unsafe { getfsstat(buf.as_mut_ptr().cast::<statfs>(), buf_byte, MNT_NOWAIT) }
    })? as usize;
    if cnt < max_fit || buf_byte == c_int::MAX {
      let init_cnt = cnt.min(max_fit);
      // SAFETY: kernel initialized the first `init_cnt` elements of `buf`.
      unsafe { buf.set_len(init_cnt) };
      break (buf, init_cnt);
    }
    cap = cap.saturating_mul(2);
  };

  let mut out_li = Vec::with_capacity(init_cnt);
  for slot in &buf[..init_cnt] {
    // SAFETY: every element in `0..init_cnt` is valid initialized `statfs`.
    let st = unsafe { slot.assume_init_ref() };
    let mnt = cstr_field(&st.f_mntonname)?;
    if mnt.is_empty() {
      continue;
    }
    let fs_type = cstr_field(&st.f_fstypename)?;
    out_li.push(MountEvent {
      kind: MountEventKind::Mounted,
      mount_point: PathOwned::from(OsStr::from_bytes(mnt.to_bytes())),
      fs_type: String::from_utf8_lossy(fs_type.to_bytes()).into_owned(),
      vol_info: super::volume::volume_info_of(st, mnt),
    });
  }
  sort_mount_li(&mut out_li);
  Ok(out_li)
}

struct MountSlot {
  event_gen: u64,
  err: Option<c_int>,
  /// Parked waits, each named by a stable wait token.
  ///
  /// One shared watch handle may be awaited by several tasks at once; every
  /// wait owns its own registration, so a cancellation removes exactly its
  /// token and never the registration of a concurrent wait.
  wait: WaitSet,
}

/// Shared `EVFILT_FS` registration state inside [`DriverInner`].
///
/// Slots are dense and keyed by a generation-guarded [`GenSlab`] handle, so an
/// event that marks every active watch walks one vector and never touches a
/// hash table. The public handle id is the packed key, which resolves back to
/// its slot in O(1) and makes a late close of a released watch a no-op.
pub(crate) struct MountState {
  /// Live slots, keyed by the packed index and generation.
  slot_li: GenSlab<MountSlot>,
  filter_armed: bool,
}

impl MountState {
  pub(crate) fn new() -> Self {
    Self {
      slot_li: GenSlab::new(),
      filter_armed: false,
    }
  }

  /// Allocates one live slot and returns its generation-guarded key.
  fn alloc_slot(&mut self) -> ReadyKey {
    self.slot_li.insert(MountSlot {
      event_gen: 0,
      err: None,
      wait: WaitSet::new(),
    })
  }

  fn slot_mut(&mut self, key: ReadyKey) -> Option<&mut MountSlot> {
    self.slot_li.get_mut(key)
  }

  /// Returns the current event generation of the slot named by `key`.
  fn event_gen(&self, key: ReadyKey) -> Option<u64> {
    self.slot_li.get(key).map(|slot| slot.event_gen)
  }

  fn remove(&mut self, key: ReadyKey) -> Option<MountSlot> {
    self.slot_li.remove(key)
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.slot_li.is_empty()
  }

  fn mark_all(&mut self, err_code: Option<c_int>, out_waker_li: &mut Vec<Waker>) {
    for (_, slot) in self.slot_li.iter_mut() {
      if let Some(code) = err_code {
        slot.err = Some(code);
      } else {
        slot.event_gen = slot.event_gen.wrapping_add(1);
      }
      slot.wait.drain(out_waker_li);
    }
  }

  pub(crate) fn on_event(&mut self, ev: &kevent64_s, out_waker_li: &mut Vec<Waker>) {
    let err_code = ((ev.flags & EV_ERROR) != 0 && ev.data != 0).then_some(ev.data as c_int);
    self.mark_all(err_code, out_waker_li);
  }

  pub(crate) fn on_error(&mut self, ev: &kevent64_s, out_waker_li: &mut Vec<Waker>) {
    self.mark_all(Some(ev.data as c_int), out_waker_li);
  }
}

/// Handle watching macOS filesystem mount and unmount notifications on one [`MacDriver`].
pub struct MacMountWatch {
  slot: ReadyKey,
  closed: Cell<bool>,
  driver: Weak<RefCell<DriverInner>>,
  /// Stamp handed to the next scan; grows with the disk pool's submission order.
  next_seq: Cell<u64>,
  /// Stamp of the snapshot the baseline was last committed from, or zero while
  /// no baseline exists yet.
  prev_seq: Cell<u64>,
  /// Mount table of the committed snapshot.
  prev_li: RefCell<Vec<MountEvent>>,
}

impl MacMountWatch {
  /// Idempotently detaches this watch and removes `EVFILT_FS` when the last handle closes.
  fn close_inner(&self) {
    if self.closed.get() {
      return;
    }
    let Some(inner_rc) = self.driver.upgrade() else {
      self.closed.set(true);
      return;
    };
    let mut kq_to_disarm: Option<RawFd> = None;
    let mut stale_li: Vec<Waker> = Vec::new();
    if let Ok(mut inner) = inner_rc.try_borrow_mut() {
      self.closed.set(true);
      if let Some(mut slot) = inner.mount.remove(self.slot) {
        // Every concurrent wait of this handle is released; the wakers leave
        // the loop borrow before their destructors can run.
        slot.wait.drain(&mut stale_li);
      }
      if inner.mount.is_empty() && inner.mount.filter_armed {
        inner.mount.filter_armed = false;
        kq_to_disarm = Some(inner.kq_fd);
      }
    } else {
      // The loop is busy for the duration of one harvest or poll, so the close
      // is queued for its next turn instead of leaking the slot. The filter is
      // removed by the drain once the last handle is gone.
      self.closed.set(true);
      defer_mount_close(&self.driver, self.slot);
      drop(inner_rc);
      return;
    }
    if let Some(kq) = kq_to_disarm {
      delete_fs_filter(kq);
    }
    drop(stale_li);
  }
}

/// Removes the shared `EVFILT_FS` registration.
pub(super) fn delete_fs_filter(kq: RawFd) {
  let ev = kevent64_s {
    ident: 0,
    filter: EVFILT_FS,
    flags: EV_DELETE,
    fflags: 0,
    data: 0,
    udata: 0,
    ext: [0, 0],
  };
  let _ = submit_change_sync_fd(kq, &[ev]);
}

/// Removes one queued mount slot and reports the waker and `EVFILT_FS` state.
///
/// The `kqueue` descriptor is returned when the last slot was released, so the
/// caller deletes the shared filter after its loop borrow ends.
pub(super) fn apply_close(
  inner: &mut DriverInner,
  slot: ReadyKey,
  out_waker_li: &mut Vec<Waker>,
) -> Option<RawFd> {
  if let Some(mut released) = inner.mount.remove(slot) {
    released.wait.drain(out_waker_li);
  }
  let disarm = inner.mount.is_empty() && inner.mount.filter_armed;
  if disarm {
    inner.mount.filter_armed = false;
  }
  disarm.then_some(inner.kq_fd)
}

impl Drop for MacMountWatch {
  fn drop(&mut self) {
    self.close_inner();
  }
}

/// Resolution of one mount-table snapshot against the committed baseline.
enum SnapshotOutcome {
  /// This snapshot established the baseline and the caller has to park.
  Seeded,
  /// A newer snapshot was already committed, so this older observation was
  /// dropped without touching the baseline.
  Stale,
  /// This snapshot advanced the baseline and contributed `Diff` events.
  Diff(usize),
}

impl MacMountWatch {
  /// Claims the submission stamp of the next scan.
  ///
  /// Stamps only grow and the disk pool runs one scan at a time in submission
  /// order, so a larger stamp always sampled a mount table at least as new as a
  /// smaller one. One stamp per call cannot wrap `u64`, and zero stays reserved
  /// for the unset baseline.
  fn claim_seq(&self) -> u64 {
    let seq = self.next_seq.get() + 1;
    self.next_seq.set(seq);
    seq
  }

  /// Folds `cur_li`, stamped `seq`, into the baseline under submission order.
  ///
  /// Snapshots of concurrent waits may resume in any order. A snapshot older
  /// than the committed one observed a mount table that a newer snapshot has
  /// already folded in, so it is dropped: diffing it would report a mount as
  /// unmounted and rewind `prev_li` to the older table.
  fn apply_snapshot(
    &self,
    seq: u64,
    cur_li: Vec<MountEvent>,
    out_li: &mut Vec<MountEvent>,
  ) -> SnapshotOutcome {
    let prev_seq = self.prev_seq.get();
    if prev_seq == 0 {
      self.prev_seq.set(seq);
      self.prev_li.replace(cur_li);
      return SnapshotOutcome::Seeded;
    }
    if seq <= prev_seq {
      return SnapshotOutcome::Stale;
    }
    self.prev_seq.set(seq);
    SnapshotOutcome::Diff(diff_mount_snapshot(
      &mut self.prev_li.borrow_mut(),
      cur_li,
      false,
      out_li,
    ))
  }
}

/// Clears the registration of a cancelled [`MountWatchDriver::mount_watch_next`] call.
struct MountWaitGuard<'a> {
  driver: &'a MacDriver,
  slot: ReadyKey,
  /// Registration this future wrote, so a guard only clears its own; `None`
  /// while it never parked.
  wait: WaitId,
}

impl Drop for MountWaitGuard<'_> {
  fn drop(&mut self) {
    if matches!(self.wait, WaitId::None) {
      return;
    }
    let mut stale_waker: Option<Waker> = None;
    if let Ok(mut inner) = self.driver.inner().try_borrow_mut()
      && let Some(slot) = inner.mount.slot_mut(self.slot)
    {
      stale_waker = slot.wait.remove(self.wait);
    }
    drop(stale_waker);
  }
}

/// Scans the mount table on the loop's disk pool.
async fn snapshot_mount_async(driver: &MacDriver) -> IoResult<Vec<MountEvent>> {
  driver.fs_pool()?.run_blocking(snapshot_mount_li).await
}

/// Parks until the kernel reports a mount-table change on `watch` past `observed_gen`.
async fn wait_change(driver: &MacDriver, watch: &MacMountWatch, observed_gen: u64) -> IoResult<()> {
  let mut guard = MountWaitGuard {
    driver,
    slot: watch.slot,
    wait: WaitId::None,
  };
  let res = poll_fn(|cx| {
    if watch.closed.get() {
      return Poll::Ready(Err(IoError::closed()));
    }
    let (poll, stale_waker) = {
      let mut inner = driver.inner().borrow_mut();
      let Some(slot) = inner.mount.slot_mut(watch.slot) else {
        return Poll::Ready(Err(IoError::closed()));
      };
      if let Some(code) = slot.err.take() {
        return Poll::Ready(Err(IoError::from(io::Error::from_raw_os_error(code))));
      }
      if slot.event_gen != observed_gen {
        // An event arrived since this scan started, so the caller diffs without a kernel wait.
        return Poll::Ready(Ok(()));
      }
      // Refresh only this wait's registration; a changed waker leaves the old
      // one for a drop after the driver borrow ends, and two concurrent waits
      // never overwrite each other.
      let (id, stale) = slot.wait.park(guard.wait, cx.waker());
      guard.wait = id;
      (Poll::Pending, stale)
    };
    drop(stale_waker);
    poll
  })
  .await;
  drop(guard);
  res
}

impl MountWatchDriver for MacDriver {
  type MountWatch = MacMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    // The filter is armed before the first snapshot, so a mount change that
    // lands after the baseline scan starts still latches the slot instead of
    // falling into the window between a snapshot and its registration. The
    // baseline itself is captured by the first `mount_watch_next`, so a change
    // that landed before it is part of the baseline, as with any mount watch.
    let mut inner = self.inner().borrow_mut();
    let need_arm = !inner.mount.filter_armed;
    let slot = inner.mount.alloc_slot();
    drop(inner);

    if need_arm {
      let ev = kevent64_s {
        ident: 0,
        filter: EVFILT_FS,
        flags: EV_ADD | EV_CLEAR,
        fflags: FS_EVENT_MASK,
        data: 0,
        udata: 0,
        ext: [0, 0],
      };
      if let Err(err) = self.submit_change_sync(&[ev]) {
        let removed = self.inner().borrow_mut().mount.remove(slot);
        drop(removed);
        return Err(err);
      }
      self.inner().borrow_mut().mount.filter_armed = true;
    }

    Ok(MacMountWatch {
      slot,
      closed: Cell::new(false),
      driver: Rc::downgrade(self.inner()),
      next_seq: Cell::new(0),
      prev_seq: Cell::new(0),
      prev_li: RefCell::new(Vec::new()),
    })
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    if watch.closed.get() {
      return Err(IoError::closed());
    }
    let Some(owner) = watch.driver.upgrade() else {
      return Err(IoError::closed());
    };
    if !Rc::ptr_eq(&owner, self.inner()) {
      return Err(foreign_handle(TXT_FOREIGN_MOUNT));
    }
    drop(owner);
    loop {
      if watch.closed.get() {
        return Err(IoError::closed());
      }
      // Sample the slot's monotonic event generation before scanning so any
      // `EVFILT_FS` delivery during or after this pass advances `event_gen`
      // past `observed_gen`, without clearing shared state that a concurrent
      // cancelled wait could erase. Checking the slot first also avoids
      // bumping `next_seq` on an already-closed handle.
      let Some(observed_gen) = self.inner().borrow().mount.event_gen(watch.slot) else {
        return Err(IoError::closed());
      };
      let seq = watch.claim_seq();
      let cur_li = snapshot_mount_async(self).await?;
      match watch.apply_snapshot(seq, cur_li, out_li) {
        SnapshotOutcome::Seeded => wait_change(self, watch, observed_gen).await?,
        // A newer scan already committed the table this older one carried, so
        // rescan instead of diffing it.
        SnapshotOutcome::Stale => {}
        SnapshotOutcome::Diff(added) if added > 0 => return Ok(added),
        SnapshotOutcome::Diff(_) => wait_change(self, watch, observed_gen).await?,
      }
    }
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    // A handle opened by another loop keeps its slot and the shared filter
    // there; rejecting the close before it is marked leaves the owner to
    // release them.
    if !watch.closed.get()
      && watch
        .driver
        .upgrade()
        .is_some_and(|owner| !Rc::ptr_eq(&owner, self.inner()))
    {
      return Err(foreign_handle(TXT_FOREIGN_MOUNT));
    }
    watch.close_inner();
    drop(watch);
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    snapshot_mount_async(self).await
  }
}
