//! Loop state, staged submission queue and pending registrations.

#[cfg(any(feature = "net", feature = "watch"))]
use std::os::fd::OwnedFd;
use std::os::fd::RawFd;
#[cfg(feature = "net")]
use std::ptr;
#[cfg(feature = "net")]
use std::rc::Rc;
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use std::task::Waker;
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use std::{cell::RefCell, rc::Weak};

use hio_posix::aux::AuxList;
#[cfg(feature = "net")]
use hio_posix::err::retry_eintr;
#[cfg(feature = "net")]
use hio_reactor::{
  ReactorInner, SockReady,
  host::{DeferredInterest, DeferredRelease},
};
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use hio_slab::{DeferQueue, ReadyKey};
use hio_trait::DriverCfg;
#[cfg(feature = "net")]
use ihash::HashMap;
#[cfg(feature = "net")]
use libc::EV_RECEIPT;
use libc::kevent64_s;
#[cfg(feature = "net")]
use libc::{EV_DELETE, EVFILT_READ, EVFILT_WRITE, KEVENT_FLAG_IMMEDIATE, c_int, kevent64};

#[cfg(feature = "net")]
use super::EMPTY_EVENT;
#[cfg(feature = "signal")]
use crate::signal::SignalState;
#[cfg(feature = "watch")]
use crate::{mount::MountState, watch::WatchState};

/// One piece of work queued for the next turn of its owning loop.
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
pub(crate) enum DeferOp {
  /// One queued write-interest change.
  #[cfg(feature = "net")]
  Interest(DeferredInterest),
  /// One queued socket release.
  #[cfg(feature = "net")]
  Release(DeferredRelease),
  /// One queued signal release.
  #[cfg(feature = "signal")]
  Signal(ReadyKey),
  /// One queued mount watch release.
  #[cfg(feature = "watch")]
  Mount(ReadyKey),
  /// One queued watch registration release with its filter-removing descriptor.
  #[cfg(feature = "watch")]
  Watch(u64, Option<OwnedFd>),
}

thread_local! {
  /// Work queued while its owning loop was borrowed.
  ///
  /// Every entry names the owning loop, so a turn touches only its own work and
  /// never walks the entries of another driver. One queue lets a clean turn
  /// check pending work with a single TLS lookup and one empty-flag read.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  pub(crate) static DEFER: DeferQueue<Weak<RefCell<DriverInner>>, DeferOp> =
    const { DeferQueue::new() };
}

/// One socket whose staged change has not reached the kernel yet.
///
/// Adoption stages a single `EVFILT_READ`; a blocked writer may stage an
/// `EVFILT_WRITE` later. The entry records one past the last change the socket
/// owns, so a submitted prefix that covers it means every change of that socket
/// reached the kernel. Entries stay ordered by `end_idx`, which lets one
/// submission walk them from the front.
#[cfg(feature = "net")]
pub(crate) struct PendingReg {
  /// Slot the staged changes address.
  pub(crate) key: ReadyKey,
  /// Readiness state to mark once the staged changes are consumed.
  pub(crate) ready: Rc<SockReady>,
  /// One past the last staged change of this socket, relative to the staged front.
  pub(crate) end_idx: usize,
}

/// Queues one slot release for the next turn of its owning loop.
#[cfg(feature = "net")]
pub(crate) fn defer_release(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey, fd: OwnedFd) {
  DEFER.with(|queue| queue.push(owner.clone(), DeferOp::Release(DeferredRelease { key, fd })));
}

/// Queues one writable-interest arming for the next turn of its owning loop.
#[cfg(feature = "net")]
pub(crate) fn defer_write_interest(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey) {
  DEFER.with(|queue| queue.push(owner.clone(), DeferOp::Interest(DeferredInterest { key })));
}

/// Queues one signal release for the next turn of its owning loop.
#[cfg(feature = "signal")]
pub(crate) fn defer_signal_release(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey) {
  DEFER.with(|queue| queue.push(owner.clone(), DeferOp::Signal(key)));
}

/// Queues one mount watch release for the next turn of its owning loop.
#[cfg(feature = "watch")]
pub(crate) fn defer_mount_close(owner: &Weak<RefCell<DriverInner>>, slot: ReadyKey) {
  DEFER.with(|queue| queue.push(owner.clone(), DeferOp::Mount(slot)));
}

/// Queues one watch registration release for the next turn of its loop.
///
/// A slot-only release carries no descriptor and leaves the filter to its
/// owner; the descriptor of a queued close removes the kernel filter when the
/// entry is drained.
#[cfg(feature = "watch")]
pub(crate) fn defer_watch_close(
  owner: &Weak<RefCell<DriverInner>>,
  token: u64,
  fd: Option<OwnedFd>,
) {
  DEFER.with(|queue| queue.push(owner.clone(), DeferOp::Watch(token, fd)));
}

/// State owned by the loop thread.
///
/// Declared `pub` only because the public `FsBlockHost::Owner` associated type
/// names it; the module itself stays private, so the type is not reachable from
/// outside this crate.
pub struct DriverInner {
  /// `kqueue` descriptor this loop polls and submits on.
  pub(crate) kq_fd: RawFd,
  /// Ring geometry chosen when the loop was created.
  pub(super) cfg: DriverCfg,
  /// Timer-wheel tick that bounds how precisely a wait may end.
  pub(super) timer_tick_ns: u64,
  /// Changes staged by the layers above, submitted on the next turn.
  ///
  /// The consumed prefix stays in place as dead space until the list drains, so
  /// a partial submission advances [`Self::change_head`] instead of shifting the
  /// tail with `Vec::drain`.
  pub(crate) change_li: Vec<kevent64_s>,
  /// Absolute index in [`Self::change_li`] of the first staged change.
  pub(crate) change_head: usize,
  /// Whether a socket released since the last submission left a staged change.
  ///
  /// A release only raises this bit; the next submission scans the staged tail
  /// once, however many sockets were released in between.
  #[cfg(feature = "net")]
  pub(super) has_dead_staged: bool,
  /// Per-slot marker: the staged tail holds a change of the socket at this index.
  ///
  /// The marker turns a close into an O(1) check: a registered socket with no
  /// staged change never makes the submission walk the tail.
  #[cfg(feature = "net")]
  pub(super) staged_bit_li: Vec<bool>,
  /// `EVFILT_USER` events this loop has reaped.
  pub(super) wake_event_cnt: u64,
  /// Idle drains of pools owned by this loop.
  pub(super) aux: AuxList,
  /// Wakers a turn collected, kept between turns to avoid allocating.
  ///
  /// A turn takes this list, leaving an empty vector, and the recycle path
  /// clears the list before writing it back, so the slot always holds a
  /// cleared scratch vector.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  pub(crate) waker_buf: Vec<Waker>,
  /// Socket-layer state shared with the readiness engine.
  #[cfg(feature = "net")]
  pub(crate) reactor: ReactorInner,
  /// Ready-table key of every descriptor this loop adopted as a socket.
  ///
  /// The watch layer consults this map before it stages a raw-descriptor
  /// knote: an `EV_ADD` on an ident that already carries a socket filter
  /// would silently replace that filter's `udata` and lose the socket
  /// readiness.
  #[cfg(feature = "net")]
  pub(crate) sock_key_by_fd: HashMap<RawFd, ReadyKey>,
  /// Sockets whose staged changes have not reached the kernel yet.
  #[cfg(feature = "net")]
  pub(crate) pending_reg_li: Vec<PendingReg>,
  /// Directory, child-process and raw-descriptor watch state.
  #[cfg(feature = "watch")]
  pub(crate) watch: WatchState,
  /// Filesystem mount table watch state.
  #[cfg(feature = "watch")]
  pub(crate) mount: MountState,
  /// Process signal waiters registered on this `kqueue`.
  #[cfg(feature = "signal")]
  pub(crate) signal: SignalState,
}

impl DriverInner {
  /// Whether any socket, path watch, mount watch, or signal filter is active on this loop.
  #[inline]
  pub(super) fn has_kernel_source(&self) -> bool {
    #[cfg(feature = "net")]
    let active = !self.sock_key_by_fd.is_empty();
    #[cfg(not(feature = "net"))]
    let active = false;
    #[cfg(feature = "watch")]
    let active = active || !self.watch.is_empty() || !self.mount.is_empty();
    #[cfg(feature = "signal")]
    let active = active || !self.signal.is_empty();
    active
  }

  /// Number of staged changes the kernel has not consumed yet.
  #[inline]
  pub(crate) fn staged_len(&self) -> usize {
    self.change_li.len() - self.change_head
  }

  /// Forgets the staged list and resets the cursor.
  pub(super) fn clear_staged(&mut self) {
    self.change_li.clear();
    self.change_head = 0;
    #[cfg(feature = "net")]
    {
      self.has_dead_staged = false;
      self.staged_bit_li.clear();
    }
  }

  /// Stages one change.
  #[cfg(feature = "net")]
  pub(crate) fn stage_change(&mut self, ev: kevent64_s) {
    self.change_li.push(ev);
  }

  /// Marks the socket at `key` as owning a staged change.
  #[cfg(feature = "net")]
  pub(crate) fn note_staged(&mut self, key: ReadyKey) {
    let idx = key.idx as usize;
    if self.staged_bit_li.len() <= idx {
      self.staged_bit_li.resize(idx + 1, false);
    }
    self.staged_bit_li[idx] = true;
  }

  /// Marks the staged tail dirty for a released socket.
  ///
  /// The release itself touches nothing else: [`Self::compact_dead_change`]
  /// recognizes the socket by its key no longer resolving through the
  /// readiness table.
  #[cfg(feature = "net")]
  pub(crate) fn note_release(&mut self, key: ReadyKey) {
    if self
      .staged_bit_li
      .get(key.idx as usize)
      .copied()
      .unwrap_or(false)
    {
      self.has_dead_staged = true;
    }
  }

  /// Marks the sockets whose staged changes lie inside `submitted`.
  ///
  /// The markers are written directly through the recorded readiness state, so a
  /// turn never decodes the user data of a change and never looks a slot up: the
  /// cost is one flag write per consumed socket.
  ///
  /// Every surviving entry is renumbered against the new staged front. An empty
  /// prefix consumes no change, so the indices stay untouched.
  #[cfg(feature = "net")]
  pub(crate) fn mark_pending_prefix(&mut self, submitted: usize) {
    if submitted == 0 {
      return;
    }
    let DriverInner {
      pending_reg_li,
      staged_bit_li,
      ..
    } = self;
    pending_reg_li.retain_mut(|reg| {
      if reg.end_idx <= submitted {
        reg.ready.set_registered(true);
        if let Some(bit) = staged_bit_li.get_mut(reg.key.idx as usize) {
          *bit = false;
        }
        false
      } else {
        reg.end_idx -= submitted;
        true
      }
    });
  }

  /// Removes every staged change belonging to `key` when it has unsubmitted
  /// entries, keeping parked sockets from re-arming on the next flush.
  #[cfg(feature = "net")]
  pub(crate) fn drop_staged(&mut self, key: ReadyKey) {
    let Some(bit) = self.staged_bit_li.get_mut(key.idx as usize) else {
      return;
    };
    if !*bit {
      return;
    }
    *bit = false;
    compact_staged(
      &mut self.change_li,
      self.change_head,
      &mut self.pending_reg_li,
      |cand| cand == key,
    );
  }

  /// Drops staged changes of sockets released since the last submission.
  ///
  /// A change that never reached the kernel must not outlive its socket: the
  /// descriptor closes right after, so a later adoption that reuses its number
  /// would otherwise inherit a stale `EV_ADD` carrying an old key. The
  /// readiness table is the authority: a key that no longer resolves names a
  /// released socket.
  ///
  /// One walk drops the pending entries, another renumbers the survivors past
  /// the changes that left, and one in-place pass filters the tail. Releasing M
  /// sockets between two turns therefore costs a single `O(P + C)` pass at the
  /// next submission instead of an `O(M * (P + C))` scan per release.
  #[cfg(feature = "net")]
  pub(crate) fn compact_dead_change(&mut self) {
    if !self.has_dead_staged {
      return;
    }
    self.has_dead_staged = false;
    let reactor = &self.reactor;
    compact_staged(
      &mut self.change_li,
      self.change_head,
      &mut self.pending_reg_li,
      |key| reactor.ready.lookup(key).is_none(),
    );
  }

  /// Removes any committed `EVFILT_READ` / `EVFILT_WRITE` filters for `fd`
  /// synchronously so a detached descriptor stops waking the main `kqueue`.
  #[cfg(feature = "net")]
  pub(crate) fn delete_fd_filters(&self, fd: RawFd) {
    let change_li = [EVFILT_READ, EVFILT_WRITE].map(|filter| kevent64_s {
      ident: fd as u64,
      filter,
      flags: EV_DELETE | EV_RECEIPT,
      fflags: 0,
      data: 0,
      udata: 0,
      ext: [0; 2],
    });
    let mut receipt_li = [EMPTY_EVENT; 2];
    let _ = retry_eintr(|| {
      // SAFETY: `change_li` and `receipt_li` hold two initialized `kevent64_s`
      // entries each, and `self.kq_fd` is our open loop kqueue descriptor.
      // `KEVENT_FLAG_IMMEDIATE` makes the call return after reporting the
      // changes instead of waiting for an event the deletion never produces.
      unsafe {
        kevent64(
          self.kq_fd,
          change_li.as_ptr(),
          change_li.len() as c_int,
          receipt_li.as_mut_ptr(),
          receipt_li.len() as c_int,
          KEVENT_FLAG_IMMEDIATE,
          ptr::null(),
        )
      }
    });
  }
}

/// Removes staged changes matched by `drop_key` and renumbers pending entries in one pass.
#[cfg(feature = "net")]
fn compact_staged(
  change_li: &mut Vec<kevent64_s>,
  head: usize,
  pending_reg_li: &mut Vec<PendingReg>,
  drop_key: impl Fn(ReadyKey) -> bool,
) {
  pending_reg_li.retain(|reg| !drop_key(reg.key));
  let mut scan = 0usize;
  let mut removed = 0usize;
  for reg in pending_reg_li.iter_mut() {
    while scan < reg.end_idx {
      removed += usize::from(drop_key(ReadyKey::decode(change_li[head + scan].udata)));
      scan += 1;
    }
    debug_assert!(
      reg.end_idx >= removed,
      "a pending index never drops below the changes removed before it"
    );
    reg.end_idx -= removed;
  }
  let mut write = head;
  for read in head..change_li.len() {
    let ev = change_li[read];
    if !drop_key(ReadyKey::decode(ev.udata)) {
      change_li[write] = ev;
      write += 1;
    }
  }
  change_li.truncate(write);
}
