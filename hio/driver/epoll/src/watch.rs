#![cfg(all(target_os = "linux", feature = "watch"))]

//! `epoll` watch layer: directory, process-exit and raw-descriptor waits.
//!
//! Every watch rides on the single `epoll` descriptor owned by [`EpollDriver`],
//! so no background watcher thread exists. A watch registers its descriptor
//! with `EPOLLONESHOT` under a token tagged with
//! [`WATCH_TAG_BIT`](crate::epoll::WATCH_TAG_BIT); the readiness loop resolves
//! the token back to its slot, records the ready bits and wakes the parked
//! future. Each registration owns a private duplicate of the watched
//! descriptor, so the guard can always delete the interest when the future
//! completes or is dropped, even from the loop's own deferred queue.

use std::{
  future::poll_fn,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
  task::{Poll, Waker},
};

use hio_linux_sys::watch::{LinuxDirWatch, drive_dir_watch, wait_proc_exit, wait_raw_fd};
use hio_posix::err::retry_eintr;
use hio_slab::{GEN_MAX, GenSlab, ReadyKey};
use hio_trait::{
  DirEvent, ErrorKind, IoError, IoResult, PathView, ProcExitStatus, RawPollKind, RawPollReady,
  WatchDriver, WatchFilter,
};
use libc::{EEXIST, EPOLLIN, EPOLLONESHOT, F_DUPFD_CLOEXEC, fcntl};

use crate::epoll::{EpollDriver, INOTIFY_UDATA, WATCH_TAG_BIT, defer_watch_release};

/// Compile-time proof that the largest tagged token stays below [`u64::MAX`].
///
/// [`GenSlab`] hands out indices below `u32::MAX` (the next handout panics) and
/// generations up to [`GEN_MAX`], so the widest token is
/// `2^63 + (2^31 - 1) * 2^32 + (2^32 - 2) = 2^64 - 2`.
const _: () = assert!(
  (WATCH_TAG_BIT | ((GEN_MAX as u64) << 32) | ((u32::MAX - 1) as u64)) != u64::MAX,
  "a watch token must never collide with the wake user value"
);

/// One registered watch wait.
pub(crate) struct WatchSlot {
  /// Readiness bits the kernel reported.
  event_mask: u32,
  /// Whether an event landed for this slot.
  ready: bool,
  /// Task waiting on this slot.
  pub(crate) waker: Option<Waker>,
}

impl WatchSlot {
  /// A slot that observed no readiness yet.
  const fn new() -> Self {
    Self {
      event_mask: 0,
      ready: false,
      waker: None,
    }
  }
}

/// Per-driver watch table routed from `epoll` events matching
/// [`WATCH_TAG_BIT`](crate::epoll::WATCH_TAG_BIT).
///
/// Slots are dense and generation tagged: a token names its slot index and the
/// generation that slot held when the token was handed out, so a late kernel
/// event for a released interest can never revive the next registration at the
/// same index.
pub(crate) struct WatchState {
  /// Live and free slots, keyed by index and generation.
  slab: GenSlab<WatchSlot>,
}

impl WatchState {
  /// Empty watch table that opens its first slot on demand.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      slab: GenSlab::new(),
    }
  }

  /// Reserves one free tagged token, failing cleanly before colliding with the wake user value.
  ///
  /// The check keeps the highest slot index below `u32::MAX`, so a token can
  /// never reach the `u64::MAX` sentinel even at the generation ceiling.
  fn alloc(&mut self) -> IoResult<u64> {
    if self.slab.slot_cnt() >= u32::MAX as usize {
      return Err(IoError::new(ErrorKind::OutOfMemory));
    }
    Ok(WATCH_TAG_BIT | self.slab.insert(WatchSlot::new()).encode())
  }

  /// Unpacks the slot key a tagged token names.
  #[inline]
  fn key_of(token: u64) -> Option<ReadyKey> {
    (token & WATCH_TAG_BIT != 0).then(|| ReadyKey::decode(token & !WATCH_TAG_BIT))
  }

  /// Borrows the live slot named by `token`.
  fn slot_mut(&mut self, token: u64) -> Option<&mut WatchSlot> {
    self.slab.get_mut(Self::key_of(token)?)
  }

  /// Records one readiness report and wakes the parked task.
  pub(crate) fn on_event(&mut self, token: u64, event_mask: u32, out_waker_li: &mut Vec<Waker>) {
    let Some(slot) = self.slot_mut(token) else {
      return;
    };
    slot.event_mask |= event_mask;
    slot.ready = true;
    if let Some(waker) = slot.waker.take() {
      out_waker_li.push(waker);
    }
  }

  /// Releases the live slot named by `token`, returning it for a drop outside
  /// the caller's loop borrow.
  ///
  /// A token whose generation no longer matches names a released slot and is
  /// rejected without touching the current registration.
  pub(crate) fn remove(&mut self, token: u64) -> Option<WatchSlot> {
    self.slab.remove(Self::key_of(token)?)
  }
}

/// Registration of one descriptor, removed when the wait ends.
struct PollGuard<'a> {
  /// Loop that owns the registration.
  driver: &'a EpollDriver,
  /// Tagged token of the registration.
  token: u64,
  /// Private duplicate the registration uses, absent once the release ran.
  fd: Option<Rc<OwnedFd>>,
}

impl Drop for PollGuard<'_> {
  fn drop(&mut self) {
    let Some(fd) = self.fd.take() else {
      return;
    };
    // The slot and its waker leave the borrow before the removal syscall, so a
    // waker destructor cannot observe a borrowed loop.
    let inner_rc = self.driver.inner();
    let Ok(mut inner) = inner_rc.try_borrow_mut() else {
      // A future dropped from inside one of the loop's own completions cannot
      // borrow it here; the registration is released on the next turn instead
      // of panicking on a re-entrant borrow.
      defer_watch_release(Rc::downgrade(inner_rc), self.token, fd);
      return;
    };
    let stale = inner.watch.remove(self.token);
    inner.unregister_fd(fd.as_raw_fd());
    drop(inner);
    drop(stale);
    drop(fd);
  }
}

/// Waits once on `fd` for `interest` and reports the ready bits.
async fn poll_fd_once(driver: &EpollDriver, fd: Rc<OwnedFd>, interest: u32) -> IoResult<u32> {
  // The token is reserved and the descriptor registered under one borrow, so
  // the slot cannot be handed to another registration in between.
  let raw = fd.as_raw_fd();
  // An owned descriptor (directory watch, pidfd) is registered by its stable
  // number on every wait, so a release queued while the loop was borrowed still
  // holds the interest. A private duplicate taken by `raw_fd_wait` does not
  // collide, so only that reused-number case needs a drain.
  let mut drained = false;
  let (token, register_res) = loop {
    let (token, register_res) = {
      let mut inner = driver.inner().borrow_mut();
      let token = inner.watch.alloc()?;
      let register_res = inner.register_fd(raw, token, interest | EPOLLONESHOT as u32);
      (token, register_res)
    };
    match register_res {
      Err(err) if err.raw_os_error() == Some(EEXIST) && !drained => {
        let stale = driver.inner().borrow_mut().watch.remove(token);
        drop(stale);
        driver.drain_defer_watch();
        drained = true;
      }
      _ => break (token, register_res),
    }
  };
  if let Err(err) = register_res {
    let stale = driver.inner().borrow_mut().watch.remove(token);
    drop(stale);
    return Err(err);
  }
  let guard = PollGuard {
    driver,
    token,
    fd: Some(fd),
  };
  // The waker this wait last installed. A slot holds one waker, so the wait
  // keeps its own copy: the shortcut below may only keep a waker this closure
  // put there, never one another wait installed, whose guard could not clear
  // it without hitting the same-task indistinguishability of `will_wake`.
  let mut parked: Option<Waker> = None;
  let event_mask = poll_fn(|cx| {
    let (poll, stale) = {
      let mut inner = driver.inner().borrow_mut();
      let Some(slot) = inner.watch.slot_mut(token) else {
        return Poll::Ready(Err(IoError::closed()));
      };
      if slot.ready {
        return Poll::Ready(Ok(slot.event_mask));
      }
      // Keep the parked waker while it is our own install and it still wakes
      // this task, so an idle re-poll neither clones nor drops a waker. Any
      // foreign waker is replaced by one of ours, so the registration always
      // belongs to a live waiter.
      let same_waker = parked.is_some()
        && slot
          .waker
          .as_ref()
          .is_some_and(|waker| waker.will_wake(cx.waker()));
      let stale = if same_waker {
        None
      } else {
        let mine = cx.waker().clone();
        parked = Some(mine.clone());
        slot.waker.replace(mine)
      };
      (Poll::Pending, stale)
    };
    drop(stale);
    poll
  })
  .await;
  drop(guard);
  event_mask
}

/// Parks once on a standalone watch descriptor.
///
/// A watch opened on a multiplexer outside this driver has no permanent
/// interest, so each wait registers its descriptor under its own slot; closing
/// the watch then releases the number with the registration.
async fn poll_watch_once(driver: &EpollDriver, watch: &LinuxDirWatch) -> IoResult<()> {
  poll_fd_once(driver, watch.fd_rc(), EPOLLIN as u32)
    .await
    .map(|_| ())
}

/// Clears the waker one [`EpollDriver::inotify_ready`] call installed.
///
/// A cancelled or finished wait must not leave its waker parked: the next
/// inotify report would wake a task that no longer waits for it.
struct InotifyWaitGuard<'a> {
  /// Loop whose `inotify_waker` this wait parked on.
  driver: &'a EpollDriver,
  /// Waker this wait installed, absent until the first pending poll.
  waker: Option<Waker>,
}

impl Drop for InotifyWaitGuard<'_> {
  fn drop(&mut self) {
    let Some(own) = self.waker.take() else {
      return;
    };
    let Ok(mut inner) = self.driver.inner().try_borrow_mut() else {
      return;
    };
    let stale = inner
      .inotify_waker
      .as_ref()
      .is_some_and(|waker| waker.will_wake(&own))
      .then(|| inner.inotify_waker.take())
      .flatten();
    drop(inner);
    drop(stale);
  }
}

impl EpollDriver {
  /// Parks until a shared `inotify` descriptor reports readiness.
  ///
  /// Only the directory watch holding poller leadership calls this, so one
  /// parked waker per loop is enough. A report disables the one-shot interest,
  /// and the next park re-arms it; the report itself completes the wait so the
  /// caller drains the descriptor instead of parking again.
  async fn inotify_ready(&self, fd: RawFd) -> IoResult<()> {
    let mut guard = InotifyWaitGuard {
      driver: self,
      waker: None,
    };
    poll_fn(|cx| {
      let (poll, stale, replaced) = {
        let mut inner = self.inner().borrow_mut();
        if inner.inotify_reported {
          inner.inotify_reported = false;
          (Poll::Ready(Ok(())), None, guard.waker.take())
        } else {
          // A parked waker that still wakes this task needs no new one-shot
          // arm: a spurious re-poll must not cost an `EPOLL_CTL_MOD`.
          let same_waker = guard.waker.is_some()
            && inner
              .inotify_waker
              .as_ref()
              .is_some_and(|waker| waker.will_wake(cx.waker()));
          if same_waker {
            (Poll::Pending, None, None)
          } else {
            if let Err(err) = inner.rearm_fd(fd, INOTIFY_UDATA, (EPOLLIN | EPOLLONESHOT) as u32) {
              return Poll::Ready(Err(err));
            }
            let mine = cx.waker().clone();
            let replaced = guard.waker.replace(mine.clone());
            (Poll::Pending, inner.inotify_waker.replace(mine), replaced)
          }
        }
      };
      // Both replaced wakers leave the borrow before they drop, so a destructor
      // that re-enters the loop never observes a borrowed state.
      drop(stale);
      drop(replaced);
      poll
    })
    .await
  }
}

impl WatchDriver for EpollDriver {
  type DirWatch = LinuxDirWatch;
  type WatchRawHandle = RawFd;

  fn dir_watch_open(&self, path: PathView<'_>, filter: WatchFilter) -> IoResult<Self::DirWatch> {
    self.inotify_mux()?.add_watch(path, filter)
  }

  async fn dir_watch_next(
    &self,
    watch: &Self::DirWatch,
    out_li: &mut Vec<DirEvent>,
  ) -> IoResult<usize> {
    // A watch opened through this driver rides the loop's own multiplexer,
    // whose descriptor is registered once and never unregistered. A watch
    // opened on a standalone multiplexer registers its descriptor for this
    // wait only, under its own slot, so two such watches never share a waker
    // and a closed one releases its number together with the interest.
    match self.own_inotify() {
      Some(mux) if watch.shares_mux(mux) => {
        self.ensure_inotify_fd(mux.raw_fd())?;
        drive_dir_watch(watch, out_li, || self.inotify_ready(watch.raw_fd())).await
      }
      _ => drive_dir_watch(watch, out_li, || poll_watch_once(self, watch)).await,
    }
  }

  fn dir_watch_close(&self, watch: Self::DirWatch) -> IoResult<()> {
    watch.close();
    drop(watch);
    Ok(())
  }

  async fn proc_wait_exit(&self, pid: u32) -> IoResult<ProcExitStatus> {
    // The guard owns the `pidfd` handle, so a release queued for the next turn
    // keeps its number taken until the interest is deleted.
    wait_proc_exit(pid, |fd| poll_fd_once(self, fd, EPOLLIN as u32)).await
  }

  async fn raw_fd_wait(
    &self,
    handle: Self::WatchRawHandle,
    kind: RawPollKind,
  ) -> IoResult<RawPollReady> {
    // Each wait owns a private duplicate, so releasing the registration can
    // always delete its interest by the duplicate's number, whatever the caller
    // does with `handle` afterwards.
    wait_raw_fd(handle, kind, |mask| async move {
      let dup = retry_eintr(|| {
        // SAFETY: `fcntl` reads `handle` and returns a fresh descriptor.
        unsafe { fcntl(handle, F_DUPFD_CLOEXEC, 3) }
      })?;
      // SAFETY: `dup` is a fresh descriptor this future solely owns.
      let dup = Rc::new(unsafe { OwnedFd::from_raw_fd(dup) });
      poll_fd_once(self, dup, mask).await
    })
    .await
  }
}
