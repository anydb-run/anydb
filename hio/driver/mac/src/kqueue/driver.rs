//! Driver assembly and the shared loop helpers.

#[cfg(all(not(feature = "net"), any(feature = "watch", feature = "signal")))]
use std::io;
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use std::task::Waker;
use std::{
  cell::RefCell,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::{Rc, Weak},
};

#[cfg(any(feature = "fs", feature = "watch"))]
use hio_fsblock::{FsPool, LoopFsPool};
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use hio_posix::aux::wake_li;
use hio_posix::{aux::AuxList, err::last_os_err};
#[cfg(feature = "net")]
use hio_reactor::{ReactorHost, ReactorInner};
#[cfg(feature = "net")]
use hio_slab::ReadyKey;
#[cfg(any(feature = "fs", feature = "watch"))]
use hio_trait::IoDriver;
use hio_trait::{AuxDrain, DriverCfg, IoError, IoResult};
#[cfg(feature = "net")]
use ihash::{HashMap, HashMapExt};
#[cfg(feature = "watch")]
use libc::EVFILT_FS;
#[cfg(feature = "signal")]
use libc::EVFILT_SIGNAL;
#[cfg(all(not(feature = "net"), any(feature = "watch", feature = "signal")))]
use libc::c_int;
use libc::{F_SETFD, FD_CLOEXEC, fcntl, kevent64_s, kqueue};

#[cfg(feature = "watch")]
use super::WATCH_UDATA_BIT;
#[cfg(feature = "watch")]
use super::event::submit_change_sync_fd;
#[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
use super::inner::{DEFER, DeferOp};
use super::{DriverInner, platform::effective_cfg};
#[cfg(feature = "signal")]
use crate::signal::{SignalState, apply_release as apply_signal_release, shutdown_signal};
#[cfg(feature = "watch")]
use crate::{
  mount::{MountState, apply_close as apply_mount_close, delete_fs_filter},
  watch::{WatchState, apply_close as apply_watch_close},
};
use crate::{topo::apply_event_loop_qos, wake::MacWake};

/// Event loop driver backed by a raw `kqueue`.
pub struct MacDriver {
  /// Disk pool of this loop, started on its first file or scan operation.
  ///
  /// The watch layer scans directories and the mount table on this pool, so a
  /// blocking read of a slow volume never stalls the event loop.
  #[cfg(any(feature = "fs", feature = "watch"))]
  pub(super) fs_pool: LoopFsPool,
  /// Wake handle of this loop, cloned once at construction.
  pub(super) wake: MacWake,
  /// Descriptor, staged changes and wake handle of this loop.
  pub(super) inner: Rc<RefCell<DriverInner>>,
}

impl MacDriver {
  /// Creates a driver and a matching wake handle.
  ///
  /// The returned `kqueue` descriptor is the only file descriptor the loop
  /// owns: the wake path reuses it through `EVFILT_USER`, so no pipe or event
  /// descriptor is opened beside it. The calling thread becomes the event loop
  /// and receives the interactive quality-of-service class, best effort.
  ///
  /// Bounded waits keep the caller's exact duration because the constructor
  /// cannot see the timer-wheel tick. A runtime that knows its profile builds
  /// the loop through [`Self::new_with_tick`] instead.
  pub fn new(cfg: &DriverCfg) -> IoResult<(Rc<Self>, MacWake)> {
    Self::new_with_tick(cfg, 0)
  }

  /// Creates a driver and applies `timer_tick_ns` to every bounded wait.
  ///
  /// A non-zero tick rounds each bounded wait in [`IoDriver::submit_wait`] up to
  /// the wheel that will expire it; `kevent64` cannot fire a timer before that
  /// wheel advances. Zero leaves every duration untouched, so a loop that never
  /// received a profile keeps the exact timeouts it was given.
  pub fn new_with_tick(cfg: &DriverCfg, timer_tick_ns: u64) -> IoResult<(Rc<Self>, MacWake)> {
    cfg
      .validate()
      .map_err(|_| IoError::invalid_input("invalid driver configuration"))?;
    apply_event_loop_qos();
    // SAFETY: `kqueue` takes no pointer argument and returns a fresh descriptor
    // or a negative error.
    let fd = unsafe { kqueue() };
    if fd < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `fd` is a fresh descriptor that this function now owns, and it is
    // closed on every later error path through `OwnedFd`.
    let kq = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: `kq` is a live descriptor of this process and `F_SETFD` only
    // writes the descriptor flags.
    let res = unsafe { fcntl(kq.as_raw_fd(), F_SETFD, FD_CLOEXEC) };
    if res < 0 {
      return Err(last_os_err());
    }
    // The wake handle keeps the descriptor open for every clone, so a sender
    // that outlives the loop normally meets only the closed flag. The check and
    // the trigger syscall are not one atomic step: a loop dropped in between can
    // let the number be closed or reused, costing a losing sender one `EBADF`
    // (reported as a no-op) or at worst one spurious wake. There is no UB and
    // nothing leaks.
    let kq_fd = kq.as_raw_fd();
    let wake = MacWake::new(kq)?;
    let inner = DriverInner {
      kq_fd,
      cfg: effective_cfg(cfg),
      timer_tick_ns,
      change_li: Vec::new(),
      change_head: 0,
      #[cfg(feature = "net")]
      has_dead_staged: false,
      #[cfg(feature = "net")]
      staged_bit_li: Vec::new(),
      wake_event_cnt: 0,
      aux: AuxList::new(),
      #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
      waker_buf: Vec::new(),
      #[cfg(feature = "net")]
      reactor: ReactorInner::new(),
      #[cfg(feature = "net")]
      sock_key_by_fd: HashMap::new(),
      #[cfg(feature = "net")]
      pending_reg_li: Vec::new(),
      #[cfg(feature = "watch")]
      watch: WatchState::new(),
      #[cfg(feature = "watch")]
      mount: MountState::new(),
      #[cfg(feature = "signal")]
      signal: SignalState::new(),
    };
    let driver = Rc::new(Self {
      #[cfg(any(feature = "fs", feature = "watch"))]
      fs_pool: LoopFsPool::new(),
      // Held beside `inner` so a turn reaches the handle without cloning it.
      wake: wake.clone(),
      inner: Rc::new(RefCell::new(inner)),
    });
    Ok((driver, wake))
  }

  /// Ring geometry this loop was created with.
  #[inline]
  pub fn cfg(&self) -> DriverCfg {
    self.inner.borrow().cfg
  }

  /// Timer-wheel tick this loop rounds its bounded waits to.
  ///
  /// Zero means no floor was installed and the caller's durations pass through
  /// untouched.
  #[inline]
  pub fn timer_tick_ns(&self) -> u64 {
    self.inner.borrow().timer_tick_ns
  }

  /// Descriptor of the `kqueue` this loop drives.
  #[inline]
  pub fn kq_fd(&self) -> RawFd {
    self.wake.kq_fd()
  }

  /// `EVFILT_USER` events this loop has reaped.
  #[inline]
  pub fn wake_event_cnt(&self) -> u64 {
    self.inner.borrow().wake_event_cnt
  }

  /// Changes staged but not yet handed to the kernel.
  ///
  /// A change of a released socket stays counted until the next submission
  /// compacts it out, so a close keeps the count until the turn that submits.
  #[inline]
  pub fn pending_change_cnt(&self) -> usize {
    self.inner.borrow().staged_len()
  }

  /// Loop state shared with the socket, file, watch and signal layers.
  #[cfg(any(feature = "net", feature = "fs", feature = "watch", feature = "signal"))]
  #[inline]
  pub(crate) fn inner(&self) -> &Rc<RefCell<DriverInner>> {
    &self.inner
  }

  /// Hands `change_li` to the kernel and fails on the first rejected change.
  ///
  /// Only the watch layer submits changes through the driver; the signal layer
  /// goes through [`submit_change_sync_fd`] with its own descriptor.
  #[cfg(feature = "watch")]
  pub(crate) fn submit_change_sync(&self, change_li: &[kevent64_s]) -> IoResult<()> {
    submit_change_sync_fd(self.kq_fd(), change_li)
  }

  /// Dispatches one rejected change to the layer that owns its waiter.
  ///
  /// The rejection is latched before any result is reported, so a waiter never
  /// parks on a filter the kernel refused to install: signal, mount and
  /// directory watchers record the code on their slot, and a socket interest
  /// latches it on both readiness sides. Wakers leave in `waker_li`, so the
  /// caller runs them only after its own cell borrow has ended. A rejection no
  /// compiled-in layer owns is reported through `Err`.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  pub(super) fn dispatch_rejected_change(
    &self,
    ev: &kevent64_s,
    waker_li: &mut Vec<Waker>,
  ) -> IoResult<()> {
    #[cfg(feature = "signal")]
    if ev.filter == EVFILT_SIGNAL {
      let mut inner = self.inner.borrow_mut();
      inner.signal.on_error(ev, waker_li);
      drop(inner);
      return Ok(());
    }
    #[cfg(feature = "watch")]
    if ev.filter == EVFILT_FS {
      let mut inner = self.inner.borrow_mut();
      inner.mount.on_error(ev, waker_li);
      drop(inner);
      return Ok(());
    }
    #[cfg(feature = "watch")]
    if (ev.udata & WATCH_UDATA_BIT) != 0 {
      let mut inner = self.inner.borrow_mut();
      inner.watch.on_event(ev, waker_li);
      drop(inner);
      return Ok(());
    }
    #[cfg(feature = "net")]
    {
      let inner = self.inner.borrow();
      if let Some(ready) = inner.reactor.ready.lookup(ReadyKey::decode(ev.udata)) {
        // The rejection latches on both sides, so either waiter reports the
        // error instead of parking on a filter the kernel never installed.
        ready.note_interest_error(ev.data as i32, waker_li);
      }
      drop(inner);
      Ok(())
    }
    #[cfg(not(feature = "net"))]
    Err(IoError::from(io::Error::from_raw_os_error(
      ev.data as c_int,
    )))
  }

  /// Whether the disk pool of this loop has been started.
  #[cfg(any(feature = "fs", feature = "watch"))]
  #[inline]
  pub fn fs_pool_started(&self) -> bool {
    self.fs_pool.started()
  }

  /// Disk pool of this loop, started on its first file or scan operation.
  #[cfg(any(feature = "fs", feature = "watch"))]
  pub fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    self
      .fs_pool
      .get_or_start(self.local_wake(), "hio-mac-fs", |drain| {
        self.register_aux_drain(drain)
      })
  }

  /// Registers an idle drain owned by this loop.
  pub fn register_aux_drain(&self, hook: Weak<dyn AuxDrain>) {
    self.inner.borrow_mut().aux.register(hook);
  }

  /// Slots currently owned by a socket operation.
  #[cfg(feature = "net")]
  #[inline]
  pub fn ready_live_cnt(&self) -> usize {
    self.inner.borrow().reactor.ready.live_cnt()
  }

  /// Readiness segments currently allocated.
  #[cfg(feature = "net")]
  #[inline]
  pub fn ready_seg_cnt(&self) -> usize {
    self.inner.borrow().reactor.ready.live_seg_cnt()
  }

  /// Runs every live auxiliary drain and reports how much it handled.
  ///
  /// The hooks are upgraded and the dead ones pruned into the scratch buffer
  /// while the cell is borrowed; each callback then runs after the borrow ends,
  /// so a hook may enter the driver again. The buffer is emptied before it goes
  /// back, so no `Rc` outlives the turn inside the loop state.
  pub(super) fn drain_aux(&self) -> usize {
    // The common loop registers no hook at all, so this path allocates nothing.
    if self.inner.borrow().aux.is_empty() {
      return 0;
    }
    // The hooks are upgraded while the cell is borrowed and run after the
    // borrow ends, so a callback may enter the driver again.
    let mut live_li = self.inner.borrow_mut().aux.take_live();
    let drained = live_li.iter().map(|hook| hook.drain()).sum();
    // Emptying outside the borrow drops the last hook before the cell is taken
    // again, so a hook that owns a loop cannot re-enter it mid-`borrow_mut`.
    live_li.clear();
    self.inner.borrow_mut().aux.give_back(live_li);
    drained
  }

  /// Applies every piece of work queued while this loop was borrowed.
  ///
  /// The queue is thread-local, so only entries naming this loop are taken; a
  /// release queued by another loop of the same thread stays for its own turn.
  /// Slot removal and descriptor bookkeeping run under one borrow; kernel filter
  /// deletion, descriptor drops and waker drops run after it ends, so their
  /// destructors may re-enter the driver.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  pub(super) fn drain_deferred(&self) {
    // A clean turn owns no entry, so it pays one TLS lookup and one empty-flag
    // read and skips the weak downgrade entirely.
    if DEFER.with(|queue| queue.is_empty()) {
      return;
    }
    let me = Rc::downgrade(&self.inner);
    let mut pending_li = Vec::new();
    // Entries of another loop stay queued in place for their own turn.
    DEFER.with(|queue| queue.drain_owner(&me, |op| pending_li.push(op)));
    if pending_li.is_empty() {
      return;
    }
    #[cfg(any(feature = "signal", feature = "watch"))]
    let mut waker_li = Vec::new();
    #[cfg(feature = "watch")]
    let mut fd_li = Vec::new();
    #[cfg(feature = "watch")]
    let mut kq_to_disarm = None;
    {
      let mut inner = self.inner.borrow_mut();
      #[cfg(feature = "signal")]
      let kq_fd = inner.kq_fd;
      for op in pending_li {
        match op {
          #[cfg(feature = "net")]
          DeferOp::Interest(entry) => {
            let Some(ready) = inner.reactor.ready.lookup(entry.key) else {
              continue;
            };
            let fd = ready.raw_fd();
            // A socket parked or detached before this turn no longer owns its
            // descriptor, so a stale interest must not re-arm `EVFILT_WRITE`
            // on the main `kqueue`.
            if fd < 0 || inner.sock_key_by_fd.get(&fd) != Some(&entry.key) {
              continue;
            }
            if Self::set_write_interest(&mut inner, entry.key, fd).is_ok() {
              ready.mark_write_armed();
            }
          }
          #[cfg(feature = "net")]
          DeferOp::Release(entry) => {
            // A staged change that never reached the kernel must not outlive
            // the descriptor, so the release marks the tail for compaction.
            inner.note_release(entry.key);
            // Only a key match drops the entry: the descriptor number may
            // already belong to a later adoption.
            let fd = entry.fd.as_raw_fd();
            if inner
              .sock_key_by_fd
              .get(&fd)
              .is_some_and(|&held| held == entry.key)
            {
              inner.sock_key_by_fd.remove(&fd);
            }
            inner.reactor.ready.unregister(entry.key);
            #[cfg(feature = "watch")]
            fd_li.push(entry.fd);
            #[cfg(not(feature = "watch"))]
            drop(entry.fd);
          }
          #[cfg(feature = "signal")]
          DeferOp::Signal(key) => {
            apply_signal_release(&mut inner, kq_fd, key, &mut waker_li);
          }
          #[cfg(feature = "watch")]
          DeferOp::Mount(slot) => {
            let disarm = apply_mount_close(&mut inner, slot, &mut waker_li);
            kq_to_disarm = kq_to_disarm.or(disarm);
          }
          #[cfg(feature = "watch")]
          DeferOp::Watch(token, fd) => {
            apply_watch_close(&mut inner, token, &mut waker_li);
            fd_li.extend(fd);
          }
        }
      }
    }
    #[cfg(feature = "watch")]
    if let Some(kq) = kq_to_disarm {
      delete_fs_filter(kq);
    }
    #[cfg(feature = "watch")]
    drop(fd_li);
    #[cfg(any(feature = "signal", feature = "watch"))]
    drop(waker_li);
  }

  /// Returns an emptied change buffer to the staged list when it has room.
  pub(super) fn recycle_change_li(&self, mut change_li: Vec<kevent64_s>) {
    change_li.clear();
    let mut inner = self.inner.borrow_mut();
    if inner.change_li.is_empty() {
      inner.change_head = 0;
      #[cfg(feature = "net")]
      {
        inner.has_dead_staged = false;
      }
      inner.change_li = change_li;
    }
  }

  /// Returns a partially consumed buffer, keeping its live tail from `head`.
  ///
  /// The consumed prefix stays in place, so restoring never shifts the tail.
  /// Nothing on this single-threaded loop stages a change from inside the
  /// syscall, so the cell's list is empty when the buffer comes back.
  pub(super) fn restore_change_li(&self, mut change_li: Vec<kevent64_s>, head: usize) {
    let mut inner = self.inner.borrow_mut();
    debug_assert!(
      inner.change_li.is_empty(),
      "no layer stages changes while the loop is inside a syscall"
    );
    if head >= change_li.len() {
      change_li.clear();
      inner.change_head = 0;
      #[cfg(feature = "net")]
      {
        inner.has_dead_staged = false;
      }
    } else {
      inner.change_head = head;
    }
    inner.change_li = change_li;
  }

  /// Wakes every collected waker and returns the emptied buffer to the loop.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  pub(super) fn wake_and_recycle(&self, mut waker_li: Vec<Waker>) {
    wake_li(&mut waker_li);
    self.recycle_waker_buf(waker_li);
  }

  /// Returns an emptied waker buffer to the loop; the slot always holds a
  /// cleared scratch vector.
  ///
  /// A burst may leave the list above the idle bound; [`Self::reclaim_idle`]
  /// releases such a buffer on the next idle pass instead of keeping it for the
  /// rest of the loop's life.
  #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
  fn recycle_waker_buf(&self, mut waker_buf: Vec<Waker>) {
    waker_buf.clear();
    self.inner.borrow_mut().waker_buf = waker_buf;
  }
}

impl Drop for MacDriver {
  fn drop(&mut self) {
    // A socket handle may outlive this loop: no readiness can be delivered once
    // its registration is gone, so every remaining handle is marked closed and
    // its parked waiters are released with `EBADF` instead of waiting forever.
    #[cfg(feature = "net")]
    {
      let waker_li = {
        let mut inner = self.inner.borrow_mut();
        let mut waker_li = Vec::new();
        inner.reactor.ready.close_all(&mut waker_li);
        waker_li
      };
      // The borrow is gone before any task runs, so a waker that re-enters the
      // driver finds the cell free. Each parked task is woken instead of merely
      // dropped: a dropped waker leaves the task parked forever, while a wake
      // makes its next poll observe the closed handle and return `EBADF`.
      for waker in waker_li {
        waker.wake();
      }
    }
    // A signal that outlived its handles would keep `SIG_IGN` installed for the
    // whole process, so every filter is deleted and every arm released here.
    #[cfg(feature = "signal")]
    {
      // The borrow is gone before any task runs, so a destructor that re-enters
      // the driver finds the cell free. Each parked task is woken instead of
      // merely dropped: a dropped waker leaves the task parked forever, while a
      // wake makes its next poll observe the released watch.
      let waker_li = {
        let mut inner = self.inner.borrow_mut();
        shutdown_signal(&mut inner)
      };
      for waker in waker_li {
        waker.wake();
      }
    }
    // Work queued by a handle of this loop can no longer reach a turn, and its
    // descriptor would otherwise stay open past the loop that registered it.
    // Entries of other loops stay queued for their own turn.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    // Use try_with because thread-local teardown may have already dropped DEFER.
    let _ = DEFER.try_with(|queue| queue.retain_other(&Rc::downgrade(&self.inner)));
    // Wake handles may outlive the loop; a later wake must not touch the
    // descriptor once this loop is gone. Every handle shares one `WakeInner`,
    // so closing this loop's own handle closes them all.
    self.wake.close();
  }
}
