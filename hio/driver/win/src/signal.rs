#![cfg(all(target_os = "windows", feature = "signal"))]

//! Windows console control events bridged onto a completion-port loop.
//!
//! Windows has no POSIX signals: the console subsystem invokes a process-wide
//! handler from a dedicated thread for `CTRL_C_EVENT` and its siblings. The
//! handler installed here bumps a per-kind generation counter and wakes every
//! loop that owns a subscribed handle, so a delivery reaches an awaiting future
//! without a signal thread of our own and never blocks the loop.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  io,
  rc::{Rc, Weak},
  sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
  },
  task::{Poll, Waker},
  thread,
};

use hio_queue::SpinMutex as Mutex;
use hio_slab::{ReadyKey, SignalPoll, SignalTable};
use hio_trait::{
  IoError, IoResult, RemoteWake, SignalDriver, SignalKind, SignalSet, TXT_FOREIGN_SIGNAL,
  TXT_SIGNAL_EMPTY_SET, TXT_SIGNAL_UNSUPPORTED, foreign_handle,
};
use windows_sys::{
  Win32::{
    Foundation::ERROR_GEN_FAILURE,
    System::Console::{
      CTRL_BREAK_EVENT, CTRL_C_EVENT, CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT,
      SetConsoleCtrlHandler,
    },
  },
  core::BOOL,
};

use crate::{
  error::unsupported,
  iocp::{DriverInner, WinDriver},
  wake::WinWake,
};

/// Control events this backend delivers.
///
/// The five console events cover the shutdown set exactly, so a caller asking
/// for any other [`SignalKind`] gets [`io::ErrorKind::Unsupported`].
pub(crate) const WIN_SUPPORTED: SignalSet = SignalSet::SHUTDOWN;

/// Maps one native console event onto its portable kind.
///
/// An unknown event yields `None`, which makes the handler return zero and
/// hand the event back to the operating-system default action.
#[inline]
const fn kind_of(ctrl_type: u32) -> Option<SignalKind> {
  Some(match ctrl_type {
    CTRL_C_EVENT => SignalKind::Interrupt,
    CTRL_BREAK_EVENT => SignalKind::Quit,
    CTRL_CLOSE_EVENT => SignalKind::Close,
    CTRL_LOGOFF_EVENT => SignalKind::Logoff,
    CTRL_SHUTDOWN_EVENT => SignalKind::Terminate,
    _ => return None,
  })
}

/// Whether Windows terminates the process once the handler for `kind` returns.
#[inline]
const fn terminates(kind: SignalKind) -> bool {
  matches!(
    kind,
    SignalKind::Close | SignalKind::Logoff | SignalKind::Terminate
  )
}

/// Process-wide subscription table shared by every loop.
struct GlobalState {
  /// Number of open handles per kind; zero means no loop observes that kind.
  ref_cnt: [usize; SignalKind::COUNT],
  /// Loop identifier and wake handle of every loop with at least one handle.
  wake_li: Vec<(u64, WinWake)>,
}

impl GlobalState {
  /// Empty registry.
  const fn new() -> Self {
    Self {
      ref_cnt: [0; SignalKind::COUNT],
      wake_li: Vec::new(),
    }
  }
}

/// Generation of each kind, advanced by [`deliver`] and read lock-free.
///
/// Keeping the counters outside [`GlobalState`] lets [`SignalState::drain`]
/// harvest deliveries without taking the registry lock on every loop turn.
static SIGNAL_GEN: [AtomicU64; SignalKind::COUNT] =
  [const { AtomicU64::new(0) }; SignalKind::COUNT];

/// Process-wide registry, ready before [`SetConsoleCtrlHandler`] can run.
static GLOBAL: Mutex<GlobalState> = Mutex::new(GlobalState::new());

/// Outcome of the one `SetConsoleCtrlHandler` call of this process.
static HANDLER_INIT: OnceLock<Result<(), i32>> = OnceLock::new();

/// Source of the process-unique loop identifier.
static NEXT_DRIVER_ID: AtomicU64 = AtomicU64::new(1);

/// Installs the process-wide console handler exactly once.
fn ensure_handler() -> IoResult<()> {
  let result = HANDLER_INIT.get_or_init(|| {
    // SAFETY: `ctrl_handler` has the `PHANDLER_ROUTINE` signature, and `1`
    // appends it to the handler chain without disturbing an existing handler.
    match unsafe { SetConsoleCtrlHandler(Some(ctrl_handler), 1) } {
      0 => Err(
        IoError::from(io::Error::last_os_error())
          .raw_os_error()
          .unwrap_or(ERROR_GEN_FAILURE as i32),
      ),
      _ => Ok(()),
    }
  });
  result
    .as_ref()
    .map(|_| ())
    .map_err(|&code| IoError::from(io::Error::from_raw_os_error(code)))
}

/// Forwards one console event to every loop subscribed to its kind.
///
/// Returns the mapped kind when the event was accepted. `None` means either an
/// unknown event or no subscriber, so the operating-system default must run.
fn deliver(ctrl_type: u32) -> Option<SignalKind> {
  let kind = kind_of(ctrl_type)?;
  let idx = kind.index();
  let wake_li = {
    let global = GLOBAL.lock();
    if global.ref_cnt[idx] == 0 {
      return None;
    }
    SIGNAL_GEN[idx].fetch_add(1, Ordering::Release);
    global.wake_li.clone()
  };
  // Waking after the lock release keeps a loop that re-enters the registry
  // from deadlocking the handler thread.
  for (_, wake) in wake_li {
    let _ = wake.wake();
  }
  Some(kind)
}

/// Process-wide console control callback installed by [`ensure_handler`].
///
/// # Safety
///
/// The operating system calls this from its own control thread, which is the
/// only caller. The body only touches the registry and the loop wake handles,
/// so it re-enters no loop and never unwinds across the FFI boundary.
unsafe extern "system" fn ctrl_handler(ctrl_type: u32) -> BOOL {
  let Some(kind) = deliver(ctrl_type) else {
    return 0;
  };
  if terminates(kind) {
    // Windows terminates the process as soon as a close, logoff or shutdown
    // handler returns. Parking forever keeps the process alive so subscribers
    // can observe the delivery and shut down on their own terms.
    loop {
      thread::park();
    }
  }
  1
}

/// Delivers one control event on the same path the operating system uses.
///
/// Windows has no user-mode call that raises a control event for the current
/// process, so the contract tests drive [`deliver`] directly. The hook never
/// parks: only the real handler has to keep the operating system from killing
/// the process.
#[cfg(feature = "test-support")]
pub fn simulate_ctrl_event(ctrl_type: u32) -> Option<SignalKind> {
  deliver(ctrl_type)
}

/// Per-loop console-signal state stored inside [`DriverInner`].
///
/// The shared [`SignalTable`] owns the generation-guarded watch slots, the
/// latched kinds and the wakers; this value adds the process-wide bookkeeping
/// that turns a console handler generation into one delivery per loop.
pub(crate) struct SignalState {
  /// Identifier the process-wide registry uses for this loop.
  driver_id: u64,
  /// Wake handle that interrupts this loop from the handler thread.
  wake: WinWake,
  /// Watch slots, per-kind arm counts and wakers.
  table: SignalTable<()>,
  /// Number of open handles owned by this loop.
  armed_cnt: usize,
  /// Whether `shutdown` already released every handle of this loop.
  shut: bool,
  /// Number of open handles of this loop that subscribe to each kind.
  kind_cnt: [usize; SignalKind::COUNT],
  /// Generation of each kind already delivered to this loop.
  last_gen: [u64; SignalKind::COUNT],
}

impl SignalState {
  /// Creates the empty state of one loop.
  pub(crate) fn new(wake: WinWake) -> Self {
    Self {
      driver_id: NEXT_DRIVER_ID.fetch_add(1, Ordering::Relaxed),
      wake,
      table: SignalTable::new(),
      armed_cnt: 0,
      shut: false,
      kind_cnt: [0; SignalKind::COUNT],
      last_gen: [0; SignalKind::COUNT],
    }
  }

  /// Registers one subscription, harvests history and returns its slot.
  ///
  /// The process-wide reference count is raised before the slot exists, so an
  /// event that races with this open is accepted by the console handler
  /// instead of falling back to the operating-system default action. Draining
  /// after registration keeps history on the handles already open and off the
  /// new one. Wakers of those handles are pushed to `out_waker_li` and must run
  /// after the caller releases the loop cell.
  pub(crate) fn open(&mut self, set: SignalSet, out_waker_li: &mut Vec<Waker>) -> ReadyKey {
    self.armed_cnt += 1;
    self.register(set);
    self.drain(out_waker_li);
    self.table.open(set)
  }

  /// Adds `set` to the process-wide registry.
  ///
  /// A kind observed for the first time by this loop starts at the current
  /// generation, so a handle only receives events raised after it opened. The
  /// test is per loop: another loop may already hold the same kind, and its
  /// older generations must not replay here.
  fn register(&mut self, set: SignalSet) {
    let mut global = GLOBAL.lock();
    if self.armed_cnt == 1 {
      global.wake_li.push((self.driver_id, self.wake.clone()));
    }
    for kind in set.iter() {
      let idx = kind.index();
      if self.kind_cnt[idx] == 0 {
        self.last_gen[idx] = SIGNAL_GEN[idx].load(Ordering::Acquire);
      }
      self.kind_cnt[idx] += 1;
      global.ref_cnt[idx] += 1;
    }
  }

  /// Releases one handle slot and removes the loop when it was the last one.
  ///
  /// The waker is handed back instead of being dropped here, so the caller can
  /// drop it after releasing the loop cell. The handle's `set` is needed
  /// because the shared table only reports the kinds whose local count reached
  /// zero, not the full subscription of the released slot.
  ///
  /// A `WinSignal` dropped late during driver teardown reaches this function
  /// after `shutdown` released every slot and cleared both the local and the
  /// process-wide counts. Such a late release must be a no-op: the counts are
  /// already zero, so any further decrement would underflow in debug builds and
  /// corrupt the static registry in release builds.
  fn release(&mut self, key: ReadyKey, set: SignalSet) -> Option<Waker> {
    if self.shut {
      return None;
    }
    let (_, waker) = self.table.release(key);
    self.armed_cnt -= 1;
    let mut global = GLOBAL.lock();
    for kind in set.iter() {
      let kind_idx = kind.index();
      self.kind_cnt[kind_idx] -= 1;
      global.ref_cnt[kind_idx] -= 1;
    }
    if self.armed_cnt == 0 {
      global.wake_li.retain(|(id, _)| *id != self.driver_id);
    }
    waker
  }

  /// Whether any handle of this loop subscribes to a console signal.
  ///
  /// A loop that never registered one skips the drain entirely, so the common
  /// turn neither borrows the waker scratch nor walks the global generations.
  #[inline]
  pub(crate) fn is_active(&self) -> bool {
    self.armed_cnt != 0
  }

  /// Moves freshly raised deliveries into the pending set of their handles.
  ///
  /// Returns how many kinds advanced in this pass. Every collected waker is
  /// pushed to `out_waker_li`; the caller must release the loop cell before
  /// running them. The registry lock is never taken here: the per-kind
  /// generations live in [`SIGNAL_GEN`], so an idle drain is a few loads.
  pub(crate) fn drain(&mut self, out_waker_li: &mut Vec<Waker>) -> usize {
    if self.armed_cnt == 0 {
      return 0;
    }
    let armed = self.table.armed_set();
    let mut fired = 0;
    for (idx, counter) in SIGNAL_GEN.iter().enumerate() {
      let cur = counter.load(Ordering::Acquire);
      if cur == self.last_gen[idx] {
        continue;
      }
      self.last_gen[idx] = cur;
      let Some(kind) = SignalKind::from_index(idx) else {
        continue;
      };
      // A kind this loop does not watch is not a delivery for any of its
      // handles, so it must not keep the loop from sleeping.
      if !armed.contains(kind) {
        continue;
      }
      self.table.deliver_signal(kind, out_waker_li);
      fired += 1;
    }
    fired
  }

  /// Polls one handle and parks `waker` when nothing is latched.
  #[inline]
  fn poll(&mut self, key: ReadyKey, waker: &Waker) -> (SignalPoll<()>, Option<Waker>) {
    self.table.poll_next(key, waker)
  }

  /// Clears the registration of a cancelled wait if it is still `own`.
  #[inline]
  fn clear_waker(&mut self, key: ReadyKey, own: &Waker) -> Option<Waker> {
    self.table.clear_waker(key, own)
  }

  /// Drops every handle of a loop that is going away.
  ///
  /// The returned wakers are meant to be dropped after the caller releases the
  /// loop cell, because a waker may reference a task that enters the driver.
  ///
  /// The state is marked as shut even when no handle is open, so any handle
  /// released by a later destructor is ignored by `release` instead of
  /// decrementing counts that are already zero.
  pub(crate) fn shutdown(&mut self) -> Vec<Waker> {
    self.shut = true;
    let mut waker_li = Vec::new();
    if self.armed_cnt == 0 {
      return waker_li;
    }
    {
      let mut global = GLOBAL.lock();
      for (idx, &cnt) in self.kind_cnt.iter().enumerate() {
        global.ref_cnt[idx] -= cnt;
      }
      global.wake_li.retain(|(id, _)| *id != self.driver_id);
    }
    self.table.close_all(&mut waker_li);
    self.kind_cnt = [0; SignalKind::COUNT];
    self.armed_cnt = 0;
    waker_li
  }
}
/// Open console-signal watch owned by one loop.
///
/// The handle keeps a weak reference to its loop: one that outlives the loop
/// stays inert instead of extending the life of the completion port.
pub struct WinSignal {
  /// Loop that owns the slot, or a dead weak reference after the loop dropped.
  inner: Weak<RefCell<DriverInner>>,
  /// Generation-guarded identity of the slot in the shared signal table.
  key: ReadyKey,
  /// Kinds this handle subscribed to, needed to release the global counts.
  set: SignalSet,
  /// Set once the slot has been released, so `Drop` stays idempotent.
  closed: Cell<bool>,
}

impl WinSignal {
  /// Idempotently releases the slot and its process-wide subscriptions.
  ///
  /// The slot waker leaves the loop cell before it drops, so its destructor
  /// may re-enter the driver.
  fn close_inner(&self) {
    if self.closed.replace(true) {
      return;
    }
    let Some(inner) = self.inner.upgrade() else {
      return;
    };
    // A borrow can only be active while a driver callback runs, which never
    // closes a handle, so a conflict here is a genuine topology break and must
    // surface instead of silently leaving the slot and its counts unreleased.
    let stale = inner.borrow_mut().signal.release(self.key, self.set);
    drop(stale);
  }
}

impl Drop for WinSignal {
  fn drop(&mut self) {
    self.close_inner();
  }
}

/// Clears the slot waker when a wait is cancelled before it is delivered.
struct WaitGuard {
  /// Loop that owns the slot.
  inner: Weak<RefCell<DriverInner>>,
  /// Generation-guarded identity of the watched handle.
  key: ReadyKey,
  /// Waker this wait installed, if any.
  waker: Option<Waker>,
}

impl Drop for WaitGuard {
  fn drop(&mut self) {
    let Some(own) = self.waker.as_ref() else {
      return;
    };
    let Some(inner) = self.inner.upgrade() else {
      return;
    };
    let mut inner = inner.borrow_mut();
    // Clear the registration only when it is still this wait's waker, so a
    // later wait on the same handle is left alone. The taken waker leaves the
    // cell borrow before it drops, so its destructor may re-enter the driver.
    let stale = inner.signal.clear_waker(self.key, own);
    drop(inner);
    drop(stale);
  }
}

impl SignalDriver for WinDriver {
  type Signal = WinSignal;

  fn signal_open(&self, set: SignalSet) -> IoResult<Self::Signal> {
    if set.is_empty() {
      return Err(IoError::invalid_input(TXT_SIGNAL_EMPTY_SET));
    }
    if !set.difference(WIN_SUPPORTED).is_empty() {
      return Err(unsupported(TXT_SIGNAL_UNSUPPORTED));
    }
    ensure_handler()?;
    let mut waker_li = Vec::new();
    let key = {
      let mut inner = self.inner().borrow_mut();
      inner.signal.open(set, &mut waker_li)
    };
    // Wakers of the already registered handles run after the cell borrow ends.
    for waker in waker_li {
      waker.wake();
    }
    Ok(WinSignal {
      inner: Rc::downgrade(self.inner()),
      key,
      set,
      closed: Cell::new(false),
    })
  }

  async fn signal_next(&self, sig: &Self::Signal) -> IoResult<SignalKind> {
    if sig.closed.get() {
      return Err(IoError::closed());
    }
    let Some(owner) = sig.inner.upgrade() else {
      return Err(IoError::closed());
    };
    if !Rc::ptr_eq(&owner, self.inner()) {
      return Err(foreign_handle(TXT_FOREIGN_SIGNAL));
    }
    drop(owner);
    let mut wait = WaitGuard {
      inner: Weak::clone(&sig.inner),
      key: sig.key,
      waker: None,
    };
    // Scratch buffers kept across polls, so every waker leaves the cell borrow
    // before it is woken or dropped and a re-entrant driver is safe.
    let mut waker_li = Vec::new();
    poll_fn(|cx| {
      // Harvest deliveries raised since the last loop turn before parking, so
      // consecutive awaits need no extra turn.
      let (poll, stale, stale_waker) = {
        let mut inner = self.inner().borrow_mut();
        inner.signal.drain(&mut waker_li);
        let (outcome, stale) = inner.signal.poll(sig.key, cx.waker());
        let (poll, stale_waker) = match outcome {
          SignalPoll::Ready(kind) => {
            // The old waker leaves the guard before the borrow ends, so its
            // destructor cannot re-enter a still borrowed driver.
            (Poll::Ready(Ok(kind)), wait.waker.take())
          }
          // A replaced registration leaves the borrow in `stale` and drops
          // outside it, for the same reason.
          SignalPoll::Pending => (Poll::Pending, wait.waker.replace(cx.waker().clone())),
          // The backend never latches an error on a console watch, so both
          // remaining outcomes mean the slot was released under this future.
          SignalPoll::Err(()) | SignalPoll::Closed => (Poll::Ready(Err(IoError::closed())), None),
        };
        (poll, stale, stale_waker)
      };
      // Woken handles and replaced wakers run only after the cell borrow ends.
      for waker in waker_li.drain(..) {
        waker.wake();
      }
      drop(stale_waker);
      drop(stale);
      poll
    })
    .await
  }

  fn signal_close(&self, sig: Self::Signal) -> IoResult<()> {
    let Some(owner) = sig.inner.upgrade() else {
      // The loop is gone and already released every slot.
      return Ok(());
    };
    if !Rc::ptr_eq(&owner, self.inner()) {
      // Reject without touching the slot of the owning loop. The handle still
      // releases its own slot through `Drop`, which targets that loop.
      return Err(foreign_handle(TXT_FOREIGN_SIGNAL));
    }
    drop(owner);
    sig.close_inner();
    Ok(())
  }
}
