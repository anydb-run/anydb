//! Sleep-edge gate and per-core wake matrix.
//!
//! A producer stores its message first, then checks the target's state; the
//! state read carries the pairing light barrier internally. Only the narrow
//! `SLEEPING -> NOTIFIED` transition costs a system call; the steady state
//! (`RUNNING` or already `NOTIFIED`) stays in user space. The claim itself is
//! `PENDING`, not `NOTIFIED`: only a wake the backend accepted publishes
//! `NOTIFIED`, so a producer that meets a claim in flight waits for it to
//! resolve instead of skipping a wake that may still fail. The consumer pairs
//! the barriers by entering `SLEEPING`, running the heavy barrier and rechecking
//! its queues before parking, which closes the classic lost-wakeup window
//! without a hot-path StoreLoad fence.

use core::hint::spin_loop;
use std::thread;

use hio_exec::{CORE_NOTIFIED, CORE_PENDING, CORE_SLEEPING, CoreState};
use hio_queue::CachePad;
use hio_trait::{CoreId, IoResult, RemoteWake};

use crate::{
  CORE_GRID_MAX,
  error::{MeshError, Result},
};

/// Spins one notification spends on a claim in flight before it yields.
///
/// A claim lasts one wake syscall, which a few dozen spins cover; anything
/// longer means the claimer was descheduled.
const CLAIM_SPIN_CNT: u32 = 64;

/// Per-core sleep gate binding one sleep edge to one remote wake handle.
///
/// When the core is an executor, build the gate with [`Self::new_with_state`] and
/// the executor's own `core_state()` clone. The gate and the executor must gate
/// the same [`CoreState`]; a private second state would never observe
/// `CORE_SLEEPING` and would swallow every remote wake.
pub struct CoreWakeGate<R: RemoteWake> {
  state: CoreState,
  remote: R,
}

impl<R: RemoteWake> CoreWakeGate<R> {
  /// Creates a standalone gate with a fresh state initialized to running.
  #[inline]
  pub fn new(remote: R) -> Self {
    Self::new_with_state(remote, CoreState::new())
  }

  /// Creates a gate that drives an existing executor [`CoreState`].
  ///
  /// Pass `executor.core_state().clone()` so producer-side notifications and the
  /// executor's park loop share one state machine.
  #[inline]
  pub fn new_with_state(remote: R, state: CoreState) -> Self {
    Self { state, remote }
  }

  /// Current raw state (`CORE_RUNNING`, `CORE_SLEEPING`, `CORE_PENDING` or
  /// `CORE_NOTIFIED`).
  #[inline]
  pub fn state(&self) -> u8 {
    self.state.load()
  }

  /// Arms this core for sleep and rechecks its queues under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns. Returns `false` when work is
  /// already pending (including a notification that raced in and left the state
  /// at `CORE_PENDING` or `CORE_NOTIFIED`), in which case the gate is restored to
  /// `CORE_RUNNING` and the caller keeps running.
  pub fn prepare_sleep(&self, has_pending: impl FnOnce() -> bool) -> bool {
    // `enter_sleep` arms the shared gate and already flushes every process
    // store buffer, which is the heavy half of the Dekker pair.
    self.state.enter_sleep();
    if has_pending() {
      self.state.leave_sleep();
      return false;
    }
    // A claim in flight and a delivered edge both mean a producer already woke
    // (or is waking) this core, so parking here would only add a race for the
    // wake to lose.
    let state = self.state.load();
    if state == CORE_NOTIFIED || state == CORE_PENDING {
      self.state.leave_sleep();
      return false;
    }
    true
  }

  /// Restores the running state after a parked core wakes up.
  #[inline]
  pub fn finish_sleep(&self) {
    self.state.leave_sleep();
  }

  /// Notifies this gate from `from`, issuing a system call only on the sleep edge.
  ///
  /// # Errors
  ///
  /// Forwards the backend wake failure when this call claimed the edge; a gate
  /// that is running or already notified returns `Ok(())` without touching the
  /// backend. A failure returns the edge to `CORE_SLEEPING`, so a later producer
  /// claims it again and issues the wake; `Ok(())` is only ever reported for an
  /// edge the backend accepted.
  #[inline]
  pub fn notify_from(&self, from: CoreId) -> IoResult<()> {
    // The protocol needs exactly one fence before the state load, and the load
    // itself already carries it; an extra barrier here would double the cost on
    // targets without the asymmetric membarrier pair. The read-only probe keeps
    // the steady `CORE_RUNNING` path free of the read-for-ownership traffic a
    // plain CAS would issue on every notification.
    self.notify_impl(Some(from))
  }

  /// Notifies this gate from an external thread.
  ///
  /// # Errors
  ///
  /// Forwards the backend wake failure when this call claimed the edge, exactly
  /// like [`Self::notify_from`]; otherwise returns `Ok(())` without touching the
  /// backend.
  #[inline]
  pub fn notify(&self) -> IoResult<()> {
    self.notify_impl(None)
  }

  /// Shared body of [`Self::notify_from`] and [`Self::notify`].
  ///
  /// `Some(from)` wakes through the core-aware backend entry point; `None`
  /// wakes from an external thread.
  fn notify_impl(&self, from: Option<CoreId>) -> IoResult<()> {
    loop {
      match self.state.load() {
        CORE_SLEEPING => {
          if let Some(result) = self.state.try_notify(|| match from {
            Some(from) => self.remote.wake_from_core(from),
            None => self.remote.wake(),
          }) {
            return result;
          }
          // A competing producer or the consumer moved the edge. Probe again.
        }
        CORE_PENDING => self.await_claim(),
        // A running or already notified core needs no wake.
        _ => return Ok(()),
      }
    }
  }

  /// Waits for a claim in flight to resolve.
  ///
  /// A claim spans one wake syscall, so a few spins cover the common case; a
  /// producer that finds the claimer descheduled yields instead of burning its
  /// slice. The wait ends as soon as the edge becomes `CORE_NOTIFIED` (the wake
  /// was accepted) or `CORE_SLEEPING` (the wake failed and the edge is free
  /// again), and the caller then acts on that state.
  #[cold]
  #[inline(never)]
  fn await_claim(&self) {
    for _ in 0..CLAIM_SPIN_CNT {
      if self.state.load() != CORE_PENDING {
        return;
      }
      spin_loop();
    }
    while self.state.load() == CORE_PENDING {
      thread::yield_now();
    }
  }
}

/// Cache-padded array of [`CoreWakeGate`] indexed by dense core position.
///
/// Each gate occupies its own destructive-interference line, so a producer on one
/// core never invalidates the sleep state of its neighbours.
pub struct WakeMatrix<R: RemoteWake> {
  gate_li: Box<[CachePad<CoreWakeGate<R>>]>,
}

impl<R: RemoteWake> WakeMatrix<R> {
  /// Builds one gate per remote handle with independent fresh states.
  ///
  /// Use this for a loop that parks through its gate. A core driven by an
  /// executor must use [`Self::new_with_state`] so the gate and the executor
  /// share one [`CoreState`].
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::ZeroCore`] when no remote handle is supplied.
  pub fn new(remote_li: Vec<R>) -> Result<Self> {
    let remote_state_li = remote_li
      .into_iter()
      .map(|remote| (remote, CoreState::new()))
      .collect();
    Self::new_with_state(remote_state_li)
  }

  /// Builds one gate per `(remote, state)` pair, preserving list order as the core index.
  ///
  /// Use this with `executor.core_state().clone()` so each gate drives the same
  /// [`CoreState`] as the executor that actually parks the core.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::ZeroCore`] when the list is empty and
  /// [`MeshError::CoreLimit`] when it is longer than the 65536-slot grid a
  /// [`hio_trait::CoreId`] addresses.
  pub fn new_with_state(remote_state_li: Vec<(R, CoreState)>) -> Result<Self> {
    if remote_state_li.is_empty() {
      return Err(MeshError::ZeroCore);
    }
    let core_cnt = remote_state_li.len();
    if core_cnt > CORE_GRID_MAX {
      return Err(MeshError::CoreLimit { core_cnt });
    }
    let mut gate_li = Vec::with_capacity(remote_state_li.len());
    gate_li.extend(
      remote_state_li
        .into_iter()
        .map(|(remote, state)| CachePad::new(CoreWakeGate::new_with_state(remote, state))),
    );
    Ok(Self {
      gate_li: gate_li.into_boxed_slice(),
    })
  }

  /// Number of gates in the matrix.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.gate_li.len()
  }

  /// Borrows the gate of `core`.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the matrix.
  #[inline]
  pub fn gate(&self, core: usize) -> Result<&CoreWakeGate<R>> {
    self
      .gate_li
      .get(core)
      .map(|gate| &gate.0)
      .ok_or(MeshError::InvalidCore {
        core,
        core_cnt: self.gate_li.len(),
      })
  }

  /// Borrows the gate of an index the caller already validated.
  ///
  /// # Safety
  ///
  /// `core` must be below [`Self::core_cnt`]. Every caller proves that once from
  /// its own constructor invariant before reaching here.
  #[inline]
  pub(crate) unsafe fn gate_at(&self, core: usize) -> &CoreWakeGate<R> {
    debug_assert!(core < self.gate_li.len());
    // SAFETY: forwarded from this function's contract.
    unsafe { &self.gate_li.get_unchecked(core).0 }
  }

  /// Borrows the gate of `core` from a topology identifier.
  ///
  /// The matrix is keyed by the runtime's dense core slot, so `core` is read as
  /// that slot. A machine whose OS CPU ids have gaps must map the id to its slot
  /// before calling this method.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when the identifier is outside the matrix.
  #[inline]
  pub fn gate_id(&self, core: CoreId) -> Result<&CoreWakeGate<R>> {
    self.gate(core.index())
  }

  /// Reads one gate's raw state.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the matrix.
  #[inline]
  pub fn state(&self, core: usize) -> Result<u8> {
    Ok(self.gate(core)?.state())
  }

  /// Arms `core` for sleep and rechecks its queues under a full barrier.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the matrix.
  #[inline]
  pub fn prepare_sleep(&self, core: usize, has_pending: impl FnOnce() -> bool) -> Result<bool> {
    Ok(self.gate(core)?.prepare_sleep(has_pending))
  }

  /// Restores `core` to running after its park returns.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the matrix.
  #[inline]
  pub fn finish_sleep(&self, core: usize) -> Result<()> {
    self.gate(core)?.finish_sleep();
    Ok(())
  }
}
