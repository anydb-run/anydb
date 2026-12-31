//! Minimal single-core executor that closes the loop over an [`IoDriver`].
//!
//! The executor couples one [`CoreContext`] with one driver: the context owns
//! the ready queue, the time wheel, the remote ticket inbox and the blocking
//! pool, while the driver turns submissions into completions and can park the
//! loop. Nothing here names a platform, a network type or a file type, so a
//! program that only needs the scheduler links exactly this module.
//!
//! The root future is woken through a hand-built waker stored beside an
//! [`IoDriver::Wake`] handle: a local wake only sets a flag, a wake raised by a
//! remote thread or a blocking worker also signals the loop so a parked
//! `submit_wait` returns at once. Every atomic, lock and shared allocation of
//! that waker lives in the private [`cold_root`] module, which keeps the loop
//! itself free of synchronization types.
//!
//! Shutdown is strictly ordered. The driver field is declared last, so the
//! context drops first: it cancels every live task, clears the wheel, joins the
//! blocking workers and drains every remaining ticket before the driver is
//! released. A late waker that outlived the executor therefore points at a
//! closed root signal instead of freed loop state.

use alloc::{boxed::Box, rc::Rc};
use core::{
  cell::{Cell, RefCell},
  future::Future,
  marker::PhantomData,
  num::{NonZeroU8, NonZeroU32, NonZeroU64},
  pin::Pin,
};
#[cfg(feature = "std")]
use std::time::Instant;

use hio_queue::backoff::{BackoffCfg, set_cfg};
use hio_trait::{
  Clock, ErrorKind, HardwareProfile, IoDriver, LocalSpawn, PollMode, ReclaimHook, UiWakeAdapter,
};

use self::cold_root::RootWake;
use crate::fast_wake::GatedWake;

/// Non-zero form of the default cooperative budget.
const COOP_BUDGET_NZ: NonZeroU8 = NonZeroU8::MIN.saturating_add(COOP_BUDGET - 1);

const _: () = assert!(COOP_BUDGET > 0);
#[cfg(all(feature = "test-support", feature = "std"))]
#[doc(hidden)]
pub use self::cold_root::__test_exec;
pub(crate) use self::cold_root::is_root_waker;
#[cfg(feature = "std")]
use crate::blocking::{BlockingCancel, BlockingCfg, BlockingHandle};
use crate::{
  fast_wake::CoreState,
  join::JoinHandle,
  queue::{COOP_BUDGET, CoreContext, CoreGuard},
  sched::SchedGroup,
  task::current_owner_id,
  timer::{NS_PER_TICK_NZ, ReclaimId, WakeHookId},
  ui_wake::{CompositeWake, UiDisarmFlag, UiWakeBridge},
};

/// Largest user-space busy-poll budget a [`PollBudget`] keeps, in microseconds.
///
/// The issue that introduced busy polling caps it at a tenth of a scheduling
/// slice, so a latency preset never starves the other cores on the machine.
pub const MAX_BUSY_POLL_US: u32 = 50;

/// Applies a hardware profile's spin and yield depths to the process-wide backoff.
///
/// Every [`hio_queue::Backoff::new`] in the executor and queue hot paths reads one
/// [`hio_queue`] configuration word, so writing it once per
/// `RuntimeBuilder::build` is cheaper than threading a per-core copy through
/// every call site. That word is process-wide rather than per-core, and the last
/// writer wins: a later build or a direct [`hio_queue::backoff::set_cfg`] call
/// replaces these depths. A caller that deliberately needs a different depth on
/// one core can build [`hio_queue::Backoff::with_profile`] at that call site
/// instead.
///
/// A process that never builds a runtime never calls this function, so
/// [`hio_queue::Backoff::new`] keeps the measured default its lazy probe installs
/// on first use.
#[inline]
pub fn set_backoff_from_profile(profile: &HardwareProfile) {
  set_cfg(BackoffCfg::with_profile(
    profile.spin_limit,
    profile.yield_limit,
  ));
}

/// Polling budget of one executor loop.
///
/// The cooperative task budget and the user-space busy-poll budget are separate
/// on purpose: [`hio_trait::PollMode`] derives the busy-poll part, while the
/// cooperative part keeps the scheduler fair under a root future that always
/// wakes itself. [`PollBudget::from_mode`] is a pure mapping so a backend can
/// install a policy without touching the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollBudget {
  /// Ready tasks polled per cooperative turn.
  pub coop: NonZeroU8,
  /// User-space busy-poll budget in microseconds before the loop parks.
  pub spin_us: u32,
}

impl PollBudget {
  /// Builds a budget with an explicit cooperative count and busy-poll budget.
  #[inline]
  pub const fn new(coop: NonZeroU8, spin_us: u32) -> Self {
    Self { coop, spin_us }
  }

  /// Builds the conservative budget: the default cooperative slice, no spin.
  #[inline]
  pub const fn interrupt() -> Self {
    Self::new(COOP_BUDGET_NZ, 0)
  }

  /// Maps a wait policy to the loop budget it implies.
  ///
  /// `BusyPoll` contributes its microsecond budget, clamped to
  /// [`MAX_BUSY_POLL_US`]; `SqPoll` and `IoPoll` are reaped by the kernel, so
  /// the loop keeps the interrupt budget.
  #[inline]
  pub const fn from_mode(mode: PollMode) -> Self {
    match mode {
      PollMode::BusyPoll { us } => Self::new(
        COOP_BUDGET_NZ,
        if us > MAX_BUSY_POLL_US {
          MAX_BUSY_POLL_US
        } else {
          us
        },
      ),
      PollMode::Interrupt | PollMode::SqPoll { .. } | PollMode::IoPoll => Self::interrupt(),
    }
  }

  /// Sets the cooperative task budget of one turn.
  #[inline]
  pub const fn with_coop(mut self, coop: NonZeroU8) -> Self {
    self.coop = coop;
    self
  }

  /// Sets the user-space busy-poll budget in microseconds.
  #[inline]
  pub const fn with_spin_us(mut self, spin_us: u32) -> Self {
    self.spin_us = spin_us;
    self
  }
}

impl Default for PollBudget {
  #[inline]
  fn default() -> Self {
    Self::interrupt()
  }
}

/// Monotonic clock read straight from the operating system.
///
/// The origin is captured once, so every reading counts nanoseconds elapsed
/// since the executor using this clock was built. [`Instant`] is used on
/// purpose: it is monotonic and excludes the time the machine spends suspended.
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy)]
pub struct SystemClock {
  /// Instant that maps to the zero reading of the produced timeline.
  origin: Instant,
}

#[cfg(feature = "std")]
impl SystemClock {
  /// Starts the timeline at the current instant.
  #[inline]
  pub fn new() -> Self {
    Self {
      origin: Instant::now(),
    }
  }

  /// Instant mapped to the zero reading.
  #[inline]
  pub fn origin(&self) -> Instant {
    self.origin
  }
}

#[cfg(feature = "std")]
impl Default for SystemClock {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(feature = "std")]
impl Clock for SystemClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX)
  }
}

/// Cross-thread signalling of the root future.
///
/// The module is the only place in the crate that shares executor state across
/// threads, so every `Arc`, lock and atomic of the root waker stays visible
/// next to the operation it enables. A root waker created, cloned, woken and
/// dropped on its owner thread keeps its reference count and its wake bit in
/// plain cells and never touches an atomic; only a waker that crosses a thread
/// boundary upgrades to a strong `Arc` count and signals through the atomic
/// fields.
mod cold_root;
mod run;

/// Single-core executor driving one [`IoDriver`].
///
/// The field order is part of the shutdown contract: `ctx` drops before
/// `driver`, so every task, timer and blocking worker is released while the
/// driver that produced their completions is still alive.
pub struct ExecutorWithClock<D: IoDriver, C: Clock> {
  /// Ready queue, wheel, ticket inbox and blocking pool of this core.
  pub(crate) ctx: CoreContext,
  /// Signal of the future passed to [`Self::block_on`].
  root: RootWake,
  /// Clock that advances the context timeline.
  ///
  /// It is shared with the context, which refreshes its wheel reading through it
  /// when a turn that skipped the clock read armed a relative deadline.
  pub(crate) clock: Rc<C>,
  /// Context reading of the last 1 Hz idle reclamation.
  pub(crate) last_reclaim_ns: Cell<u64>,
  /// Set while a root future or non-blocking step is being driven, to reject re-entrant calls.
  pub(crate) in_block_on: Cell<bool>,
  /// Optional concrete UI wakeup disarm handle installed by [`Self::set_ui_wake`].
  pub(crate) ui_disarm: RefCell<Option<UiDisarmFlag>>,
  /// Three-state sleep-edge gate allowing remote producers to suppress redundant wakeups.
  pub(crate) core_state: CoreState,
  /// Polling budget of the loop.
  pub(crate) poll_budget: Cell<PollBudget>,
  /// Event loop driver, released after the context shut down.
  pub(crate) driver: Rc<D>,
  /// Keeps the executor `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

/// Executor whose timeline is the host monotonic clock.
///
/// The alias keeps the familiar `Executor<D>` spelling on the host while a bare
/// target, which has no [`SystemClock`], must name its clock explicitly:
/// `Executor<D, C>`. One generic struct backs both, so the loop, the context and
/// the shutdown order are written once.
#[cfg(feature = "std")]
pub type Executor<D, C = SystemClock> = ExecutorWithClock<D, C>;

/// Bare alias requiring an explicit clock, since no system clock exists.
#[cfg(not(feature = "std"))]
pub type Executor<D, C> = ExecutorWithClock<D, C>;

#[cfg(feature = "std")]
impl<D: IoDriver> ExecutorWithClock<D, SystemClock> {
  /// Builds an executor whose timeline starts at [`SystemClock::new`].
  pub fn new(driver: Rc<D>) -> Self {
    Self::with_tick_ns(driver, NS_PER_TICK_NZ)
  }

  /// Builds an executor whose timeline starts at [`SystemClock::new`] with timer-wheel tick length `tick_ns`.
  pub fn with_tick_ns(driver: Rc<D>, tick_ns: NonZeroU64) -> Self {
    let clock = Rc::new(SystemClock::new());
    let ctx = CoreContext::with_now_and_tick_ns(0, tick_ns);
    ctx.set_time_src(Rc::clone(&clock) as Rc<dyn Clock>);
    ctx.set_clock_anchor(clock.origin(), 0);
    let core_state = CoreState::new();
    let wake = GatedWake::new(core_state.clone(), driver.local_wake());
    ctx.set_remote_wake(wake.clone());
    let root = RootWake::new(current_owner_id(), wake);
    Self {
      ctx,
      root,
      clock,
      last_reclaim_ns: Cell::new(0),
      in_block_on: Cell::new(false),
      ui_disarm: RefCell::new(None),
      core_state,
      poll_budget: Cell::new(PollBudget::interrupt()),
      driver,
      _marker: PhantomData,
    }
  }
}

impl<D: IoDriver + Clock + 'static> ExecutorWithClock<D, Rc<D>> {
  /// Builds an executor whose timeline is the clock of its own driver.
  ///
  /// A deterministic backend then advances its simulated clock inside
  /// `submit_wait`, so timers fire on the backend timeline instead of the host
  /// one.
  pub fn with_driver_clock(driver: Rc<D>) -> Self {
    let clock = Rc::clone(&driver);
    Self::with_clock(driver, clock)
  }
}

impl<D: IoDriver, C: Clock> ExecutorWithClock<D, C> {
  /// Builds an executor whose timeline starts at the reading of `clock`.
  ///
  /// Unlike [`Executor::new`], no `Instant` anchor is installed, because an
  /// arbitrary clock has no host instant to anchor. A caller that also awaits
  /// `Instant` deadlines installs its own anchor through
  /// [`CoreContext::set_clock_anchor`].
  pub fn with_clock(driver: Rc<D>, clock: C) -> Self
  where
    C: 'static,
  {
    Self::with_clock_and_tick_ns(driver, clock, NS_PER_TICK_NZ)
  }

  /// Builds an executor whose timeline starts at `clock` with timer-wheel tick length `tick_ns`.
  pub fn with_clock_and_tick_ns(driver: Rc<D>, clock: C, tick_ns: NonZeroU64) -> Self
  where
    C: 'static,
  {
    let clock = Rc::new(clock);
    let init_ns = clock.now_ns();
    let ctx = CoreContext::with_now_and_tick_ns(init_ns, tick_ns);
    ctx.set_time_src(Rc::clone(&clock) as Rc<dyn Clock>);
    let core_state = CoreState::new();
    let wake = GatedWake::new(core_state.clone(), driver.local_wake());
    ctx.set_remote_wake(wake.clone());
    let root = RootWake::new(current_owner_id(), wake);
    Self {
      ctx,
      root,
      clock,
      last_reclaim_ns: Cell::new(init_ns),
      in_block_on: Cell::new(false),
      ui_disarm: RefCell::new(None),
      core_state,
      poll_budget: Cell::new(PollBudget::interrupt()),
      driver,
      _marker: PhantomData,
    }
  }

  /// Returns a handle to this core's sleep-edge gate.
  #[inline]
  pub fn core_state(&self) -> &CoreState {
    &self.core_state
  }

  /// Replaces the polling budget of this loop.
  ///
  /// The value takes effect on the next turn, so a builder installs it before
  /// the first [`Self::block_on`] call.
  #[inline]
  pub fn set_poll_budget(&self, budget: PollBudget) {
    self.poll_budget.set(budget);
  }

  /// Polling budget currently installed on this loop.
  #[inline]
  pub fn poll_budget(&self) -> PollBudget {
    self.poll_budget.get()
  }

  /// Installs an edge-coalescing UI wake bridge notified on remote wakeups.
  ///
  /// Both the underlying I/O driver and `bridge` are signalled on remote
  /// wakes, and `bridge`'s latch is automatically re-armed at the start of
  /// each [`Self::poll_step`] turn.
  pub fn set_ui_wake<A: UiWakeAdapter>(&self, bridge: UiWakeBridge<A>) {
    let flag = bridge.disarm_flag();
    let composite = CompositeWake {
      driver: self.driver.local_wake(),
      ui: bridge,
    };
    self.ctx.set_remote_wake(composite.clone());
    self.root.set_wake(composite);
    let prev = self.ui_disarm.borrow_mut().replace(flag);
    drop(prev);
  }

  /// Detaches any previously installed [`UiWakeBridge`] and restores direct driver wakes.
  pub fn clear_ui_wake(&self) {
    let prev = self.ui_disarm.borrow_mut().take();
    drop(prev);
    let wake = self.driver.local_wake();
    self.ctx.set_remote_wake(wake.clone());
    self.root.set_wake(wake);
  }

  /// Driver owned by this executor.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  /// Core context that owns the queue, wheel and ticket inbox.
  #[inline]
  pub fn ctx(&self) -> &CoreContext {
    &self.ctx
  }

  /// Fresh wake handle of this executor's loop.
  #[inline]
  pub fn local_wake(&self) -> D::Wake {
    self.driver.local_wake()
  }

  /// Enters the core context until the returned guard drops.
  #[inline]
  pub fn enter(&self) -> CoreGuard<'_> {
    self.ctx.enter()
  }

  /// Spawns `fut` on this executor and returns its join handle.
  #[inline]
  pub fn spawn<F: Future + 'static>(&self, fut: F) -> JoinHandle<F::Output> {
    self.ctx.spawn(fut)
  }

  /// Spawns `fut` into `group` on this executor and returns its join handle.
  #[inline]
  pub fn spawn_in<F: Future + 'static>(&self, group: SchedGroup, fut: F) -> JoinHandle<F::Output> {
    self.ctx.spawn_in(group, fut)
  }

  /// Sets the fair scheduling share of `group` on this executor.
  #[inline]
  pub fn set_group_share(&self, group: SchedGroup, share: NonZeroU32) {
    self.ctx.set_group_share(group, share);
  }

  /// Returns the fair scheduling share of `group` on this executor.
  #[inline]
  pub fn group_share(&self, group: SchedGroup) -> u32 {
    self.ctx.group_share(group)
  }

  /// Offloads `f` to the blocking pool of this executor.
  #[cfg(feature = "std")]
  #[inline]
  pub fn spawn_blocking<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    self.ctx.spawn_blocking(f)
  }

  /// Offloads cancellable `f` to the blocking pool of this executor.
  #[cfg(feature = "std")]
  #[inline]
  pub fn spawn_blocking_cancellable<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce(BlockingCancel) -> R + Send + 'static,
    R: Send + 'static,
  {
    self.ctx.spawn_blocking_cancellable(f)
  }

  /// Sets the blocking pool configuration; `false` once the pool exists.
  #[cfg(feature = "std")]
  #[inline]
  pub fn set_blocking_cfg(&self, cfg: BlockingCfg) -> bool {
    self.ctx.set_blocking_cfg(cfg)
  }

  /// Registers an idle-memory reclaim hook on this executor.
  ///
  /// The hook is taken as an erased `Rc<dyn ReclaimHook>`, so a concrete
  /// `Rc<H>` coerces into the call and an already-erased hook is accepted
  /// without a second box.
  #[inline]
  pub fn register_reclaim(&self, hook: Rc<dyn ReclaimHook>) -> ReclaimId {
    self.ctx.register_reclaim(hook)
  }

  /// Removes a reclaim hook from this executor.
  ///
  /// # Panics
  ///
  /// Panics when `id` was registered on another context.
  #[inline]
  #[track_caller]
  pub fn unregister_reclaim(&self, id: ReclaimId) -> bool {
    self.ctx.unregister_reclaim(id)
  }

  /// Registers a post-park callback invoked immediately after `submit_wait` returns.
  #[inline]
  pub fn register_wake_hook(&self, hook: Rc<dyn Fn()>) -> WakeHookId {
    self.ctx.register_wake_hook(hook)
  }

  /// Removes a post-park callback from this executor.
  ///
  /// # Panics
  ///
  /// Panics when `id` was registered on another context.
  #[inline]
  #[track_caller]
  pub fn unregister_wake_hook(&self, id: WakeHookId) -> bool {
    self.ctx.unregister_wake_hook(id)
  }
}

impl<D: IoDriver, C: Clock> Clock for ExecutorWithClock<D, C> {
  /// Reports the context timeline, refreshing the wheel reading when a skipped
  /// turn left it behind.
  #[inline]
  fn now_ns(&self) -> u64 {
    self.ctx.now_ns()
  }
}

impl<D: IoDriver, C: Clock> LocalSpawn for ExecutorWithClock<D, C> {
  #[inline]
  fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
    self.ctx.spawn_boxed(fut);
  }
}

impl<D: IoDriver, C: Clock> Drop for ExecutorWithClock<D, C> {
  fn drop(&mut self) {
    let prev = self.ui_disarm.borrow_mut().take();
    drop(prev);
    // Late wakers must find a closed signal instead of a loop that is gone.
    self.root.close();
    {
      let _guard = self.ctx.enter();
      self.ctx.shutdown_active();
    }
    // Keep Drop non-panicking: ignore interrupts and already-closed driver errors,
    // and surface any unexpected flush error in debug builds.
    if let Err(err) = self.driver.flush_submit() {
      debug_assert!(
        matches!(
          err.kind(),
          ErrorKind::Interrupted
            | ErrorKind::BrokenPipe
            | ErrorKind::NotConnected
            | ErrorKind::ConnectionReset
        ),
        "unexpected driver flush error during executor drop: {err:?}"
      );
    }
    self.driver.reclaim_idle();
    // The `ctx` field then drops, shutting down the timers, the reclaim hooks,
    // the remaining tasks and the blocking workers, before `driver` is released.
  }
}

/// Clears the re-entrancy flag of [`Executor::block_on`] and [`Executor::poll_step`] on
/// normal return and on unwind.
pub(crate) struct BlockOnGuard<'a> {
  /// Flag of the executor that entered the loop.
  pub(crate) flag: &'a Cell<bool>,
}

impl Drop for BlockOnGuard<'_> {
  fn drop(&mut self) {
    self.flag.set(false);
  }
}
