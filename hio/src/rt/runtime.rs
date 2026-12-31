//! The single-core runtime types.
//!
//! [`CoreRuntime`] owns the executor and the pinning result once, so the host
//! [`Runtime`] and the deterministic [`MockRuntime`] only add the parts that
//! genuinely differ: the host installs its driver context around `block_on`,
//! and the mock keeps no hardware profile.

#[cfg(feature = "mock")]
use core::any::Any;
use std::{future::Future, io, num::NonZeroU32, ops::Deref, rc::Rc};

use hio_exec::{
  BlockingCancel, BlockingHandle, CoreContext, CoreState, Executor, JoinHandle, SchedGroup,
  SystemClock,
};
#[cfg(feature = "mock")]
use hio_mock::MockDriver;
#[cfg(feature = "net")]
use hio_net::NetBufPoolCfg;
use hio_trait::{Cap, Clock, HardwareProfile, IoDriver};

#[cfg(feature = "mock")]
use super::ExecDriverGuard;
#[cfg(all(feature = "mock", feature = "fs"))]
use super::FsDriverGuard;
use super::{
  Backend, DriverGuard, IoCtxGuard, PlatDriver,
  io_ctx::{CoreIoCtx, CoreIoCtxCfg},
  orch::CoreRun,
};

/// Executor and pinning result shared by every single-core runtime.
///
/// `D` is the platform driver and `C` the clock that advances the timeline; the
/// concrete aliases below pick one pair per runtime flavour.
pub struct CoreRuntime<D: IoDriver, C: Clock = SystemClock> {
  exec: Executor<D, C>,
  pinned_cpu: Option<u16>,
}

impl<D: IoDriver, C: Clock> CoreRuntime<D, C> {
  /// Wraps an executor and the logical CPU its thread was pinned to.
  #[inline]
  pub(super) fn new(exec: Executor<D, C>, pinned_cpu: Option<u16>) -> Self {
    Self { exec, pinned_cpu }
  }

  /// Underlying platform driver owned by this runtime.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    self.exec.driver()
  }

  /// Effective capabilities of the driver this runtime built, after probing.
  #[inline]
  pub fn cap(&self) -> Cap {
    self.driver().cap()
  }

  /// Cross-thread handle that wakes this runtime's event loop.
  #[inline]
  pub fn local_wake(&self) -> D::Wake {
    self.exec.local_wake()
  }

  /// Three-state sleep-edge gate owned by this runtime's executor.
  ///
  /// Clone it into a mesh wake matrix so a producer on another core can claim a
  /// wakeup without a redundant syscall.
  #[inline]
  pub fn core_state(&self) -> &CoreState {
    self.exec.core_state()
  }

  /// Core context owning the queue, timer wheel and blocking pool.
  #[inline]
  pub fn ctx(&self) -> &CoreContext {
    self.exec.ctx()
  }

  /// Logical CPU verified as pinned to this runtime thread, if pinning succeeded.
  #[inline]
  pub fn pinned_cpu(&self) -> Option<u16> {
    self.pinned_cpu
  }

  /// Spawns a `!Send` task onto this runtime.
  #[inline]
  pub fn spawn<F: Future + 'static>(&self, fut: F) -> JoinHandle<F::Output> {
    self.exec.spawn(fut)
  }

  /// Spawns a `!Send` task into `group` on this runtime.
  #[inline]
  pub fn spawn_in<F: Future + 'static>(&self, group: SchedGroup, fut: F) -> JoinHandle<F::Output> {
    self.exec.spawn_in(group, fut)
  }

  /// Sets the fair scheduling share of `group` on this runtime.
  #[inline]
  pub fn set_group_share(&self, group: SchedGroup, share: NonZeroU32) {
    self.exec.set_group_share(group, share);
  }

  /// Returns the fair scheduling share of `group` on this runtime.
  #[inline]
  pub fn group_share(&self, group: SchedGroup) -> u32 {
    self.exec.group_share(group)
  }

  /// Offloads a blocking closure onto this runtime's lazy worker pool.
  #[inline]
  pub fn spawn_blocking<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    self.exec.spawn_blocking(f)
  }

  /// Offloads a cancellable blocking closure onto this runtime's lazy pool.
  #[inline]
  pub fn spawn_blocking_cancellable<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce(BlockingCancel) -> R + Send + 'static,
    R: Send + 'static,
  {
    self.exec.spawn_blocking_cancellable(f)
  }

  /// Drives `fut` to completion without touching any thread-local context.
  #[inline]
  pub(super) fn run<F: Future>(&self, fut: F) -> F::Output {
    self.exec.block_on(fut)
  }
}

/// Single-core asynchronous runtime owning one [`PlatDriver`] and one [`Executor`].
pub struct Runtime {
  core: CoreRuntime<PlatDriver>,
  profile: HardwareProfile,
  io_ctx: CoreIoCtx,
  #[cfg(feature = "net")]
  net_buf_pool_cfg: Option<NetBufPoolCfg>,
}

impl Runtime {
  /// Capabilities the primary platform driver promises at compile time.
  ///
  /// On Linux this names the primary `io_uring` loop even when the kernel probe
  /// makes the runtime fall back to `epoll`; [`CoreRuntime::cap`] reports the
  /// loop that was actually built.
  pub const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  /// Creates a single-core runtime with default configuration and no CPU pinning.
  #[inline]
  pub fn new() -> io::Result<Self> {
    super::builder::RuntimeBuilder::new().build()
  }

  /// Hardware profile actually in force on this runtime.
  ///
  /// Ring depth, wait mode and NAPI reflect what the driver and kernel
  /// accepted, not what [`super::RuntimeBuilder`] requested; a rejected
  /// `SqPoll`, `IoPoll` or NAPI request is reported as the `Interrupt` fallback.
  #[inline]
  pub fn profile(&self) -> HardwareProfile {
    self.profile
  }

  /// Unified per-core I/O resource context owned by this runtime.
  #[inline]
  pub fn io_ctx(&self) -> CoreIoCtx {
    self.io_ctx.clone()
  }

  /// Concrete event loop this runtime drives.
  #[cfg(target_os = "linux")]
  #[inline]
  pub fn backend(&self) -> Backend {
    use hio_linux::LinuxBackend;

    match self.core.driver().backend() {
      LinuxBackend::IoUring => Backend::IoUring,
      LinuxBackend::Epoll => Backend::Epoll,
      // `LinuxDriver::backend` only returns `IoUring` or `Epoll` for any
      // constructed driver; map `Auto` explicitly instead of panicking.
      LinuxBackend::Auto => Backend::Auto,
    }
  }

  /// Concrete event loop this runtime drives.
  #[cfg(target_os = "macos")]
  #[inline]
  pub fn backend(&self) -> Backend {
    Backend::Kqueue
  }

  /// Concrete event loop this runtime drives.
  #[cfg(target_os = "windows")]
  #[inline]
  pub fn backend(&self) -> Backend {
    Backend::Iocp
  }

  /// Drives `fut` to completion on the current thread, installing the active driver context.
  pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
    let _guard = DriverGuard::enter(
      Rc::clone(self.core.driver()),
      #[cfg(feature = "net")]
      self.net_buf_pool_cfg,
    );
    let _io_guard = IoCtxGuard::enter(self.io_ctx.clone());
    self.core.run(fut)
  }

  /// Drops the thread-local network context cached for this driver.
  ///
  /// The context outlives a `block_on` call so sequential runs reuse it, but it
  /// must not outlive the runtime: the last driver reference would then be
  /// dropped from a thread-local destructor, after the executor is gone. Only
  /// the cache built from this runtime's driver is cleared.
  fn release_ctx(&self) {
    #[cfg(feature = "net")]
    super::release_driver_cache(self.core.driver());
    #[cfg(not(feature = "net"))]
    super::CURRENT_IO_CTX.with(|slot| {
      let mut guard = slot.borrow_mut();
      if guard
        .as_ref()
        .is_some_and(|ctx| Rc::ptr_eq(ctx.driver(), self.core.driver()))
      {
        *guard = None;
      }
    });
  }

  /// Assembles a runtime from its built parts.
  #[inline]
  pub(super) fn from_parts(
    exec: Executor<PlatDriver>,
    pinned_cpu: Option<u16>,
    profile: HardwareProfile,
    #[cfg(feature = "net")] net_buf_pool_cfg: Option<NetBufPoolCfg>,
    io_ctx_cfg: &CoreIoCtxCfg,
  ) -> Self {
    let io_ctx = CoreIoCtx::new(Rc::clone(exec.driver()), io_ctx_cfg);
    Self {
      core: CoreRuntime::new(exec, pinned_cpu),
      profile,
      io_ctx,
      #[cfg(feature = "net")]
      net_buf_pool_cfg,
    }
  }
}

impl Drop for Runtime {
  fn drop(&mut self) {
    self.release_ctx();
  }
}

impl Deref for Runtime {
  type Target = CoreRuntime<PlatDriver>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.core
  }
}

impl CoreRun<PlatDriver, SystemClock> for Runtime {
  #[inline]
  fn core_runtime(&self) -> &CoreRuntime<PlatDriver> {
    &self.core
  }

  #[inline]
  fn run<F: Future>(&self, fut: F) -> F::Output {
    self.block_on(fut)
  }
}

#[cfg(feature = "mock")]
/// Single-core runtime over the deterministic in-memory backend.
///
/// It mirrors [`Runtime`] for tests and Miri: no operating-system event loop is
/// created, the simulated clock drives timers, and CPU pinning goes through
/// [`hio_mock::MockTopo`] instead of the host scheduler. Its driver, capability
/// and spawn methods are the shared [`CoreRuntime`] ones.
pub struct MockRuntime {
  core: CoreRuntime<MockDriver, Rc<MockDriver>>,
}

#[cfg(feature = "mock")]
impl MockRuntime {
  /// Capabilities the deterministic mock driver promises at compile time.
  pub const CAP: Cap = <MockDriver as IoDriver>::CAP;

  /// Creates a mock runtime with default configuration and no CPU pinning.
  #[inline]
  pub fn new() -> io::Result<Self> {
    super::builder::MockRuntimeBuilder::new().build()
  }

  /// Drives `fut` to completion on the simulated clock.
  #[inline]
  pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
    let _exec = ExecDriverGuard::enter(Rc::clone(self.core.driver()) as Rc<dyn Any>);
    #[cfg(feature = "fs")]
    let _fs = FsDriverGuard::enter(self.core.driver());
    self.core.run(fut)
  }

  /// Assembles a mock runtime from its built parts.
  #[inline]
  pub(super) fn from_parts(
    exec: Executor<MockDriver, Rc<MockDriver>>,
    pinned_cpu: Option<u16>,
  ) -> Self {
    Self {
      core: CoreRuntime::new(exec, pinned_cpu),
    }
  }
}

#[cfg(feature = "mock")]
impl Deref for MockRuntime {
  type Target = CoreRuntime<MockDriver, Rc<MockDriver>>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.core
  }
}

#[cfg(feature = "mock")]
impl CoreRun<MockDriver, Rc<MockDriver>> for MockRuntime {
  #[inline]
  fn core_runtime(&self) -> &CoreRuntime<MockDriver, Rc<MockDriver>> {
    &self.core
  }
}
