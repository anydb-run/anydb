//! Single-core runtime and active-driver helpers built on fine-grained hio crates.

use core::{any::Any, cell::Cell, future::Future, sync::atomic::Ordering};
use std::{
  io::{self, Error as StdIoError, ErrorKind},
  rc::Rc,
};

use hio_exec::{
  Executor, ReclaimSlot, WakeHookId, WeakReclaim, try_register_wake_hook, unregister_wake_hook,
};
#[cfg(target_os = "linux")]
use hio_linux::LinuxPlatform as PlatPlatform;
#[cfg(target_os = "macos")]
use hio_mac::MacPlatform as PlatPlatform;
use hio_net::NetCore;
use hio_signal::Control;
use hio_trait::{DriverCfg, IoError, Platform, ReclaimHook};
#[cfg(target_os = "windows")]
use hio_win::WinPlatform as PlatPlatform;
use rusty_alloc::{
  alloc::{collect, stats},
  init::ABANDONED_COUNT,
};

#[cfg(target_os = "linux")]
pub(crate) type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
pub(crate) type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
pub(crate) type PlatDriver = hio_win::WinDriver;

/// Minimal single-core runtime hosting the compaction daemon.
pub struct CompactRuntime {
  exec: Executor<PlatDriver>,
  driver: Rc<PlatDriver>,
}

/// Restores the previous active driver and file-system driver on drop.
struct EnterGuard {
  prev_exec: Option<Rc<dyn Any>>,
  prev_fs: Option<Rc<dyn hio_fs::ActiveDriver>>,
}

impl Drop for EnterGuard {
  fn drop(&mut self) {
    let _ = hio_exec::swap_current_driver(self.prev_exec.take());
    let _ = hio_fs::swap_active_driver(self.prev_fs.take());
  }
}

/// Removes a registered post-park wake hook on drop.
struct WakeHookGuard(WakeHookId);

impl Drop for WakeHookGuard {
  fn drop(&mut self) {
    let _ = unregister_wake_hook(self.0);
  }
}

/// Core-local reclaim state driving `rusty_alloc` page collection after I/O wakes.
struct AllocatorReclaim {
  pending_ticks: Cell<u8>,
  last_purges: Cell<u64>,
  last_freed: Cell<u64>,
}

impl ReclaimHook for AllocatorReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    let force = ABANDONED_COUNT.load(Ordering::Relaxed) > 0;
    collect(force);
    let cur = stats();
    let grew = cur.purges > self.last_purges.get() || cur.segments_freed > self.last_freed.get();
    self.last_purges.set(cur.purges);
    self.last_freed.set(cur.segments_freed);
    if grew {
      self.pending_ticks.set(2);
    } else {
      self
        .pending_ticks
        .set(self.pending_ticks.get().saturating_sub(1));
    }
  }

  fn has_reclaim(&self) -> bool {
    self.pending_ticks.get() > 0 || ABANDONED_COUNT.load(Ordering::Relaxed) > 0
  }
}

/// RAII guard mounting [`AllocatorReclaim`] and its post-park wake hook on the active core.
struct AllocReclaimGuard {
  _reclaim: ReclaimSlot,
  _wake: Option<WakeHookGuard>,
  _state: Rc<AllocatorReclaim>,
}

impl AllocReclaimGuard {
  /// Registers allocator reclamation and its post-park wake tap on the current core.
  fn register() -> Self {
    let init = stats();
    let state = Rc::new(AllocatorReclaim {
      pending_ticks: Cell::new(0),
      last_purges: Cell::new(init.purges),
      last_freed: Cell::new(init.segments_freed),
    });
    let reclaim = ReclaimSlot::new();
    let hook: Rc<dyn ReclaimHook> = Rc::new(WeakReclaim::new(&state));
    let _ = reclaim.arm(hook);
    let wake_state = Rc::downgrade(&state);
    let wake = try_register_wake_hook(Rc::new(move || {
      if let Some(st) = wake_state.upgrade() {
        st.pending_ticks.set(2);
      }
    }))
    .ok()
    .map(WakeHookGuard);
    Self {
      _reclaim: reclaim,
      _wake: wake,
      _state: state,
    }
  }
}

impl CompactRuntime {
  /// Creates a platform driver and executor for one core thread.
  pub fn new() -> io::Result<Self> {
    let cfg = DriverCfg::new();
    let (driver, _wake) =
      PlatPlatform::new_driver(&cfg).map_err(|err| StdIoError::other(err.to_string()))?;
    let exec = Executor::new(Rc::clone(&driver));
    Ok(Self { exec, driver })
  }

  /// Installs the runtime context and drives `fut` to completion.
  pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
    let prev_exec = hio_exec::swap_current_driver(Some(Rc::clone(&self.driver) as Rc<dyn Any>));
    let prev_fs =
      hio_fs::swap_active_driver(Some(hio_fs::bind_active_driver(Rc::clone(&self.driver))));
    let _guard = EnterGuard { prev_exec, prev_fs };
    self.exec.block_on(async move {
      let _alloc_reclaim = AllocReclaimGuard::register();
      fut.await
    })
  }
}

impl Drop for CompactRuntime {
  fn drop(&mut self) {
    hio_net::release_active_net_core(&self.driver);
  }
}

/// Returns the active platform driver installed by [`CompactRuntime`].
#[inline]
pub(crate) fn try_current_driver() -> Option<Rc<PlatDriver>> {
  hio_exec::try_current_driver::<PlatDriver>()
}

/// Returns the per-core network context of the active driver.
#[inline]
pub(crate) fn current_net_core() -> Result<NetCore<PlatDriver>, String> {
  hio_net::try_current_net_core::<PlatDriver>()
    .ok_or_else(|| String::from("anydb_compact called outside CompactRuntime::block_on"))
}

/// Opens the default shutdown/reload signal control stream on the active driver.
pub(crate) fn open_control() -> Result<Control<PlatDriver>, IoError> {
  let driver = try_current_driver().ok_or_else(|| {
    IoError::from(StdIoError::new(
      ErrorKind::NotConnected,
      "open_control called outside CompactRuntime::block_on",
    ))
  })?;
  Control::open(driver).map_err(|err| IoError::from(StdIoError::other(err.to_string())))
}
