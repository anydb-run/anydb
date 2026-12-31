//! Single-core runtime and active-driver helpers built on fine-grained hio crates.

use core::{any::Any, future::Future};
use std::{
  io::{self, Error as StdIoError, ErrorKind},
  rc::Rc,
};

use hio_exec::Executor;
#[cfg(target_os = "linux")]
use hio_linux::LinuxPlatform as PlatPlatform;
#[cfg(target_os = "macos")]
use hio_mac::MacPlatform as PlatPlatform;
use hio_net::NetCore;
use hio_signal::Control;
use hio_trait::{DriverCfg, IoError, Platform};
#[cfg(target_os = "windows")]
use hio_win::WinPlatform as PlatPlatform;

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
    self.exec.block_on(fut)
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
