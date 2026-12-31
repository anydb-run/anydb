//! Active driver, network-core and resolver helpers for fine-grained hio crates.

use std::rc::Rc;

use anydb_spi_worker::{WorkerErr, WorkerResult};
use hio_dns::Resolver;
use hio_net::NetCore;

#[cfg(target_os = "linux")]
pub(crate) type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
pub(crate) type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
pub(crate) type PlatDriver = hio_win::WinDriver;

/// Returns the active platform driver, if one is entered on this thread.
#[inline]
pub(crate) fn try_current_driver() -> Option<Rc<PlatDriver>> {
  hio_exec::try_current_driver::<PlatDriver>()
}

fn no_runtime() -> WorkerErr {
  WorkerErr::InvalidState(Box::from("anydb_worker_host called outside a hio runtime"))
}

/// Returns the per-core network context of the active driver.
#[inline]
pub(crate) fn try_current_net_core() -> WorkerResult<NetCore<PlatDriver>> {
  hio_net::try_current_net_core::<PlatDriver>().ok_or_else(no_runtime)
}

/// Returns the DNS resolver of the active driver.
#[inline]
pub(crate) fn try_current_resolver() -> WorkerResult<Resolver<PlatDriver>> {
  hio_dns::try_current_resolver::<PlatDriver>().ok_or_else(no_runtime)
}
