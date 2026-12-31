//! Active platform driver and network-core helpers for the PostgreSQL transport.

use hio_dns::Resolver;
use hio_net::NetCore;

use crate::error::{Error, Result};

#[cfg(target_os = "linux")]
pub(crate) type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
pub(crate) type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
pub(crate) type PlatDriver = hio_win::WinDriver;

/// Returns the per-core network context of the active driver.
///
/// # Errors
///
/// Returns [`Error::State`] when called outside a hio runtime.
#[inline]
pub(crate) fn try_current_net_core() -> Result<NetCore<PlatDriver>> {
  hio_net::try_current_net_core::<PlatDriver>()
    .ok_or(Error::State("no hio executor on this thread"))
}

/// Returns the DNS resolver of the active driver.
///
/// # Errors
///
/// Returns [`Error::State`] when called outside a hio runtime.
#[inline]
pub(crate) fn try_current_resolver() -> Result<Resolver<PlatDriver>> {
  hio_dns::try_current_resolver::<PlatDriver>()
    .ok_or(Error::State("no hio executor on this thread"))
}
