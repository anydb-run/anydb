//! Idle TCP connection batch watch bound to the active platform driver.

use hio_tcp::idle as tcp_idle;
use hio_trait::IoResult;
pub use hio_trait::{IdleEvent, IdleKey, IdleParkMaybeResult, IdleParkResult, IdlePollDriver};

use crate::{
  net::NetCore,
  rt::{PlatDriver, current_net_core},
};

/// Batch watch of idle TCP connections and optional inline caller state `T`.
pub type IdleTcpSet<T = ()> = tcp_idle::IdleTcpSet<PlatDriver, T>;

/// Creates an empty idle batch watch set on the active runtime's network core.
#[inline]
pub fn idle_set() -> IoResult<IdleTcpSet> {
  tcp_idle::IdleTcpSet::new(current_net_core())
}

/// Creates an empty idle batch watch set with inline caller state `T` on the
/// active runtime's network core.
#[inline]
pub fn idle_set_with<T>() -> IoResult<IdleTcpSet<T>> {
  tcp_idle::IdleTcpSet::new(current_net_core())
}

/// Creates an empty idle batch watch set on `core`.
#[inline]
pub fn idle_set_on<T>(core: NetCore) -> IoResult<IdleTcpSet<T>> {
  tcp_idle::IdleTcpSet::new(core)
}
