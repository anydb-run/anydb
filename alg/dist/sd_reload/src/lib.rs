//! Pure-Rust systemd notification, socket activation, signal capture, single-core async drain, and in-place re-exec.

mod drain;
mod error;
mod exec;
mod notify;
mod reload;
mod signal;
mod socket;

pub use drain::{DrainFut, DrainGate, DrainGuard};
pub use error::{Error, Result};
pub use exec::{
  reexec, resolve_reexec_bin, resolve_reexec_bin_from, strip_deleted_suffix, usable_bin_path,
};
pub use notify::{
  notify_raw, notify_ready, notify_reloading, notify_status, notify_stopping, notify_watchdog,
};
#[cfg(target_os = "linux")]
pub use reload::LinuxReload;
pub use reload::{GracefulReload, PlatformReload, WarnReload, platform};
pub use signal::{Signal, clear, install, poll, take};
pub use socket::{ListenFd, adopt_tcp_listener, adopt_udp_socket, listen_fd_li, parse_listen_env};
