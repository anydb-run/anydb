//! Best-effort socket tuning shared by every listener.
//!
//! The daemon never clamps `SO_RCVBUF`: a locked receive buffer disables the
//! kernel's autotuning, so only the sysctl window is relied on for receive
//! sizing. Send and receive buffers stay unset, `TCP_DEFER_ACCEPT` removes one
//! wake-up per idle connection, keep-alive probes detect a dead peer, and
//! `TCP_USER_TIMEOUT` bounds an unacknowledged write.

use core::time::Duration;

use anydb_pg_net::NetCfg;
use hio::{
  IoResult,
  net::{NetExtDriver, SockKeepAlive, SockOpt},
};

/// Listener `TCP_DEFER_ACCEPT` timeout in seconds.
pub const DEFER_ACCEPT_SEC: u32 = 1;
/// Bounds how long transmitted data may stay unacknowledged.
pub const TCP_USER_TIMEOUT: Duration = Duration::from_secs(60);

/// Applies the daemon's TCP policy to one PostgreSQL listener configuration.
pub fn tune_tcp(net: &mut NetCfg) {
  net.tcp_defer_accept = Some(DEFER_ACCEPT_SEC);
  net.keep_alive = Some(keep_alive());
  net.tcp_user_timeout = Some(TCP_USER_TIMEOUT);
}

/// Listener options: port reuse for `SO_REUSEPORT`, Nagle disabled and a
/// one-second `TCP_DEFER_ACCEPT`.
#[must_use]
pub fn listener_opt() -> SockOpt {
  SockOpt::new()
    .with_reuse_addr_port()
    .with_tcp_defer_accept(DEFER_ACCEPT_SEC)
    .with_nodelay(true)
}

/// Keep-alive schedule applied to accepted connections.
#[must_use]
pub fn keep_alive() -> SockKeepAlive {
  SockKeepAlive {
    enabled: true,
    idle_sec: 60,
    interval_sec: 10,
    probe_cnt: None,
  }
  .with_probe_cnt(Some(3))
}

/// Applies the keep-alive schedule to one socket.
///
/// # Errors
///
/// Forwards the backend option failure; a backend that cannot express the
/// option keeps its default.
pub fn arm_keep_alive<D: NetExtDriver>(driver: &D, sock: &D::Sock) -> IoResult<()> {
  driver.set_keepalive(sock, keep_alive())
}

/// Applies `TCP_USER_TIMEOUT` to one socket, best effort per backend.
///
/// # Errors
///
/// Forwards the backend option failure.
pub fn arm_user_timeout<D: NetExtDriver>(
  driver: &D,
  sock: &D::Sock,
  dur: Duration,
) -> IoResult<()> {
  driver.set_tcp_user_timeout(sock, dur)
}
