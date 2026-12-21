//! Best-effort socket tuning shared by every listener.
//!
//! The daemon never clamps `SO_RCVBUF`: a locked receive buffer disables the
//! kernel's autotuning, so only the sysctl window is relied on for receive
//! sizing. Send and receive buffers stay unset, `TCP_DEFER_ACCEPT` removes one
//! wake-up per idle connection, keep-alive probes detect a dead peer, and
//! `TCP_USER_TIMEOUT` bounds an unacknowledged write.

use core::time::Duration;

use anydb_pg_net::NetCfg;
use hio::net::SockKeepAlive;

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
