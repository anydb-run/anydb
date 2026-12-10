//! Best-effort socket tuning shared by every listener.
//!
//! The daemon never clamps `SO_RCVBUF`: a locked receive buffer disables the
//! kernel's autotuning, so only the sysctl window is relied on for receive
//! sizing. Send and receive buffers stay unset, `TCP_DEFER_ACCEPT` removes one
//! wake-up per idle connection, keep-alive probes detect a dead peer, and
//! `TCP_USER_TIMEOUT` bounds an unacknowledged write.

use core::time::Duration;

use anydb_net::ListenerCfg;
#[cfg(feature = "pg")]
use anydb_pg_net::NetCfg;
use hio::net::SockKeepAlive;

/// Listener `TCP_DEFER_ACCEPT` timeout in seconds.
pub const DEFER_ACCEPT_SEC: u32 = 1;
/// Bounds how long transmitted data may stay unacknowledged.
pub const TCP_USER_TIMEOUT: Duration = Duration::from_secs(60);

/// Applies the daemon's TCP policy to one PostgreSQL listener configuration.
#[cfg(feature = "pg")]
pub fn tune_tcp(net: &mut NetCfg) {
  net.tcp_defer_accept = Some(DEFER_ACCEPT_SEC);
  net.keep_alive = Some(keep_alive());
  net.tcp_user_timeout = Some(TCP_USER_TIMEOUT);
}

/// Protocol-independent listener tuning used by the non-PostgreSQL engines.
#[must_use]
pub fn listener_cfg() -> ListenerCfg {
  ListenerCfg {
    nodelay: true,
    tcp_defer_accept: Some(DEFER_ACCEPT_SEC),
    keep_alive: Some(keep_alive()),
    tcp_user_timeout: Some(TCP_USER_TIMEOUT),
  }
}

/// Listener tuning of a server-first protocol such as MariaDB.
///
/// The server greets the client before reading, so `TCP_DEFER_ACCEPT` would
/// hold every accepted socket until the client sends data or the defer window
/// expires, delaying the greeting by up to [`DEFER_ACCEPT_SEC`].
#[must_use]
pub fn server_first_listener_cfg() -> ListenerCfg {
  ListenerCfg {
    tcp_defer_accept: None,
    ..listener_cfg()
  }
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
