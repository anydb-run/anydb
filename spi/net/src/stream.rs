//! Accepted raw connection wrapper before protocol negotiation or TLS upgrade.

use core::net::SocketAddr;

/// Accepted raw transport before protocol negotiation or TLS upgrade.
pub enum RawConn<T, U> {
  /// Plain TCP stream and its peer socket address.
  Tcp(T, SocketAddr),
  /// Local Unix domain socket stream.
  Uds(U),
}
