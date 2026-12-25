//! Shared loopback socket helper for `anydb_kv_rpc` integration tests.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

/// Returns an ephemeral IPv4 loopback address (`127.0.0.1:0`).
pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}
