//! Object RPC peer dial timeouts and bounded attempt completion helper.

use core::{fmt::Display, future::Future, result::Result as CoreResult, time::Duration};
use std::net::SocketAddr;

use hio_exec::timeout;

pub(super) const LOOPBACK_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(1_500);
pub(super) const CROSS_NODE_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(3_500);
pub(super) const OBJ_POOL_RPC_TIMEOUT: Duration = Duration::from_secs(45);

pub(in super::super) fn peer_handshake_timeout(addr: SocketAddr) -> Duration {
  if addr.ip().is_loopback() {
    LOOPBACK_PEER_HANDSHAKE_TIMEOUT
  } else {
    CROSS_NODE_PEER_HANDSHAKE_TIMEOUT
  }
}

pub(super) async fn finish_timed<T, Fut, E>(
  cap: Option<Duration>,
  fut: Fut,
) -> CoreResult<T, String>
where
  Fut: Future<Output = CoreResult<T, E>>,
  E: Display,
{
  match cap {
    Some(c) if c.is_zero() => Err(String::from("connect attempt timeout")),
    Some(c) => timeout(c, fut).await.map_or_else(
      |_| Err(String::from("connect attempt timeout")),
      |r| r.map_err(|e| e.to_string()),
    ),
    None => fut.await.map_err(|e| e.to_string()),
  }
}
