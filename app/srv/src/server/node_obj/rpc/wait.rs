//! Absolute startup deadlines and interruptible connection backoff.

use core::{fmt::Display, future::Future, result::Result as CoreResult};
use std::{
  net::SocketAddr,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use hio_exec::{Either, select, sleep, timeout};

pub(super) const LOOPBACK_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(1_500);
pub(super) const CROSS_NODE_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(3_500);
pub(super) const OBJ_POOL_RPC_TIMEOUT: Duration = Duration::from_secs(45);

/// A first mount verifies the entire device group before core zero listens.
#[cfg(feature = "role-obj")]
pub(crate) fn mount_deadline(start: Instant, raw_init: bool) -> Instant {
  let seconds = if raw_init { 15 * 60 } else { 30 };
  start + Duration::from_secs(seconds)
}

pub(super) fn attempt_timeout(deadline: Instant, now: Instant) -> Duration {
  deadline
    .saturating_duration_since(now)
    .min(Duration::from_secs(2))
}

pub(crate) fn peer_handshake_timeout(addr: SocketAddr) -> Duration {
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

pub(crate) async fn sleep_stop(stop: Option<&Shutdown>, dur: Duration) -> bool {
  match stop {
    Some(s) => matches!(select(s.wait(), sleep(dur)).await, Either::Left(())),
    None => {
      sleep(dur).await;
      false
    }
  }
}
