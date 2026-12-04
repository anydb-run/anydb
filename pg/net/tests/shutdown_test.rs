//! Event-driven `Shutdown::wait` without a timer poll.

use std::{io, time::Duration};

use anydb_pg_net::Shutdown;
use hio::time::timeout;

#[hio::test]
async fn wait_wakes_on_trigger_and_returns_immediately_afterwards() -> io::Result<()> {
  let stop = Shutdown::new();
  assert!(!stop.hit());

  let waiter_stop = stop.clone();
  let waiter = hio::spawn_local(async move {
    waiter_stop.wait().await;
  });

  // Let the waiter register before the trigger so the wake path is exercised.
  hio::yield_now().await;
  stop.trigger();
  assert!(stop.hit());

  timeout(Duration::from_secs(5), waiter)
    .await
    .map_err(|_| io::Error::other("shutdown waiter never woke"))?
    .map_err(|_| io::Error::other("join"))?;

  // A trigger that landed before `wait` still completes without a timer.
  timeout(Duration::from_secs(5), stop.wait())
    .await
    .map_err(|_| io::Error::other("already-triggered wait blocked"))?;
  Ok(())
}

#[hio::test]
async fn arm_installs_signal_watch_and_trigger_resolves_it() -> io::Result<()> {
  let stop = Shutdown::new();
  assert!(stop.arm(), "the signal watch arms inside an hio runtime");

  let waiter_stop = stop.clone();
  let waiter = hio::spawn_local(async move {
    waiter_stop.wait().await;
  });
  hio::yield_now().await;

  stop.trigger();
  timeout(Duration::from_secs(5), waiter)
    .await
    .map_err(|_| io::Error::other("armed waiter never woke"))?
    .map_err(|_| io::Error::other("join"))?;
  Ok(())
}
