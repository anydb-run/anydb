//! Local advisory release signaling must never lose a racing wake.

use std::error;

use anydb_catalog::{LockWake, MeshLockWake};
use hio::{MockRuntime, join, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn release_racing_registration_wakes_the_waiter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let wake = MeshLockWake::new()?;
    // The waiter registers first; the release runs while it is parked.
    let (woke, ()) = join(wake.wait_for_change(), async {
      yield_now().await;
      wake.signal();
    })
    .await;
    assert!(woke);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn release_before_registration_is_observed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let wake = MeshLockWake::new()?;
    // A release that lands between two rounds is remembered by the generation
    // and by the durable mesh token.
    wake.signal();
    assert!(wake.wait_for_change().await);
    wake.signal();
    assert!(wake.wait_for_change().await);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
