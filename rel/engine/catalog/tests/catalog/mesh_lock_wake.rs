//! Local advisory release signaling must never lose a racing wake.

use core::cell::Cell;
use std::error;

use anydb_catalog::{LockWake, MeshLockWake};
use hio::{Either, MockRuntime, join, select, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn release_racing_registration_wakes_the_waiter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wake = MeshLockWake::new()?;
    // The waiter registers first; the release runs while it is parked.
    let (woke, ()) = join(wake.wait_for_change(), async {
      yield_now().await;
      wake.signal();
    })
    .await;
    assert!(woke);
    // The wake above drained the token pushed by that same release, so a second
    // round with no new signal must park instead of replaying it.
    let replayed = select(wake.wait_for_change(), async {
      yield_now().await;
      yield_now().await;
    })
    .await;
    assert!(
      matches!(replayed, Either::Right(())),
      "the token drained by the racing release was replayed"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn release_before_registration_is_observed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wake = MeshLockWake::new()?;
    // A release that lands between two rounds is remembered by the generation
    // and by the durable mesh token.
    wake.signal();
    assert!(wake.wait_for_change().await);
    wake.signal();
    assert!(wake.wait_for_change().await);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn epoch_sampled_before_a_release_wakes_immediately() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wake = MeshLockWake::new()?;
    // `acquire_blocking` samples the epoch before probing, so a release that
    // lands during the probe must be visible through the generation.
    let epoch = wake.epoch();
    wake.signal();
    assert!(wake.wait_for_change_since(epoch).await);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn one_release_wakes_every_concurrent_waiter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wake = MeshLockWake::new()?;
    // Two waiters park on the same core before a single release: the mesh
    // token may be consumed once, but the generation wake must reach both.
    let (left, right) = join(wake.wait_for_change_since(wake.epoch()), async {
      let (inner, ()) = join(wake.wait_for_change_since(wake.epoch()), async {
        yield_now().await;
        wake.signal();
      })
      .await;
      inner
    })
    .await;
    assert!(left, "the first waiter missed the release");
    assert!(right, "the second waiter missed the release");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn idle_releases_do_not_wake_a_later_waiter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wake = MeshLockWake::new()?;
    // Historical tokens must stay historical: a waiter that samples the
    // current epoch parks instead of replaying a stale one-slot token.
    wake.signal();
    wake.signal();
    wake.signal();
    let epoch = wake.epoch();
    let raced = select(wake.wait_for_change_since(epoch), async {
      yield_now().await;
      yield_now().await;
    })
    .await;
    assert!(
      matches!(raced, Either::Right(())),
      "a stale token woke a waiter that sampled the current epoch"
    );
    let done = Cell::new(false);
    let ((), ()) = join(
      async {
        assert!(wake.wait_for_change_since(epoch).await);
        done.set(true);
      },
      async {
        yield_now().await;
        assert!(!done.get(), "the waiter returned before the next release");
        wake.signal();
      },
    )
    .await;
    assert!(done.get());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
