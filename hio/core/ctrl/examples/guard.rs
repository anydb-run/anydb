//! Races futures against an abort signal and a deadline with `Guarded`: a
//! ready future wins over both signals, an abort while pending stops the
//! race, and an elapsed deadline reports the tag bound to it.

#![expect(
  clippy::disallowed_macros,
  reason = "the example prints its result to stdout"
)]
use core::future::pending;
use std::{
  io,
  rc::Rc,
  time::{Duration, Instant},
};

use hio_ctrl::{Guarded, GuardedOut};
use hio_exec::{Executor, sleep, spawn_local};
use hio_mock::MockDriver;
use hio_sync::AbortSource;
use hio_trait::DriverCfg;

/// Kind of the deadline that ends a race.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
  /// Deadline of one statement.
  Statement,
  /// Deadline of the whole transaction.
  Transaction,
}

fn main() -> io::Result<()> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  let (done, aborted, expired) = exec.block_on(async {
    // 1. A ready future wins over both signals.
    let src = AbortSource::new();
    let token = src.token();
    let deadline = Instant::now() + Duration::from_secs(10);
    let done =
      match Guarded::tagged(async { 7 }, Some(&token), Some((deadline, Kind::Statement))).await {
        GuardedOut::Done(value) => value,
        _ => 0,
      };

    // 2. An abort while the future stays pending stops the race.
    let src = Rc::new(AbortSource::new());
    let token = src.token();
    let src_wake = Rc::clone(&src);
    let cancel_task = spawn_local(async move {
      sleep(Duration::from_millis(10)).await;
      src_wake.abort();
    });
    let aborted = matches!(
      Guarded::tagged(
        pending::<()>(),
        Some(&token),
        Some((deadline, Kind::Statement))
      )
      .await,
      GuardedOut::Aborted
    );
    cancel_task.await.expect("cancel task");

    // 3. An elapsed deadline reports its tag.
    let src = AbortSource::new();
    let token = src.token();
    let elapsed = Instant::now() - Duration::from_millis(1);
    let expired = matches!(
      Guarded::tagged(
        pending::<()>(),
        Some(&token),
        Some((elapsed, Kind::Transaction))
      )
      .await,
      GuardedOut::Expired(Kind::Transaction)
    );

    (done, aborted, expired)
  });

  println!("guard: done {done}, aborted {aborted}, expired {expired}",);
  Ok(())
}
