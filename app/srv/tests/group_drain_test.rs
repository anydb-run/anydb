//! Co-located daemon drain contract, independent of network timing.
#![cfg(feature = "role-sql")]

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::error::Error;

use anydb_net::Shutdown;
use anydb_srv::{
  config,
  error::Error as SrvError,
  server::drain::{self, DrainTicket},
};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::timeout;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn backend_release_waits_for_last_local_flush() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let [a, b, c] = DrainTicket::group(Duration::from_secs(2));
    let mut first = pin!(a.drained());
    let mut second = pin!(b.drained());
    poll_fn(|cx| {
      assert!(first.as_mut().poll(cx).is_pending());
      assert!(second.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    c.drained().await?;
    first.await?;
    second.await?;
    Ok(())
  }))
}

#[test]
fn dropped_or_cancelled_member_fails_the_entire_drain() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let [a, b] = DrainTicket::group(Duration::from_secs(2));
    drop(a);
    assert!(b.drained().await.is_err());

    let [a, b, c] = DrainTicket::group(Duration::from_secs(2));
    let mut waiting = pin!(a.drained());
    {
      let mut cancelled = pin!(b.drained());
      poll_fn(|cx| {
        assert!(waiting.as_mut().poll(cx).is_pending());
        assert!(cancelled.as_mut().poll(cx).is_pending());
        Poll::Ready(())
      })
      .await;
    }
    assert!(waiting.await.is_err());
    assert!(c.drained().await.is_err());
  }));
  Ok(())
}

#[test]
fn missing_member_times_out_and_late_arrival_cannot_succeed() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let [a, b] = DrainTicket::group(Duration::ZERO);
    let err = a.drained().await.expect_err("missing member");
    assert!(err.to_string().contains("timed out"));
    assert!(b.drained().await.is_err());
  }));
  Ok(())
}

#[test]
fn late_waiter_cancellation_cannot_reverse_a_successful_drain() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let [a, b, c] = DrainTicket::group(Duration::from_secs(2));
    let mut first = pin!(a.drained());
    {
      let mut cancelled = pin!(b.drained());
      poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(cancelled.as_mut().poll(cx).is_pending());
        Poll::Ready(())
      })
      .await;
      c.drained().await?;
      // Discard the woken peer before polling it again.
    }
    first.await?;
    Ok(())
  }))
}

#[test]
fn failed_driver_preserves_cause_and_wakes_background_work() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let args = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let mut cfg = config::build_cfg(&args, config::FileCfg::default())?;
    cfg.engine.shared.node_id = Some(0);
    let [driver, peer] = DrainTicket::group(Duration::from_secs(5));
    let stop = Shutdown::new();
    let observer = stop.clone();
    let watcher = spawn_local(async move { observer.wait().await });
    let waiter = spawn_local(async move { peer.drained().await });
    let err = drain::serve(cfg, stop.clone(), driver)
      .await
      .expect_err("invalid node");
    assert!(
      matches!(err, SrvError::Invalid(_)),
      "unexpected error: {err}"
    );
    assert!(stop.hit());
    timeout(Duration::from_secs(1), watcher)
      .await
      .expect("background stop signal")?;
    let result = timeout(Duration::from_secs(1), waiter)
      .await
      .expect("peer wakeup")?;
    assert!(result.is_err());
    Ok(())
  }))
}
