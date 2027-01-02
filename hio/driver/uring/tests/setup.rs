#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Setup tiers and polling modes of the completion backend.
//!
//! The pure chain is checked first, then a real ring is built at each explicit
//! tier and poll mode. An explicit tier or kernel poll mode never silently
//! downgrades when the host accepts it.

pub mod support;

use std::time::Duration;

use hio_trait::{
  CoreId, DriverCfg, ErrorKind, IoDriver, PollMode, RemoteWake, SetupTier,
  SetupTier::{Portable, SingleIssuer, Taskrun, TaskrunNoSqarray},
};
use hio_uring::UringDriver;
use support::new_driver_with;

#[test]
fn the_fallback_chain_is_ordered_and_unique() {
  let chain = SetupTier::Auto.fallback_li();
  assert_eq!(chain.len(), 4, "one entry per concrete tier");
  assert_eq!(chain[0], SingleIssuer, "the chain starts at the best tier");
  assert_eq!(chain[3], Portable, "the chain ends at the baseline");
  for pair in chain.windows(2) {
    assert_ne!(pair[0], pair[1], "a tier must not repeat");
  }
  assert!(
    !chain.contains(&SetupTier::Auto),
    "the automatic request is not a concrete tier"
  );

  // An explicit tier pins a ceiling and keeps the same tail.
  for (idx, tier) in chain.iter().enumerate() {
    let sub = tier.fallback_li();
    assert_eq!(sub, &chain[idx..], "tier {tier:?} starts its own sub-chain");
  }
}

#[test]
fn an_explicit_tier_keeps_the_requested_tier() {
  for tier in [SingleIssuer, Taskrun, TaskrunNoSqarray, Portable] {
    let cfg = DriverCfg::new().with_setup_tier(tier);
    let (driver, _wake) =
      UringDriver::new(&cfg).expect("explicit SetupTier must succeed on Linux io_uring");
    let actual = driver.cfg();
    assert_eq!(
      actual.setup_tier, tier,
      "explicit tier {tier:?} must not silently downgrade to {:?}",
      actual.setup_tier
    );
    assert!(actual.sq_cap > 0, "the ring kept a zero depth");
    assert!(actual.cq_mult >= 1, "the completion depth shrank to zero");
    assert_eq!(
      actual.sq_cap,
      actual.sq_cap.next_power_of_two(),
      "the kernel depth stays a power of two"
    );
  }
}

#[test]
fn a_requested_kernel_poll_mode_does_not_downgrade() {
  let sq = DriverCfg::new().with_poll_mode(PollMode::SqPoll { idle_us: 1_000 });
  if let Some(driver) = new_driver_with(&sq) {
    let cfg = driver.cfg();
    assert!(
      cfg.poll_mode.is_sq_poll(),
      "SQPOLL must succeed or return an error, not become {:?}",
      cfg.poll_mode
    );
    assert_eq!(
      driver.cap().sqpoll,
      cfg.poll_mode.is_sq_poll(),
      "the capability bit follows the accepted setup flag"
    );
  }

  // User-space busy polling needs no setup flag; it survives a rejected NAPI.
  let busy = DriverCfg::new().with_poll_mode(PollMode::BusyPoll { us: 20 });
  let (driver, _wake) =
    UringDriver::new(&busy).expect("user-space BusyPoll must initialize on Linux io_uring");
  let cfg = driver.cfg();
  assert_eq!(cfg.poll_mode, PollMode::BusyPoll { us: 20 });
  assert_eq!(cfg.napi, driver.cap().napi);
  assert_eq!(
    cfg.net_busy_poll_us,
    if cfg.napi { 20 } else { 0 },
    "the reported budget follows the accepted NAPI registration"
  );

  #[cfg(feature = "fs")]
  {
    let io = DriverCfg::new().with_poll_mode(PollMode::IoPoll);
    if let Some(driver) = new_driver_with(&io) {
      let cfg = driver.cfg();
      assert_eq!(
        cfg.poll_mode,
        PollMode::IoPoll,
        "IOPOLL must succeed or return an error, not become {:?}",
        cfg.poll_mode
      );
      assert_eq!(
        driver.cap().iopoll,
        matches!(cfg.poll_mode, PollMode::IoPoll),
        "the capability bit follows the accepted setup flag"
      );
    }
  }
}

/// A zero geometry is rejected before any kernel probe or ring setup.
#[test]
fn an_invalid_geometry_is_rejected_before_setup() {
  for cfg in [
    DriverCfg::new().with_sq_cap(0),
    DriverCfg::new().with_cq_mult(0),
  ] {
    match UringDriver::new(&cfg) {
      Ok(_) => panic!("an invalid driver configuration was accepted"),
      Err(err) => assert_eq!(err.kind(), ErrorKind::InvalidInput),
    }
  }
}

/// Direct external wakes deliver to `eventfd`, and `close()` latches both wake
/// paths as idempotent no-ops.
#[test]
fn wake_delivers_directly_and_close_latches() {
  let (target, wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  wake.wake().expect("first direct wake");
  wake.wake().expect("second direct wake");
  target
    .submit_wait(Some(Duration::from_millis(50)))
    .expect("wait on target ring");
  assert!(target.event_wake_cnt() >= 1);

  drop(target);
  wake.wake().expect("closed external wake is a no-op");
  wake
    .wake_from_core(CoreId(0))
    .expect("closed cross-core wake is a no-op");
}

/// Unbounded `submit_wait(None)` never fails with `WouldBlock` under `SQPOLL` or tight SQ depth.
#[test]
fn unbounded_submit_wait_handles_tight_sq_and_sqpoll() {
  for poll_mode in [
    hio_trait::PollMode::Interrupt,
    hio_trait::PollMode::SqPoll { idle_us: 1_000 },
  ] {
    let cfg = DriverCfg::new().with_sq_cap(2).with_poll_mode(poll_mode);
    let (target, wake) = match UringDriver::new(&cfg) {
      Ok(pair) => pair,
      Err(err)
        if matches!(
          err.kind(),
          ErrorKind::Unsupported | ErrorKind::PermissionDenied
        ) || matches!(
          err.raw_os_error(),
          Some(libc::ENOSYS | libc::EPERM | libc::EACCES | libc::ENOMEM)
        ) =>
      {
        continue;
      }
      Err(err) => panic!("driver creation failed unexpectedly: {err}"),
    };
    wake.wake().expect("pre-arm wake succeeds");
    target
      .submit_wait(None)
      .expect("unbounded submit_wait must drain/proceed without WouldBlock");
    assert!(target.event_wake_cnt() >= 1);
  }
}
