#![cfg(all(target_os = "linux", feature = "uring"))]
#![cfg(not(miri))]

//! Linux raw-ring integration test: negotiation, NOP, POLL_ADD and inline
//! relative timeout.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
pub mod support;

use std::{
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  time::{Duration, Instant},
};

use hio_linux::{LinuxDriver, LinuxPlatform};
use hio_slab::SlotKey;
use hio_trait::{DriverCfg, IoDriver, Platform, RemoteWake};
use hio_uring::op_code;
use support::{try_uring, uring};

/// `IORING_FEAT_EXT_ARG`: inline relative timeouts are available.
const FEAT_EXT_ARG: u32 = 1 << 8;

/// `IORING_FEAT_NO_IOWAIT`: blocking waits can skip iowait accounting.
const FEAT_NO_IOWAIT: u32 = 1 << 17;

/// Read readiness as reported by a poll completion.
const POLLIN: i32 = libc::POLLIN as i32;

/// Waits until every key reports a completion, bounded by a wall-clock limit.
fn pump_until(driver: &LinuxDriver, key_li: &[SlotKey]) -> Vec<(i32, u32)> {
  let mut res_li: Vec<Option<(i32, u32)>> = vec![None; key_li.len()];
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    for (idx, key) in key_li.iter().enumerate() {
      if res_li[idx].is_none() {
        res_li[idx] = uring(driver).take_slot_res(*key);
      }
    }
    if res_li.iter().all(Option::is_some) || Instant::now() >= deadline {
      break;
    }
    driver
      .submit_wait(Some(Duration::from_millis(20)))
      .expect("wait failed");
  }
  res_li
    .into_iter()
    .map(|res| res.expect("operation did not complete"))
    .collect()
}

#[test]
fn ring_negotiation() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  eprintln!("setup_flag={:#x}", uring(&driver).setup_flag());
  eprintln!("feat_flag={:#x}", uring(&driver).feat_flag());
  eprintln!("ring_registered={}", uring(&driver).ring_registered());
  eprintln!("no_iowait={}", uring(&driver).no_iowait());
  let op_li = [
    ("NOP", op_code::OP_NOP),
    ("POLL_ADD", op_code::OP_POLL_ADD),
    ("ASYNC_CANCEL", op_code::OP_ASYNC_CANCEL),
    ("MSG_RING", op_code::OP_MSG_RING),
    ("SEND_ZC", op_code::OP_SEND_ZC),
    ("RECV", op_code::OP_RECV),
    ("FTRUNCATE", op_code::OP_FTRUNCATE),
    ("STATX", op_code::OP_STATX),
  ];
  for (name, op) in op_li {
    eprintln!("op={name} supported={}", uring(&driver).supports_op(op));
  }
  assert!(
    uring(&driver).ring_registered(),
    "ring descriptor was not registered"
  );
  assert_eq!(
    uring(&driver).no_iowait(),
    uring(&driver).feat_flag() & FEAT_NO_IOWAIT != 0
  );
  assert!(
    uring(&driver).supports_op(op_code::OP_NOP),
    "NOP is not supported"
  );
  assert!(
    uring(&driver).supports_op(op_code::OP_POLL_ADD),
    "POLL_ADD is not supported"
  );
  // The effective configuration names the tier the kernel accepted; every
  // caller-set field below stays exactly as requested.
  let cfg = driver.cfg();
  let requested = DriverCfg::new();
  assert_eq!(cfg.sq_cap, requested.sq_cap);
  assert_eq!(cfg.cq_mult, requested.cq_mult);
  assert_eq!(cfg.fixed_fd_cap, requested.fixed_fd_cap);
  assert_eq!(cfg.submit_all, requested.submit_all);
  assert_eq!(cfg.poll_mode, requested.poll_mode);
  assert_eq!(cfg.napi, requested.napi);
  assert!(
    requested.setup_tier.fallback_li().contains(&cfg.setup_tier),
    "the accepted tier {:?} is outside the automatic chain",
    cfg.setup_tier
  );
}

#[test]
fn nop_batch_completes() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let key_li: Vec<SlotKey> = (0..64)
    .map(|_| uring(&driver).submit_nop().expect("submit failed"))
    .collect();
  assert_eq!(driver.live_slot_cnt(), key_li.len());
  let submitted = driver.flush_submit().expect("flush failed");
  assert_eq!(submitted, key_li.len());
  for (res, flag) in pump_until(&driver, &key_li) {
    assert_eq!(res, 0, "NOP completion carried an error");
    assert_eq!(flag, 0, "NOP completion carried a flag");
  }
  assert_eq!(driver.live_slot_cnt(), 0);
  driver.reclaim_idle();
  assert_eq!(driver.live_slot_cnt(), 0);
  assert!(uring(&driver).live_page_cnt() <= 1);
}

#[test]
fn poll_batch_completes() {
  const PIPE_CNT: usize = 16;
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let mut read_li: Vec<OwnedFd> = Vec::with_capacity(PIPE_CNT);
  let mut write_li: Vec<OwnedFd> = Vec::with_capacity(PIPE_CNT);
  let mut key_li: Vec<SlotKey> = Vec::with_capacity(PIPE_CNT);
  for _ in 0..PIPE_CNT {
    let mut fd_li = [0 as RawFd; 2];
    // SAFETY: `fd_li` holds two writable descriptor slots and `pipe2` writes
    // exactly those two entries on success.
    let res = unsafe { libc::pipe2(fd_li.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    assert_eq!(res, 0, "pipe2 failed");
    // SAFETY: both descriptors are fresh and each is taken over by one owner.
    read_li.push(unsafe { OwnedFd::from_raw_fd(fd_li[0]) });
    // SAFETY: the second descriptor is fresh as well.
    write_li.push(unsafe { OwnedFd::from_raw_fd(fd_li[1]) });
    key_li.push(
      uring(&driver)
        .submit_poll_in(fd_li[0])
        .expect("poll submission failed"),
    );
  }
  let byte = [0u8; 1];
  for write in &write_li {
    // SAFETY: the write end stays open in `write_li` and `byte` is one
    // readable byte.
    let res = unsafe { libc::write(write.as_raw_fd(), byte.as_ptr().cast(), 1) };
    assert_eq!(res, 1, "pipe write failed");
  }
  let submitted = driver.flush_submit().expect("flush failed");
  assert_eq!(submitted, PIPE_CNT);
  for (res, _flag) in pump_until(&driver, &key_li) {
    assert_ne!(res & POLLIN, 0, "poll completion missed POLLIN: {res}");
  }
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[test]
fn idle_relative_timeout() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  assert!(
    uring(&driver).feat_flag() & FEAT_EXT_ARG != 0,
    "kernel lacks IORING_FEAT_EXT_ARG"
  );
  let start = Instant::now();
  let done = driver
    .submit_wait(Some(Duration::from_millis(25)))
    .expect("timed wait failed");
  let elapsed = start.elapsed();
  assert_eq!(done, 0, "idle ring harvested a completion");
  assert!(
    elapsed >= Duration::from_millis(15),
    "timed wait returned too early: {elapsed:?}"
  );
  assert!(
    elapsed < Duration::from_millis(500),
    "timed wait returned too late: {elapsed:?}"
  );
}

#[test]
fn idle_sub_millisecond_timeout() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  assert!(
    uring(&driver).feat_flag() & FEAT_EXT_ARG != 0,
    "kernel lacks IORING_FEAT_EXT_ARG"
  );
  let start = Instant::now();
  let done = driver
    .submit_wait(Some(Duration::from_micros(500)))
    .expect("sub-millisecond wait failed");
  let elapsed = start.elapsed();
  assert_eq!(done, 0, "idle ring harvested a completion");
  assert!(
    elapsed < Duration::from_millis(500),
    "sub-millisecond wait returned too late: {elapsed:?}"
  );
}

#[test]
fn max_timeout_still_submits() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  assert!(
    uring(&driver).feat_flag() & FEAT_EXT_ARG != 0,
    "kernel lacks IORING_FEAT_EXT_ARG"
  );
  let key = uring(&driver).submit_nop().expect("submit failed");
  let start = Instant::now();
  let done = driver
    .submit_wait(Some(Duration::MAX))
    .expect("max-timeout wait failed");
  let elapsed = start.elapsed();
  let (res, flag) = uring(&driver)
    .take_slot_res(key)
    .expect("NOP did not complete");
  assert_eq!(res, 0, "NOP completion carried an error: {res}");
  assert_eq!(flag, 0, "NOP completion carried a flag");
  assert_eq!(done, 1, "wait did not harvest the NOP completion");
  assert!(
    elapsed < Duration::from_millis(500),
    "max timeout wrapped into a negative value or waited too long: {elapsed:?}"
  );
}

#[test]
fn small_sq_cap_negotiates() {
  let Some(driver) = try_uring(DriverCfg::new().with_sq_cap(4)) else {
    return;
  };
  let key_li: Vec<SlotKey> = (0..4)
    .map(|_| uring(&driver).submit_nop().expect("submit failed"))
    .collect();
  let submitted = driver.flush_submit().expect("flush failed");
  assert_eq!(submitted, key_li.len());
  for (res, flag) in pump_until(&driver, &key_li) {
    assert_eq!(res, 0, "NOP completion carried an error");
    assert_eq!(flag, 0, "NOP completion carried a flag");
  }
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[test]
fn platform_driver_and_wake() {
  let (driver, wake) =
    LinuxPlatform::new_driver(&DriverCfg::new()).expect("platform driver failed");
  assert_eq!(driver.live_slot_cnt(), 0);
  wake.wake().expect("remote wake failed");
  driver.local_wake().wake().expect("local wake failed");
}
