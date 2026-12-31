#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Inline `IORING_OP_LINK_TIMEOUT` deadline test.
//!
//! A poll guarded by a linked deadline is cancelled by the kernel when the
//! deadline expires first; the future reports [`ErrorKind::TimedOut`] instead
//! of leaking the `-ECANCELED` the kernel used to cancel the request.

#[path = "support/drive.rs"]
mod drive;

use std::{
  future::Future,
  os::fd::RawFd,
  pin::pin,
  task::{Context, Waker},
  thread,
  time::Duration,
};

use drive::block_on;
use hio_trait::{DriverCfg, ErrorKind, IoError, PollMode, RemoteWake, SetupTier};
use hio_uring::{UringDriver, op_code, teardown_leak_cnt};
use libc::{
  EIO, O_CLOEXEC, O_NONBLOCK, PR_SET_NO_NEW_PRIVS, PR_SET_SECCOMP, SECCOMP_MODE_FILTER,
  SECCOMP_RET_ALLOW, SECCOMP_RET_ERRNO, SYS_io_uring_enter, c_ulong, close, pipe2, prctl, write,
};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(2);

/// Deadline short enough to keep the test quick.
const DEADLINE: Duration = Duration::from_millis(20);

/// Opens one non-blocking pipe and returns both ends.
fn pipe() -> (RawFd, RawFd) {
  let mut fd_li: [RawFd; 2] = [0; 2];
  // SAFETY: `fd_li` addresses two writable integers and `pipe2` fills exactly
  // those two entries with fresh descriptors.
  let res = unsafe { pipe2(fd_li.as_mut_ptr(), O_CLOEXEC | O_NONBLOCK) };
  assert_eq!(res, 0, "pipe creation failed");
  (fd_li[0], fd_li[1])
}

#[test]
fn an_expired_deadline_reports_timed_out() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  assert!(
    driver.supports_op(op_code::OP_LINK_TIMEOUT),
    "kernel must support IORING_OP_LINK_TIMEOUT"
  );
  let (read_fd, write_fd) = pipe();

  let err = block_on(&driver, driver.poll_in_timeout(read_fd, DEADLINE))
    .expect_err("an idle pipe must time out");
  assert_eq!(
    err.kind(),
    ErrorKind::TimedOut,
    "expired link timeout must report TimedOut, got {err}"
  );

  // A readiness that arrives inside the deadline still resolves successfully.
  let byte = 0u8;
  // SAFETY: `write_fd` is the live write end of the pair and one byte is
  // readable from `write_fd`.
  let written = unsafe { write(write_fd, (&raw const byte).cast(), 1) };
  assert_eq!(written, 1, "pipe write failed");
  block_on(
    &driver,
    driver.poll_in_timeout(read_fd, Duration::from_secs(2)),
  )
  .expect("a readable descriptor resolves inside the deadline");
  assert!(
    driver.link_timeout_submit_cnt() >= 2,
    "both poll_in_timeout calls must submit IORING_OP_LINK_TIMEOUT SQEs"
  );
  assert!(
    driver.link_timeout_complete_cnt() >= 2,
    "both poll_in_timeout calls must reap IORING_OP_LINK_TIMEOUT CQEs"
  );

  // SAFETY: both descriptors were created by this test and are released once.
  unsafe {
    close(read_fd);
    close(write_fd);
  }
}

/// A standalone deadline re-armed through `timeout_update` keeps its tag and
/// expires at the new duration, after which the slot is released again.
///
/// The update allocates a second timespec entry that no request future owns, so
/// this also covers the driver abandoning that reservation: the entry has to be
/// released by its own completion instead of leaving a reserved slot behind.
#[test]
fn standalone_deadline_update_rearms_and_fires() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  assert!(
    driver.supports_op(op_code::OP_TIMEOUT),
    "kernel must support IORING_OP_TIMEOUT"
  );
  let mut cx = Context::from_waker(Waker::noop());
  // Arm a deadline far beyond the test bound, then move it inside it.
  let mut wait = pin!(driver.timeout_standalone(Duration::from_secs(60)));
  assert!(wait.as_mut().poll(&mut cx).is_pending(), "the wait arms");
  let tag = wait.tag().expect("an armed wait reports its tag");

  driver
    .timeout_update(tag, DEADLINE)
    .expect("the kernel accepts the update form");

  let err = block_on(&driver, wait.as_mut()).expect_err("an updated deadline must expire");
  assert_eq!(
    err.kind(),
    ErrorKind::TimedOut,
    "updated standalone deadline must report TimedOut, got {err}"
  );

  // A tag taken from a resolved wait names nothing, so removal is a no-op and
  // the released slot stays available for the next deadline.
  driver
    .timeout_remove(tag)
    .expect("removing a resolved deadline is a normal end");
  let err = block_on(&driver, driver.timeout_standalone(DEADLINE))
    .expect_err("an idle deadline must expire");
  assert_eq!(
    err.kind(),
    ErrorKind::TimedOut,
    "standalone deadline must report TimedOut, got {err}"
  );
}

/// A removal aimed at an armed wait ends that wait early instead of leaving the
/// kernel timer running to its full deadline.
///
/// The kernel matches the removal against the target entry's `user_data` carried
/// in `sqe->addr`; an entry aimed at the wrong field returns `-ENOENT` and the
/// wait keeps running, which this test's wall-clock bound turns into a failure.
#[test]
fn armed_standalone_deadline_removal_ends_the_wait_early() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  assert!(
    driver.supports_op(op_code::OP_TIMEOUT),
    "kernel must support IORING_OP_TIMEOUT"
  );
  let mut cx = Context::from_waker(Waker::noop());
  // Arm far beyond the operation bound, then remove it before it can fire.
  let mut wait = pin!(driver.timeout_standalone(Duration::from_secs(60)));
  assert!(wait.as_mut().poll(&mut cx).is_pending(), "the wait arms");
  let tag = wait.tag().expect("an armed wait reports its tag");

  driver
    .timeout_remove(tag)
    .expect("the kernel accepts the removal");

  // `-ECANCELED` maps to a normal end: the wait must resolve well inside the
  // `block_on` operation bound, not run to its sixty-second deadline.
  block_on(&driver, wait.as_mut()).expect("removed standalone wait resolves cleanly");

  // The removed slot must be reusable for a fresh deadline.
  let err = block_on(&driver, driver.timeout_standalone(DEADLINE))
    .expect_err("an idle deadline must expire");
  assert_eq!(
    err.kind(),
    ErrorKind::TimedOut,
    "standalone deadline must report TimedOut, got {err}"
  );
}

fn exercise_drop_with_pending_link_ts_and_live_wake(cfg: &DriverCfg) {
  let Ok((driver, wake)) = UringDriver::new(cfg) else {
    return;
  };
  let (read_fd, write_fd) = pipe();
  let mut cx = Context::from_waker(Waker::noop());

  // 1) Arm standalone timeout and re-arm via `timeout_update` (`TsState::Update`).
  // 2) Arm an inline linked timeout and drop its future (`TsState::Abandoned`)
  //    plus keep one armed future alive across `drop(driver)` (`TsState::Armed`).
  {
    let mut wait = pin!(driver.timeout_standalone(Duration::from_secs(60)));
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    let tag = wait.tag().expect("armed standalone wait reports tag");
    driver
      .timeout_update(tag, Duration::from_secs(30))
      .expect("timeout_update accepts entry");

    {
      let mut abandoned = pin!(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
      assert!(abandoned.as_mut().poll(&mut cx).is_pending());
    }
    let mut armed = pin!(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
    assert!(armed.as_mut().poll(&mut cx).is_pending());
  }

  // Drop `driver` while `wake` still holds `ring_fd` open past teardown,
  // ensuring pending `link_ts` / SQ entries either drain completely or leak cleanly
  // without kernel UAF.
  let leaks_before = teardown_leak_cnt();
  drop(driver);
  let _ = wake.wake();
  drop(wake);
  let _leaks_after = teardown_leak_cnt() - leaks_before;

  // SAFETY: pipe descriptors were opened by this test and are closed once.
  unsafe {
    close(read_fd);
    close(write_fd);
  }
}

#[test]
fn drop_driver_with_armed_and_updated_link_ts_keeps_kernel_memory_safe() {
  for tier in [SetupTier::Portable, SetupTier::Auto] {
    let cfg = DriverCfg::new().with_setup_tier(tier);
    exercise_drop_with_pending_link_ts_and_live_wake(&cfg);
  }
  let sqpoll = DriverCfg::new().with_poll_mode(PollMode::SqPoll { idle_us: 2_000 });
  exercise_drop_with_pending_link_ts_and_live_wake(&sqpoll);
}

#[test]
fn drop_driver_with_overflow_link_ts_update_and_wake_surviving_is_safe() {
  let cfg = DriverCfg::new().with_sq_cap(4);
  let (driver, wake) = UringDriver::new(&cfg).expect("small sq_cap driver");
  let (read_fd, write_fd) = pipe();
  let mut cx = Context::from_waker(Waker::noop());

  // Exceed preallocated `link_ts` slots to exercise boxed `extra_li` timespecs.
  {
    let mut waits = Vec::new();
    for _ in 0..8 {
      let mut wait = Box::pin(driver.timeout_standalone(Duration::from_secs(60)));
      assert!(wait.as_mut().poll(&mut cx).is_pending());
      let tag = wait.tag().expect("tag");
      let _ = driver.timeout_update(tag, Duration::from_secs(30));
      waits.push(wait);
    }
    let mut armed_poll = pin!(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
    assert!(armed_poll.as_mut().poll(&mut cx).is_pending());
  }

  drop(driver);
  let _ = wake.wake();
  drop(wake);

  // SAFETY: pipe descriptors were opened by this test and are closed once.
  unsafe {
    close(read_fd);
    close(write_fd);
  }
}

/// Classic BPF instruction for a thread-scoped seccomp filter.
#[repr(C)]
struct SockFilter {
  code: u16,
  jt: u8,
  jf: u8,
  k: u32,
}

/// Classic BPF program header passed to `PR_SET_SECCOMP`.
#[repr(C)]
struct SockFprog {
  len: u16,
  filter: *const SockFilter,
}

/// Installs a thread-local seccomp filter that fails `io_uring_enter` with
/// `EIO` so tests can exercise submit failures without affecting other threads.
fn install_io_uring_enter_eio_filter() -> bool {
  const BPF_LD: u16 = 0x00;
  const BPF_W: u16 = 0x00;
  const BPF_ABS: u16 = 0x20;
  const BPF_JMP: u16 = 0x05;
  const BPF_JEQ: u16 = 0x10;
  const BPF_K: u16 = 0x00;
  const BPF_RET: u16 = 0x06;

  let filter = [
    // Load `seccomp_data.nr` at offset 0.
    SockFilter {
      code: BPF_LD | BPF_W | BPF_ABS,
      jt: 0,
      jf: 0,
      k: 0,
    },
    // Match `SYS_io_uring_enter`.
    SockFilter {
      code: BPF_JMP | BPF_JEQ | BPF_K,
      jt: 0,
      jf: 1,
      k: SYS_io_uring_enter as u32,
    },
    // Return `-EIO` on `io_uring_enter`.
    SockFilter {
      code: BPF_RET | BPF_K,
      jt: 0,
      jf: 0,
      k: SECCOMP_RET_ERRNO | (EIO as u32),
    },
    // Allow every other syscall on this test thread.
    SockFilter {
      code: BPF_RET | BPF_K,
      jt: 0,
      jf: 0,
      k: SECCOMP_RET_ALLOW,
    },
  ];
  let prog = SockFprog {
    len: filter.len() as u16,
    filter: (&raw const filter).cast::<SockFilter>(),
  };

  // SAFETY: `PR_SET_NO_NEW_PRIVS` takes scalar arguments and only affects the
  // calling thread; `PR_SET_SECCOMP` receives a valid `SockFprog` whose filter
  // slice stays alive for the duration of the syscall.
  unsafe {
    if prctl(
      PR_SET_NO_NEW_PRIVS,
      1 as c_ulong,
      0 as c_ulong,
      0 as c_ulong,
      0 as c_ulong,
    ) != 0
    {
      return false;
    }
    prctl(
      PR_SET_SECCOMP,
      SECCOMP_MODE_FILTER as c_ulong,
      (&raw const prog).addr() as c_ulong,
      0 as c_ulong,
      0 as c_ulong,
    ) == 0
  }
}

fn update_timeout_with_sqpoll_retry(driver: &UringDriver, tag: u64, dur: Duration) {
  for _ in 0..32 {
    match driver.timeout_update(tag, dur) {
      Ok(()) => return,
      Err(err) if err.kind() == ErrorKind::WouldBlock => {
        thread::sleep(Duration::from_millis(1));
      }
      Err(err) => panic_unexpected_update_err(err),
    }
  }
  driver
    .timeout_update(tag, dur)
    .expect("timeout_update must succeed once SQPOLL drains");
}

fn panic_unexpected_update_err(err: IoError) {
  assert_eq!(err.kind(), ErrorKind::WouldBlock, "unexpected error: {err}");
}

fn exercise_simulated_submit_failure_before_drop(cfg: &DriverCfg) {
  let cfg = *cfg;
  let is_sqpoll = cfg.poll_mode.is_sq_poll();
  thread::scope(|scope| {
    let handle = scope.spawn(move || {
      let Ok((driver, wake)) = UringDriver::new(&cfg) else {
        return;
      };
      let (read_fd, write_fd) = pipe();
      let mut cx = Context::from_waker(Waker::noop());

      // Arm standalone waits and pre-populate boxed overflow `link_ts` slots
      // (`Update`) plus abandoned and live linked-timeout polls (`Armed`).
      let seccomp_ok = {
        let mut waits = Vec::new();
        for _ in 0..6 {
          let mut armed_wait = None;
          for _ in 0..64 {
            let mut candidate = Box::pin(driver.timeout_standalone(Duration::from_secs(60)));
            if candidate.as_mut().poll(&mut cx).is_pending() {
              armed_wait = Some(candidate);
              break;
            }
            thread::sleep(Duration::from_millis(1));
          }
          let wait = armed_wait.expect("standalone wait must arm after ring space drains");
          let tag = wait.tag().expect("armed standalone wait reports tag");
          update_timeout_with_sqpoll_retry(&driver, tag, Duration::from_secs(30));
          waits.push(wait);
        }
        let tag = waits[0].tag().expect("armed standalone wait reports tag");
        for _ in 0..64 {
          let mut abandoned = pin!(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
          if abandoned.as_mut().poll(&mut cx).is_pending() {
            break;
          }
          thread::sleep(Duration::from_millis(1));
        }
        let mut armed_poll = None;
        for _ in 0..64 {
          let mut candidate = Box::pin(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
          if candidate.as_mut().poll(&mut cx).is_pending() {
            armed_poll = Some(candidate);
            break;
          }
          thread::sleep(Duration::from_millis(1));
        }
        let _armed = armed_poll.expect("poll_in_timeout must arm after ring space drains");

        let installed = install_io_uring_enter_eio_filter();
        if installed {
          let update_res = driver.timeout_update(tag, DEADLINE);
          if !is_sqpoll {
            let err = update_res
              .expect_err("simulated io_uring_enter failure must surface from timeout_update");
            assert_eq!(err.raw_os_error(), Some(EIO));
          } else if let Err(err) = update_res {
            assert_eq!(err.raw_os_error(), Some(EIO));
          }
        }
        installed
      };

      // Teardown must retain `link_ts` (and `slab`) instead of freeing under
      // unconsumed SQEs or live `Armed`/`Abandoned`/`Update` entries.
      let leaks_before = teardown_leak_cnt();
      drop(driver);
      if seccomp_ok && !is_sqpoll {
        assert!(
          teardown_leak_cnt() > leaks_before,
          "submit failure during drop with live link_ts/SQ must leak rather than UAF"
        );
      }

      let _ = wake.wake();
      drop(wake);

      // SAFETY: pipe descriptors were opened by this thread and are closed once.
      unsafe {
        close(read_fd);
        close(write_fd);
      }
    });
    handle.join().expect("submit failure test thread panicked");
  });
}

#[test]
fn drop_driver_after_simulated_submit_failure_retains_link_ts() {
  for cfg in [
    DriverCfg::new().with_sq_cap(4),
    DriverCfg::new()
      .with_sq_cap(4)
      .with_poll_mode(PollMode::SqPoll { idle_us: 2_000 }),
  ] {
    exercise_simulated_submit_failure_before_drop(&cfg);
  }
}

#[test]
fn drop_sqpoll_driver_concurrent_with_wake_keeps_link_ts_safe() {
  let sqpoll = DriverCfg::new()
    .with_sq_cap(4)
    .with_poll_mode(PollMode::SqPoll { idle_us: 1_000 });
  if UringDriver::new(&sqpoll).is_err() {
    return;
  }

  for _ in 0..8 {
    let (driver, wake) = UringDriver::new(&sqpoll).expect("SQPOLL ring");
    let (read_fd, write_fd) = pipe();
    let mut cx = Context::from_waker(Waker::noop());

    {
      let mut waits = Vec::new();
      for _ in 0..6 {
        let mut armed_wait = None;
        for _ in 0..64 {
          let mut candidate = Box::pin(driver.timeout_standalone(Duration::from_secs(60)));
          if candidate.as_mut().poll(&mut cx).is_pending() {
            armed_wait = Some(candidate);
            break;
          }
          thread::sleep(Duration::from_millis(1));
        }
        let wait = armed_wait.expect("standalone wait must arm after ring space drains");
        let tag = wait.tag().expect("tag");
        update_timeout_with_sqpoll_retry(&driver, tag, Duration::from_secs(30));
        waits.push(wait);
      }
      for _ in 0..64 {
        let mut abandoned = pin!(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
        if abandoned.as_mut().poll(&mut cx).is_pending() {
          break;
        }
        thread::sleep(Duration::from_millis(1));
      }
      let mut armed_poll = None;
      for _ in 0..64 {
        let mut candidate = Box::pin(driver.poll_in_timeout(read_fd, Duration::from_secs(60)));
        if candidate.as_mut().poll(&mut cx).is_pending() {
          armed_poll = Some(candidate);
          break;
        }
        thread::sleep(Duration::from_millis(1));
      }
      let _armed = armed_poll.expect("poll_in_timeout must arm after ring space drains");
    }

    thread::scope(|scope| {
      let waker_thread = scope.spawn(move || {
        let _ = wake.wake();
        thread::sleep(Duration::from_millis(1));
        let _ = wake.wake();
        drop(wake);
      });
      drop(driver);
      waker_thread.join().expect("wake thread panicked");
    });

    // SAFETY: pipe descriptors were opened by this test and are closed once.
    unsafe {
      close(read_fd);
      close(write_fd);
    }
  }
}
