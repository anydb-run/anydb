#![cfg(windows)]

//! Capability promise and effective value of the Windows `WinDriver`.
//!
//! The const [`IoDriver::CAP`] is what every layer above the driver reads, so
//! the assertions below pin it to the Cargo features that compile each trait
//! implementation and to the two runtime probes the backend exposes.

use std::io;

use hio_trait::{DriverCfg, IoDriver, PollMode, ReactorKind, SignalSet};
use hio_win::{WinDriver, low_power};

/// The private completion port is the only reactor this backend offers.
#[test]
fn cap_reports_iocp_reactor() {
  assert_eq!(<WinDriver as IoDriver>::CAP.reactor, ReactorKind::Iocp);
}

/// Every boolean capability follows the feature that compiles its layer.
#[test]
fn cap_matches_enabled_feature() {
  let cap = <WinDriver as IoDriver>::CAP;
  assert_eq!(cap.direct_io, cfg!(feature = "fs"), "direct_io");
  assert!(!cap.fixed_fd, "fixed_fd");
  assert!(!cap.fixed_buf, "fixed_buf");
  assert!(!cap.ktls, "ktls");
  assert_eq!(
    cap.send_file,
    cfg!(all(feature = "tcp", feature = "fs")),
    "send_file"
  );
  assert_eq!(cap.uds_pass, cfg!(feature = "uds"), "uds_pass");
  assert_eq!(cap.shm, cfg!(feature = "shm"), "shm");
  assert_eq!(cap.watch, cfg!(feature = "watch"), "watch");
  assert_eq!(cap.mount_watch, cfg!(feature = "watch"), "mount_watch");
  assert_eq!(cap.proc_spawn, cfg!(feature = "proc"), "proc_spawn");
  assert_eq!(cap.tty, cfg!(feature = "tty"), "tty");
  let want = if cfg!(feature = "signal") {
    SignalSet::SHUTDOWN
  } else {
    SignalSet::EMPTY
  };
  assert_eq!(cap.signal, want, "signal");
}

/// The driver inherits the const promise until a probe lowers it.
#[test]
fn driver_cap_equals_promise() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  assert_eq!(driver.cap(), <WinDriver as IoDriver>::CAP);
}

/// The driver reports the geometry and wait policy it can actually honour.
#[test]
fn effective_cfg_degrades_unsupported_poll() {
  let requested = DriverCfg::new()
    .with_poll_mode(PollMode::SqPoll { idle_us: 1_000 })
    .with_napi(true)
    .with_net_busy_poll_us(50);
  let (driver, _wake) = WinDriver::new(&requested).expect("create the Windows driver");
  let cfg = driver.cfg();
  assert_eq!(cfg.poll_mode, PollMode::Interrupt, "no submit-polling ring");
  assert!(!cfg.napi, "no NAPI registration");
  assert_eq!(cfg.net_busy_poll_us, 0, "no NAPI budget");
  assert!(cfg.sq_cap >= 1);
  assert!(cfg.cq_mult >= 1);

  let io_poll = DriverCfg::new().with_poll_mode(PollMode::IoPoll);
  let (driver, _wake) = WinDriver::new(&io_poll).expect("create the Windows driver");
  assert_eq!(
    driver.cfg().poll_mode,
    PollMode::Interrupt,
    "no I/O polling queue"
  );

  // A user-space busy-poll budget needs no kernel polling thread, so the driver
  // keeps it unless the machine is in a battery or battery-saver mode.
  let busy_poll = DriverCfg::new().with_poll_mode(PollMode::BusyPoll { us: 20 });
  let (driver, _wake) = WinDriver::new(&busy_poll).expect("create the Windows driver");
  let want = if low_power() {
    PollMode::Interrupt
  } else {
    PollMode::BusyPoll { us: 20 }
  };
  assert_eq!(
    driver.cfg().poll_mode,
    want,
    "busy poll follows the power state"
  );
}

/// A geometry no backend can honour is rejected before any kernel object.
#[test]
fn invalid_cfg_is_rejected() {
  let err = WinDriver::new(&DriverCfg::new().with_sq_cap(0))
    .err()
    .expect("a zero submission capacity must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "sq_cap");
  let err = WinDriver::new(&DriverCfg::new().with_cq_mult(0))
    .err()
    .expect("a zero completion multiplier must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "cq_mult");
}

/// `direct_io` is advertised exactly when the file layer reports support.
#[cfg(feature = "fs")]
#[test]
fn direct_io_matches_file_layer() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  assert!(driver.cap().direct_io, "the file layer supports direct I/O");
  assert_eq!(
    <WinDriver as IoDriver>::CAP.direct_io,
    driver.cap().direct_io
  );
}

/// The signal promise names exactly the kinds the console layer delivers.
#[cfg(feature = "signal")]
#[test]
fn signal_cap_matches_console_layer() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  assert_eq!(<WinDriver as IoDriver>::CAP.signal, driver.cap().signal);
}
