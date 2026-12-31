#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Capability contract of the `io_uring` completion backend.
//!
//! [`UringDriver::CAP`] is the compile-time promise of the crate, while
//! [`IoDriver::cap`] reports what the ring probe actually accepts. Every
//! feature-gated entry is checked against the cargo feature that enables it, so
//! a new module cannot advertise a capability its build does not carry.

#[cfg(feature = "signal")]
use hio_trait::SignalKind;
use hio_trait::{DriverCfg, IoDriver, PollMode, ReactorKind, SignalSet};
use hio_uring::UringDriver;
#[cfg(feature = "fs")]
use hio_uring::op_code;

/// Signals a POSIX host can deliver, as advertised by the signal engine.
#[cfg(feature = "signal")]
fn posix_signal() -> SignalSet {
  SignalSet::ALL
    .without(SignalKind::Close)
    .without(SignalKind::Logoff)
}

#[test]
fn cap_names_the_completion_backend() {
  assert_eq!(UringDriver::CAP.reactor, ReactorKind::IoUring);
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  assert_eq!(driver.cap().reactor, ReactorKind::IoUring);
}

#[test]
fn cap_matches_the_compiled_feature_set() {
  let cap = UringDriver::CAP;
  assert_eq!(cap.reactor, ReactorKind::IoUring);

  // Every optional layer is promised exactly when its cargo feature is on.
  assert_eq!(cap.direct_io, cfg!(feature = "fs"));
  assert_eq!(cap.fixed_fd, cfg!(any(feature = "net", feature = "fs")));
  assert_eq!(cap.fixed_buf, cfg!(feature = "fs"));
  assert_eq!(cap.ktls, cfg!(all(feature = "tcp", feature = "ktls")));
  assert_eq!(cap.send_file, cfg!(all(feature = "fs", feature = "tcp")));
  assert_eq!(cap.uds_pass, cfg!(feature = "uds"));
  assert_eq!(cap.shm, cfg!(feature = "shm"));
  assert_eq!(cap.watch, cfg!(feature = "watch"));
  assert_eq!(cap.mount_watch, cfg!(feature = "watch"));
  assert_eq!(cap.proc_spawn, cfg!(feature = "proc"));
  assert_eq!(cap.tty, cfg!(feature = "tty"));
  // Polled modes are optional setup requests; the compile-time value names
  // what the backend can attempt and the effective value follows the ring.
  assert!(cap.sqpoll, "the completion backend can request SQPOLL");
  assert_eq!(cap.iopoll, cfg!(feature = "fs"));
  assert_eq!(cap.napi, cfg!(feature = "net"));

  #[cfg(feature = "signal")]
  let expected_signal = posix_signal();
  #[cfg(not(feature = "signal"))]
  let expected_signal = SignalSet::EMPTY;
  assert_eq!(cap.signal, expected_signal);
}

#[test]
fn cap_equals_the_effective_capability() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let cap = driver.cap();
  assert_eq!(cap.reactor, ReactorKind::IoUring);

  // Unbuffered opens follow the compiled file layer, not a ring probe.
  assert_eq!(cap.direct_io, UringDriver::CAP.direct_io);
  // Probed entries follow the kernel operation table instead of the build.
  #[cfg(feature = "fs")]
  assert_eq!(
    cap.fixed_buf,
    driver.supports_op(op_code::OP_READ_FIXED) && driver.supports_op(op_code::OP_WRITE_FIXED),
    "the fixed-buffer promise must follow the fixed opcodes"
  );
  #[cfg(not(feature = "fs"))]
  assert_eq!(cap.fixed_buf, UringDriver::CAP.fixed_buf);
  #[cfg(all(feature = "fs", feature = "tcp"))]
  assert_eq!(
    cap.send_file,
    driver.supports_op(op_code::OP_SPLICE),
    "the file-to-socket promise must follow the splice opcode"
  );
  #[cfg(not(all(feature = "fs", feature = "tcp")))]
  assert_eq!(cap.send_file, UringDriver::CAP.send_file);
  assert_eq!(cap.signal, UringDriver::CAP.signal);

  // The fixed-descriptor table is registered at runtime, so a host that
  // rejects the registration does not keep the compile-time promise.
  #[cfg(any(feature = "net", feature = "fs"))]
  assert_eq!(
    cap.fixed_fd,
    driver.fixed_fd_active(),
    "the fixed-descriptor promise must follow the registered table"
  );
  #[cfg(not(any(feature = "net", feature = "fs")))]
  assert_eq!(cap.fixed_fd, UringDriver::CAP.fixed_fd);

  // The remaining entries are compile-time promises with no runtime probe.
  assert_eq!(cap.ktls, UringDriver::CAP.ktls);
  assert_eq!(cap.uds_pass, UringDriver::CAP.uds_pass);
  assert_eq!(cap.shm, UringDriver::CAP.shm);
  assert_eq!(cap.watch, UringDriver::CAP.watch);
  assert_eq!(cap.mount_watch, UringDriver::CAP.mount_watch);
  assert_eq!(cap.proc_spawn, UringDriver::CAP.proc_spawn);
  assert_eq!(cap.tty, UringDriver::CAP.tty);

  // The polled capabilities follow the setup flags and the live NAPI
  // registration instead of the compile-time promise.
  let cfg = driver.cfg();
  assert_eq!(cap.sqpoll, cfg.poll_mode.is_sq_poll());
  assert_eq!(cap.iopoll, matches!(cfg.poll_mode, PollMode::IoPoll));
  assert_eq!(cap.napi, cfg.napi);
}
