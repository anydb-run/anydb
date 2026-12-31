#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Capability contract of the dual-backend Linux runtime.
//!
//! [`LinuxDriver::CAP`] names the backend the build prefers, while
//! [`IoDriver::cap`] always reports the loop the driver actually runs, so both
//! the completion loop and the readiness loop are checked side by side.

pub mod support;

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_trait::{IoDriver, ReactorKind};
// The signal engines of both backends advertise the same POSIX set, so the
// import and the helper below follow the widest gate of the two callers.
#[cfg(any(feature = "poll", feature = "signal"))]
use hio_trait::{SignalKind, SignalSet};
#[cfg(all(feature = "uring", feature = "fs"))]
use hio_uring::op_code;
use support::try_driver;
#[cfg(all(feature = "uring", any(feature = "fs", feature = "net")))]
use support::uring;

/// Signals a POSIX host can deliver, as advertised by every signal engine.
#[cfg(any(feature = "poll", feature = "signal"))]
fn posix_signal() -> SignalSet {
  SignalSet::ALL
    .without(SignalKind::Close)
    .without(SignalKind::Logoff)
}

#[test]
fn const_cap_names_the_preferred_backend() {
  #[cfg(feature = "uring")]
  assert_eq!(LinuxDriver::CAP.reactor, ReactorKind::IoUring);
  #[cfg(all(not(feature = "uring"), feature = "poll"))]
  assert_eq!(LinuxDriver::CAP.reactor, ReactorKind::Epoll);
}

#[cfg(feature = "poll")]
#[test]
fn poll_cap_matches_the_readiness_backend() {
  let Some(driver) = try_driver(LinuxBackend::Epoll) else {
    return;
  };
  let cap = driver.cap();
  assert_eq!(cap.reactor, ReactorKind::Epoll);
  assert_eq!(cap.direct_io, cfg!(feature = "fs"));
  assert_eq!(cap.send_file, cfg!(all(feature = "fs", feature = "tcp")));
  assert_eq!(cap.uds_pass, cfg!(feature = "uds"));
  assert_eq!(cap.shm, cfg!(feature = "shm"));
  assert_eq!(cap.watch, cfg!(feature = "watch"));
  assert_eq!(cap.mount_watch, cfg!(feature = "watch"));
  assert_eq!(cap.proc_spawn, cfg!(feature = "proc"));
  assert_eq!(cap.tty, cfg!(feature = "tty"));

  assert!(
    !cap.fixed_fd,
    "a readiness loop registers no descriptor slot"
  );
  assert!(!cap.fixed_buf, "a readiness loop registers no fixed buffer");
  // The readiness loop carries no kernel TLS layer itself, but the portable
  // socket handle provides it for both backends.
  assert_eq!(
    cap.ktls,
    cfg!(all(feature = "tcp", feature = "ktls")),
    "the kernel TLS promise must follow the portable socket handle"
  );

  let signal = if cfg!(feature = "signal") {
    posix_signal()
  } else {
    SignalSet::EMPTY
  };
  assert_eq!(cap.signal, signal);
}

#[cfg(feature = "uring")]
#[test]
fn uring_cap_reflects_the_ring_probe() {
  let Some(driver) = try_driver(LinuxBackend::IoUring) else {
    return;
  };
  let cap = driver.cap();
  assert_eq!(cap.reactor, ReactorKind::IoUring);

  // Unbuffered opens follow the compiled file layer, not a ring probe.
  #[cfg(feature = "fs")]
  assert!(cap.direct_io, "the file layer promises unbuffered opens");
  #[cfg(feature = "fs")]
  assert_eq!(
    cap.fixed_buf,
    uring(&driver).supports_op(op_code::OP_READ_FIXED)
      && uring(&driver).supports_op(op_code::OP_WRITE_FIXED),
    "the fixed-buffer promise must follow the fixed opcodes"
  );
  #[cfg(all(feature = "fs", feature = "tcp"))]
  assert_eq!(
    cap.send_file,
    uring(&driver).supports_op(op_code::OP_SPLICE),
    "the file-to-socket promise must follow the splice opcode"
  );
  #[cfg(feature = "signal")]
  assert_eq!(cap.signal, posix_signal());

  // The fixed-descriptor table is registered at runtime, so a host that
  // rejects the registration must not keep the promise.
  #[cfg(feature = "net")]
  assert_eq!(
    cap.fixed_fd,
    uring(&driver).fixed_fd_active(),
    "the fixed-descriptor promise must follow the registered table"
  );
  #[cfg(not(feature = "net"))]
  assert!(!cap.fixed_fd);

  // The remaining entries are compile-time promises with no runtime probe.
  assert_eq!(cap.ktls, cfg!(all(feature = "tcp", feature = "ktls")));
  assert_eq!(cap.uds_pass, cfg!(feature = "uds"));
  assert_eq!(cap.shm, cfg!(feature = "shm"));
  assert_eq!(cap.watch, cfg!(feature = "watch"));
  assert_eq!(cap.mount_watch, cfg!(feature = "watch"));
  assert_eq!(cap.proc_spawn, cfg!(feature = "proc"));
  assert_eq!(cap.tty, cfg!(feature = "tty"));
}
