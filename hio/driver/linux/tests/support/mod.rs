//! Driver fixtures for the Linux integration tests.

pub mod fd;
#[cfg(feature = "fs")]
pub mod file;
#[cfg(feature = "net")]
pub mod socket;

#[cfg(any(feature = "fs", feature = "watch"))]
use std::path::Path;
use std::{
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxPlatform, LinuxWake};
#[cfg(any(feature = "fs", feature = "watch"))]
use hio_trait::PathView;
use hio_trait::{DriverCfg, ErrorKind, IoDriver, IoError, Platform};
#[cfg(feature = "uring")]
use hio_uring::UringDriver;

/// Wall-clock bound of one asynchronous operation.
pub const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest wait between polls.
pub const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Creates a driver with the requested geometry.
pub fn new_driver(cfg: DriverCfg) -> Rc<LinuxDriver> {
  LinuxPlatform::new_driver(&cfg)
    .expect("driver creation failed")
    .0
}

/// Creates the default driver.
pub fn default_driver() -> Rc<LinuxDriver> {
  new_driver(DriverCfg::new())
}

/// Requests a specific backend without consulting the automatic selector.
pub fn try_driver(backend: LinuxBackend) -> Option<Rc<LinuxDriver>> {
  try_driver_with_wake(backend, DriverCfg::new()).map(|(driver, _)| driver)
}

/// Requests a ring when the test exercises completion-only state.
#[cfg(feature = "uring")]
pub fn try_uring(cfg: DriverCfg) -> Option<Rc<LinuxDriver>> {
  try_driver_with_wake(LinuxBackend::IoUring, cfg).map(|(driver, _)| driver)
}

/// Keeps the wake handle for cross-thread tests and skips unsupported hosts.
#[expect(
  clippy::disallowed_macros,
  reason = "report unavailable kernel features on stderr"
)]
pub fn try_driver_with_wake(
  backend: LinuxBackend,
  cfg: DriverCfg,
) -> Option<(Rc<LinuxDriver>, LinuxWake)> {
  match LinuxDriver::with_backend(&cfg, backend) {
    Ok(pair) => Some(pair),
    Err(err) if backend_unavailable(&err) => {
      eprintln!("skipping {backend:?}: {err}");
      None
    }
    Err(err) => panic!("{backend:?} driver creation failed: {err}"),
  }
}

/// Whether the failure means this host cannot run the backend at all.
fn backend_unavailable(err: &IoError) -> bool {
  matches!(
    err.kind(),
    ErrorKind::Unsupported | ErrorKind::PermissionDenied
  ) || matches!(
    err.raw_os_error(),
    Some(libc::ENOSYS | libc::EPERM | libc::EACCES | libc::ENOMEM)
  )
}

/// Returns the completion loop for tests that inspect ring state.
#[cfg(feature = "uring")]
pub fn uring(driver: &LinuxDriver) -> &UringDriver {
  driver.as_uring().expect("the io_uring backend")
}

/// Polls with the standard driver deadline.
pub fn block_on<F: Future>(driver: &LinuxDriver, fut: F) -> F::Output {
  block_on_with(driver, fut, OP_TIMEOUT, WAIT_SLICE)
}

/// Polls until completion with the operation's deadline and wait slice.
pub fn block_on_with<F: Future>(
  driver: &LinuxDriver,
  fut: F,
  timeout: Duration,
  slice: Duration,
) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let deadline = Instant::now() + timeout;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "operation did not complete");
    driver.submit_wait(Some(slice)).expect("wait failed");
  }
}

/// A canceled ring operation releases its slot. Epoll keeps a slot per open socket.
#[cfg(feature = "net")]
pub fn check_cancel(driver: &LinuxDriver, socket_cnt: usize) {
  if driver.backend() == LinuxBackend::Epoll {
    assert_eq!(
      driver.live_slot_cnt(),
      socket_cnt,
      "unexpected registered socket count"
    );
  } else {
    pump_until_idle(driver);
    assert_eq!(
      driver.live_slot_cnt(),
      0,
      "canceled operation kept its slot"
    );
  }
}

/// Waits until every slot is released after canceled or orphaned operations.
#[cfg(any(feature = "uring", feature = "net"))]
pub fn pump_until_idle(driver: &LinuxDriver) {
  let deadline = Instant::now() + OP_TIMEOUT;
  while driver.live_slot_cnt() > 0 {
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
    assert!(
      Instant::now() < deadline,
      "orphaned operation never completed"
    );
  }
}

/// Borrows the path for the duration of a driver call.
#[cfg(any(feature = "fs", feature = "watch"))]
pub fn view(path: &Path) -> PathView<'_> {
  PathView::from(path)
}
