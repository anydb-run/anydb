//! One readiness retry loop shared by every socket operation.
//!
//! Every stream, datagram and descriptor-passing path runs the same policy: an
//! attempt runs directly while the socket still caches a ready bit, `EINTR`
//! retries the call in place, and only `EAGAIN` clears the cached bits of its
//! side and parks on the handle until the kernel reports that side again.
//! Keeping the loop here leaves each operation stating only its system call and
//! how it reads the result.

use hio_posix::err::{interrupted, last_os_err, would_block};
use hio_trait::{IoError, IoResult};

use crate::{
  host::ReactorHost,
  net::{Sock, wait_read, wait_write},
  ready::{READ_MASK, SockReady},
};

/// Side of the cached readiness an operation waits on.
#[derive(Clone, Copy)]
pub(crate) enum Side {
  /// Readable side; a plain read also accepts the optimistic adoption bit.
  Read,
  /// Writable side; the loop arms its interest while a writer waits.
  Write,
}

/// Outcome of one attempt inside [`ready_op`].
pub(crate) enum Attempt<T> {
  /// The call completed, carrying what the caller reads from it.
  Done(T),
  /// `EINTR`: the call consumed nothing, so it runs again at once.
  Again,
  /// `EAGAIN`: the socket drained; clear this side and park.
  Blocked,
  /// Any other failure is terminal.
  Fail(IoError),
}

impl<T> Attempt<T> {
  /// Classifies the failure of one attempt.
  #[inline]
  fn from_err(err: IoError) -> Self {
    if interrupted(&err) {
      Self::Again
    } else if would_block(&err) {
      Self::Blocked
    } else {
      Self::Fail(err)
    }
  }
}

impl Attempt<usize> {
  /// Classifies the raw result of one non-blocking system call.
  #[inline]
  pub(crate) fn raw(rc: isize) -> Self {
    if rc >= 0 {
      return Self::Done(rc as usize);
    }
    Self::from_err(last_os_err())
  }
}

#[cfg(feature = "udp")]
impl<T> Attempt<T> {
  /// Classifies one raw-helper result, where `None` is strictly `WouldBlock`.
  #[inline]
  pub(crate) fn opt(res: Option<IoResult<T>>) -> Self {
    match res {
      Some(Ok(val)) => Self::Done(val),
      Some(Err(err)) => Self::from_err(err),
      None => Self::Blocked,
    }
  }
}

impl Side {
  /// Bits that let an attempt run without parking.
  #[inline]
  fn mask<H: ReactorHost>(self) -> u8 {
    match self {
      Self::Read => READ_MASK,
      Self::Write => H::WRITE_MASK,
    }
  }

  /// Parks until the kernel reports this side.
  async fn wait<H: ReactorHost>(self, sock: &Sock<H>) -> IoResult<u8> {
    match self {
      Self::Read => wait_read(sock, READ_MASK).await,
      Self::Write => wait_write(sock).await,
    }
  }

  /// Drops the stale bits a failed attempt proved wrong for this side.
  #[inline]
  fn park<H: ReactorHost>(self, ready: &SockReady) {
    match self {
      Self::Read => ready.note_eagain(H::CLEAR_READ),
      Self::Write => ready.clear(H::CLEAR_WRITE),
    }
  }
}

/// Runs `op` under the cached readiness of `sock` until it completes.
///
/// The first attempt reaches the kernel directly whenever the socket still
/// carries a ready bit for `side`, which is why a freshly adopted socket pays no
/// wait on its first read or write. A blocked attempt drops those bits and
/// parks on the handle, and the next attempt runs only after the kernel reports
/// the side again. `op` must make one non-blocking attempt and report what it
/// saw through [`Attempt`]; a helper may retry inside one attempt, as a
/// coalesced send does when it falls back to per-datagram calls.
pub(crate) async fn ready_op<H: ReactorHost, T>(
  sock: &Sock<H>,
  side: Side,
  mut op: impl FnMut() -> Attempt<T>,
) -> IoResult<T> {
  let ready = sock.ready();
  loop {
    if !ready.has(side.mask::<H>())
      && let Err(err) = side.wait(sock).await
    {
      return Err(err);
    }
    // `EINTR` consumed nothing, so the call is retried before the readiness is
    // consulted again.
    loop {
      match op() {
        Attempt::Again => {}
        Attempt::Done(val) => return Ok(val),
        Attempt::Blocked => {
          side.park::<H>(ready);
          break;
        }
        Attempt::Fail(err) => return Err(err),
      }
    }
  }
}
