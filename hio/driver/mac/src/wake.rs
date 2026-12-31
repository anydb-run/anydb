#![cfg(target_os = "macos")]
#![expect(
  clippy::disallowed_types,
  reason = "the wake path shares one handle and one awake flag across threads"
)]

//! Cross-thread and cross-core wake handle for one macOS loop.
//!
//! macOS has no `eventfd`, so the wake path registers a single static
//! `EVFILT_USER` event on the descriptor the driver already polls and later
//! raises it with a `NOTE_TRIGGER` change. No extra pipe or descriptor is ever
//! created. The shared [`WakeGate`] keeps the common case free of syscalls
//! while the target loop is running, so only a sender that finds the loop
//! asleep reaches the kernel.

use std::{
  io,
  os::fd::{AsRawFd, OwnedFd, RawFd},
  ptr,
  sync::Arc,
};

use hio_posix::err::retry_eintr;
use hio_queue::WakeGate;
use hio_trait::{IoError, IoResult, RemoteWake};
use libc::{
  EBADF, EV_ADD, EV_CLEAR, EV_ERROR, EV_RECEIPT, EVFILT_USER, KEVENT_FLAG_ERROR_EVENTS,
  KEVENT_FLAG_IMMEDIATE, NOTE_TRIGGER, kevent64, kevent64_s,
};

use crate::kqueue::EMPTY_EVENT;

/// Identifier of the single static `EVFILT_USER` wake event.
pub(crate) const WAKE_IDENT: u64 = 0;

/// Builds one change or receipt on the shared wake event.
///
/// `udata` stays zero: dispatch keys off [`WAKE_IDENT`] alone, so no user data
/// convention exists for the wake event.
const fn user_event(flag: u16, fflag: u32) -> kevent64_s {
  kevent64_s {
    ident: WAKE_IDENT,
    filter: EVFILT_USER,
    flags: flag,
    fflags: fflag,
    data: 0,
    udata: 0,
    ext: [0, 0],
  }
}

/// State shared by every clone of one wake handle.
pub(crate) struct WakeInner {
  /// Closed latch and awake state consulted by the sender.
  gate: WakeGate,
  /// Descriptor the owning loop polls and the sender triggers.
  kq: OwnedFd,
}

/// Handle that interrupts one macOS loop from any thread or another core.
#[derive(Clone)]
pub struct MacWake {
  /// State shared across every clone.
  inner: Arc<WakeInner>,
}

impl MacWake {
  /// Registers the static user event on an already open `kqueue`.
  pub(crate) fn new(kq: OwnedFd) -> IoResult<Self> {
    let reg = user_event(EV_ADD | EV_CLEAR | EV_RECEIPT, 0);
    let mut receipt = EMPTY_EVENT;
    let kq_fd = kq.as_raw_fd();
    let res = retry_eintr(|| {
      // SAFETY: `kq_fd` is a live kqueue owned by `kq`; `reg` is the single
      // change pushed and `receipt` the single, distinct event slot written
      // back, so the two buffers never alias; and a null timeout with
      // `KEVENT_FLAG_IMMEDIATE` never blocks.
      unsafe {
        kevent64(
          kq_fd,
          &raw const reg,
          1,
          &raw mut receipt,
          1,
          KEVENT_FLAG_IMMEDIATE,
          ptr::null(),
        )
      }
    })?;
    // A receipt always comes back for an accepted change; anything else means
    // the event was not installed.
    if res != 1 || (receipt.flags & EV_ERROR) == 0 {
      return Err(IoError::from(io::ErrorKind::InvalidInput));
    }
    if receipt.data != 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(
        receipt.data as i32,
      )));
    }
    Ok(Self {
      inner: Arc::new(WakeInner {
        gate: WakeGate::new(),
        kq,
      }),
    })
  }

  /// Descriptor the owning loop polls.
  #[inline]
  pub(crate) fn kq_fd(&self) -> RawFd {
    self.inner.kq.as_raw_fd()
  }

  /// Marks the owning loop as gone so later wakes become no-ops.
  #[inline]
  pub(crate) fn close(&self) {
    self.inner.gate.close();
  }

  /// Marks the owning loop as running.
  #[inline]
  pub(crate) fn set_awake(&self) {
    self.inner.gate.set_awake();
  }

  /// Marks the owning loop idle and reports a racing notification.
  #[inline]
  pub(crate) fn reset_to_idle(&self) -> bool {
    self.inner.gate.reset_to_idle()
  }
}

impl RemoteWake for MacWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    if self.inner.gate.start_wake() {
      return Ok(());
    }
    let change = user_event(0, NOTE_TRIGGER);
    let mut err_ev = EMPTY_EVENT;
    let n = match retry_eintr(|| {
      // SAFETY: `change` is one initialized change entry and `err_ev` one
      // initialized event slot, so the two buffers never alias. A descriptor
      // closed or reused by a racing loop destroy only changes the errno the
      // call reports, never the pointer validity; and a null timeout with
      // `KEVENT_FLAG_IMMEDIATE` never blocks.
      unsafe {
        kevent64(
          self.kq_fd(),
          &raw const change,
          1,
          &raw mut err_ev,
          1,
          KEVENT_FLAG_IMMEDIATE | KEVENT_FLAG_ERROR_EVENTS,
          ptr::null(),
        )
      }
    }) {
      Ok(n) => n,
      Err(err) => {
        // The `closed` check and the trigger call are not one atomic step: a loop
        // destroyed in between closed its descriptor under us, and this sender
        // lost the race. Reporting the lost wake as a failure would misrepresent
        // a no-op.
        if err.raw_os_error() == Some(EBADF) {
          self.inner.gate.confirm_wake();
          return Ok(());
        }
        // The pending claim promised a wake that never happened, so it is
        // withdrawn: a retry has to reach the kernel again instead of waiting
        // on `PENDING`.
        self.inner.gate.withdraw_wake();
        return Err(err);
      }
    };
    // A rejected change is reported as an `EV_ERROR` event carrying the errno.
    if n > 0 && (err_ev.flags & EV_ERROR) != 0 && err_ev.data != 0 {
      self.inner.gate.withdraw_wake();
      return Err(IoError::from(io::Error::from_raw_os_error(
        err_ev.data as i32,
      )));
    }
    self.inner.gate.confirm_wake();
    Ok(())
  }
}
