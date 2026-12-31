//! Compact parked socket handle across Linux `io_uring` and `epoll` loops.

#[cfg(feature = "uring")]
use std::os::fd::OwnedFd;
use std::os::fd::{AsRawFd, RawFd};
#[cfg(all(feature = "uring", feature = "poll"))]
use std::os::fd::{FromRawFd, IntoRawFd};
#[cfg(all(feature = "uring", feature = "poll"))]
use std::{mem::forget, ptr::NonNull};

#[cfg(feature = "poll")]
use hio_epoll::EpollSock;
#[cfg(feature = "uring")]
use hio_trait::Domain;

/// Compact 16-byte parked handle combining `io_uring` `(fd, domain)` and `epoll` `EpollSock`
/// without heap allocation (`None` pointer tag selects `Uring`; `Some` holds `EpollSock` raw parts).
#[cfg(all(feature = "uring", feature = "poll"))]
#[derive(Clone, Copy)]
#[repr(C)]
struct UringParked {
  fd: RawFd,
  domain: Domain,
}

#[cfg(all(feature = "uring", feature = "poll"))]
#[repr(C)]
union LinuxParkedTail {
  uring: UringParked,
  owner: *const (),
}

/// Decoded variants consumed out of [`LinuxParked`].
#[cfg(all(feature = "uring", feature = "poll"))]
pub(super) enum LinuxParkedKind {
  Uring { fd: OwnedFd, domain: Domain },
  Poll(EpollSock),
}

/// A connection parked outside its main loop by the idle batch watch.
///
/// The completion backend stores a detached `(OwnedFd, Domain)`, while the
/// readiness backend keeps the whole socket handle so its readiness slot is
/// reused on resume. Packed into 16 bytes with zero heap allocation.
#[cfg(all(feature = "uring", feature = "poll"))]
#[repr(C)]
pub struct LinuxParked {
  ready: Option<NonNull<()>>,
  tail: LinuxParkedTail,
}

#[cfg(all(feature = "uring", feature = "poll"))]
impl LinuxParked {
  #[inline]
  pub(super) fn from_uring(fd: OwnedFd, domain: Domain) -> Self {
    Self {
      ready: None,
      tail: LinuxParkedTail {
        uring: UringParked {
          fd: fd.into_raw_fd(),
          domain,
        },
      },
    }
  }

  #[inline]
  pub(super) fn from_poll(sock: EpollSock) -> Self {
    let (ready, owner) = sock.into_raw_parts();
    Self {
      ready: Some(ready),
      tail: LinuxParkedTail { owner },
    }
  }

  #[inline]
  pub(super) fn into_kind(self) -> LinuxParkedKind {
    let kind = match self.ready {
      None => {
        // SAFETY: `ready == None` means `tail.uring` owns the descriptor.
        let UringParked { fd, domain } = unsafe { self.tail.uring };
        // SAFETY: `fd` came from `OwnedFd::into_raw_fd` and `forget(self)` suppresses `Drop`.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        LinuxParkedKind::Uring { fd, domain }
      }
      Some(ready) => {
        // SAFETY: `ready == Some` means `tail.owner` holds the matching raw pointer.
        let owner = unsafe { self.tail.owner };
        // SAFETY: both raw parts came from `EpollSock::into_raw_parts` and `forget(self)` suppresses `Drop`.
        LinuxParkedKind::Poll(unsafe { EpollSock::from_raw_parts(ready, owner) })
      }
    };
    forget(self);
    kind
  }
}

#[cfg(all(feature = "uring", feature = "poll"))]
impl Drop for LinuxParked {
  #[inline]
  fn drop(&mut self) {
    match self.ready {
      None => {
        // SAFETY: `ready == None` means `tail.uring` holds the sole descriptor ownership.
        let fd = unsafe { self.tail.uring.fd };
        // SAFETY: closes the owned descriptor on drop.
        drop(unsafe { OwnedFd::from_raw_fd(fd) });
      }
      Some(ready) => {
        // SAFETY: `ready == Some` means `tail.owner` holds the matching raw pointer.
        let owner = unsafe { self.tail.owner };
        // SAFETY: reconstructs `EpollSock` once to drop its registration cleanly.
        drop(unsafe { EpollSock::from_raw_parts(ready, owner) });
      }
    }
  }
}

#[cfg(all(feature = "uring", feature = "poll"))]
impl AsRawFd for LinuxParked {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    match self.ready {
      None => {
        // SAFETY: `ready == None` selects `tail.uring`.
        unsafe { self.tail.uring.fd }
      }
      Some(ready) => {
        // SAFETY: `ready` stays live until `LinuxParked` drops or unparks.
        unsafe { EpollSock::raw_fd_from_raw(ready) }
      }
    }
  }
}

/// A connection parked outside its main loop by the idle batch watch.
#[cfg(not(all(feature = "uring", feature = "poll")))]
pub enum LinuxParked {
  /// Descriptor detached from an `io_uring` loop.
  #[cfg(feature = "uring")]
  Uring {
    /// Descriptor detached from its loop.
    fd: OwnedFd,
    /// Address family the socket was opened with.
    domain: Domain,
  },
  /// Socket suspended from an `epoll` loop, keeping its readiness slot.
  #[cfg(feature = "poll")]
  Poll(EpollSock),
}

#[cfg(not(all(feature = "uring", feature = "poll")))]
impl LinuxParked {
  #[cfg(feature = "uring")]
  #[inline]
  pub(super) fn from_uring(fd: OwnedFd, domain: Domain) -> Self {
    Self::Uring { fd, domain }
  }

  #[cfg(feature = "poll")]
  #[inline]
  pub(super) fn from_poll(sock: EpollSock) -> Self {
    Self::Poll(sock)
  }
}

#[cfg(not(all(feature = "uring", feature = "poll")))]
impl AsRawFd for LinuxParked {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring { fd, .. } => fd.as_raw_fd(),
      #[cfg(feature = "poll")]
      Self::Poll(sock) => sock.raw_fd(),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<LinuxParked>() <= 16);
