//! Mount-table watch handle over the two Linux backends.

#[cfg(feature = "poll")]
use hio_epoll::EpollMountWatch;
#[cfg(feature = "uring")]
use hio_uring::UringMountWatch;

/// Open mount watch handle of one Linux backend.
pub enum LinuxMountWatchHandle {
  /// Watch opened by the `io_uring` loop.
  #[cfg(feature = "uring")]
  Uring(UringMountWatch),
  /// Watch opened by the `epoll` loop.
  #[cfg(feature = "poll")]
  Poll(EpollMountWatch),
}
