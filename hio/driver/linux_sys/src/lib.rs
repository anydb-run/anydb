//! Linux-only OS primitives shared by the `io_uring` and `epoll` backends.
//!
//! Every capability module is gated on `cfg(target_os = "linux")` and on the
//! feature that needs it, so a non-Linux target compiles this package to an
//! empty library that still satisfies the workspace manifest checks.

/// Implements `AsKtlsFd` for one socket handle over its descriptor accessors.
///
/// The three Linux backends expose the same kernel TLS contract, so the stream
/// check and the shared installer live here instead of being repeated per
/// handle. `$fd` and `$sty` name the handle's accessors returning `RawFd` and
/// `SockType`; they are called only inside the `ktls` build. Without `ktls` the
/// trait has no methods and the handle still needs its empty impl.
#[macro_export]
macro_rules! ktls_fd_impl {
  ($ty:ty, $fd:ident, $sty:ident) => {
    #[cfg(all(feature = "tcp", feature = "ktls"))]
    impl ::hio_trait::AsKtlsFd for $ty {
      #[inline]
      fn ktls_supported(&self) -> bool {
        $crate::ktls::probe_kernel_tls()
      }

      #[inline]
      fn ktls_raw_fd(&self) -> Option<::core::ffi::c_int> {
        if self.$sty() != ::hio_trait::SockType::Stream {
          return None;
        }
        let fd = self.$fd();
        (fd >= 0).then_some(fd)
      }

      #[inline]
      fn install_ktls(
        &self,
        tx: &::hio_trait::KtlsKey,
        rx: &::hio_trait::KtlsKey,
      ) -> ::hio_trait::IoResult<()> {
        $crate::ktls::install_ktls_stream(
          self.$fd(),
          self.$sty() == ::hio_trait::SockType::Stream,
          tx,
          rx,
        )
      }

      #[inline]
      fn ktls_consume_close_notify(&self) -> bool {
        self.$sty() == ::hio_trait::SockType::Stream
          && $crate::ktls::consume_ktls_close_notify(self.$fd())
      }
    }

    #[cfg(all(feature = "tcp", not(feature = "ktls")))]
    impl ::hio_trait::AsKtlsFd for $ty {}
  };
}

#[cfg(all(target_os = "linux", any(feature = "fs", feature = "proc")))]
mod dirent;
#[cfg(target_os = "linux")]
pub mod eventfd;
#[cfg(target_os = "linux")]
pub mod topo;

#[cfg(all(target_os = "linux", feature = "fs"))]
pub mod block;
#[cfg(all(target_os = "linux", feature = "fs"))]
pub mod fs_bulk;
#[cfg(all(target_os = "linux", feature = "ktls"))]
pub mod ktls;
#[cfg(all(target_os = "linux", feature = "watch"))]
pub mod mount;
#[cfg(all(target_os = "linux", feature = "proc"))]
pub mod proc;
#[cfg(all(target_os = "linux", feature = "shm"))]
pub mod shm;
#[cfg(all(target_os = "linux", feature = "signal"))]
pub mod signal;
#[cfg(all(target_os = "linux", any(feature = "fs", feature = "watch")))]
mod volume;
#[cfg(all(target_os = "linux", feature = "watch"))]
pub mod watch;
