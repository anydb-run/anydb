//! Unix-domain stream primitives on top of the shared readiness handle.
//!
//! A filesystem path is encoded once into [`SockAddrUn`] and reused by bind,
//! connect and the stale-entry probe. The encoder keeps the platform's address
//! layout, so the same readiness engine drives both backends.
//!
//! Every operation follows the stream shape: the non-blocking system call is
//! tried first, its cached readiness is cleared only after `EAGAIN`, and the
//! future parks on the loop. An incoming connection comes back as an
//! [`UnboundSock`], exactly like a remote stream accept.

use std::{future::Future, os::fd::AsRawFd, ptr};

#[cfg(target_os = "macos")]
use hio_posix::uds::tune_stream_buf;
use hio_posix::{
  err::retry_eintr,
  net::{accept_fd, connect_in_progress},
  uds::{SockAddrUn, bind_fd, open_unix, reclaim_stale},
};
use hio_trait::{BufResult, Domain, IoBuf, IoBufMut, IoResult, PathView, Shutdown, SockType};
use libc::{EADDRINUSE, SOCK_STREAM, connect};

use crate::{
  host::ReactorHost,
  net::{
    Sock, UnboundSock, finish_pending_connect, sock_adopt, sock_close, sock_target,
    stream_accept_fd, stream_listen, stream_recv, stream_send, stream_shutdown, wait_read,
  },
  ready::READ_KERNEL_MASK,
};

/// Creates and binds a listening handle at `path`.
pub fn uds_bind<H: ReactorHost>(driver: &H, path: PathView<'_>) -> IoResult<Sock<H>> {
  let sa = SockAddrUn::from_path(path.as_path())?;
  let fd = open_unix(SOCK_STREAM)?;
  match bind_fd(fd.as_raw_fd(), &sa) {
    Ok(()) => {}
    Err(err) if err.raw_os_error() == Some(EADDRINUSE) => {
      if !reclaim_stale(path.as_path(), &sa) {
        // A live listener or a foreign file keeps its path and its error.
        return Err(err);
      }
      bind_fd(fd.as_raw_fd(), &sa)?;
    }
    Err(err) => return Err(err),
  }
  sock_adopt(
    driver,
    UnboundSock::from_raw(fd, Domain::V4, SockType::Stream),
  )
}

/// Starts listening on a handle produced by [`uds_bind`].
pub fn uds_listen<H: ReactorHost>(driver: &H, sock: &Sock<H>, backlog: i32) -> IoResult<()> {
  stream_listen(driver, sock, backlog)
}

/// Waits for one incoming connection on `listener`.
pub async fn uds_accept_unbound<H: ReactorHost>(
  driver: &H,
  listener: &Sock<H>,
) -> IoResult<UnboundSock> {
  let (client_fd, ()) = stream_accept_fd(driver, listener, |fd| {
    // SAFETY: `fd` is a live listening descriptor, and a local accept needs
    // neither a peer address nor an address length.
    let res = unsafe { accept_fd(fd, ptr::null_mut(), ptr::null_mut()) };
    (res, ())
  })
  .await?;
  #[cfg(target_os = "macos")]
  tune_stream_buf(client_fd.as_raw_fd());
  Ok(UnboundSock::from_raw(
    client_fd,
    Domain::V4,
    SockType::Stream,
  ))
}

/// Connects to the local endpoint at `path`.
pub fn uds_connect<'a, 'b, H: ReactorHost>(
  driver: &'a H,
  path: PathView<'b>,
) -> impl Future<Output = IoResult<Sock<H>>> + use<'a, H> {
  // The path is encoded before the future is built, so `'b` never reaches the
  // returned value.
  let sa = SockAddrUn::from_path(path.as_path());
  async move {
    let sa = sa?;
    let fd = open_unix(SOCK_STREAM)?;
    let sock = sock_adopt(
      driver,
      UnboundSock::from_raw(fd, Domain::V4, SockType::Stream),
    )?;
    let raw_fd = sock_target(driver, &sock)?;
    match retry_eintr(|| {
      // SAFETY: `sa` owns the address bytes and reports their exact length,
      // and `raw_fd` is a live socket descriptor this loop owns.
      unsafe { connect(raw_fd, sa.as_ptr(), sa.addr_len()) }
    }) {
      Ok(_) => Ok(sock),
      Err(err) if connect_in_progress(&err) => {
        // The write side fires when the handshake ends, and `SO_ERROR` is the
        // only signal that separates success from a refusal.
        match finish_pending_connect(&sock, raw_fd).await {
          Ok(()) => Ok(sock),
          Err(err) => {
            let _ = sock_close(driver, sock);
            Err(err)
          }
        }
      }
      Err(err) => {
        // A refused or otherwise failed connect leaves no usable handle.
        let _ = sock_close(driver, sock);
        Err(err)
      }
    }
  }
}

/// Receives into `buf`, returning how many bytes arrived.
pub fn uds_recv<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  stream_recv(driver, sock, buf)
}

/// Sends `buf`.
pub fn uds_send<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  stream_send(driver, sock, buf, true)
}

/// Half-closes or fully closes `sock`.
pub fn uds_shutdown<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
  how: Shutdown,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  stream_shutdown(driver, sock, how)
}

/// Waits until `sock` is readable or reached end of stream.
pub fn uds_readable<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  let target = sock_target(driver, sock);
  async move {
    target?;
    wait_read(sock, READ_KERNEL_MASK).await?;
    Ok(())
  }
}

/// Implements [`hio_trait::UdsDriver`] for one readiness-backend driver.
///
/// Both readiness backends name only their public socket and unbound wrappers
/// differently, so one declarative expansion keeps the forwarded contract from
/// drifting between them.
#[macro_export]
macro_rules! uds_driver_impl {
  ($driver:ty, $sock:path, $unbound:path) => {
    impl ::hio_trait::UdsDriver for $driver {
      fn uds_bind(&self, path: ::hio_trait::PathView<'_>) -> ::hio_trait::IoResult<Self::Sock> {
        $crate::uds::uds_bind(self, path).map($sock)
      }

      fn uds_listen(&self, sock: &Self::Sock, backlog: i32) -> ::hio_trait::IoResult<()> {
        $crate::uds::uds_listen(self, &sock.0, backlog)
      }

      fn uds_accept_unbound<'a>(
        &'a self,
        listener: &'a Self::Sock,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<Self::UnboundSock>> + use<'a>
      {
        let accept = $crate::uds::uds_accept_unbound(self, &listener.0);
        async move { accept.await.map($unbound) }
      }

      fn uds_connect<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<Self::Sock>> + use<'a, 'b> {
        let connect = $crate::uds::uds_connect(self, path);
        async move { connect.await.map($sock) }
      }

      fn uds_recv<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a Self::Sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::uds::uds_recv(self, &sock.0, buf)
      }

      fn uds_send<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a Self::Sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::uds::uds_send(self, &sock.0, buf)
      }

      fn uds_shutdown<'a>(
        &'a self,
        sock: &'a Self::Sock,
        how: ::hio_trait::Shutdown,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::uds::uds_shutdown(self, &sock.0, how)
      }

      fn uds_readable<'a>(
        &'a self,
        sock: &'a Self::Sock,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::uds::uds_readable(self, &sock.0)
      }
    }
  };
}
