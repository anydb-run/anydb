//! Borrowed and owned halves of a [`TcpStream`].
//!
//! [`TcpStream::split`] hands out two views that borrow the stream, so
//! splitting allocates nothing and costs no reference count. [`TcpStream::into_split`]
//! hands out two values that each own a share of the handle, which lets two
//! tasks read and write at the same time without a lock or an atomic: the last
//! half dropped closes the descriptor through [`SockDropGuard`].
//!
//! The shared half views of `hio_net` carry the driver and the handle, so this
//! module only adds the receive window and the TCP send path.
//!
//! A read half never holds its receive window across an `.await`, so a
//! cancelled read cannot leave the cell locked. One read and one write may be
//! outstanding at a time: the shared-reference implementations exist so one
//! task can read while another writes, not so two tasks can park on the same
//! direction, because the readiness layer keeps a single waiter per direction.
//!
//! [`AsyncWriteRent::write`] on every half selects zero copy for payloads of
//! at least `SEND_ZC_THRESHOLD` bytes and the plain send path below it.

use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use hio_net::{NetCore, stream_halves};
use hio_trait::{
  AsDriverSock, AsKtlsFd, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncWriteRent,
  AsyncWriteRentVec, BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, KtlsKey,
  Shutdown, TcpDriver,
};

use crate::stream::{
  RxSlot, TcpStream, consume_pending, drain_pending, fill_window, local_addr_of, peer_addr_of,
  pending_vec_err, recv_managed_of, send_adaptive, shutdown_of, window_pending,
};

/// Emits the address lookups shared by the four TCP halves.
///
/// Every half reaches the registered handle through the same `half` field, so
/// the two lookups are written once instead of four times.
macro_rules! tcp_addr {
  ($($ty:ty),+ $(,)?) => {
    $(
      impl<D: TcpDriver> $ty {
        /// Local address of the connection.
        ///
        /// # Errors
        ///
        /// Reports a failed lookup.
        #[inline]
        pub fn local_addr(&self) -> IoResult<SocketAddr> {
          local_addr_of(self.half.core(), self.half.sock())
        }

        /// Peer address of the connection.
        ///
        /// # Errors
        ///
        /// Reports a failed lookup.
        #[inline]
        pub fn peer_addr(&self) -> IoResult<SocketAddr> {
          peer_addr_of(self.half.core(), self.half.sock())
        }
      }
    )+
  };
}

/// Emits the managed receive shared by the two TCP read halves.
macro_rules! tcp_recv_managed {
  ($($ty:ty),+ $(,)?) => {
    $(
      impl<D: TcpDriver> $ty {
        /// Receives one managed block rented from the core pool.
        ///
        /// # Errors
        ///
        /// Reports an exhausted pool or a failed receive.
        ///
        /// A window left pending by [`AsyncReadManaged::fill_buf`] is not
        /// consulted here, so drain it before mixing the two receive styles.
        pub async fn recv_managed(&self) -> IoResult<D::ManagedBuf> {
          recv_managed_of(self.half.core(), self.half.sock()).await
        }
      }
    )+
  };
}

/// Emits the shut-down path shared by the two TCP write halves.
macro_rules! tcp_shutdown {
  ($($ty:ty),+ $(,)?) => {
    $(
      impl<D: TcpDriver> $ty {
        /// Half-closes or fully closes the connection.
        ///
        /// # Errors
        ///
        /// Reports a failed shut-down call.
        pub async fn shutdown(&self, how: Shutdown) -> IoResult<()> {
          let half = &self.half;
          shutdown_of(half.core(), half.sock(), how).await
        }
      }
    )+
  };
}

/// Abstraction over `&mut RxSlot<D>` (borrowed [`ReadHalf`]) and
/// `&RefCell<RxSlot<D>>` ([`OwnedReadHalf`]) so both share one receive path
/// without holding a `RefCell` borrow across `.await`.
trait RxSlotAccess<D: TcpDriver> {
  /// Drains pending bytes into `dst`, or reports whether the stream has
  /// entered managed receive mode (`self.rx.is_some()`).
  fn try_drain_or_managed<B: IoBufMut>(&mut self, dst: &mut B) -> Result<usize, bool>;

  /// Stores a freshly received managed block in the active receive window and
  /// drains its prefix into `dst`.
  fn store_and_drain<B: IoBufMut>(&mut self, buf: D::ManagedBuf, dst: &mut B) -> usize;
}

impl<D: TcpDriver> RxSlotAccess<D> for &mut RxSlot<D> {
  #[inline]
  fn try_drain_or_managed<B: IoBufMut>(&mut self, dst: &mut B) -> Result<usize, bool> {
    if let Some(cnt) = drain_pending(self, dst) {
      Ok(cnt)
    } else {
      Err(self.is_some())
    }
  }

  #[inline]
  fn store_and_drain<B: IoBufMut>(&mut self, buf: D::ManagedBuf, dst: &mut B) -> usize {
    if let Some(rx) = self.as_mut() {
      rx.set_buf(buf);
      return rx.try_drain_into(dst).unwrap_or(0);
    }
    0
  }
}

impl<D: TcpDriver> RxSlotAccess<D> for &RefCell<RxSlot<D>> {
  #[inline]
  fn try_drain_or_managed<B: IoBufMut>(&mut self, dst: &mut B) -> Result<usize, bool> {
    let mut rx = self.borrow_mut();
    if let Some(cnt) = drain_pending(&mut rx, dst) {
      Ok(cnt)
    } else {
      Err(rx.is_some())
    }
  }

  #[inline]
  fn store_and_drain<B: IoBufMut>(&mut self, buf: D::ManagedBuf, dst: &mut B) -> usize {
    let mut rx = self.borrow_mut();
    if let Some(rx) = rx.as_mut() {
      rx.set_buf(buf);
      return rx.try_drain_into(dst).unwrap_or(0);
    }
    0
  }
}

/// Shared receive path for [`ReadHalf`] and [`OwnedReadHalf`].
///
/// Once a stream has entered managed receive mode (`self.rx.is_some()`),
/// reads always refill and drain `RxWindow` via `recv_managed_of` and never
/// invoke raw `driver.tcp_recv`, avoiding `EBUSY` on `io_uring` and
/// out-of-order reads on readiness backends.
async fn read_half_impl<D: TcpDriver, B: IoBufMut>(
  core: &NetCore<D>,
  sock: &D::Sock,
  mut rx: impl RxSlotAccess<D>,
  mut buf: B,
) -> BufResult<usize, B> {
  match rx.try_drain_or_managed(&mut buf) {
    Ok(cnt) => return (Ok(cnt), buf),
    Err(true) => {
      if buf.buf_cap() == 0 {
        return (Ok(0), buf);
      }
      return match recv_managed_of(core, sock).await {
        Ok(managed) => {
          if managed.buf_len() == 0 {
            (Ok(0), buf)
          } else {
            let cnt = rx.store_and_drain(managed, &mut buf);
            (Ok(cnt), buf)
          }
        }
        Err(err) => (Err(err), buf),
      };
    }
    Err(false) => {}
  }
  core.driver().tcp_recv(sock, buf).await
}

impl<D: TcpDriver> ReadHalf<'_, D> {
  /// Drains a pending managed window, then receives into `buf`.
  pub(crate) async fn read_impl<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    read_half_impl(self.half.core(), self.half.sock(), &mut *self.rx, buf).await
  }

  /// Vector receive, rejected while a managed window is still pending.
  pub(crate) async fn read_vec_impl<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    if window_pending(self.rx) {
      return (Err(pending_vec_err()), buf);
    }
    self
      .half
      .core()
      .driver()
      .tcp_recv_vec(self.half.sock(), buf)
      .await
  }
}

impl<D: TcpDriver> AsyncReadManaged for ReadHalf<'_, D> {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    fill_window(self.rx, self.half.core(), self.half.sock()).await
  }

  fn consume(&mut self, amt: usize) {
    consume_pending(self.rx, amt);
  }
}

impl<D: TcpDriver> WriteHalf<'_, D> {
  /// Send path that selects zero copy by payload size.
  pub(crate) async fn write_impl<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
    send_adaptive(self.half.core().driver(), self.half.sock(), buf).await
  }

  /// Vector send path.
  pub(crate) async fn write_vec_impl<B: IoVecBuf>(&self, buf: B) -> BufResult<usize, B> {
    self
      .half
      .core()
      .driver()
      .tcp_send_vec(self.half.sock(), buf)
      .await
  }
}

impl<D: TcpDriver> OwnedReadHalf<D> {
  /// Shared body of the plain read path, callable through a borrowed half.
  ///
  /// The window slot is taken through the cell instead of `get_mut`, so the
  /// owned and the shared-reference impls run this one body without holding a
  /// `RefCell` borrow across `.await`.
  async fn read_shared<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
    read_half_impl(self.half.core(), self.half.sock(), &self.rx, buf).await
  }

  /// Shared body of the vector read path, callable through a borrowed half.
  async fn read_vec_shared<B: IoVecBufMut>(&self, buf: B) -> BufResult<usize, B> {
    if window_pending(&self.rx.borrow()) {
      return (Err(pending_vec_err()), buf);
    }
    let half = &self.half;
    half.core().driver().tcp_recv_vec(half.sock(), buf).await
  }
}

impl<D: TcpDriver> AsyncReadManaged for OwnedReadHalf<D> {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    fill_window(self.rx.get_mut(), self.half.core(), self.half.sock()).await
  }

  fn consume(&mut self, amt: usize) {
    consume_pending(self.rx.get_mut(), amt);
  }
}

impl<D: TcpDriver> OwnedWriteHalf<D> {
  /// Shared body of the send path, callable through a borrowed half.
  ///
  /// The driver is reached through a shared borrow, so the owned and the
  /// shared-reference impls of [`AsyncWriteRent`] run this one body.
  async fn write_shared<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
    let half = &self.half;
    send_adaptive(half.core().driver(), half.sock(), buf).await
  }

  /// Shared body of the vector send path, callable through a borrowed half.
  async fn write_vec_shared<B: IoVecBuf>(&self, buf: B) -> BufResult<usize, B> {
    let half = &self.half;
    half.core().driver().tcp_send_vec(half.sock(), buf).await
  }
}

stream_halves! {
  driver = D: TcpDriver;
  stream = TcpStream;
  into = TcpStream::from_window;
  extra = rx: RxSlot<D>;
  ktls = ktls;
  read = read_impl / read_shared;
  read_vec = read_vec_impl / read_vec_shared;
  write = write_impl / write_shared;
  write_vec = write_vec_impl / write_vec_shared;
}

tcp_addr!(
  ReadHalf<'_, D>,
  WriteHalf<'_, D>,
  OwnedReadHalf<D>,
  OwnedWriteHalf<D>
);
tcp_recv_managed!(ReadHalf<'_, D>, OwnedReadHalf<D>);
tcp_shutdown!(WriteHalf<'_, D>, OwnedWriteHalf<D>);
