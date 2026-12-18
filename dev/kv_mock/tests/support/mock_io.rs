//! Shared mock socket adapter for the transport integration tests.
//!
//! Every gRPC and TiKV test crate compiles this module through `#[path]`, so a
//! single definition backs all of them without a new Cargo dependency edge.

use core::future::Future;
use std::rc::Rc;

use hio::{
  buf::{
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoVecBuf, IoVecBufMut,
  },
  net::Shutdown,
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{IoResult, TcpDriver};

/// One connected mock socket pair endpoint.
#[derive(Clone)]
pub struct MockIo {
  /// Mock driver that owns the socket.
  pub drv: Rc<MockDriver>,
  /// Connected mock socket endpoint.
  pub sock: Rc<MockSock>,
}

impl AsyncReadRent for MockIo {
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv(&sock, buf).await }
  }
}

impl AsyncReadRentVec for MockIo {
  fn read_vec<'a, B: IoVecBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv_vec(&sock, buf).await }
  }
}

impl AsyncWriteRent for MockIo {
  fn write<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send(&sock, buf).await }
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    drv.tcp_shutdown(&sock, Shutdown::Both).await
  }
}

impl AsyncWriteRentVec for MockIo {
  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send_vec(&sock, buf).await }
  }
}
