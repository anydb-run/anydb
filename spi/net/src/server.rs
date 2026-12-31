//! Per-core protocol server SPI contracts.

use core::{convert::Infallible, future::Future, time::Duration};

use hio_sync::AbortToken;

use crate::{
  error::NetResult,
  session::{IdleParkReq, IdleSessionSpi, ResumedConn},
  stream::RawConn,
};

/// Result of negotiating one accepted raw transport.
pub enum HandshakeOutcome<C> {
  /// The peer negotiated an active session.
  Conn(C),
  /// The peer sent a protocol-level cancel frame already handled by the server.
  Cancel,
}

/// Result of one active session execution before yielding back to the driver.
pub enum RunOutcome<T, S, U = Infallible> {
  /// The session reached a clean boundary and should be parked in the idle pool.
  Idle(Box<IdleParkReq<T, S, U>>),
  /// The session closed and released its resources.
  Closed,
}

/// Result of attempting to serve a short request inline on a parked connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InlineOutcome {
  /// Handled in place; `consumed` bytes of `rx_buf` belong to the request.
  Handled {
    /// Bytes consumed from the receive buffer.
    consumed: usize,
  },
  /// Needs the full unpark path.
  Unpark,
  /// Connection must be closed.
  Close,
}

/// Active-run outcome type for a [`ProtocolServerSpi`] implementation.
pub type SpiRunOutcome<S> = RunOutcome<
  <S as ProtocolServerSpi>::TcpStream,
  <S as ProtocolServerSpi>::Session,
  <S as ProtocolServerSpi>::UserTls,
>;

/// Resumed idle connection type for a [`ProtocolServerSpi`] implementation.
pub type SpiResumedConn<S> = ResumedConn<
  <S as ProtocolServerSpi>::TcpStream,
  <S as ProtocolServerSpi>::Session,
  <S as ProtocolServerSpi>::UserTls,
>;

/// Per-core static-dispatch server contract implemented once per wire protocol.
pub trait ProtocolServerSpi: Sized {
  /// Underlying per-core TCP stream.
  type TcpStream;
  /// Underlying per-core Unix-domain stream.
  type UdsStream;
  /// Negotiated protocol-typed connection for one active session.
  type Conn;
  /// Protocol session state kept while the socket rests in the idle pool.
  type Session: IdleSessionSpi;
  /// Userspace TLS state carried when a transport parks under userspace TLS.
  type UserTls;

  /// Negotiates an accepted raw transport into a session or cancel frame.
  fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    abort: AbortToken,
  ) -> impl Future<Output = NetResult<HandshakeOutcome<Self::Conn>>>;

  /// Runs one active session until it parks or closes.
  fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> impl Future<Output = SpiRunOutcome<Self>>;

  /// Reattaches a rehydrated idle session to an active connection.
  fn resume(
    &self,
    idle: SpiResumedConn<Self>,
    abort: AbortToken,
  ) -> impl Future<Output = NetResult<Self::Conn>>;

  /// Attempts to handle a short request inline on a parked plaintext or kTLS connection.
  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  /// Forwards one cross-core cancel request consumed from the core inbox.
  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}
