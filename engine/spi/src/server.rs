//! Shared protocol-server boundary over one per-core listener.
//!
//! The trait in this module is the static-dispatch seam every protocol server
//! (PostgreSQL, MariaDB, Oracle and Valkey) plugs into. It owns no runtime
//! state: the generic `anydb_net::CoreServer` drives acceptance, idle
//! dehydration, cancellation and shutdown, while the implementation only
//! decodes one wire protocol.

use core::{future::Future, net::SocketAddr, time::Duration};

use anydb_base::Error;
use hio::{tcp::TcpStream, tls::TlsState, uds::UnixStream};
use hio_sync::AbortToken;

use crate::session::IdleSessionSpi;

/// Accepted raw transport before any protocol negotiation or TLS upgrade.
pub enum RawConn {
  /// Plain TCP stream and its peer address.
  Tcp(TcpStream, SocketAddr),
  /// Local Unix domain socket stream.
  Uds(UnixStream),
}

/// How a parked TCP transport protects its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleTlsMode {
  /// Plaintext TCP.
  Plain,
  /// Kernel TLS; no userspace state is retained.
  Ktls,
  /// Userspace TLS; the handshake state is parked beside the socket.
  UserTls,
}

/// Compact TLS payload of one parked connection.
pub enum IdleTls {
  /// Plaintext TCP.
  Plain,
  /// Kernel TLS; no userspace state is retained.
  Ktls,
  /// Userspace TLS; the handshake state is parked beside the socket.
  UserTls(Box<TlsState>),
}

impl IdleTls {
  /// Constructs an [`IdleTls`] from a mode and optional userspace TLS state.
  ///
  /// # Errors
  ///
  /// Rejects an inconsistent pair: a userspace mode without state, or a plain
  /// or kernel mode that still carries userspace state. Silent downgrade to
  /// plaintext would damage the TLS record stream of a connection that the
  /// tenant requires encrypted.
  pub fn from_parts(mode: IdleTlsMode, state: Option<TlsState>) -> Result<Self, Error> {
    match (mode, state) {
      (IdleTlsMode::Plain, None) => Ok(Self::Plain),
      (IdleTlsMode::Ktls, None) => Ok(Self::Ktls),
      (IdleTlsMode::UserTls, Some(state)) => Ok(Self::UserTls(Box::new(state))),
      _ => Err(Error::Protocol("inconsistent idle TLS mode and state")),
    }
  }

  /// Record protection mode of this parked transport.
  #[inline]
  pub const fn mode(&self) -> IdleTlsMode {
    match self {
      Self::Plain => IdleTlsMode::Plain,
      Self::Ktls => IdleTlsMode::Ktls,
      Self::UserTls(_) => IdleTlsMode::UserTls,
    }
  }

  /// Extracts the userspace TLS state, if any.
  #[inline]
  pub fn into_state(self) -> Option<TlsState> {
    match self {
      Self::UserTls(state) => Some(*state),
      Self::Plain | Self::Ktls => None,
    }
  }
}

/// Request to park one dehydrated connection into the shared idle pool.
pub struct IdleParkReq<S> {
  /// Caller-assigned unique connection identifier.
  pub id: u64,
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Protocol session state implementing [`IdleSessionSpi`].
  pub session: S,
  /// Coarse Unix millisecond timestamp when the overlay moves to Tier 2A (`0` = disabled).
  pub deep_at_ms: u64,
}

/// Unparked and rehydrated connection returned from the shared idle pool.
pub struct ResumedConn<S> {
  /// Caller-assigned connection identifier.
  pub id: u64,
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Bytes already drained by an inline attempt that fell back to unpark.
  ///
  /// The implementation must treat them as a prefix of the next wire frame
  /// before reading from `io`.
  pub rx_prefix: Vec<u8>,
  /// Rehydrated protocol session state.
  pub session: S,
}

/// Result of the protocol handshake over one accepted raw transport.
pub enum HandshakeOutcome<C> {
  /// The peer negotiated a normal session.
  Conn(C),
  /// The peer sent a protocol-level cancel frame already dispatched by the
  /// implementation; the driver only closes the raw transport.
  Cancel,
}

/// Result of one active session run.
pub enum RunOutcome<I> {
  /// The session reached a clean boundary; the driver parks the connection.
  ///
  /// The request is boxed because a parked protocol session is far larger than
  /// the enum discriminant, and the driver stores it behind a box anyway.
  Idle(Box<IdleParkReq<I>>),
  /// The session closed; the driver releases its connection identifier.
  Closed,
}

/// Result of an inline handling attempt on a parked connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InlineOutcome {
  /// The request was handled in place; the first `consumed` bytes of the
  /// receive buffer belong to it and the reply is in the transmit buffer.
  Handled {
    /// Bytes of the receive buffer consumed by the handled request.
    consumed: usize,
  },
  /// The request needs the full unpark path.
  Unpark,
  /// The parked connection must be closed.
  Close,
}

/// Static-dispatch server contract implemented once per wire protocol.
///
/// Every method takes `&self` and returns `impl Future` so one core can drive
/// many sessions concurrently: the generic driver in `anydb_net` shares one
/// handler across spawned tasks, and an implementation keeps its `!Send`
/// mutable state in `Cell` or `RefCell` instead of forcing the driver to run
/// sessions one at a time. No method crosses a thread or a virtual dispatch
/// boundary.
pub trait ProtocolServerSpi {
  /// Negotiated, protocol-typed connection of one active session.
  type Conn;
  /// Protocol session state kept while the socket rests in the idle pool.
  type Idle: IdleSessionSpi;

  /// Negotiates one accepted transport into a session or a cancel frame.
  fn handshake(
    &self,
    raw: RawConn,
  ) -> impl Future<Output = Result<HandshakeOutcome<Self::Conn>, Error>>;

  /// Runs one active session until it parks or closes.
  ///
  /// `idle_park_delay` is the hot-connection grace period: a short request that
  /// arrives inside it is served in place instead of being dehydrated.
  fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> impl Future<Output = RunOutcome<Self::Idle>>;

  /// Reattaches a rehydrated idle session to a runnable protocol connection.
  ///
  /// `idle.rx_prefix` holds bytes drained by a failed inline attempt and must
  /// be decoded before any further transport read.
  fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
  ) -> impl Future<Output = Result<Self::Conn, Error>>;

  /// Serves one short request directly on a parked connection.
  ///
  /// The driver only calls this for [`IdleTlsMode::Plain`] and
  /// [`IdleTlsMode::Ktls`] connections. It never passes userspace TLS: those
  /// bytes are ciphertext and must reach the restored `TlsStream` unchanged.
  ///
  /// After returning [`InlineOutcome::Handled`] the driver re-reads
  /// `slot.idle_deadline_ms()` and refreshes the parked deadline, so a session
  /// that keeps serving inline requests cannot be reaped by its original
  /// timeout.
  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    _tls: IdleTlsMode,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  /// Forwards one cross-core cancel request consumed from the core inbox.
  ///
  /// The identifier is the protocol-independent session token carried in the
  /// cancel payload. Returns `true` when the request matched a session owned by
  /// this core.
  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}
