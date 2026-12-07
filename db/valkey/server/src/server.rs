//! Per-core Valkey protocol server over the shared listener seam.

use core::time::Duration;

use anydb_base::Error;
use anydb_engine_spi::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, ProtocolServerSpi, RawConn, ResumedConn,
  RunOutcome,
};
use anydb_net::CoreCfg;
use anydb_valkey_proto::RespVersion;
use hio::tcp::TcpStream;
use hio_sync::AbortToken;

use crate::error::Error as ValkeyError;

/// Active Valkey session transport.
pub type ValkeyConn = TcpStream;

/// Idle Valkey session state kept while a socket rests in the idle pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ValkeyIdle;

impl IdleSessionSpi for ValkeyIdle {
  fn can_dehydrate(&self) -> bool {
    true
  }

  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _epoch: u64, _payload: &[u8]) -> Result<(), Error> {
    Ok(())
  }
}

/// Per-core Valkey protocol server.
///
/// The RESP session state machine lands with the command wave; this scaffold
/// accepts plain TCP transports, remembers the negotiated dialect and rejects
/// transports it cannot serve yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValkeyServer {
  version: RespVersion,
}

impl Default for ValkeyServer {
  #[inline]
  fn default() -> Self {
    Self::new(RespVersion::Resp2)
  }
}

impl ValkeyServer {
  /// Builds a server for one negotiated RESP dialect.
  #[inline]
  #[must_use]
  pub const fn new(version: RespVersion) -> Self {
    Self { version }
  }

  /// Dialect this listener advertises in `HELLO`.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RespVersion {
    self.version
  }
}

impl ProtocolServerSpi for ValkeyServer {
  type Conn = ValkeyConn;
  type Idle = ValkeyIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    match raw {
      RawConn::Tcp(stream, _peer) => Ok(HandshakeOutcome::Conn(stream)),
      RawConn::Uds(_) => Err(ValkeyError::Uds.into()),
    }
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: ResumedConn<Self::Idle>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, Error> {
    Err(ValkeyError::Resume.into())
  }
}

/// Network tunables a Valkey core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}
