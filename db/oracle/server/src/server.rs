//! Per-core Oracle TNS protocol server over the shared listener seam.

use core::time::Duration;

use anydb_base::Error;
use anydb_engine_spi::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
use anydb_net::CoreCfg;
use hio::tcp::TcpStream;
use hio_sync::AbortToken;

use crate::error::Error as OracleError;

/// Active Oracle session transport.
pub type OracleConn = TcpStream;

/// Idle Oracle session state kept while a socket rests in the idle pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OracleIdle;

impl IdleSessionSpi for OracleIdle {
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

/// Per-core Oracle TNS protocol server.
///
/// The TNS session state machine lands with the session wave; this scaffold
/// accepts plain TCP transports and rejects transports it cannot serve yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OracleServer;

impl ProtocolServerSpi for OracleServer {
  type Conn = OracleConn;
  type Idle = OracleIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    match raw {
      RawConn::Tcp(stream, _peer) => Ok(HandshakeOutcome::Conn(stream)),
      RawConn::Uds(_) => Err(OracleError::Uds.into()),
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
    Err(OracleError::Resume.into())
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    // The TNS session state machine lands with the session wave, so no parked
    // request can be served in place yet.
    InlineOutcome::Unpark
  }

  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}

/// Network tunables an Oracle core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}
