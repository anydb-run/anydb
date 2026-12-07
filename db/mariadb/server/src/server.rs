use core::time::Duration;

use anydb_base::Error;
use anydb_engine_spi::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, ProtocolServerSpi, RawConn, ResumedConn,
  RunOutcome,
};
use anydb_net::CoreCfg;
use hio::tcp::TcpStream;
use hio_sync::AbortToken;

/// Active MariaDB session transport.
pub type MariaDbConn = TcpStream;

/// Idle MariaDB session state kept while a socket rests in the idle pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MariaDbIdle;

impl IdleSessionSpi for MariaDbIdle {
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

/// Per-core MariaDB protocol server.
///
/// The wire state machine lands with the session wave; this scaffold accepts
/// plain TCP transports and rejects everything it cannot serve yet.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbServer;

impl ProtocolServerSpi for MariaDbServer {
  type Conn = MariaDbConn;
  type Idle = MariaDbIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    match raw {
      RawConn::Tcp(stream, _peer) => Ok(HandshakeOutcome::Conn(stream)),
      RawConn::Uds(_) => Err(Error::Unsupported(
        "MariaDB UDS transport lands with the session wave",
      )),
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
    Err(Error::Unsupported(
      "MariaDB idle resumption lands with the session wave",
    ))
  }
}

/// Network tunables a MariaDB core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}
