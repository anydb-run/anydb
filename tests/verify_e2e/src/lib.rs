//! Shared helpers of the production-readiness verification suite.
//!
//! Shared deterministic helpers and fixtures live here so the integration
//! tests stay focused on the behaviour under test. Chaotic runs use
//! [`DeterministicRng`] instead of an external RNG crate, which makes a failing
//! sequence reproducible from the printed seed alone.

use std::{
  io,
  net::{Ipv4Addr, TcpListener as StdListener, TcpStream as StdStream},
};

use anydb::{EmbedSqlSession, Error as EngineError};
use anydb_base::TimeoutBudget;
use anydb_kv::KvClient;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_srv::config::DaemonCfg;
use anydb_tuple::encode_i64;
use hio::{MockRuntime, net::current_net_core, sync::AbortSource, tcp::TcpStream};

/// Small deterministic xorshift64 generator used by the chaos and soak tests.
///
/// The generator is intentionally not cryptographic: it only has to replay the
/// exact same state transition sequence for a given seed on every machine.
#[derive(Debug, Clone)]
pub struct DeterministicRng {
  /// Current generator state; never zero.
  state: u64,
  /// Seed the sequence was created from.
  seed: u64,
}

impl DeterministicRng {
  /// Creates a generator from `seed`.
  ///
  /// A zero seed is remapped to the golden-ratio constant so xorshift never
  /// locks at zero.
  #[must_use]
  pub const fn new(seed: u64) -> Self {
    let state = if seed == 0 {
      0x9E37_79B9_7F4A_7C15
    } else {
      seed
    };
    Self { state, seed }
  }

  /// Seed of this sequence.
  #[inline]
  #[must_use]
  pub const fn seed(&self) -> u64 {
    self.seed
  }

  /// Advances the generator and returns the next 64-bit word.
  #[inline]
  pub fn next_u64(&mut self) -> u64 {
    let mut value = self.state;
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    self.state = value;
    value
  }

  /// Returns a value in `[0, bound)`.
  ///
  /// A zero bound collapses to zero so callers never have to special-case an
  /// empty choice list.
  #[inline]
  pub fn below(&mut self, bound: u64) -> u64 {
    if bound == 0 {
      0
    } else {
      self.next_u64() % bound
    }
  }

  /// Returns `true` with probability `numerator / denominator`.
  #[inline]
  pub fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
    denominator != 0 && self.below(denominator) < numerator
  }
}

/// Concrete failure surfaced by the verification suite.
///
/// The embedded engine error already folds every storage, catalog and DDL
/// failure into one concrete enum, so the suite reuses it instead of boxing a
/// trait object.
pub type VerifyError = EngineError;

/// Builds one textual failure without a trait object.
#[must_use]
pub fn message(text: impl Into<String>) -> VerifyError {
  VerifyError::Session(text.into())
}

/// Result type shared by every integration test.
pub type TestResult = Result<(), VerifyError>;

/// Builds the deterministic mock runtime as a suite error.
///
/// # Errors
///
/// Returns the runtime construction failure.
pub fn mock_runtime() -> Result<MockRuntime, VerifyError> {
  MockRuntime::new().map_err(|err| message(err.to_string()))
}

/// Maps a PostgreSQL diagnostic into the test error type.
#[must_use]
pub fn pg_error(diag: Box<PgDiag>) -> VerifyError {
  message(format!("{} ({})", diag.message, diag.sqlstate))
}

/// Builds one logical table row key `t<table>_r<handle>`.
#[must_use]
pub fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

/// Connected standard client plus its `hio`-adopted server counterpart.
pub type LoopbackPair = (StdStream, TcpStream);

/// Opens one connected loopback pair and adopts the server side into `hio`.
///
/// # Errors
///
/// Returns the bind, connect, accept or adoption failure.
pub fn loopback_pair() -> Result<LoopbackPair, VerifyError> {
  let io_error = |err: io::Error| message(err.to_string());
  let listener = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(io_error)?;
  let addr = listener.local_addr().map_err(io_error)?;
  let client = StdStream::connect(addr).map_err(io_error)?;
  let (server, _peer) = listener.accept().map_err(io_error)?;
  let stream =
    TcpStream::from_std(current_net_core(), server).map_err(|err| message(format!("{err:?}")))?;
  Ok((client, stream))
}

/// Runs one simple SQL statement and discards its row output.
///
/// # Errors
///
/// Returns the PostgreSQL diagnostic of the statement.
pub async fn exec_sql<B: KvClient>(session: &mut EmbedSqlSession<B>, text: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_out| ())
    .map_err(pg_error)
}

/// Whether one daemon configuration targets the deterministic mock cluster.
///
/// The live probe uses this to prove the same `anydbd` daemon configuration
/// type drives the loopback smoke server and a real deployment.
#[must_use]
pub fn daemon_is_mock(cfg: &DaemonCfg) -> bool {
  cfg.engine.is_mock()
}
