//! Protocol-agnostic static-dispatch SPI traits shared across anydb engines.
//!
//! All async traits use `!Send` RPITIT (`impl Future<Output = ...>`) so every
//! connection, transaction and replication stream runs strictly single-threaded
//! inside one `hio` worker or infra core without locks or `dyn` dispatch.

mod auth;
mod cdc;
mod metering;
mod module;
#[cfg(feature = "server")]
mod server;
mod session;

pub use auth::{
  ConnLease, EngineAuthSpi, EngineLoginReq, LoginRoute, ResolvedLogin, SessionIdentity,
};
pub use cdc::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MAX_REPLICA_SOURCE_TAG, ReplSinkSpi,
  ReplSourceSpi, ReplicaTag,
};
pub use metering::UsageSinkSpi;
pub use module::EngineModuleSpi;
#[cfg(feature = "server")]
pub use server::{
  HandshakeOutcome, IdleParkReq, IdleTls, IdleTlsMode, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
pub use session::{DehydratedOverlay, EngineSessionSpi, IdleSessionSpi};
