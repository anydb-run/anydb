//! Protocol-agnostic static-dispatch SPI traits shared across anydb engines.
//!
//! All async traits use `!Send` RPITIT (`impl Future<Output = ...>`) so every
//! connection, transaction and replication stream runs strictly single-threaded
//! inside one `hio` worker or infra core without locks or `dyn` dispatch.

mod auth;
mod cdc;
mod host;
mod metering;
mod module;
#[cfg(feature = "server")]
mod server;
mod session;

pub use auth::{
  ConnLease, EngineAuthSpi, EngineLoginReq, LeaseRenewSpi, ResolvedLogin, SessionIdentity,
  TenantPlaneHost,
};
pub use cdc::{
  CdcOrigin, ChangeOp, DdlStatement, LogicalBatch, LogicalMutation, MutationChange, ReplDdlSpi,
  ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
pub use host::DestroyHost;
pub use metering::UsageSinkSpi;
pub use module::EngineModuleSpi;
#[cfg(feature = "server")]
pub use server::{
  HandshakeOutcome, IdleParkReq, IdleTls, IdleTlsMode, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
pub use session::{DehydratedOverlay, IdleSessionSpi};
