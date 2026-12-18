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
mod org;
mod plugin;
#[cfg(feature = "server")]
mod server;
mod session;

pub use auth::{
  ConnLease, EngineAuthSpi, EngineLoginReq, LeaseRenewSpi, OrgPlaneHost, ResolvedLogin,
  SessionIdentity,
};
pub use cdc::{
  CdcOrigin, ChangeOp, DdlStatement, LogicalBatch, LogicalMutation, MutationChange, ReplDdlSpi,
  ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
pub use host::DestroyHost;
pub use metering::UsageSinkSpi;
pub use module::{
  EmptyModule, EngineModuleSpi, ModuleChain, ServerModule, ServerModuleDesc, ServerModuleSet,
};
pub use org::{OrgDestroyError, OrgDestroyHook, OrgDestroySpi};
pub use plugin::{
  PluginAbort, PluginCatalogView, PluginErr, PluginFuncDef, PluginFuncHandler, PluginHost,
  PluginInvoker, PluginOpDef, PluginOutCol, PluginRegistryView, PluginScope, PluginSqlResult,
  PluginSqlRow, PluginTypeDef, PluginVolatility, Result, ScalarPluginFn, ScalarPluginFnPtr,
  SetPluginFn, SetPluginFnPtr, plugin_err,
};
#[cfg(feature = "server")]
pub use server::{
  HandshakeOutcome, IdleParkReq, IdleTls, IdleTlsMode, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
pub use session::{DehydratedOverlay, IdleSessionSpi, IdleSlotMeta};
