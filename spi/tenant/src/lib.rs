//! Minimal protocol-agnostic contracts shared by all anydb tenant engines.
//!
//! Identifiers (`TenantId`, `PrincipalId`, `ResourceId`, `CredentialId`,
//! `EngineId`, `EngineMask`) are sourced directly from `anydb_spi_type` with
//! zero cross-crate re-exports.

#![forbid(unsafe_code)]

mod control;
mod engine;
mod error;
mod event;
mod gate;
mod schema_id;
mod session;
mod table;

pub use control::{
  EngineAuthSpi, EngineLoginReq, LeasePlaneHost, LeaseRenewSpi, ResolvedLogin, SessionIdentity,
  TenantDestroySpi, UsageSinkSpi,
};
pub use engine::{
  EngineAdapterSpi, EngineChain, EngineEnd, EngineHub, EngineLink, ProvisionReq, ProvisionRes,
  RetireReq, adapter_name, unsupported_provision,
};
pub use error::{Error, Result};
pub use event::{
  CapMask, DEFAULT_MAX_DEPTH, EventEnvelope, EventInput, EventScope, HARD_MAX_DEPTH,
  MAX_INLINE_PAYLOAD_BYTE, TriggerCtx,
};
pub use gate::{AncestorPath, MAX_TENANT_DEPTH, TenantGate};
pub use schema_id::sys_table_id;
pub use session::{
  AuthReq, AuthSession, ConnLease, CredentialMode, CredentialPayload, TenantAuthSpi,
  one_engine_mask, scope_allows,
};
pub use table::{
  DEFAULT_SCAN_LIMIT, EventEmitSpi, EventStageReq, EventTxnSink, SysMutateReq, SysMutateRes,
  SysMutation, SysPredOp, SysPredicate, SysRow, SysRowCursor, SysScanReq, SysTableId, SysTableSpi,
  TableError, TableResult,
};
