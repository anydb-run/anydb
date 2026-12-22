//! Minimal protocol-agnostic contracts shared by all anydb tenant engines.
//!
//! This crate intentionally depends only on `hipstr` and `hio_sync`: it carries no
//! SQL, KV, network or serialization types, so built-in and third-party engines
//! can implement the same authentication, resource provisioning and streaming
//! control-plane table contracts without depending on the storage internals.

mod engine;
mod error;
mod event;
mod gate;
mod id;
mod session;
mod table;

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
pub use id::{
  CredentialId, EngineId, EngineMask, PrincipalId, ResourceId, TenantId,
};
pub use session::{
  AuthReq, AuthSession, ConnLease, CredentialMode, CredentialPayload, TenantAuthSpi,
  one_engine_mask, scope_allows,
};
pub use table::{
  DEFAULT_SCAN_LIMIT, EventEmitSpi, EventStageReq, EventTxnSink, SysMutateReq, SysMutateRes,
  SysMutation, SysPredOp, SysPredicate, SysRow, SysRowCursor, SysScanReq, SysTableId, SysTableSpi,
  TableError, TableResult,
};
