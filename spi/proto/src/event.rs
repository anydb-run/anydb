//! Transactional rule-matching SPI contracts.

use anydb_spi_tenant::{EventInput, TriggerCtx};
use anydb_spi_type::{EngineId, TenantId};

use crate::error::ProtoResult;

/// Synchronous transaction-local row sink used by [`EventEmitSpi::stage_in_txn`].
pub trait EventTxnSink {
  /// Stages a row write inside the caller transaction.
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()>;

  /// Stages a row delete inside the caller transaction.
  fn delete(&mut self, key: Vec<u8>) -> ProtoResult<()>;
}

/// One event submitted for transactional rule matching.
#[derive(Debug, Clone, Copy)]
pub struct EventStageReq<'a> {
  /// Tenant that produced the event.
  pub origin_tenant_id: TenantId,
  /// Business event occurrence timestamp (epoch milliseconds).
  pub occurred_ms: u64,
  /// Stable business occurrence identifier disambiguating distinct emissions
  /// within the same trace and millisecond (such as `outbox_id` or `message_id`).
  pub occurrence_id: u64,
  /// Event content.
  pub input: &'a EventInput,
}

/// Cross-engine transactional event emission contract.
pub trait EventEmitSpi {
  /// Zero-allocation fast path deciding whether any rule matches.
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool;

  /// Stages matched trigger envelopes into the caller transaction.
  ///
  /// Returns the number of envelopes staged.
  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize>;
}
