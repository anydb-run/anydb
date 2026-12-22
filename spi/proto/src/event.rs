//! Protocol event envelope and emitter SPI contract.

use core::future::Future;

use anydb_spi_type::{EngineId, ResourceId, TenantId};

use crate::error::ProtoResult;

/// Compact event emitted by a protocol engine toward downstream trigger or audit sinks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoEvent {
  /// Tenant that produced the event.
  pub tenant_id: TenantId,
  /// Originating protocol engine.
  pub engine: EngineId,
  /// Logical resource or bucket identifier associated with the event.
  pub resource_id: ResourceId,
  /// Short event kind label such as `receive`, `ddl`, or `drop`.
  pub event_kind: Box<str>,
  /// Serialized event payload bytes.
  pub payload: Box<[u8]>,
  /// Optional causal trace identifier spanning chained hops.
  pub trace_id: u64,
}

impl ProtoEvent {
  /// Builds a protocol event with `trace_id = 0`.
  #[inline]
  #[must_use]
  pub fn new(
    tenant_id: TenantId,
    engine: EngineId,
    resource_id: ResourceId,
    event_kind: impl Into<Box<str>>,
    payload: impl Into<Box<[u8]>>,
  ) -> Self {
    Self {
      tenant_id,
      engine,
      resource_id,
      event_kind: event_kind.into(),
      payload: payload.into(),
      trace_id: 0,
    }
  }

  /// Attaches a causal trace identifier to this event.
  #[inline]
  #[must_use]
  pub const fn with_trace_id(mut self, trace_id: u64) -> Self {
    self.trace_id = trace_id;
    self
  }
}

/// Per-core `!Send` event emitter consumed by protocol frontends.
pub trait EventEmitSpi {
  /// Emits one protocol event.
  fn emit(&mut self, event: ProtoEvent) -> impl Future<Output = ProtoResult<()>>;
}
