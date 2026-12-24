//! Transactional mail path event staging helpers.

use anydb_mail_core::{ObjBlobRef, RelTxnRawWriter};
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInput, TriggerCtx};
use anydb_spi_type::{EngineId, TenantId};

use crate::error::Result;

/// Compact binary event payload attached to mail path triggers.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct MailEventPayload {
  /// Message identifier when one was stored.
  pub message_id: u64,
  /// Outbox identifier when one was queued.
  pub outbox_id: u64,
  /// Account identifier when known.
  pub account_id: u64,
  /// Raw message blob locator.
  pub raw_blob_ref: ObjBlobRef,
  /// Message byte size.
  pub total_size_byte: u64,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
}

/// Default zero-cost emitter used when trigger rules are disabled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoopEventEmitter;

impl EventEmitSpi for NoopEventEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

/// Parameters for staging one mail path event.
pub struct MailEventStage<'a> {
  /// Originating tenant.
  pub tenant_id: TenantId,
  /// Canonical trigger path (without `#kind` suffix).
  pub path: String,
  /// Short event kind.
  pub kind: &'a str,
  /// Stable business occurrence identifier (`outbox_id` or `message_id`).
  pub occurrence_id: u64,
  /// Binary event payload.
  pub payload: &'a MailEventPayload,
  /// Causal trigger context.
  pub ctx: &'a TriggerCtx,
  /// Commit timestamp.
  pub commit_ts: u64,
}

struct RelRawEventSink<'a, 'b, S: KvStore> {
  writer: &'a mut RelTxnRawWriter<'b, S>,
}

impl<S: KvStore> EventTxnSink for RelRawEventSink<'_, '_, S> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self
      .writer
      .put_raw(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }

  fn delete(&mut self, _key: Vec<u8>) -> ProtoResult<()> {
    Err(ProtoErr::EmitFailed(Box::from(
      "EventTxnSink::delete is unsupported in RelTxnRawWriter",
    )))
  }
}

/// Stages a mail event directly inside an active `KvRelTxn` via [`RelTxnRawWriter`].
pub fn stage_mail_event_in_txn<E: EventEmitSpi, S: KvStore>(
  emitter: &E,
  writer: &mut RelTxnRawWriter<'_, S>,
  stage: &MailEventStage<'_>,
) -> Result<usize> {
  if !emitter.has_rules(stage.tenant_id, EngineId::MAIL, false) {
    return Ok(0);
  }
  let input = EventInput {
    engine_id: EngineId::MAIL,
    source_path: stage.path.clone(),
    event_kind: stage.kind.to_owned(),
    payload: icode::encode(stage.payload),
  };
  let req = EventStageReq {
    origin_tenant_id: stage.tenant_id,
    occurred_ms: stage.commit_ts,
    occurrence_id: stage.occurrence_id,
    input: &input,
  };
  let mut sink = RelRawEventSink { writer };
  Ok(emitter.stage_in_txn(&mut sink, stage.ctx, &req)?)
}
