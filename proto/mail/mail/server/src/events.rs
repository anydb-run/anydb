//! Transactional mail path event staging helpers.

pub use anydb_mail_core::MailEventPayload;
use anydb_mail_core::{MessageRecord, RelTxnRawWriter};
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInputRef, TriggerCtx};
use anydb_spi_type::{EngineId, TenantId};
use mail_auth_core::ArcChainStatus;

use crate::{authcheck::AuthReport, error::Result};

/// Encoded [`MailEventPayload::arc_status`] value when no ARC chain is present.
pub const ARC_STATUS_NONE: u8 = 0;
/// Encoded [`MailEventPayload::arc_status`] value when the ARC chain passed validation.
pub const ARC_STATUS_PASS: u8 = 1;
/// Encoded [`MailEventPayload::arc_status`] value when the ARC chain failed validation.
pub const ARC_STATUS_FAIL: u8 = 2;
/// Encoded [`MailEventPayload::arc_status`] value when ARC validation hit a transient DNS error.
pub const ARC_STATUS_TEMP_ERR: u8 = 3;

/// Encodes [`ArcChainStatus`] and `arc_temp_err` into a compact event payload status byte (`ML21`).
#[must_use]
pub const fn encode_arc_status(status: ArcChainStatus, arc_temp_err: bool) -> u8 {
  if arc_temp_err {
    return ARC_STATUS_TEMP_ERR;
  }
  match status {
    ArcChainStatus::None => ARC_STATUS_NONE,
    ArcChainStatus::Pass => ARC_STATUS_PASS,
    ArcChainStatus::Fail => ARC_STATUS_FAIL,
  }
}

/// Parameters for staging one mail path event.
pub struct MailEventStage<'a> {
  /// Originating tenant.
  pub tenant_id: TenantId,
  /// Canonical trigger path (without `#kind` suffix).
  pub path: &'a str,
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
  let payload = stage.payload.encode()?;
  let input = EventInputRef {
    engine_id: EngineId::MAIL,
    source_path: stage.path,
    event_kind: stage.kind,
    payload: &payload,
  };
  let req = EventStageReq {
    origin_tenant_id: stage.tenant_id,
    occurred_ms: stage.commit_ts,
    occurrence_id: stage.occurrence_id,
    input,
  };
  let mut sink = RelRawEventSink { writer };
  Ok(emitter.stage_in_txn(&mut sink, stage.ctx, &req)?)
}

pub(crate) fn stage_event_payload(
  record: &MessageRecord,
  outbox_id: u64,
  auth_report: Option<&AuthReport>,
) -> Result<MailEventPayload> {
  Ok(MailEventPayload {
    message_id: record.message_id,
    outbox_id,
    account_id: record.account_id,
    raw_blob_ref: record.raw_blob_ref()?,
    total_size_byte: record.storage_size_byte,
    trace_id: 0,
    hop_depth: 0,
    auth_result_mask: auth_report.map_or(record.auth_result_mask, |rep| rep.mask),
    arc_status: auth_report.map_or(0, |rep| encode_arc_status(rep.arc_status, rep.arc_temp_err)),
  })
}
