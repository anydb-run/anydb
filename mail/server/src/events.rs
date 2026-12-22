//! Transactional mail path event staging and commit helpers.

use core::{convert::Infallible, result::Result as CoreResult};

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_mail_core::ObjBlobRef;
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_tenant::{EventEmitSpi, EventInput, EventStageReq, EventTxnSink, TriggerCtx};

use crate::error::{Error, Result};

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

type StagedRow = (Vec<u8>, Vec<u8>);

/// In-memory transaction sink for staged trigger rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventStageBuffer {
  puts: Vec<StagedRow>,
  deletes: Vec<Vec<u8>>,
}

impl EventStageBuffer {
  /// Number of staged row mutations.
  #[must_use]
  pub fn len(&self) -> usize {
    self.puts.len() + self.deletes.len()
  }

  /// Whether no trigger rows were staged.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.puts.is_empty() && self.deletes.is_empty()
  }
}

impl EventTxnSink for EventStageBuffer {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
    self.puts.push((key, value));
  }

  fn delete(&mut self, key: Vec<u8>) {
    self.deletes.push(key);
  }
}

/// Default zero-cost emitter used when trigger rules are disabled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoopEventEmitter;

impl EventEmitSpi for NoopEventEmitter {
  type Err = Infallible;

  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> CoreResult<usize, Self::Err> {
    Ok(0)
  }
}

/// Parameters for staging one mail path event.
pub struct MailEventStage<'a> {
  /// Originating tenant.
  pub tenant_id: TenantId,
  /// Canonical trigger path.
  pub path: String,
  /// Short event kind.
  pub kind: &'a str,
  /// Binary event payload.
  pub payload: &'a MailEventPayload,
  /// Causal trigger context.
  pub ctx: &'a TriggerCtx,
  /// Commit timestamp.
  pub commit_ts: u64,
}

/// Stages a `mail/*#kind` event through an [`EventEmitSpi`] implementation.
pub fn stage_mail_event<E: EventEmitSpi>(
  emitter: &E,
  stage: &MailEventStage<'_>,
) -> Result<EventStageBuffer> {
  let mut buffer = EventStageBuffer::default();
  if !emitter.has_rules(stage.tenant_id, EngineId::MAIL, false) {
    return Ok(buffer);
  }
  let input = EventInput {
    engine_id: EngineId::MAIL,
    source_path: stage.path.clone(),
    event_kind: stage.kind.to_owned(),
    payload: icode::encode(stage.payload),
  };
  let req = EventStageReq {
    origin_tenant_id: stage.tenant_id,
    commit_ts: stage.commit_ts,
    input: &input,
  };
  emitter
    .stage_in_txn(&mut buffer, stage.ctx, &req)
    .map_err(|_| Error::Event("stage_in_txn failed".to_owned()))?;
  Ok(buffer)
}

/// Commits staged trigger rows through one KV write batch.
pub async fn commit_event_buffer<S: KvStore + Clone>(
  store: &S,
  buffer: EventStageBuffer,
) -> Result<()> {
  if buffer.is_empty() {
    return Ok(());
  }
  let mut item_li = Vec::with_capacity(buffer.len());
  for (key, value) in buffer.puts {
    item_li.push(WriteItem {
      key,
      op: WriteOp::Put(value),
      cond: WriteCond::None,
    });
  }
  for key in buffer.deletes {
    item_li.push(WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    });
  }
  store.write_batch(&item_li, None).await?;
  Ok(())
}
